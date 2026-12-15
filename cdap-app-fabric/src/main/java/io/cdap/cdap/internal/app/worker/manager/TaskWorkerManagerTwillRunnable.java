/*
 * Copyright © 2026 Cask Data, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */

package io.cdap.cdap.internal.app.worker.manager;

import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.Service;
import com.google.common.util.concurrent.Uninterruptibles;
import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Inject;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.Module;
import com.google.inject.Provider;
import com.google.inject.Scopes;
import com.google.inject.name.Names;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.guice.RemoteAuthenticatorModules;
import io.cdap.cdap.common.guice.SupplierProviderBridge;
import io.cdap.cdap.common.guice.ZkClientModule;
import io.cdap.cdap.common.internal.remote.ClientValidator;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.logging.LoggingContext;
import io.cdap.cdap.common.logging.LoggingContextAccessor;
import io.cdap.cdap.common.logging.ServiceLoggingContext;
import io.cdap.cdap.common.security.auth.TaskDelegationTokenIssuer;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.internal.app.worker.sidecar.TaskDispatchClientValidator;
import io.cdap.cdap.logging.appender.LogAppenderInitializer;
import io.cdap.cdap.logging.guice.RemoteLogAppenderModule;
import io.cdap.cdap.master.environment.MasterEnvironments;
import io.cdap.cdap.master.spi.environment.MasterEnvironment;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.context.AuthenticationContextModules;
import io.cdap.cdap.security.auth.context.SystemInternalTokenIssuer;
import io.cdap.cdap.security.auth.verifier.DefaultTaskDelegationTokenIssuer;
import io.cdap.cdap.security.auth.verifier.SecurityStartupValidator;
import io.cdap.cdap.security.guice.CoreSecurityModule;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.impersonation.SecurityUtil;
import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import org.apache.hadoop.conf.Configuration;
import org.apache.twill.api.AbstractTwillRunnable;
import org.apache.twill.api.TwillContext;
import org.apache.twill.api.TwillRunnable;
import org.apache.twill.common.Threads;
import org.apache.twill.discovery.DiscoveryService;
import org.apache.twill.discovery.DiscoveryServiceClient;
import org.apache.twill.internal.ServiceListenerAdapter;
import org.apache.twill.zookeeper.ZKClientService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The {@link TwillRunnable} for running {@link TaskWorkerManagerService}.
 */
public class TaskWorkerManagerTwillRunnable extends AbstractTwillRunnable {

  private static final Logger LOG = LoggerFactory.getLogger(TaskWorkerManagerTwillRunnable.class);

  private volatile TaskWorkerManagerService taskManagerService;
  private volatile boolean stopped;
  private CompletableFuture<Service.State> completionFuture;
  private LogAppenderInitializer logAppenderInitializer;
  private ZKClientService zkClientService;
  private TokenManager tokenManager;

  public TaskWorkerManagerTwillRunnable(String cConfFileName, String hConfFileName) {
    super(ImmutableMap.of("cConf", cConfFileName, "hConf", hConfFileName));
  }

  /**
   * Builds the injector for the manager. Installs master security and token bindings so remote log
   * shipping authenticates as a trusted system component and inbound requests are validated against
   * {@code TASK_DISPATCH} tokens before lease admission.
   */
  public static Injector createInjector(CConfiguration cConf, Configuration hConf) {
    MasterEnvironment masterEnv = MasterEnvironments.getMasterEnvironment();
    if (masterEnv == null) {
      throw new IllegalStateException(
          "No MasterEnvironment available. The task worker manager requires a MasterEnvironment.");
    }

    CoreSecurityModule coreSecurityModule = CoreSecurityRuntimeModule.getDistributedModule(cConf);

    List<Module> modules = new ArrayList<>();
    modules.add(new ConfigModule(cConf, hConf));
    modules.add(new IOModule());
    modules.add(new UserCredentialAeadEncryptionModule());
    modules.add(coreSecurityModule);
    if (coreSecurityModule.requiresZKClient()) {
      modules.add(new ZkClientModule());
    }
    modules.add(new AbstractModule() {
      @Override
      protected void configure() {
        bind(DiscoveryService.class)
            .toProvider(new SupplierProviderBridge<>(masterEnv.getDiscoveryServiceSupplier()));
        // The manager leases individual workers, so it discovers each worker's address. The
        // unnamed service discovery client stays for RemoteLogAppenderModule.
        bind(DiscoveryServiceClient.class)
            .annotatedWith(Names.named(TaskWorkerManagerService.WORKER_DISCOVERY))
            .toProvider(new SupplierProviderBridge<>(
                masterEnv.getEndpointsDiscoveryServiceClientSupplier()));
        bind(DiscoveryServiceClient.class)
            .toProvider(
                new SupplierProviderBridge<>(masterEnv.getDiscoveryServiceClientSupplier()));
        bind(TokenClaimsCodec.class).in(Scopes.SINGLETON);
        bind(TaskDelegationTokenIssuer.class)
            .to(DefaultTaskDelegationTokenIssuer.class).in(Scopes.SINGLETON);
        bind(ClientValidator.class).toProvider(ClientValidatorProvider.class).in(Scopes.SINGLETON);
      }
    });
    modules.add(RemoteAuthenticatorModules.getDefaultModule());
    modules.add(new AuthenticationContextModules().getMasterModule());
    modules.add(new RemoteLogAppenderModule());

    return Guice.createInjector(modules);
  }

  @Override
  public void initialize(TwillContext context) {
    super.initialize(context);

    try {
      doInitialize();
    } catch (Exception e) {
      LOG.error("Encountered error while initializing TaskWorkerManagerTwillRunnable", e);
      Throwables.propagateIfPossible(e);
      throw new RuntimeException(e);
    }
  }

  @Override
  public void run() {
    if (!stopped) {
      LOG.debug("Starting task worker manager");
      Services.start(taskManagerService);
    }

    try {
      Uninterruptibles.getUninterruptibly(completionFuture);
      LOG.debug("Task worker manager stopped");
    } catch (ExecutionException e) {
      // Propagate so a crashed manager fails its run instead of looking like a clean stop.
      LOG.error("Task worker manager failed", e.getCause());
      Throwables.propagateIfPossible(e.getCause());
      throw new RuntimeException(e.getCause());
    }
  }

  @Override
  public void stop() {
    LOG.info("Stopping task worker manager");
    stopped = true;
    TaskWorkerManagerService service = taskManagerService;
    if (service != null) {
      service.stopAsync();
    }
  }

  @Override
  public void destroy() {
    try {
      if (logAppenderInitializer != null) {
        logAppenderInitializer.close();
      }
    } finally {
      try {
        if (tokenManager != null) {
          Services.stopAndWait(tokenManager);
        }
      } finally {
        if (zkClientService != null) {
          Services.stopAndWait(zkClientService);
        }
      }
    }
  }

  private void doInitialize() throws Exception {
    CConfiguration cConf = CConfiguration.create(new File(getArgument("cConf")).toURI().toURL());

    Configuration hConf = new Configuration();
    hConf.clear();
    hConf.addResource(new File(getArgument("hConf")).toURI().toURL());

    Injector injector = createInjector(cConf, hConf);
    injector.getInstance(SecurityStartupValidator.class)
        .validateMasterServiceStartup(true, true);

    if (injector.getExistingBinding(Key.get(ZKClientService.class)) != null) {
      zkClientService = injector.getInstance(ZKClientService.class);
      Services.startAndWait(zkClientService);
    }

    tokenManager = injector.getInstance(TokenManager.class);
    Services.startAndWait(tokenManager);

    logAppenderInitializer = injector.getInstance(LogAppenderInitializer.class);
    logAppenderInitializer.initialize();

    LoggingContext loggingContext = new ServiceLoggingContext(NamespaceId.SYSTEM.getNamespace(),
        Constants.Logging.COMPONENT_NAME,
        TaskWorkerManagerTwillApplication.NAME);
    LoggingContextAccessor.setLoggingContext(loggingContext);

    CompletableFuture<Service.State> future = new CompletableFuture<>();
    TaskWorkerManagerService service = injector.getInstance(TaskWorkerManagerService.class);
    // Attach the listener before publishing taskManagerService so a SIGTERM in stop() before run()
    // cannot transition NEW -> TERMINATED before the listener is registered.
    service.addListener(new ServiceListenerAdapter() {
      @Override
      public void terminated(Service.State from) {
        future.complete(from);
      }

      @Override
      public void failed(Service.State from, Throwable failure) {
        future.completeExceptionally(failure);
      }
    }, Threads.SAME_THREAD_EXECUTOR);
    completionFuture = future;
    taskManagerService = service;
    if (stopped) {
      service.stopAsync();
    }
  }

  /**
   * Provides {@link TaskDispatchClientValidator} when internal authentication is enabled, or
   * {@link ClientValidator#NO_OP} when disabled.
   */
  private static final class ClientValidatorProvider implements Provider<ClientValidator> {
    private final CConfiguration cConf;
    private final SystemInternalTokenIssuer systemTokenIssuer;
    private final TokenManager tokenManager;
    private final Codec<AccessToken> accessTokenCodec;
    private final TokenClaimsCodec claimsCodec;

    @Inject
    ClientValidatorProvider(CConfiguration cConf, SystemInternalTokenIssuer systemTokenIssuer,
        TokenManager tokenManager, Codec<AccessToken> accessTokenCodec,
        TokenClaimsCodec claimsCodec) {
      this.cConf = cConf;
      this.systemTokenIssuer = systemTokenIssuer;
      this.tokenManager = tokenManager;
      this.accessTokenCodec = accessTokenCodec;
      this.claimsCodec = claimsCodec;
    }

    @Override
    public ClientValidator get() {
      if (!SecurityUtil.isInternalAuthEnabled(cConf)) {
        return ClientValidator.NO_OP;
      }
      return new TaskDispatchClientValidator(
          systemTokenIssuer, tokenManager, accessTokenCodec, claimsCodec);
    }
  }
}
