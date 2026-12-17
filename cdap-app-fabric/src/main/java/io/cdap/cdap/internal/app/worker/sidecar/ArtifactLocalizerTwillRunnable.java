/*
 * Copyright © 2021-2023 Cask Data, Inc.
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

package io.cdap.cdap.internal.app.worker.sidecar;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.Service;
import com.google.common.util.concurrent.Uninterruptibles;
import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.Module;
import io.cdap.cdap.api.feature.FeatureFlagsProvider;
import io.cdap.cdap.app.guice.AuditLogWriterModule;
import io.cdap.cdap.app.guice.DistributedArtifactManagerModule;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.feature.DefaultFeatureFlagsProvider;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.DFSLocationModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.guice.KafkaClientModule;
import io.cdap.cdap.common.guice.LocalLocationModule;
import io.cdap.cdap.common.guice.RemoteAuthenticatorModules;
import io.cdap.cdap.common.guice.SupplierProviderBridge;
import io.cdap.cdap.common.guice.ZkClientModule;
import io.cdap.cdap.common.guice.ZkDiscoveryModule;
import io.cdap.cdap.common.logging.LoggingContext;
import io.cdap.cdap.common.logging.LoggingContextAccessor;
import io.cdap.cdap.common.logging.ServiceLoggingContext;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.features.Feature;
import io.cdap.cdap.logging.appender.LogAppenderInitializer;
import io.cdap.cdap.logging.guice.KafkaLogAppenderModule;
import io.cdap.cdap.logging.guice.RemoteLogAppenderModule;
import io.cdap.cdap.master.environment.MasterEnvironments;
import io.cdap.cdap.master.spi.environment.MasterEnvironment;
import io.cdap.cdap.master.spi.twill.ExtendedTwillContext;
import io.cdap.cdap.messaging.guice.MessagingServiceModule;
import io.cdap.cdap.metrics.guice.MetricsClientRuntimeModule;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.context.AuthenticationContextModules;
import io.cdap.cdap.security.auth.verifier.SecurityStartupValidator;
import io.cdap.cdap.security.guice.CoreSecurityModule;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.guice.HttpServerSecurityModule;
import io.cdap.cdap.security.impersonation.SecurityUtil;
import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import javax.annotation.Nullable;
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
 * The {@link TwillRunnable} for running {@link ArtifactLocalizerService}.
 *
 * <p>This runnable will run as a sidecar container for {@link io.cdap.cdap.internal.app.worker.TaskWorkerTwillRunnable}
 */
public class ArtifactLocalizerTwillRunnable extends AbstractTwillRunnable {

  private static final Logger LOG = LoggerFactory.getLogger(ArtifactLocalizerTwillRunnable.class);

  private ArtifactLocalizerService artifactLocalizerService;
  private LogAppenderInitializer logAppenderInitializer;
  private ZKClientService zkClientService;
  private TokenManager tokenManager;

  public ArtifactLocalizerTwillRunnable(String cConfFileName, String hConfFileName) {
    super(ImmutableMap.of("cConf", cConfFileName, "hConf", hConfFileName));
  }

  /**
   * Creates an injector for use in the task worker runnable.
   *
   * @param cConf The CConf to use.
   * @param hConf The HConf to use.
   * @return The injector for the task worker runnable.
   */
  @VisibleForTesting
  public static Injector createInjector(CConfiguration cConf, Configuration hConf) {
    List<Module> modules = new ArrayList<>();

    CoreSecurityModule coreSecurityModule = CoreSecurityRuntimeModule.getDistributedModule(cConf);

    modules.add(new ConfigModule(cConf, hConf));
    modules.add(new IOModule());
    FeatureFlagsProvider featureFlagsProvider = new DefaultFeatureFlagsProvider(cConf);
    if (Feature.NAMESPACED_SERVICE_ACCOUNTS.isEnabled(featureFlagsProvider)) {
      modules.add(RemoteAuthenticatorModules.getDefaultModule(
          Constants.ArtifactLocalizer.REMOTE_AUTHENTICATOR_NAME));
    } else {
      modules.add(RemoteAuthenticatorModules.getDefaultModule());
    }
    modules.add(new AuthenticationContextModules().getMasterModule());
    modules.add(coreSecurityModule);
    modules.add(new MessagingServiceModule(cConf));
    modules.add(new MetricsClientRuntimeModule().getDistributedModules());
    modules.add(new AuditLogWriterModule(cConf).getInMemoryModules());
    modules.add(new UserCredentialAeadEncryptionModule());
    modules.add(new HttpServerSecurityModule(HttpServerSecurityModule.Profile.STRICT));

    // If MasterEnvironment is not available, assuming it is the old hadoop stack with ZK, Kafka
    MasterEnvironment masterEnv = MasterEnvironments.getMasterEnvironment();

    if (masterEnv == null) {
      modules.add(new ZkClientModule());
      modules.add(new ZkDiscoveryModule());
      modules.add(new KafkaClientModule());
      modules.add(new KafkaLogAppenderModule());
      modules.add(new DFSLocationModule());
    } else {
      modules.add(new AbstractModule() {
        @Override
        protected void configure() {
          bind(DiscoveryService.class)
              .toProvider(new SupplierProviderBridge<>(masterEnv.getDiscoveryServiceSupplier()));
          bind(DiscoveryServiceClient.class)
              .toProvider(
                  new SupplierProviderBridge<>(masterEnv.getDiscoveryServiceClientSupplier()));
        }
      });
      modules.add(new RemoteLogAppenderModule());
      modules.add(new LocalLocationModule());

      if (coreSecurityModule.requiresZKClient()) {
        modules.add(new ZkClientModule());
      }
    }
    modules.add(new DistributedArtifactManagerModule());

    return Guice.createInjector(modules);
  }

  @Override
  public void initialize(TwillContext context) {
    super.initialize(context);

    try {
      doInitialize();
    } catch (Exception e) {
      LOG.error("Encountered error while initializing ArtifactLocalizerTwillRunnable", e);
      Throwables.propagateIfPossible(e);
      throw new RuntimeException(e);
    }
  }

  @Override
  public void run() {
    CompletableFuture<Service.State> future = new CompletableFuture<>();
    artifactLocalizerService.addListener(new ServiceListenerAdapter() {
      @Override
      public void terminated(Service.State from) {
        future.complete(from);
      }

      @Override
      public void failed(Service.State from, Throwable failure) {
        future.completeExceptionally(failure);
      }
    }, Threads.SAME_THREAD_EXECUTOR);

    LOG.debug("Starting artifact localizer");
    Services.start(artifactLocalizerService);

    try {
      Uninterruptibles.getUninterruptibly(future);
    } catch (ExecutionException e) {
      LOG.warn("Artifact localizer stopped with exception", e);
    }
  }

  @Override
  public void stop() {
    artifactLocalizerService.stopAsync();
  }

  @Override
  public void destroy() {
    try {
      if (tokenManager != null) {
        Services.stopAndWait(tokenManager);
      }
    } finally {
      try {
        if (zkClientService != null) {
          Services.stopAndWait(zkClientService);
        }
      } finally {
        if (logAppenderInitializer != null) {
          logAppenderInitializer.close();
        }
      }
    }
  }

  @VisibleForTesting
  void doInitialize() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.clear();
    cConf.addResource(new File(getArgument("cConf")).toURI().toURL());

    if (SecurityUtil.isInternalAuthEnabled(cConf)
        && WorkerTokenIssuer.resolveWorkerSidecarRole(cConf) == null) {
      throw new IllegalStateException(
          "ArtifactLocalizerTwillRunnable requires "
              + Constants.Security.Authentication.SIDECAR_WORKER_ROLE
              + " to be set to TASK_WORKER or PREVIEW_RUNNER when internal auth is enabled");
    }

    String configuredPodId = cConf.getTrimmed(Constants.Security.Authentication.SIDECAR_POD_ID);
    if (configuredPodId == null || configuredPodId.isEmpty()) {
      cConf.set(Constants.Security.Authentication.SIDECAR_POD_ID, resolvePodId());
    }

    Configuration hConf = new Configuration();
    hConf.clear();
    hConf.addResource(new File(getArgument("hConf")).toURI().toURL());

    Injector injector = createInjector(cConf, hConf);
    injector.getInstance(SecurityStartupValidator.class)
        .validateMasterServiceStartup(true, MasterEnvironments.getMasterEnvironment() != null);

    // Initialize logging context
    logAppenderInitializer = injector.getInstance(LogAppenderInitializer.class);
    logAppenderInitializer.initialize();

    LoggingContext loggingContext = new ServiceLoggingContext(NamespaceId.SYSTEM.getNamespace(),
        Constants.Logging.COMPONENT_NAME,
        Constants.Service.ARTIFACT_LOCALIZER);
    LoggingContextAccessor.setLoggingContext(loggingContext);

    if (injector.getExistingBinding(Key.get(ZKClientService.class)) != null) {
      zkClientService = injector.getInstance(ZKClientService.class);
      Services.startAndWait(zkClientService);
    }

    tokenManager = injector.getInstance(TokenManager.class);
    Services.startAndWait(tokenManager);

    artifactLocalizerService = injector.getInstance(ArtifactLocalizerService.class);
  }

  /**
   * Resolves a stable pod identifier for sidecar-minted worker role tokens. When running in
   * Kubernetes ({@link ExtendedTwillContext}), appends the pod UID ({@code <podName>/<podUid>})
   * so recreated StatefulSet pods do not inherit stale per-pod preview slot leases. Note that an
   * in-place container restart within the same pod retains the same pod UID until the pod is
   * recreated (for example, via {@code restartInstance}) or the lease timeout elapses.
   */
  private String resolvePodId() {
    return resolvePodId(System.getenv("HOSTNAME"), getContext());
  }

  @VisibleForTesting
  static String resolvePodId(@Nullable String hostname, @Nullable TwillContext context) {
    String basePodId;
    if (hostname != null && !hostname.trim().isEmpty()) {
      basePodId = hostname.trim();
    } else if (context != null) {
      basePodId = context.getRunId().getId() + "-" + context.getInstanceId();
    } else {
      basePodId = "local-sidecar-" + UUID.randomUUID();
    }
    if (context instanceof ExtendedTwillContext) {
      String podUid = ((ExtendedTwillContext) context).getUID();
      if (podUid != null && !podUid.trim().isEmpty()) {
        return basePodId + "/" + podUid.trim();
      }
    }
    return basePodId;
  }
}
