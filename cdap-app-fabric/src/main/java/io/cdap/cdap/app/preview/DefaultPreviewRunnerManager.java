/*
 * Copyright © 2020-2022 Cask Data, Inc.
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

package io.cdap.cdap.app.preview;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.AbstractIdleService;
import com.google.common.util.concurrent.Service;
import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Inject;
import com.google.inject.Injector;
import com.google.inject.Module;
import com.google.inject.Provider;
import com.google.inject.Scopes;
import com.google.inject.name.Named;
import com.google.inject.name.Names;
import com.google.inject.util.Modules;
import io.cdap.cdap.api.security.store.SecureStore;
import io.cdap.cdap.app.guice.AuditLogWriterModule;
import io.cdap.cdap.app.guice.ProgramRunnerRuntimeModule;
import io.cdap.cdap.common.NotFoundException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.guice.RemoteAuthenticatorModules;
import io.cdap.cdap.common.guice.preview.PreviewDiscoveryRuntimeModule;
import io.cdap.cdap.common.internal.remote.DefaultInternalAuthenticator;
import io.cdap.cdap.common.internal.remote.InternalAuthenticator;
import io.cdap.cdap.common.internal.remote.NoOpInternalAuthenticator;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.internal.remote.RemoteTaskExecutorModule;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.common.utils.Networks;
import io.cdap.cdap.config.guice.ConfigStoreModule;
import io.cdap.cdap.data.runtime.DataSetServiceModules;
import io.cdap.cdap.data.runtime.DataSetsModules;
import io.cdap.cdap.data.runtime.preview.PreviewDataModules;
import io.cdap.cdap.data2.dataset2.DatasetFramework;
import io.cdap.cdap.data2.dataset2.lib.table.leveldb.LevelDBTableService;
import io.cdap.cdap.data2.metadata.writer.MetadataServiceClient;
import io.cdap.cdap.data2.metadata.writer.NoOpMetadataServiceClient;
import io.cdap.cdap.internal.app.preview.PreviewRunnerService;
import io.cdap.cdap.internal.provision.ProvisionerModule;
import io.cdap.cdap.logging.appender.LogAppender;
import io.cdap.cdap.logging.appender.tms.PreviewTMSLogAppender;
import io.cdap.cdap.messaging.guice.MessagingServerRuntimeModule;
import io.cdap.cdap.metadata.MetadataReaderWriterModules;
import io.cdap.cdap.metrics.guice.MetricsClientRuntimeModule;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.security.auth.context.AuthenticationContextModules;
import io.cdap.cdap.security.authorization.DefaultAccessEnforcer;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.guice.HttpServerSecurityModule;
import io.cdap.cdap.security.guice.preview.PreviewSecureStoreModule;
import io.cdap.cdap.security.impersonation.SecurityUtil;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.authenticator.RemoteAuthenticator;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.NoOpAccessController;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.hadoop.conf.Configuration;
import org.apache.tephra.TransactionSystemClient;
import org.apache.twill.common.Threads;
import org.apache.twill.discovery.DiscoveryServiceClient;
import org.apache.twill.internal.ServiceListenerAdapter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Service for managing {@link PreviewRunnerService}.
 */
public class DefaultPreviewRunnerManager extends AbstractIdleService implements
    PreviewRunnerManager {

  static final String DISTRIBUTED_RUNNER = "preview.distributed.runner";

  private static final Logger LOG = LoggerFactory.getLogger(DefaultPreviewRunnerManager.class);
  private static final Set<String> PREVIEW_LOCAL_SERVICES = Collections.unmodifiableSet(
      new HashSet<>(Arrays.asList(
          Constants.Service.DATASET_MANAGER,
          Constants.Service.DATASET_EXECUTOR)));

  private final CConfiguration previewCConf;
  private final Configuration previewHConf;
  private final SConfiguration previewSConf;
  private final int maxConcurrentPreviews;
  private final DiscoveryServiceClient discoveryServiceClient;
  private final DatasetFramework datasetFramework;
  private final SecureStore secureStore;
  private final TransactionSystemClient transactionSystemClient;
  private final PreviewRunnerModule previewRunnerModule;
  private final Set<PreviewRunnerService> previewRunnerServices;
  private final LevelDBTableService previewLevelDBTableService;
  private final PreviewRunnerServiceFactory previewRunnerServiceFactory;
  private final boolean distributedRunner;
  private PreviewRunner runner;

  @Inject
  DefaultPreviewRunnerManager(@Named(PreviewConfigModule.PREVIEW_CCONF) CConfiguration previewCConf,
      @Named(PreviewConfigModule.PREVIEW_HCONF) Configuration previewHConf,
      @Named(PreviewConfigModule.PREVIEW_SCONF) SConfiguration previewSConf,
      SecureStore secureStore,
      DiscoveryServiceClient discoveryServiceClient,
      @Named(DataSetsModules.BASE_DATASET_FRAMEWORK) DatasetFramework datasetFramework,
      TransactionSystemClient transactionSystemClient,
      PreviewRunnerModule previewRunnerModule,
      @Named(PreviewConfigModule.PREVIEW_LEVEL_DB) LevelDBTableService previewLevelDBService,
      PreviewRunnerServiceFactory previewRunnerServiceFactory,
      @Named(DISTRIBUTED_RUNNER) boolean distributedRunner) {
    this.previewCConf = previewCConf;
    this.previewHConf = previewHConf;
    this.previewSConf = previewSConf;
    this.datasetFramework = datasetFramework;
    this.secureStore = secureStore;
    this.discoveryServiceClient = discoveryServiceClient;
    this.transactionSystemClient = transactionSystemClient;
    this.maxConcurrentPreviews = previewCConf.getInt(Constants.Preview.POLLER_COUNT);
    this.previewRunnerServices = ConcurrentHashMap.newKeySet();
    this.previewRunnerModule = previewRunnerModule;
    this.previewLevelDBTableService = previewLevelDBService;
    this.previewRunnerServiceFactory = previewRunnerServiceFactory;
    this.distributedRunner = distributedRunner;
  }

  @Override
  protected void startUp() throws Exception {
    Injector previewInjector = createPreviewInjector();
    // Starts common services
    runner = previewInjector.getInstance(PreviewRunner.class);
    if (runner instanceof Service) {
      Services.startAndWait((Service) runner);
    }

    // Create and start the preview poller services.
    for (int i = 0; i < maxConcurrentPreviews; i++) {
      Services.startAndWait(createPreviewRunnerService());
    }
  }

  @Override
  protected void shutDown() throws Exception {
    // Should stop the polling service, hence individual preview runs, before stopping the top level preview runner.
    previewRunnerServices.forEach(this::stopQuietly);
    if (runner instanceof Service) {
      stopQuietly((Service) runner);
    }
  }

  private void stopQuietly(Service service) {
    try {
      Services.stopAndWait(service);
    } catch (Exception e) {
      LOG.warn("Error stopping the preview runner.", e);
    }
  }

  @Override
  public void stop(ApplicationId preview) throws Exception {
    PreviewRunnerService runnerService = previewRunnerServices.stream()
        .filter(r -> r.getPreviewApplication().filter(preview::equals).isPresent())
        .findFirst()
        .orElse(null);

    if (runnerService == null) {
      throw new NotFoundException(
          "Preview run cannot be stopped. Please try stopping again or start new preview run.");
    }

    PreviewRunnerService newRunnerService = createPreviewRunnerService();
    Services.stopAndWait(runnerService);
    Services.startAndWait(newRunnerService);
  }

  @Override
  public void stop(byte[] pollerInfo) throws Exception {
    // This is a no-op in a non-distributed environment because there is no separate
    // runner container to terminate. The preview runner is a thread in the same process.
  }

  /**
   * Create injector for the given application id.
   */
  @VisibleForTesting
  public Injector createPreviewInjector() {
    Module authContextModule = distributedRunner
        ? new AuthenticationContextModules().getMasterWorkerModule()
        : createInProcessPreviewAuthModule();
    PreviewRunnerModule effectivePreviewRunnerModule = distributedRunner
        ? previewRunnerModule
        : previewRunnerModule.withNoOpAuthorization();
    return Guice.createInjector(
        new ConfigModule(previewCConf, previewHConf, previewSConf),
        new IOModule(),
        RemoteAuthenticatorModules.getDefaultModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new AuditLogWriterModule(previewCConf).getInMemoryModules(),
        new UserCredentialAeadEncryptionModule(),
        new HttpServerSecurityModule(HttpServerSecurityModule.Profile.PREVIEW_RUNNER),
        authContextModule,
        new PreviewSecureStoreModule(secureStore),
        new PreviewDiscoveryRuntimeModule(discoveryServiceClient, PREVIEW_LOCAL_SERVICES),
        new ConfigStoreModule(),
        effectivePreviewRunnerModule,
        new ProgramRunnerRuntimeModule().getStandaloneModules(),
        new RemoteTaskExecutorModule(),
        new PreviewDataModules().getDataFabricModule(transactionSystemClient,
            previewLevelDBTableService),
        new PreviewDataModules().getDataSetsModule(datasetFramework),
        new DataSetServiceModules().getStandaloneModules(),
        // Use the in-memory module for metrics collection, which metrics still get persisted to dataset, but
        // save threads for reading metrics from TMS, as there won't be metrics in TMS.
        new MetricsClientRuntimeModule().getInMemoryModules(),
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(LogAppender.class).to(PreviewTMSLogAppender.class).in(Scopes.SINGLETON);
          }
        },
        new MessagingServerRuntimeModule().getInMemoryModules(),
        Modules.override(new MetadataReaderWriterModules().getInMemoryModules())
            .with(new AbstractModule() {
              @Override
              protected void configure() {
                // we don't start a metadata service in preview, so don't attempt to create any metadata
                bind(MetadataServiceClient.class).to(NoOpMetadataServiceClient.class);
              }
            }),
        new ProvisionerModule(),
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(AccessEnforcer.class)
                .annotatedWith(Names.named(DefaultAccessEnforcer.INTERNAL_ACCESS_ENFORCER))
                .to(NoOpAccessController.class).in(Scopes.SINGLETON);
            bind(RemoteClientFactory.class)
                .toProvider(PreviewRemoteClientFactoryProvider.class)
                .in(Scopes.SINGLETON);
            bind(InetAddress.class)
                .annotatedWith(Names.named(Constants.Service.MASTER_SERVICES_BIND_ADDRESS))
                .toProvider(PreviewBindAddressProvider.class);
          }
        }
    );
  }

  /**
   * Returns an {@link AuthenticationContext} and {@link InternalAuthenticator} module for
   * in-process single-JVM preview runners where no worker sidecar is running. Propagates verified
   * caller credentials from {@link SecurityRequestContext} to outbound Master calls while allowing
   * preview's own {@code LOOPBACK_LOCAL} ephemeral services (whose requests carry no wire
   * credential) to resolve a local loopback principal without contacting a worker sidecar.
   */
  private Module createInProcessPreviewAuthModule() {
    return new AbstractModule() {
      @Override
      protected void configure() {
        AuthenticationContext authContext = () -> {
          String userId = SecurityRequestContext.getUserId();
          Credential credential = SecurityRequestContext.getUserCredential();
          if (userId != null && credential != null) {
            return new Principal(userId, Principal.PrincipalType.USER, credential);
          }
          return new Principal(userId != null ? userId : "preview-local",
              Principal.PrincipalType.USER);
        };
        InternalAuthenticator internalAuthenticator =
            SecurityUtil.isInternalAuthEnabled(previewCConf)
                ? new DefaultInternalAuthenticator(authContext)
                : new NoOpInternalAuthenticator();
        bind(AuthenticationContext.class).toInstance(authContext);
        bind(InternalAuthenticator.class).toInstance(internalAuthenticator);
        bind(InternalAuthenticator.class)
            .annotatedWith(
                Names.named(Constants.Security.Authentication.SERVICE_INTERNAL_AUTHENTICATOR))
            .toInstance(internalAuthenticator);
      }
    };
  }

  /**
   * Creates a {@link PreviewRunnerService}. It will automatically added to and removed from the
   * {@link #previewRunnerServices} set.
   */
  private PreviewRunnerService createPreviewRunnerService() {
    PreviewRunnerService previewRunnerService = previewRunnerServiceFactory.create(runner);

    previewRunnerService.addListener(new ServiceListenerAdapter() {

      @Override
      public void terminated(State from) {
        previewRunnerServices.remove(previewRunnerService);
        if (previewRunnerServices.isEmpty()) {
          try {
            stopAsync();
          } catch (Exception e) {
            // should not happen
            LOG.error("Failed to shutdown the preview runner manager service.", e);
          }
        }
      }
    }, Threads.SAME_THREAD_EXECUTOR);

    previewRunnerServices.add(previewRunnerService);
    return previewRunnerService;
  }

  /**
   * Explicit Guice {@link Provider} constructing the preview-injector {@link RemoteClientFactory}
   * so loopback-local preview services ({@code dataset.service} and {@code dataset.executor})
   * bypass the internal router while master-bound services continue routing through it when
   * enabled.
   */
  private static final class PreviewRemoteClientFactoryProvider
      implements Provider<RemoteClientFactory> {

    private final DiscoveryServiceClient discoveryClient;
    private final InternalAuthenticator internalAuthenticator;
    private final RemoteAuthenticator remoteAuthenticator;
    private final CConfiguration cConf;

    @Inject
    PreviewRemoteClientFactoryProvider(DiscoveryServiceClient discoveryClient,
        InternalAuthenticator internalAuthenticator,
        RemoteAuthenticator remoteAuthenticator,
        CConfiguration cConf) {
      this.discoveryClient = discoveryClient;
      this.internalAuthenticator = internalAuthenticator;
      this.remoteAuthenticator = remoteAuthenticator;
      this.cConf = cConf;
    }

    @Override
    public RemoteClientFactory get() {
      return new RemoteClientFactory(discoveryClient, internalAuthenticator,
          remoteAuthenticator, cConf, PREVIEW_LOCAL_SERVICES);
    }
  }

  /**
   * Explicit Guice {@link Provider} resolving the loopback bind address for in-process preview
   * services.
   */
  private static final class PreviewBindAddressProvider implements Provider<InetAddress> {

    private final CConfiguration cConf;

    @Inject
    PreviewBindAddressProvider(CConfiguration cConf) {
      this.cConf = cConf;
    }

    @Override
    public InetAddress get() {
      String address = cConf.get(Constants.Preview.ADDRESS);
      return Networks.resolve(address, new InetSocketAddress("localhost", 0).getAddress());
    }
  }
}
