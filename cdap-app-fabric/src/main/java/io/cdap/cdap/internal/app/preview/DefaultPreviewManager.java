/*
 * Copyright © 2016-2022 Cask Data, Inc.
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

package io.cdap.cdap.internal.app.preview;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.AbstractIdleService;
import com.google.common.util.concurrent.Service;
import com.google.gson.JsonElement;
import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Inject;
import com.google.inject.Injector;
import com.google.inject.PrivateModule;
import com.google.inject.Provides;
import com.google.inject.Scopes;
import com.google.inject.name.Named;
import com.google.inject.name.Names;
import com.google.inject.util.Modules;
import io.cdap.cdap.api.annotation.Name;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.api.security.AccessException;
import io.cdap.cdap.app.guice.AuditLogWriterModule;
import io.cdap.cdap.app.preview.PreviewConfigModule;
import io.cdap.cdap.app.preview.PreviewManager;
import io.cdap.cdap.app.preview.PreviewRequest;
import io.cdap.cdap.app.preview.PreviewRequestQueue;
import io.cdap.cdap.app.preview.PreviewStatus;
import io.cdap.cdap.app.store.Store;
import io.cdap.cdap.app.store.preview.PreviewStore;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.NotFoundException;
import io.cdap.cdap.common.app.RunIds;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.Constants.Security.Encryption;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.encryption.AeadCipher;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.WorkerWrapContext;
import io.cdap.cdap.common.encryption.WrappedWorkerCredential;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.guice.LocalLocationModule;
import io.cdap.cdap.common.guice.RemoteAuthenticatorModules;
import io.cdap.cdap.common.guice.preview.PreviewDiscoveryRuntimeModule;
import io.cdap.cdap.common.http.DefaultCallerIdentityAccessor;
import io.cdap.cdap.common.logging.LoggingContextAccessor;
import io.cdap.cdap.common.logging.ServiceLoggingContext;
import io.cdap.cdap.common.namespace.NamespaceAdmin;
import io.cdap.cdap.common.namespace.NamespaceQueryAdmin;
import io.cdap.cdap.common.security.auth.CallerIdentityAccessor;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.TaskDelegationTokenIssuer;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.common.utils.Networks;
import io.cdap.cdap.data.runtime.DataSetServiceModules;
import io.cdap.cdap.data.runtime.DataSetsModules;
import io.cdap.cdap.data.runtime.preview.PreviewDataModules;
import io.cdap.cdap.data2.dataset2.DatasetFramework;
import io.cdap.cdap.data2.dataset2.lib.table.leveldb.LevelDBTableService;
import io.cdap.cdap.data2.metadata.writer.MetadataServiceClient;
import io.cdap.cdap.data2.metadata.writer.NoOpMetadataServiceClient;
import io.cdap.cdap.internal.app.namespace.DefaultNamespaceAdmin;
import io.cdap.cdap.internal.app.namespace.LocalStorageProviderNamespaceAdmin;
import io.cdap.cdap.internal.app.namespace.NamespaceResourceDeleter;
import io.cdap.cdap.internal.app.namespace.NoopNamespaceResourceDeleter;
import io.cdap.cdap.internal.app.namespace.StorageProviderNamespaceAdmin;
import io.cdap.cdap.internal.app.runtime.SystemArguments;
import io.cdap.cdap.internal.app.runtime.monitor.LogAppenderLogProcessor;
import io.cdap.cdap.internal.app.runtime.monitor.RemoteExecutionLogProcessor;
import io.cdap.cdap.internal.app.store.DefaultStore;
import io.cdap.cdap.logging.appender.LogAppender;
import io.cdap.cdap.logging.guice.LocalLogAppenderModule;
import io.cdap.cdap.logging.read.FileLogReader;
import io.cdap.cdap.logging.read.LogReader;
import io.cdap.cdap.messaging.guice.MessagingServerRuntimeModule;
import io.cdap.cdap.messaging.spi.MessagingService;
import io.cdap.cdap.metadata.DefaultMetadataAdmin;
import io.cdap.cdap.metadata.MetadataAdmin;
import io.cdap.cdap.metadata.MetadataReaderWriterModules;
import io.cdap.cdap.metrics.guice.MetricsClientRuntimeModule;
import io.cdap.cdap.metrics.query.MetricsQueryHelper;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.proto.artifact.AppRequest;
import io.cdap.cdap.proto.artifact.preview.PreviewConfig;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramId;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.proto.security.ApplicationPermission;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.security.auth.context.AuthenticationContextModules;
import io.cdap.cdap.security.authorization.AccessControllerInstantiator;
import io.cdap.cdap.security.authorization.DefaultAccessEnforcer;
import io.cdap.cdap.security.authorization.DefaultContextAccessEnforcer;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.guice.HttpServerSecurityModule;
import io.cdap.cdap.security.impersonation.DefaultOwnerAdmin;
import io.cdap.cdap.security.impersonation.DefaultUGIProvider;
import io.cdap.cdap.security.impersonation.OwnerAdmin;
import io.cdap.cdap.security.impersonation.OwnerStore;
import io.cdap.cdap.security.impersonation.SecurityUtil;
import io.cdap.cdap.security.impersonation.UGIProvider;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.ContextAccessEnforcer;
import io.cdap.cdap.security.spi.authorization.NoOpAccessController;
import io.cdap.cdap.spi.data.StructuredTableAdmin;
import io.cdap.cdap.store.DefaultOwnerStore;
import io.cdap.cdap.store.StoreDefinition;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.apache.hadoop.conf.Configuration;
import org.apache.tephra.TransactionSystemClient;
import org.apache.twill.discovery.DiscoveryServiceClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Class responsible for creating the injector for preview and starting it.
 */
public class DefaultPreviewManager extends AbstractIdleService implements PreviewManager {

  private static final Logger LOG = LoggerFactory.getLogger(DefaultPreviewManager.class);
  private static final String PREVIEW_MAX_TIMEOUT_MINUTES_KEY = "preview.max.timeout.minutes";
  private static final long DEFAULT_PREVIEW_EXECUTION_BUDGET_MS = TimeUnit.MINUTES.toMillis(30);
  private static final long DEFAULT_MAX_PREVIEW_TIMEOUT_MINUTES = 60L;
  private static final long HARD_MAX_PREVIEW_TIMEOUT_MINUTES = TimeUnit.HOURS.toMinutes(24);
  private static final long HARD_MAX_QUEUE_TIMEOUT_SECONDS = TimeUnit.HOURS.toSeconds(24);
  private static final long PREVIEW_CREDENTIAL_BUFFER_MS = TimeUnit.MINUTES.toMillis(5);

  private final AccessControllerInstantiator accessControllerInstantiator;
  private final AccessEnforcer accessEnforcer;
  private final AuthenticationContext authenticationContext;
  private final CConfiguration previewCConf;
  private final Configuration previewHConf;
  private final SConfiguration previewSConf;
  private final DiscoveryServiceClient discoveryServiceClient;
  private final DatasetFramework datasetFramework;
  private final TransactionSystemClient transactionSystemClient;
  private final LevelDBTableService previewLevelDBTableService;
  private final PreviewRequestQueue previewRequestQueue;
  private final PreviewStore previewStore;
  private final PreviewRunStopper previewRunStopper;
  private final MessagingService messagingService;
  private final PreviewDataCleanupService previewDataCleanupService;
  private final MetricsCollectionService metricsCollectionService;
  private final CredentialCipherService credentialCipherService;
  @Nullable
  private volatile TaskDelegationTokenIssuer delegationTokenIssuer;
  private volatile CallerIdentityAccessor callerIdentityAccessor =
      new DefaultCallerIdentityAccessor();
  private Injector previewInjector;
  private PreviewDataSubscriberService dataSubscriberService;
  private PreviewTMSLogSubscriber logSubscriberService;
  private LogAppender logAppender;

  @Inject
  DefaultPreviewManager(DiscoveryServiceClient discoveryServiceClient,
      @Named(DataSetsModules.BASE_DATASET_FRAMEWORK) DatasetFramework datasetFramework,
      TransactionSystemClient transactionSystemClient,
      AccessControllerInstantiator accessControllerInstantiator,
      AccessEnforcer accessEnforcer,
      AuthenticationContext authenticationContext,
      @Named(PreviewConfigModule.PREVIEW_LEVEL_DB) LevelDBTableService previewLevelDBTableService,
      @Named(PreviewConfigModule.PREVIEW_CCONF) CConfiguration previewCConf,
      @Named(PreviewConfigModule.PREVIEW_HCONF) Configuration previewHConf,
      @Named(PreviewConfigModule.PREVIEW_SCONF) SConfiguration previewSConf,
      PreviewRequestQueue previewRequestQueue, PreviewStore previewStore,
      PreviewRunStopper previewRunStopper, MessagingService messagingService,
      PreviewDataCleanupService previewDataCleanupService,
      MetricsCollectionService metricsCollectionService,
      CredentialCipherService credentialCipherService) {
    this.authenticationContext = authenticationContext;
    this.previewCConf = previewCConf;
    this.previewHConf = previewHConf;
    this.previewSConf = previewSConf;
    this.datasetFramework = datasetFramework;
    this.discoveryServiceClient = discoveryServiceClient;
    this.transactionSystemClient = transactionSystemClient;
    this.accessEnforcer = accessEnforcer;
    this.accessControllerInstantiator = accessControllerInstantiator;
    this.previewLevelDBTableService = previewLevelDBTableService;
    this.previewRequestQueue = previewRequestQueue;
    this.previewStore = previewStore;
    this.previewRunStopper = previewRunStopper;
    this.messagingService = messagingService;
    this.previewDataCleanupService = previewDataCleanupService;
    this.metricsCollectionService = metricsCollectionService;
    this.credentialCipherService = credentialCipherService;
  }

  /**
   * Optionally injects {@link TaskDelegationTokenIssuer} so
   * control-plane initiated previews never leak raw {@code SYSTEM} tokens into preview runners.
   */
  @Inject(optional = true)
  void setDelegationTokenIssuer(
      @Nullable TaskDelegationTokenIssuer delegationTokenIssuer) {
    this.delegationTokenIssuer = delegationTokenIssuer;
  }

  @Override
  protected void startUp() throws Exception {
    previewInjector = createPreviewInjector();
    StoreDefinition.createAllTables(previewInjector.getInstance(StructuredTableAdmin.class));
    Services.start(metricsCollectionService);
    logAppender = previewInjector.getInstance(LogAppender.class);
    logAppender.start();
    LoggingContextAccessor.setLoggingContext(
        new ServiceLoggingContext(NamespaceId.SYSTEM.getNamespace(),
            Constants.Logging.COMPONENT_NAME,
            Constants.Service.PREVIEW_HTTP));
    logSubscriberService = previewInjector.getInstance(PreviewTMSLogSubscriber.class);
    Services.startAndWait(logSubscriberService);
    dataSubscriberService = previewInjector.getInstance(PreviewDataSubscriberService.class);
    Services.startAndWait(dataSubscriberService);
    Services.startAndWait(previewDataCleanupService);
  }

  @Override
  protected void shutDown() throws Exception {
    stopQuietly(previewDataCleanupService);
    stopQuietly(dataSubscriberService);
    stopQuietly(logSubscriberService);
    logAppender.stop();
    stopQuietly(metricsCollectionService);
    previewLevelDBTableService.close();
  }

  @Override
  public ApplicationId start(@Name("namespaceId") NamespaceId namespace, AppRequest<?> appRequest)
      throws Exception {
    // make sure preview id is unique for each run
    ApplicationId previewApp = namespace.app(RunIds.generate().getId());
    accessEnforcer.enforce(previewApp, authenticationContext.getPrincipal(),
        ApplicationPermission.PREVIEW);
    ProgramId programId = getProgramIdFromRequest(previewApp, appRequest);
    if (appRequest.getPreview() != null) {
      SystemArguments.validateJvmOpts(previewCConf, appRequest.getPreview().getRuntimeArgs());
    }
    Principal principal = preparePrincipalForPreviewRunner(
        namespace.getNamespace(), previewApp.getApplication(), appRequest.getPreview());
    PreviewRequest previewRequest = new PreviewRequest(programId, appRequest, principal);

    if (state() != State.RUNNING) {
      throw new IllegalStateException(
          "Preview service is not running. Cannot start preview for " + programId);
    }

    previewRequestQueue.add(previewRequest);
    return previewApp;
  }

  @Override
  public PreviewStatus getStatus(@Name("applicationId") ApplicationId applicationId)
      throws NotFoundException, AccessException {
    accessEnforcer.enforce(applicationId, authenticationContext.getPrincipal(),
        ApplicationPermission.PREVIEW);
    PreviewStatus status = previewStore.getPreviewStatus(applicationId);
    if (status == null) {
      throw new NotFoundException(applicationId);
    }
    if (status.getStatus() == PreviewStatus.Status.WAITING) {
      int position = previewRequestQueue.positionOf(applicationId);
      if (position == -1) {
        // status is WAITING but application is not present in in-memory queue
        position = 0;
      }
      status = new PreviewStatus(status.getStatus(), status.getSubmitTime(), status.getThrowable(),
          status.getStartTime(), status.getEndTime(), position);
    }
    return status;
  }

  @Override
  public void stopPreview(@Name("applicationId") ApplicationId applicationId) throws Exception {
    accessEnforcer.enforce(applicationId, authenticationContext.getPrincipal(),
        ApplicationPermission.PREVIEW);
    PreviewStatus status = getStatus(applicationId);
    if (status.getStatus().isEndState()) {
      throw new BadRequestException(
          String.format("Preview run cannot be stopped. It is already in %s state.",
              status.getStatus().name()));
    }
    if (status.getStatus() == PreviewStatus.Status.WAITING) {
      previewStore.setPreviewStatus(applicationId, new PreviewStatus(PreviewStatus.Status.KILLED,
          status.getSubmitTime(), null, null, null));
      return;
    }
    previewRunStopper.stop(applicationId);
  }

  @Override
  public Map<String, List<JsonElement>> getData(@Name("applicationId") ApplicationId applicationId,
      String tracerName)
      throws AccessException {
    accessEnforcer.enforce(applicationId, authenticationContext.getPrincipal(),
        ApplicationPermission.PREVIEW);
    return previewStore.get(applicationId, tracerName);
  }

  @Override
  public ProgramRunId getRunId(@Name("applicationId") ApplicationId applicationId)
      throws Exception {
    accessEnforcer.enforce(applicationId, authenticationContext.getPrincipal(),
        ApplicationPermission.PREVIEW);
    return previewStore.getProgramRunId(applicationId);
  }

  @Override
  public MetricsQueryHelper getMetricsQueryHelper() {
    return previewInjector.getInstance(MetricsQueryHelper.class);
  }

  @Override
  public LogReader getLogReader() {
    return previewInjector.getInstance(LogReader.class);
  }

  @Override
  public Optional<PreviewRequest> poll(@Nullable byte[] pollerInfo) {
    return previewInjector.getInstance(PreviewRequestQueue.class).poll(pollerInfo);
  }

  /**
   * Create injector for the given application id.
   */
  @VisibleForTesting
  Injector createPreviewInjector() {
    return Guice.createInjector(
        // Used for internal authorization to generate and validate tokens in system services originated requests.
        CoreSecurityRuntimeModule.getDistributedModule(previewCConf),
        // Needed for FileBasedKeyManager when file based core security module is used by CoreSecurityRuntimeModule
        new IOModule(),
        new ConfigModule(previewCConf, previewHConf, previewSConf),
        RemoteAuthenticatorModules.getDefaultModule(),
        new PreviewDataModules().getDataFabricModule(transactionSystemClient,
            previewLevelDBTableService),
        new PreviewDataModules().getDataSetsModule(datasetFramework),
        new AuditLogWriterModule(previewCConf).getInMemoryModules(),
        new UserCredentialAeadEncryptionModule(),
        new HttpServerSecurityModule(HttpServerSecurityModule.Profile.PREVIEW_RUNNER),
        new AuthenticationContextModules().getMasterModule(),
        new LocalLocationModule(),
        new PreviewDiscoveryRuntimeModule(discoveryServiceClient),
        new MetricsClientRuntimeModule().getInMemoryModules(),
        new DataSetServiceModules().getStandaloneModules(),
        new MessagingServerRuntimeModule().getInMemoryModules(),
        Modules.override(new MetadataReaderWriterModules().getInMemoryModules())
            .with(new AbstractModule() {
              @Override
              protected void configure() {
                // we don't start a metadata service in preview, so don't attempt to create any metadata
                bind(MetadataServiceClient.class).to(NoOpMetadataServiceClient.class);
              }
            }),
        new LocalLogAppenderModule(),
        new PrivateModule() {
          @Override
          protected void configure() {
            bind(AccessControllerInstantiator.class).toInstance(accessControllerInstantiator);
            expose(AccessControllerInstantiator.class);

            bind(AccessEnforcer.class).toInstance(accessEnforcer);
            expose(AccessEnforcer.class);

            bind(AccessEnforcer.class)
                .annotatedWith(Names.named(DefaultAccessEnforcer.INTERNAL_ACCESS_ENFORCER))
                .to(NoOpAccessController.class).in(Scopes.SINGLETON);
            expose(AccessEnforcer.class)
                .annotatedWith(Names.named(DefaultAccessEnforcer.INTERNAL_ACCESS_ENFORCER));

            bind(ContextAccessEnforcer.class).to(DefaultContextAccessEnforcer.class)
                .in(Scopes.SINGLETON);
            expose(ContextAccessEnforcer.class);

            bind(PreviewStore.class).toInstance(previewStore);
            expose(PreviewStore.class);

            bind(PreviewRequestQueue.class).toInstance(previewRequestQueue);
            expose(PreviewRequestQueue.class);

            bind(PreviewRunStopper.class).toInstance(previewRunStopper);
            expose(PreviewRunStopper.class);

            bind(Store.class).to(DefaultStore.class);
            bind(OwnerStore.class).to(DefaultOwnerStore.class);
            bind(OwnerAdmin.class).to(DefaultOwnerAdmin.class);
            expose(OwnerAdmin.class);

            bind(UGIProvider.class).to(DefaultUGIProvider.class);
            expose(UGIProvider.class);

            bind(StorageProviderNamespaceAdmin.class).to(LocalStorageProviderNamespaceAdmin.class);

            bind(NamespaceResourceDeleter.class).to(NoopNamespaceResourceDeleter.class)
                .in(Scopes.SINGLETON);
            bind(NamespaceAdmin.class).to(DefaultNamespaceAdmin.class).in(Scopes.SINGLETON);
            bind(NamespaceQueryAdmin.class).to(DefaultNamespaceAdmin.class).in(Scopes.SINGLETON);
            expose(NamespaceAdmin.class);
            expose(NamespaceQueryAdmin.class);

            bind(LogReader.class).to(FileLogReader.class).in(Scopes.SINGLETON);
            expose(LogReader.class);

            bind(MetadataAdmin.class).to(DefaultMetadataAdmin.class);
            expose(MetadataAdmin.class);

            bind(MessagingService.class)
                .annotatedWith(Names.named(PreviewConfigModule.GLOBAL_TMS))
                .toInstance(messagingService);
            expose(MessagingService.class).annotatedWith(
                Names.named(PreviewConfigModule.GLOBAL_TMS));

            bind(MetricsCollectionService.class)
                .annotatedWith(Names.named(PreviewConfigModule.GLOBAL_METRICS))
                .toInstance(metricsCollectionService);
            expose(MetricsCollectionService.class).annotatedWith(
                Names.named(PreviewConfigModule.GLOBAL_METRICS));
          }
        },
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(LevelDBTableService.class).toInstance(previewLevelDBTableService);
            bind(RemoteExecutionLogProcessor.class).to(LogAppenderLogProcessor.class)
                .in(Scopes.SINGLETON);
          }

          @Provides
          @Named(Constants.Service.MASTER_SERVICES_BIND_ADDRESS)
          @SuppressWarnings("unused")
          public InetAddress providesHostname(CConfiguration cConf) {
            String address = cConf.get(Constants.Preview.ADDRESS);
            return Networks.resolve(address, new InetSocketAddress("localhost", 0).getAddress());
          }
        }
    );
  }

  private ProgramId getProgramIdFromRequest(ApplicationId preview, AppRequest<?> request)
      throws BadRequestException {
    PreviewConfig previewConfig = request.getPreview();
    if (previewConfig == null) {
      throw new BadRequestException("Preview config cannot be null");
    }

    String programName = previewConfig.getProgramName();
    ProgramType programType = previewConfig.getProgramType();

    if (programName == null || programType == null) {
      throw new IllegalArgumentException("ProgramName or ProgramType cannot be null.");
    }

    return preview.program(programType, programName);
  }

  /**
   * Returns the caller {@link Principal} to attach to a queued {@link PreviewRequest}.
   *
   * <p>In-process preview runners execute inside the same trusted JVM using direct in-process
   * {@link AccessEnforcer} and {@code SecureStore} calls (and {@code PreviewHttpHandlerInternal} is
   * not exposed), so the caller's verified principal is preserved directly. Subclasses dispatching
   * to out-of-process untrusted runner pods override this to wrap credentials via
   * {@link #wrapCredentialForPreviewRunner(String, String, PreviewConfig)}.
   *
   * @param namespace target preview namespace
   * @param previewRunId unique preview run identifier
   * @param previewConfig preview execution configuration (for computing credential TTL)
   * @return principal to store on the queued preview request
   */
  protected Principal preparePrincipalForPreviewRunner(String namespace, String previewRunId,
      @Nullable PreviewConfig previewConfig) throws Exception {
    return authenticationContext.getPrincipal();
  }

  /**
   * Optionally injects {@link CallerIdentityAccessor} for verifying HTTP request-thread caller
   * trust tiers before minting {@code TASK_DELEGATION} preview credentials.
   *
   * @param callerIdentityAccessor request-thread caller identity accessor
   */
  @Inject(optional = true)
  void setCallerIdentityAccessor(@Nullable CallerIdentityAccessor callerIdentityAccessor) {
    if (callerIdentityAccessor != null) {
      this.callerIdentityAccessor = callerIdentityAccessor;
    }
  }

  /**
   * Wraps the caller's credential in a time-bounded, namespace-bound {@code w1:PR:} worker
   * envelope for {@code PreviewRunner}. Never forwards an unwrapped {@code SYSTEM}
   * {@code INTERNAL} credential to an untrusted preview runner.
   *
   * @param namespace target preview namespace
   * @param previewRunId unique preview run identifier
   * @param previewConfig preview configuration supplying optional execution timeout
   * @return principal carrying a {@code w1:PR:} worker-wrapped credential
   */
  protected final Principal wrapCredentialForPreviewRunner(String namespace, String previewRunId,
      @Nullable PreviewConfig previewConfig) throws Exception {
    boolean securityOrInternalAuthEnabled = previewCConf.getBoolean(Constants.Security.ENABLED)
        || SecurityUtil.isInternalAuthEnabled(previewCConf);
    Principal originalPrincipal = authenticationContext.getPrincipal();
    if (originalPrincipal == null || originalPrincipal.getFullCredential() == null) {
      if (securityOrInternalAuthEnabled) {
        throw new IllegalStateException(
            "Authenticated caller credential is required to launch preview");
      }
      return originalPrincipal;
    }
    if (!credentialCipherService.isEncryptionEnabled()) {
      if (securityOrInternalAuthEnabled) {
        throw new IllegalStateException(
            "Credential AEAD encryption is required before dispatching credentials to "
                + "PreviewRunner");
      }
      return originalPrincipal;
    }

    Credential credential = originalPrincipal.getFullCredential();
    long queueTimeoutSeconds = Math.min(HARD_MAX_QUEUE_TIMEOUT_SECONDS, Math.max(0L,
        previewCConf.getLong(Constants.Preview.WAITING_QUEUE_TIMEOUT_SECONDS,
            DefaultPreviewRequestQueue.DEFAULT_WAITING_QUEUE_TIMEOUT_SECONDS)));
    long queueTimeoutMs = TimeUnit.SECONDS.toMillis(queueTimeoutSeconds);
    long configuredMaxMinutes = previewCConf.getLong(
        PREVIEW_MAX_TIMEOUT_MINUTES_KEY, DEFAULT_MAX_PREVIEW_TIMEOUT_MINUTES);
    long maxTimeoutMinutes = Math.min(HARD_MAX_PREVIEW_TIMEOUT_MINUTES,
        Math.max(1L, configuredMaxMinutes));
    long executionBudgetMs;
    if (previewConfig != null && previewConfig.getTimeout() != null
        && previewConfig.getTimeout() > 0) {
      long clampedTimeoutMinutes = Math.min(previewConfig.getTimeout(), maxTimeoutMinutes);
      executionBudgetMs = TimeUnit.MINUTES.toMillis(clampedTimeoutMinutes);
    } else {
      executionBudgetMs = Math.min(DEFAULT_PREVIEW_EXECUTION_BUDGET_MS,
          TimeUnit.MINUTES.toMillis(maxTimeoutMinutes));
    }
    long ttlMs = Math.min(TimeUnit.HOURS.toMillis(24),
        queueTimeoutMs + executionBudgetMs + PREVIEW_CREDENTIAL_BUFFER_MS);
    long now = System.currentTimeMillis();
    long expiryEpochMs = now > Long.MAX_VALUE - ttlMs ? Long.MAX_VALUE : now + ttlMs;
    WorkerWrapContext wrapCtx = new WorkerWrapContext(namespace, previewRunId, expiryEpochMs);

    if (credential.getType() == Credential.CredentialType.INTERNAL) {
      if (callerIdentityAccessor.isRequestThread()) {
        VerifiedCaller activeCaller = callerIdentityAccessor.getVerifiedCaller().orElse(null);
        if (activeCaller == null || activeCaller.getTrustTier() != CallerTrustTier.SYSTEM) {
          throw new IllegalStateException(
              "Only verified SYSTEM callers may delegate INTERNAL credentials to PreviewRunner");
        }
      }
      TaskDelegationTokenIssuer issuer = this.delegationTokenIssuer;
      if (issuer == null) {
        throw new IllegalStateException(
            "Cannot delegate INTERNAL credential to untrusted PreviewRunner without "
                + "TaskDelegationTokenIssuer");
      }
      String delegationUser = Constants.Security.Authentication.TASK_DELEGATION_IDENTITY;
      Credential delegatedCred = issuer.mintTaskDelegationToken(
          previewRunId, namespace, originalPrincipal.getName(), null, ttlMs);
      WrappedWorkerCredential wrapped = credentialCipherService.wrapForWorker(
          WorkerScope.PREVIEW_RUNNER, delegationUser, delegatedCred, wrapCtx);
      return new Principal(delegationUser, Principal.PrincipalType.USER,
          wrapped.toWireCredential());
    }

    WrappedWorkerCredential wrapped = credentialCipherService.wrapForWorker(
        WorkerScope.PREVIEW_RUNNER, originalPrincipal.getName(), credential, wrapCtx);
    return new Principal(originalPrincipal.getName(), originalPrincipal.getType(),
        originalPrincipal.getKerberosPrincipal(), wrapped.toWireCredential());
  }

  private void stopQuietly(Service service) {
    try {
      Services.stopAndWait(service);
    } catch (Exception e) {
      LOG.warn("Exception when stopping service {}", service, e);
    }
  }
}
