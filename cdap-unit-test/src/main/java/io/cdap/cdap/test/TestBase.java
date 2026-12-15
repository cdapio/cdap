/*
 * Copyright © 2014-2022 Cask Data, Inc.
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

package io.cdap.cdap.test;

import com.google.common.base.Preconditions;
import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableSet;
import com.google.common.io.Files;
import com.google.common.io.Resources;
import com.google.common.util.concurrent.Service;
import com.google.gson.Gson;
import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Inject;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.Module;
import com.google.inject.PrivateModule;
import com.google.inject.Provider;
import com.google.inject.Scopes;
import com.google.inject.TypeLiteral;
import com.google.inject.assistedinject.FactoryModuleBuilder;
import com.google.inject.name.Named;
import com.google.inject.name.Names;
import com.google.inject.util.Modules;
import io.cdap.cdap.api.Config;
import io.cdap.cdap.api.annotation.Beta;
import io.cdap.cdap.api.app.AppStateStore;
import io.cdap.cdap.api.app.Application;
import io.cdap.cdap.api.artifact.ArtifactRange;
import io.cdap.cdap.api.auditlogging.AuditLogWriter;
import io.cdap.cdap.api.dataset.DatasetAdmin;
import io.cdap.cdap.api.dataset.DatasetProperties;
import io.cdap.cdap.api.dataset.module.DatasetModule;
import io.cdap.cdap.api.messaging.MessagingAdmin;
import io.cdap.cdap.api.messaging.MessagingContext;
import io.cdap.cdap.api.metrics.MetricStore;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.api.plugin.PluginClass;
import io.cdap.cdap.api.security.AccessException;
import io.cdap.cdap.api.security.store.SecureStore;
import io.cdap.cdap.api.security.store.SecureStoreManager;
import io.cdap.cdap.app.guice.AppFabricServiceRuntimeModule;
import io.cdap.cdap.app.guice.AuthorizationModule;
import io.cdap.cdap.app.guice.MonitorHandlerModule;
import io.cdap.cdap.app.guice.ProgramRunnerRuntimeModule;
import io.cdap.cdap.app.preview.PreviewConfigModule;
import io.cdap.cdap.app.preview.PreviewHttpServer;
import io.cdap.cdap.app.preview.PreviewManager;
import io.cdap.cdap.app.preview.PreviewManagerModule;
import io.cdap.cdap.app.preview.PreviewRunnerManager;
import io.cdap.cdap.app.preview.PreviewRunnerManagerModule;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.encryption.AeadCipher;
import io.cdap.cdap.common.encryption.AeadCredentialCipherService;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.FakeAeadCipher;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.guice.InMemoryDiscoveryModule;
import io.cdap.cdap.common.guice.LocalLocationModule;
import io.cdap.cdap.common.guice.NoOpAuditLogModule;
import io.cdap.cdap.common.guice.RemoteAuthenticatorModules;
import io.cdap.cdap.common.http.CommonNettyHttpServiceBuilder;
import io.cdap.cdap.common.http.CommonNettyHttpServiceFactory;
import io.cdap.cdap.common.http.DefaultHttpRequestConfig;
import io.cdap.cdap.common.io.Closeables;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.namespace.NamespaceAdmin;
import io.cdap.cdap.common.security.auth.AuthenticationRequest;
import io.cdap.cdap.common.security.auth.ChannelAuthenticationMode;
import io.cdap.cdap.common.security.auth.CredentialVerifier;
import io.cdap.cdap.common.security.auth.EndpointAuthRule;
import io.cdap.cdap.common.security.auth.ServiceEndpointAuthPolicy;
import io.cdap.cdap.common.security.auth.UserProgramServiceVerifier;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.common.test.TestRunner;
import io.cdap.cdap.common.twill.NoopTwillRunnerService;
import io.cdap.cdap.common.utils.OSDetector;
import io.cdap.cdap.config.PreferencesService;
import io.cdap.cdap.data.runtime.DataFabricModules;
import io.cdap.cdap.data.runtime.DataSetServiceModules;
import io.cdap.cdap.data.runtime.DataSetsModules;
import io.cdap.cdap.data.runtime.TransactionExecutorModule;
import io.cdap.cdap.data2.datafabric.dataset.service.DatasetService;
import io.cdap.cdap.data2.datafabric.dataset.service.executor.DatasetOpExecutorService;
import io.cdap.cdap.data2.dataset2.lib.table.leveldb.LevelDBTableService;
import io.cdap.cdap.gateway.handlers.AuthorizationHandler;
import io.cdap.cdap.internal.app.runtime.AppStateStoreProvider;
import io.cdap.cdap.internal.app.services.AppFabricProcessorService;
import io.cdap.cdap.internal.app.services.AppFabricServer;
import io.cdap.cdap.internal.app.worker.sidecar.ArtifactLocalizerService;
import io.cdap.cdap.internal.capability.CapabilityConfig;
import io.cdap.cdap.internal.capability.CapabilityManagementService;
import io.cdap.cdap.internal.capability.CapabilityStatus;
import io.cdap.cdap.internal.profile.ProfileService;
import io.cdap.cdap.internal.provision.MockProvisionerModule;
import io.cdap.cdap.logging.guice.LocalLogAppenderModule;
import io.cdap.cdap.logging.guice.LogReaderRuntimeModules;
import io.cdap.cdap.messaging.context.BasicMessagingAdmin;
import io.cdap.cdap.messaging.context.MultiThreadMessagingContext;
import io.cdap.cdap.messaging.guice.MessagingServerRuntimeModule;
import io.cdap.cdap.messaging.spi.MessagingService;
import io.cdap.cdap.metadata.FieldLineageAdmin;
import io.cdap.cdap.metadata.LineageAdmin;
import io.cdap.cdap.metadata.MetadataAdmin;
import io.cdap.cdap.metadata.MetadataReaderWriterModules;
import io.cdap.cdap.metadata.MetadataService;
import io.cdap.cdap.metadata.MetadataServiceModule;
import io.cdap.cdap.metadata.MetadataSubscriberService;
import io.cdap.cdap.metrics.guice.MetricsClientRuntimeModule;
import io.cdap.cdap.proto.ApplicationDetail;
import io.cdap.cdap.proto.NamespaceMeta;
import io.cdap.cdap.proto.ScheduleDetail;
import io.cdap.cdap.proto.artifact.AppRequest;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.ArtifactId;
import io.cdap.cdap.proto.id.DatasetId;
import io.cdap.cdap.proto.id.DatasetModuleId;
import io.cdap.cdap.proto.id.InstanceId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProfileId;
import io.cdap.cdap.proto.id.ScheduleId;
import io.cdap.cdap.proto.profile.Profile;
import io.cdap.cdap.proto.security.Authorizable;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.NamespacePermission;
import io.cdap.cdap.proto.security.Permission;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.cdap.runtime.spi.SparkCompat;
import io.cdap.cdap.scheduler.CoreSchedulerService;
import io.cdap.cdap.scheduler.Scheduler;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.auth.context.AuthenticationContextModules;
import io.cdap.cdap.security.auth.verifier.StrictCredentialVerifier;
import io.cdap.cdap.security.authorization.AccessControllerInstantiator;
import io.cdap.cdap.security.authorization.AuthorizationEnforcementModule;
import io.cdap.cdap.security.authorization.RoleController;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.guice.HttpServerSecurityModule;
import io.cdap.cdap.security.guice.SecureStoreServerModule;
import io.cdap.cdap.security.impersonation.SecurityUtil;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.authentication.UnauthenticatedException;
import io.cdap.cdap.security.spi.authorization.AccessControllerSpi;
import io.cdap.cdap.security.spi.authorization.PermissionManager;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.cdap.security.spi.encryption.CipherException;
import io.cdap.cdap.spi.data.StructuredTableAdmin;
import io.cdap.cdap.spi.metadata.MetadataStorage;
import io.cdap.cdap.store.StoreDefinition;
import io.cdap.cdap.test.internal.ApplicationManagerFactory;
import io.cdap.cdap.test.internal.ArtifactManagerFactory;
import io.cdap.cdap.test.internal.DefaultApplicationManager;
import io.cdap.cdap.test.internal.DefaultArtifactManager;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpRequests;
import io.cdap.common.http.HttpResponse;
import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.net.InetAddress;
import java.net.URL;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.jar.Manifest;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import javax.annotation.Nullable;
import org.apache.hadoop.conf.Configuration;
import org.apache.tephra.TransactionManager;
import org.apache.tephra.TransactionSystemClient;
import org.apache.tephra.inmemory.InMemoryTxSystemClient;
import org.apache.twill.api.TwillRunner;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Base class to inherit from for unit-test. It provides testing functionality for {@link
 * io.cdap.cdap.api.app.Application}. To clean App Fabric state, you can use the {@link #clear}
 * method.
 * <p>
 * Custom configurations for CDAP can be set by using {@link ClassRule} and {@link
 * TestConfiguration}.
 * </p>
 *
 * @see TestConfiguration
 */
@RunWith(TestRunner.class)
public class TestBase {

  private static final Logger LOG = LoggerFactory.getLogger(TestBase.class);

  @ClassRule
  public static final TemporaryFolder TMP_FOLDER = new TemporaryFolder();

  static Injector injector;
  public static Set<Permission> namespaceAdminPermissions;
  private static Map<String, String> customConfiguration;
  private static CConfiguration cConf;
  private static int nestedStartCount;
  private static boolean firstInit = true;
  private static MetricsCollectionService metricsCollectionService;
  private static Scheduler scheduler;
  private static DatasetOpExecutorService dsOpService;
  private static DatasetService datasetService;
  private static TransactionManager txService;
  private static MetricsManager metricsManager;
  private static TestManager testManager;
  private static NamespaceAdmin namespaceAdmin;
  private static AccessControllerInstantiator accessControllerInstantiator;
  private static RoleController roleController;
  private static PermissionManager permissionManager;
  private static SecureStore secureStore;
  private static SecureStoreManager secureStoreManager;
  private static MessagingService messagingService;
  private static Scheduler programScheduler;
  private static MessagingContext messagingContext;
  private static PreviewHttpServer previewHttpServer;
  private static PreviewRunnerManager previewRunnerManager;
  private static MetadataService metadataService;
  private static MetadataSubscriberService metadataSubscriberService;
  private static TokenManager tokenManager;
  private static MetadataStorage metadataStorage;
  private static MetadataAdmin metadataAdmin;
  private static FieldLineageAdmin fieldLineageAdmin;
  private static LineageAdmin lineageAdmin;
  private static AppFabricServer appFabricServer;
  private static AppFabricProcessorService appFabricProcessorService;
  private static PreferencesService preferencesService;
  private static ArtifactLocalizerService artifactLocalizerService;
  private static AppStateStoreProvider appStateStoreProvider;

  // This list is to record ApplicationManager create inside @Test method
  private static final List<ApplicationManager> applicationManagers = new ArrayList<>();

  /**
   * Method to initialize, inject and start services.
   */
  @BeforeClass
  public static void initialize() throws Exception {
    if (nestedStartCount++ > 0) {
      Assert.assertEquals(
          "Test is loaded that requires custom configuration while other configuration is in place. "

              + "Please check if test is part of the suite and apply configuration on the suite level",
          customConfiguration, getCustomConfiguration());
      return;
    }
    File localDataDir = TMP_FOLDER.newFolder();

    customConfiguration = getCustomConfiguration();
    cConf = createCconf(localDataDir, customConfiguration);

    CConfiguration previewCconf = createPreviewConf(cConf);
    LevelDBTableService previewLevelDbTableService = new LevelDBTableService();
    previewLevelDbTableService.setConfiguration(previewCconf);

    //enable default services
    File capabilityFolder = new File(localDataDir.toString(), "capability");
    capabilityFolder.mkdir();
    cConf.set(Constants.Capability.CONFIG_DIR, capabilityFolder.getAbsolutePath());
    cConf.setInt(Constants.Capability.AUTO_INSTALL_THREADS, 5);

    // Set artifact localizer to use random port
    cConf.setInt(Constants.ArtifactLocalizer.PORT, 0);

    org.apache.hadoop.conf.Configuration hConf = new org.apache.hadoop.conf.Configuration();
    hConf.addResource("mapred-site-local.xml");
    hConf.reloadConfiguration();
    hConf.set(Constants.CFG_LOCAL_DATA_DIR, localDataDir.getAbsolutePath());
    hConf.set(Constants.AppFabric.OUTPUT_DIR, cConf.get(Constants.AppFabric.OUTPUT_DIR));
    hConf.set("hadoop.tmp.dir",
        new File(localDataDir, cConf.get(Constants.AppFabric.TEMP_DIR)).getAbsolutePath());

    // Windows specific requirements
    if (OSDetector.isWindows()) {
      File tmpDir = TMP_FOLDER.newFolder();
      File binDir = new File(tmpDir, "bin");
      Assert.assertTrue(binDir.mkdirs());

      copyTempFile("hadoop.dll", tmpDir);
      copyTempFile("winutils.exe", binDir);
      System.setProperty("hadoop.home.dir", tmpDir.getAbsolutePath());
      System.load(new File(tmpDir, "hadoop.dll").getAbsolutePath());
    }

    // Capture PreviewConfigModule before enabling the in-memory test AEAD cipher on cConf so
    // previewCConf does not attempt to load a non-existent cryptor extension in its own injector.
    PreviewConfigModule previewConfigModule =
        new PreviewConfigModule(cConf, new Configuration(), SConfiguration.create());
    Module userCredentialEncryptionModule = createUserCredentialEncryptionModule(cConf);

    injector = Guice.createInjector(
        createDataFabricModule(),
        new TransactionExecutorModule(),
        new DataSetsModules().getStandaloneModules(),
        new DataSetServiceModules().getInMemoryModules(),
        new ConfigModule(cConf, hConf),
        RemoteAuthenticatorModules.getNoOpModule(),
        new IOModule(),
        new LocalLocationModule(),
        new InMemoryDiscoveryModule(),
        new AppFabricServiceRuntimeModule(cConf, AppFabricServiceRuntimeModule.ALL_SERVICE_TYPES)
            .getInMemoryModules(),
        new MonitorHandlerModule(false, cConf),
        new AuthenticationContextModules().getMasterModule(),
        new AuthorizationModule(),
        new AuthorizationEnforcementModule().getInMemoryModules(),
        new ProgramRunnerRuntimeModule().getInMemoryModules(),
        new SecureStoreServerModule(),
        new MetadataReaderWriterModules().getInMemoryModules(),
        new MetadataServiceModule(),
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(MetricsManager.class).toProvider(MetricsManagerProvider.class);
          }
        },
        new MetricsClientRuntimeModule().getInMemoryModules(),
        new LocalLogAppenderModule(),
        new LogReaderRuntimeModules().getInMemoryModules(),
        new MessagingServerRuntimeModule().getInMemoryModules(),
        previewConfigModule,
        new PreviewManagerModule(cConf, false),
        new PreviewRunnerManagerModule().getInMemoryModules(),
        new MockProvisionerModule(),
        new NoOpAuditLogModule(),
        userCredentialEncryptionModule,
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new HttpServerSecurityModule(HttpServerSecurityModule.Profile.STRICT),
        new AbstractModule() {
          @Override
          protected void configure() {
            install(new FactoryModuleBuilder().implement(ApplicationManager.class,
                    DefaultApplicationManager.class)
                .build(ApplicationManagerFactory.class));
            install(new FactoryModuleBuilder().implement(ArtifactManager.class,
                    DefaultArtifactManager.class)
                .build(ArtifactManagerFactory.class));
            bind(TemporaryFolder.class).toInstance(TMP_FOLDER);
            bind(AuthorizationHandler.class).in(Scopes.SINGLETON);
            bind(CommonNettyHttpServiceFactory.class)
                .to(InMemoryNettyHttpServiceFactory.class).in(Scopes.SINGLETON);

            // Needed by MonitorHandlerModuler
            bind(TwillRunner.class).to(NoopTwillRunnerService.class);
            bind(MetadataSubscriberService.class).in(Scopes.SINGLETON);
          }
        }
    );

    if (SecurityUtil.isInternalAuthEnabled(cConf)) {
      tokenManager = injector.getInstance(TokenManager.class);
      Services.startAndWait(tokenManager);
    } else {
      tokenManager = null;
    }

    messagingService = injector.getInstance(MessagingService.class);
    if (messagingService instanceof Service) {
      Services.startAndWait((Service) messagingService);
    }

    txService = injector.getInstance(TransactionManager.class);
    Services.startAndWait(txService);

    metadataSubscriberService = injector.getInstance(MetadataSubscriberService.class);
    metadataStorage = injector.getInstance(MetadataStorage.class);
    metadataAdmin = injector.getInstance(MetadataAdmin.class);
    metadataStorage.createIndex();
    metadataService = injector.getInstance(MetadataService.class);
    Services.startAndWait(metadataService);

    // Define all StructuredTable before starting any services that need StructuredTable
    StoreDefinition.createAllTables(injector.getInstance(StructuredTableAdmin.class));

    dsOpService = injector.getInstance(DatasetOpExecutorService.class);
    Services.startAndWait(dsOpService);
    datasetService = injector.getInstance(DatasetService.class);
    Services.startAndWait(datasetService);
    metricsCollectionService = injector.getInstance(MetricsCollectionService.class);
    Services.startAndWait(metricsCollectionService);
    programScheduler = injector.getInstance(Scheduler.class);
    if (programScheduler instanceof Service) {
      Services.startAndWait((Service) programScheduler);
    }

    testManager = injector.getInstance(UnitTestManager.class);
    metricsManager = injector.getInstance(MetricsManager.class);
    accessControllerInstantiator = injector.getInstance(AccessControllerInstantiator.class);
    roleController = injector.getInstance(RoleController.class);
    permissionManager = injector.getInstance(PermissionManager.class);

    namespaceAdminPermissions = new HashSet<>();
    namespaceAdminPermissions.addAll(EnumSet.allOf(StandardPermission.class));
    namespaceAdminPermissions.addAll(EnumSet.allOf(NamespacePermission.class));

    // This is needed so the logged-in user can successfully create the default namespace
    if (cConf.getBoolean(Constants.Security.Authorization.ENABLED)) {
      String user = System.getProperty("user.name");
      actAsExternalUser(user);
      InstanceId instance = new InstanceId(cConf.get(Constants.INSTANCE_NAME));
      Principal principal = new Principal(user, Principal.PrincipalType.USER);
      permissionManager.grant(Authorizable.fromEntityId(instance), principal,
          EnumSet.allOf(StandardPermission.class));
      permissionManager.grant(Authorizable.fromEntityId(NamespaceId.DEFAULT), principal, namespaceAdminPermissions);
    }
    namespaceAdmin = injector.getInstance(NamespaceAdmin.class);
    if (firstInit) {
      // only create the default namespace on first test. if multiple tests are run in the same JVM,
      // then any time after the first time, the default namespace already exists. That is because
      // the namespaceAdmin.delete(Id.Namespace.DEFAULT) in finish() only clears the default namespace
      // but does not remove it entirely
      namespaceAdmin.create(NamespaceMeta.DEFAULT);
      ProfileService profileService = injector.getInstance(ProfileService.class);
      profileService.saveProfile(ProfileId.NATIVE, Profile.NATIVE);
    }
    secureStore = injector.getInstance(SecureStore.class);
    secureStoreManager = injector.getInstance(SecureStoreManager.class);
    messagingContext = new MultiThreadMessagingContext(messagingService);
    firstInit = false;
    // Reset SecurityRequestContext around starting background services so their worker threads
    // do not inherit the test thread's external user credential via InheritableThreadLocal.
    String savedUserId = SecurityRequestContext.getUserId();
    String savedUserIp = SecurityRequestContext.getUserIp();
    Credential savedUserCredential = SecurityRequestContext.getUserCredential();
    SecurityRequestContext.reset();
    try {
      previewHttpServer = injector.getInstance(PreviewHttpServer.class);
      Services.startAndWait(previewHttpServer);
      fieldLineageAdmin = injector.getInstance(FieldLineageAdmin.class);
      lineageAdmin = injector.getInstance(LineageAdmin.class);
      Services.startAndWait(metadataSubscriberService);
      artifactLocalizerService = injector.getInstance(ArtifactLocalizerService.class);
      Services.startAndWait(artifactLocalizerService);
      // NOTE: As the artifact localizer client does not use service discovery for port discovery,
      // We need to set the port after starting the localizer service.
      cConf.setInt(Constants.ArtifactLocalizer.PORT, artifactLocalizerService.getPort());
      // Set the artifact localizer port for the preview conf as well
      injector.getInstance(
              Key.get(CConfiguration.class, Names.named(PreviewConfigModule.PREVIEW_CCONF)))
          .setInt(Constants.ArtifactLocalizer.PORT, artifactLocalizerService.getPort());

      previewRunnerManager = injector.getInstance(PreviewRunnerManager.class);
      Services.startAndWait(previewRunnerManager);
      appFabricServer = injector.getInstance(AppFabricServer.class);
      Services.startAndWait(appFabricServer);
      appFabricProcessorService = injector.getInstance(AppFabricProcessorService.class);
      Services.startAndWait(appFabricProcessorService);
      preferencesService = injector.getInstance(PreferencesService.class);

      scheduler = injector.getInstance(Scheduler.class);
      if (scheduler instanceof Service) {
        Services.startAndWait((Service) scheduler);
      }
      if (scheduler instanceof CoreSchedulerService) {
        ((CoreSchedulerService) scheduler).waitUntilFunctional(10, TimeUnit.SECONDS);
      }
      appStateStoreProvider = injector.getInstance(AppStateStoreProvider.class);
    } finally {
      SecurityRequestContext.reset();
      if (savedUserId != null) {
        SecurityRequestContext.setUserId(savedUserId);
      }
      if (savedUserIp != null) {
        SecurityRequestContext.setUserIp(savedUserIp);
      }
      if (savedUserCredential != null) {
        SecurityRequestContext.setUserCredential(savedUserCredential);
      }
    }
  }

  /**
   * Method for enabling capability, copies the corresponding config file to appropriate location.
   * Calling method should ensure necessary Artifact is loaded before calling Capability run is
   * initiated immediately, but there may be a small wait for Application to be deployed due to
   * asynchronous calls and program to be running if applicable
   */
  protected static void enableCapability(String capability) throws Exception {
    copyConfigFile(capability);
    injector.getInstance(CapabilityManagementService.class).runTask();
  }

  private static void copyConfigFile(String capability) throws IOException {
    String capabilityFileName = String.format("%s.json", capability);
    if (TestBase.class.getClassLoader().getResource(capabilityFileName) == null) {
      //create a basic file to enable
      File capabilityFile = new File(cConf.get(Constants.Capability.CONFIG_DIR),
          String.format("%s.json", capability));
      CapabilityConfig capabilityConfig = new CapabilityConfig("Enable", CapabilityStatus.ENABLED,
          capability,
          Collections.emptyList(), Collections.emptyList(),
          Collections.emptyList());
      String content = new Gson().toJson(capabilityConfig);
      try (FileWriter writer = new FileWriter(capabilityFile)) {
        writer.write(content);
      }
      return;
    }
    copyTempFile(capabilityFileName, new File(cConf.get(Constants.Capability.CONFIG_DIR)));
  }

  /**
   * Delete the given capability.
   */
  protected static void removeCapability(String capability) throws Exception {
    File capabilityFile = new File(cConf.get(Constants.Capability.CONFIG_DIR),
        String.format("%s.json", capability));
    capabilityFile.delete();
    injector.getInstance(CapabilityManagementService.class).runTask();
  }

  /**
   * If a subclass has a {@link BeforeClass} method, this can be called within that method to
   * determine whether this is the first time it was called. This is useful in test suites, where
   * most initialization should only happen once at the very first init.
   *
   * @return whether this is the first time the class has been initialized.
   */
  protected static boolean isFirstInit() {
    return nestedStartCount == 1;
  }

  private static TestManager getTestManager() {
    Preconditions.checkState(testManager != null, "Test framework is not yet running");
    return testManager;
  }

  @Before
  public void beforeTest() throws Exception {
    applicationManagers.clear();
  }

  /**
   * By default after each test finished, it will stop all apps started during the test. Sub-classes
   * can override this method to provide different behavior.
   */
  @After
  public void afterTest() throws Exception {
    for (ApplicationManager manager : applicationManagers) {
      manager.stopAll();
    }
  }

  private static class MetricsManagerProvider implements Provider<MetricsManager> {

    private final MetricStore metricStore;

    @Inject
    @SuppressWarnings("unused")
    private MetricsManagerProvider(MetricStore metricStore) {
      this.metricStore = metricStore;
    }

    @Override
    public MetricsManager get() {
      return new MetricsManager(metricStore);
    }
  }

  private static Map<String, String> getCustomConfiguration() {
    return System.getProperties().stringPropertyNames().stream()
        .filter(key -> key.startsWith(TestConfiguration.PROPERTY_PREFIX))
        .collect(Collectors.toMap(
            key -> key.substring(TestConfiguration.PROPERTY_PREFIX.length()),
            key -> System.getProperty(key)
        ));
  }

  private static CConfiguration createCconf(File localDataDir,
                                            Map<String, String> customConfiguration)
      throws IOException, NoSuchAlgorithmException {
    CConfiguration cConf = CConfiguration.create();

    cConf.set(Constants.AppFabric.SYSTEM_ARTIFACTS_DIR, "");
    //Set this to artificially big value to effectively disable SystemProgramManagementService
    cConf.setLong(Constants.AppFabric.SYSTEM_PROGRAM_SCAN_INTERVAL_SECONDS, 3600 * 24 * 30);

    // Setup test case specific configurations.
    // The system properties are usually setup by TestConfiguration class using @ClassRule
    for (Map.Entry<String, String> e : customConfiguration.entrySet()) {
      cConf.set(e.getKey(), e.getValue());
      LOG.info("Custom configuration set: {} = {}", e.getKey(), e.getValue());
    }

    // These configurations cannot be overridden by user
    // configure all services except for router to bind to localhost
    String localhost = InetAddress.getLoopbackAddress().getHostAddress();
    cConf.set(Constants.Service.MASTER_SERVICES_BIND_ADDRESS, localhost);
    cConf.set(Constants.MessagingSystem.HTTP_SERVER_BIND_ADDRESS, localhost);
    cConf.set(Constants.Transaction.Container.ADDRESS, localhost);
    cConf.set(Constants.Dataset.Executor.ADDRESS, localhost);
    cConf.set(Constants.Metrics.ADDRESS, localhost);
    cConf.set(Constants.LogSaver.ADDRESS, localhost);
    cConf.set(Constants.Security.AUTH_SERVER_BIND_ADDRESS, localhost);
    cConf.set(Constants.Metadata.SERVICE_BIND_ADDRESS, localhost);
    cConf.set(Constants.Preview.ADDRESS, localhost);
    cConf.set(Constants.SupportBundle.SERVICE_BIND_ADDRESS, localhost);
    cConf.setInt(Constants.AppFabric.PROGRAM_STATUS_EVENT_NUM_PARTITIONS, 1);

    cConf.set(Constants.CFG_LOCAL_DATA_DIR, localDataDir.getAbsolutePath());
    cConf.setBoolean(Constants.Dangerous.UNRECOVERABLE_RESET, true);

    // Speed up test
    cConf.setLong(Constants.Scheduler.EVENT_POLL_DELAY_MILLIS, 100L);
    cConf.setLong(Constants.AppFabric.STATUS_EVENT_POLL_DELAY_MILLIS, 100L);

    // Set spark compat
    cConf.set(Constants.AppFabric.SPARK_COMPAT, getCurrentSparkCompat().getCompat());

    return cConf;
  }

  private static Module createDataFabricModule() {
    return Modules.override(new DataFabricModules().getInMemoryModules())
        .with(new AbstractModule() {

          @Override
          protected void configure() {
            // we inject a TxSystemClient that creates transaction objects with additional fields for validation
            bind(InMemoryTxSystemClient.class).in(Scopes.SINGLETON);
            bind(TransactionSystemClient.class).to(RevealingTxSystemClient.class)
                .in(Scopes.SINGLETON);
          }
        });
  }

  private static void copyTempFile(String infileName, File outDir) throws IOException {
    URL url = TestBase.class.getClassLoader().getResource(infileName);
    if (url == null) {
      throw new IOException("Failed to get resource for " + infileName);
    }
    File outFile = new File(outDir, infileName);
    Resources.asByteSource(url).copyTo(Files.asByteSink(outFile));
  }

  /**
   * Method to call after tests to clean up and stop services.
   */
  @AfterClass
  public static void finish() throws Exception {
    if (--nestedStartCount != 0) {
      return;
    }

    if (previewRunnerManager instanceof Service) {
      Services.stopAndWait(previewRunnerManager);
    }

    Services.stopAndWait(artifactLocalizerService);
    Services.stopAndWait(previewHttpServer);

    if (cConf.getBoolean(Constants.Security.Authorization.ENABLED)) {
      InstanceId instance = new InstanceId(cConf.get(Constants.INSTANCE_NAME));
      Principal principal = new Principal(System.getProperty("user.name"),
          Principal.PrincipalType.USER);
      permissionManager.grant(Authorizable.fromEntityId(instance), principal,
          ImmutableSet.of(StandardPermission.UPDATE));
      permissionManager.grant(Authorizable.fromEntityId(NamespaceId.DEFAULT),
          principal, ImmutableSet.of(StandardPermission.UPDATE));
    }

    namespaceAdmin.delete(NamespaceId.DEFAULT);

    if (programScheduler instanceof Service) {
      Services.stopAndWait((Service) programScheduler);
    }
    Services.stopAndWait(metricsCollectionService);
    if (scheduler instanceof Service) {
      Services.stopAndWait((Service) scheduler);
    }
    Services.stopAndWait(datasetService);
    Services.stopAndWait(dsOpService);
    Services.stopAndWait(metadataService);
    Services.stopAndWait(metadataSubscriberService);
    Closeables.closeQuietly(metadataStorage);
    Services.stopAndWait(txService);
    if (messagingService instanceof Service) {
      Services.stopAndWait((Service) messagingService);
    }
    Services.stopAndWait(appFabricServer);
    Services.stopAndWait(appFabricProcessorService);
    if (tokenManager != null) {
      Services.stopAndWait(tokenManager);
      tokenManager = null;
    }
  }

  protected MetricsManager getMetricsManager() {
    return metricsManager;
  }

  /**
   * Deploys an {@link Application}. Programs defined in the application must be in the same or
   * children package as the application.
   *
   * @param namespace the namespace to deploy the application to
   * @param applicationClz the application class
   * @param bundleEmbeddedJars any extra jars to bundle in the application jar
   * @return An {@link ApplicationManager} to manage the deployed application.
   */
  protected static ApplicationManager deployApplication(NamespaceId namespace,
      Class<? extends Application> applicationClz,
      File... bundleEmbeddedJars) throws AccessException {
    return deployApplication(namespace, applicationClz, null, bundleEmbeddedJars);
  }


  /**
   * Deploys an {@link Application} with a config. Programs defined in the application must be in
   * the same or children package as the application.
   *
   * @param namespace the namespace to deploy the application to
   * @param applicationClz the application class
   * @param appConfig the application configApp
   * @param bundleEmbeddedJars any extra jars to bundle in the application jar
   * @return An {@link ApplicationManager} to manage the deployed application.
   */
  protected static ApplicationManager deployApplication(NamespaceId namespace,
      Class<? extends Application> applicationClz, Config appConfig,
      File... bundleEmbeddedJars) throws AccessException {
    ApplicationManager applicationManager = getTestManager().deployApplication(namespace,
        applicationClz, appConfig,
        bundleEmbeddedJars);
    applicationManagers.add(applicationManager);
    return applicationManager;
  }

  /**
   * Deploys an {@link Application}. Programs defined in the application must be in the same or
   * children package as the application.
   *
   * @param applicationClz the application class
   * @param bundleEmbeddedJars any extra jars to bundle in the application jar
   * @return An {@link ApplicationManager} to manage the deployed application.
   */
  protected static ApplicationManager deployApplication(Class<? extends Application> applicationClz,
      File... bundleEmbeddedJars) throws AccessException {
    return deployApplication(NamespaceId.DEFAULT, applicationClz, bundleEmbeddedJars);
  }

  /**
   * Deploys an {@link Application}. Programs defined in the application must be in the same or
   * children package as the application.
   *
   * @param applicationClz the application class
   * @param appConfig the application config
   * @param bundleEmbeddedJars any extra jars to bundle in the application jar
   * @return An {@link ApplicationManager} to manage the deployed application.
   */
  protected static ApplicationManager deployApplication(Class<? extends Application> applicationClz,
      Config appConfig,
      File... bundleEmbeddedJars) throws AccessException {
    return deployApplication(NamespaceId.DEFAULT, applicationClz, appConfig, bundleEmbeddedJars);
  }

  /**
   * Deploys an {@link Application} with version. The application artifact must already exist.
   *
   * @param appId the id of the application to create
   * @param appRequest the application create or update request
   * @return An {@link ApplicationManager} to manage the deployed application
   */
  protected static ApplicationManager deployApplication(ApplicationId appId,
      AppRequest appRequest) throws Exception {
    ApplicationManager appManager = getTestManager().deployApplication(appId, appRequest);
    applicationManagers.add(appManager);
    return appManager;
  }

  /**
   * Creates and returns {@link ApplicationManager} for the passed {@link ApplicationId}.
   */
  protected static ApplicationManager getApplicationManager(ApplicationId appId) throws Exception {
    return getTestManager().getApplicationManager(appId);
  }

  /**
   * Add the specified artifact.
   *
   * @param artifactId the id of the artifact to add
   * @param artifactFile the contents of the artifact. Must be a valid jar file containing apps
   *     or plugins
   */
  protected static ArtifactManager addArtifact(ArtifactId artifactId, File artifactFile)
      throws Exception {
    return getTestManager().addArtifact(artifactId, artifactFile);
  }

  /**
   * Build an application artifact from the specified class and then add it.
   *
   * @param artifactId the id of the artifact to add
   * @param appClass the application class to build the artifact from
   * @return an {@link ArtifactManager} to manage the added artifact
   */
  protected static ArtifactManager addAppArtifact(ArtifactId artifactId, Class<?> appClass)
      throws Exception {
    return getTestManager().addAppArtifact(artifactId, appClass);
  }

  /**
   * Build an application artifact from the specified class and then add it.
   *
   * @param artifactId the id of the artifact to add
   * @param appClass the application class to build the artifact from
   * @param exportPackages the packages to export and place in the manifest of the jar to build.
   *     This should include packages that contain classes that plugins for the application will
   *     implement.
   * @return an {@link ArtifactManager} to manage the added artifact
   */
  protected static ArtifactManager addAppArtifact(ArtifactId artifactId, Class<?> appClass,
      String... exportPackages) throws Exception {
    return getTestManager().addAppArtifact(artifactId, appClass, exportPackages);
  }

  /**
   * Build an application artifact from the specified class and then add it.
   *
   * @param artifactId the id of the artifact to add
   * @param appClass the application class to build the artifact from
   * @param manifest the manifest to use when building the jar
   * @return an {@link ArtifactManager} to manage the added artifact
   */
  protected static ArtifactManager addAppArtifact(ArtifactId artifactId, Class<?> appClass,
      Manifest manifest) throws Exception {
    return getTestManager().addAppArtifact(artifactId, appClass, manifest);
  }

  /**
   * Build an artifact from the specified plugin classes and then add it. The jar created will
   * include all classes in the same package as the give classes, plus any dependencies of the given
   * classes. If another plugin in the same package as the given plugin requires a different set of
   * dependent classes, you must include both plugins. For example, suppose you have two plugins,
   * com.company.myapp.functions.functionX and com.company.myapp.function.functionY, with functionX
   * having one set of dependencies and functionY having another set of dependencies. If you only
   * add functionX, functionY will also be included in the created jar since it is in the same
   * package. However, only functionX's dependencies will be traced and added to the jar, so you
   * will run into issues when the platform tries to register functionY. In this scenario, you must
   * be certain to include specify both functionX and functionY when calling this method.
   *
   * @param artifactId the id of the artifact to add
   * @param parent the parent artifact it extends
   * @param pluginClass the plugin class to build the jar from
   * @param pluginClasses any additional plugin classes that should be included in the jar
   * @return {@link ArtifactManager} to manage the added plugin artifact
   */
  protected static ArtifactManager addPluginArtifact(ArtifactId artifactId, ArtifactId parent,
      Class<?> pluginClass,
      Class<?>... pluginClasses) throws Exception {
    return getTestManager().addPluginArtifact(artifactId, parent, pluginClass, pluginClasses);
  }

  /**
   * Build an artifact from the specified plugin classes and then add it. The jar created will
   * include all classes in the same package as the give classes, plus any dependencies of the given
   * classes. If another plugin in the same package as the given plugin requires a different set of
   * dependent classes, you must include both plugins. For example, suppose you have two plugins,
   * com.company.myapp.functions.functionX and com.company.myapp.function.functionY, with functionX
   * having one set of dependencies and functionY having another set of dependencies. If you only
   * add functionX, functionY will also be included in the created jar since it is in the same
   * package. However, only functionX's dependencies will be traced and added to the jar, so you
   * will run into issues when the platform tries to register functionY. In this scenario, you must
   * be certain to include specify both functionX and functionY when calling this method.
   *
   * @param artifactId the id of the artifact to add
   * @param parent the parent artifact it extends
   * @param additionalPlugins any plugin classes that need to be explicitly declared because
   *     they cannot be found by inspecting the jar. This is true for 3rd party plugins, such as
   *     jdbc drivers
   * @param pluginClass the plugin class to build the jar from
   * @param pluginClasses any additional plugin classes that should be included in the jar
   * @return an {@link ArtifactManager} to manage the added plugin artifact
   */
  protected static ArtifactManager addPluginArtifact(ArtifactId artifactId, ArtifactId parent,
      Set<PluginClass> additionalPlugins,
      Class<?> pluginClass, Class<?>... pluginClasses) throws Exception {
    return getTestManager().addPluginArtifact(artifactId, parent, additionalPlugins, pluginClass,
        pluginClasses);
  }

  /**
   * Build an artifact from the specified plugin classes and then add it. The jar created will
   * include all classes in the same package as the give classes, plus any dependencies of the given
   * classes. If another plugin in the same package as the given plugin requires a different set of
   * dependent classes, you must include both plugins. For example, suppose you have two plugins,
   * com.company.myapp.functions.functionX and com.company.myapp.function.functionY, with functionX
   * having one set of dependencies and functionY having another set of dependencies. If you only
   * add functionX, functionY will also be included in the created jar since it is in the same
   * package. However, only functionX's dependencies will be traced and added to the jar, so you
   * will run into issues when the platform tries to register functionY. In this scenario, you must
   * be certain to include specify both functionX and functionY when calling this method.
   *
   * @param artifactId the id of the artifact to add
   * @param parentArtifacts the parent artifacts it extends
   * @param pluginClass the plugin class to build the jar from
   * @param pluginClasses any additional plugin classes that should be included in the jar
   * @return an {@link ArtifactManager} to manage the added plugin artifact
   */
  protected static ArtifactManager addPluginArtifact(ArtifactId artifactId,
      Set<ArtifactRange> parentArtifacts, Class<?> pluginClass,
      Class<?>... pluginClasses) throws Exception {
    return getTestManager().addPluginArtifact(artifactId, parentArtifacts, pluginClass,
        pluginClasses);
  }

  /**
   * Clear the state of app fabric, by removing all deployed applications, Datasets and Streams.
   * This method could be called between two unit tests, to make them independent.
   */
  protected static void clear() {
    try {
      getTestManager().clear();
    } catch (Exception e) {
      // Unchecked exception to maintain compatibility until we remove this method
      throw Throwables.propagate(e);
    }
  }

  /**
   * Deploys {@link DatasetModule}.
   *
   * @param datasetModuleId the module id
   * @param datasetModule module class
   * @throws UnsupportedOperationException always, as custom dataset modules are not supported
   */
  protected static void deployDatasetModule(DatasetModuleId datasetModuleId,
      Class<? extends DatasetModule> datasetModule) throws Exception {
    getTestManager().deployDatasetModule(datasetModuleId, datasetModule);
  }

  /**
   * Deploys {@link DatasetModule}.
   *
   * @param moduleName name of the module
   * @param datasetModule module class
   * @throws UnsupportedOperationException always, as custom dataset modules are not supported
   */
  protected static void deployDatasetModule(String moduleName,
      Class<? extends DatasetModule> datasetModule) throws Exception {
    deployDatasetModule(NamespaceId.DEFAULT.datasetModule(moduleName), datasetModule);
  }

  /**
   * Adds an instance of a dataset.
   *
   * @param datasetId the dataset id
   * @param datasetTypeName dataset type name, like "table" or "fileset"
   * @param props properties
   * @param <T> type of the dataset admin
   * @return a DatasetAdmin to manage the dataset instance
   */
  protected static <T extends DatasetAdmin> T addDatasetInstance(String datasetTypeName,
      DatasetId datasetId,
      DatasetProperties props) throws Exception {
    return getTestManager().addDatasetInstance(datasetTypeName, datasetId, props);
  }

  /**
   * Adds an instance of a dataset.
   *
   * @param datasetTypeName dataset type name
   * @param datasetInstanceName instance name
   * @param props properties
   * @param <T> type of the dataset admin
   * @return a DatasetAdmin to manage the dataset instance
   */
  protected static <T extends DatasetAdmin> T addDatasetInstance(String datasetTypeName,
      String datasetInstanceName,
      DatasetProperties props) throws Exception {
    return addDatasetInstance(datasetTypeName, NamespaceId.DEFAULT.dataset(datasetInstanceName),
        props);
  }

  /**
   * Adds an instance of dataset.
   *
   * @param datasetId the dataset id
   * @param datasetTypeName dataset type name
   * @param <T> type of the dataset admin
   * @return a DatasetAdmin to manage the dataset instance
   */
  protected final <T extends DatasetAdmin> T addDatasetInstance(DatasetId datasetId,
      String datasetTypeName) throws Exception {
    return addDatasetInstance(datasetTypeName, datasetId, DatasetProperties.EMPTY);
  }

  /**
   * Adds an instance of dataset.
   *
   * @param datasetTypeName dataset type name
   * @param datasetInstanceName instance name
   * @param <T> type of the dataset admin
   * @return a DatasetAdmin to manage the dataset instance
   */
  protected final <T extends DatasetAdmin> T addDatasetInstance(String datasetTypeName,
      String datasetInstanceName) throws Exception {
    return addDatasetInstance(datasetTypeName, NamespaceId.DEFAULT.dataset(datasetInstanceName),
        DatasetProperties.EMPTY);
  }

  /**
   * Deletes an instance of dataset.
   *
   * @param datasetId the dataset to delete
   */
  protected void deleteDatasetInstance(DatasetId datasetId) throws Exception {
    getTestManager().deleteDatasetInstance(datasetId);
  }

  /**
   * Gets Dataset manager of Dataset instance of type {@literal <T>}.
   *
   * @param datasetId the id of the dataset to get
   * @return Dataset Manager of Dataset instance of type {@literal <T>}
   */
  protected final <T> DataSetManager<T> getDataset(DatasetId datasetId) throws Exception {
    return getTestManager().getDataset(datasetId);
  }

  /**
   * Gets Dataset manager of Dataset instance of type {@literal <}T>.
   *
   * @param datasetInstanceName instance name of dataset
   * @return Dataset Manager of Dataset instance of type {@literal <}T>
   */
  protected final <T> DataSetManager<T> getDataset(String datasetInstanceName) throws Exception {
    return getDataset(NamespaceId.DEFAULT.dataset(datasetInstanceName));
  }

  /**
   * Gets the app detail of an application.
   *
   * @param applicationId the app id of the application
   * @return ApplicationDetail of the app
   */
  protected final ApplicationDetail getAppDetail(ApplicationId applicationId) throws Exception {
    return getTestManager().getApplicationDetail(applicationId);
  }

  /**
   * Add a new schedule to an existing application.
   *
   * @param scheduleId the ID of the schedule to add
   * @param scheduleDetail the {@link ScheduleDetail} describing the new schedule.
   */
  protected final void addSchedule(ScheduleId scheduleId, ScheduleDetail scheduleDetail)
      throws Exception {
    getTestManager().addSchedule(scheduleId, scheduleDetail);
  }

  /**
   * Delete an existing schedule.
   *
   * @param scheduleId the ID of the schedule to be deleted
   */
  protected final void deleteSchedule(ScheduleId scheduleId) throws Exception {
    getTestManager().deleteSchedule(scheduleId);
  }

  /**
   * Update an existing schedule.
   *
   * @param scheduleId the ID of the schedule to add
   * @param scheduleDetail the {@link ScheduleDetail} describing the updated schedule.
   */
  protected final void updateSchedule(ScheduleId scheduleId, ScheduleDetail scheduleDetail)
      throws Exception {
    getTestManager().updateSchedule(scheduleId, scheduleDetail);
  }

  /**
   * Returns a {@link MessagingContext} for interacting with the messaging system.
   */
  protected final MessagingContext getMessagingContext() {
    return messagingContext;
  }

  /**
   * Returns a {@link MessagingAdmin} for the given namespace.
   */
  protected static MessagingAdmin getMessagingAdmin(String namespace) {
    return getMessagingAdmin(new NamespaceId(namespace));
  }

  protected static MessagingAdmin getMessagingAdmin(NamespaceId namespace) {
    return new BasicMessagingAdmin(messagingService, namespace);
  }

  /**
   * Get a MetadataAdmin to interact with metadata.
   *
   * @return {@link MetadataAdmin} to interact with metadata
   */
  protected static MetadataAdmin getMetadataAdmin() {
    return metadataAdmin;
  }

  /**
   * Returns a {@link NamespaceAdmin} to interact with namespaces.
   */
  protected static NamespaceAdmin getNamespaceAdmin() {
    return namespaceAdmin;
  }

  /**
   * Returns a {@link SecureStore} to interact with secure storage.
   */
  protected static SecureStore getSecureStore() {
    return secureStore;
  }

  /**
   * Returns a {@link SecureStoreManager} to interact with secure storage.
   */
  protected static SecureStoreManager getSecureStoreManager() {
    return secureStoreManager;
  }

  /**
   * Returns an {@link RoleController} for performing authorization operations.
   */
  @Beta
  protected static RoleController getAccessController() {
    return roleController;
  }

  @Beta
  protected static PermissionManager getPermissionManager() {
    return permissionManager;
  }

  @Beta
  protected static AccessControllerSpi getAccessEnforcerSpi() {
    return accessControllerInstantiator.get();
  }



  /**
   * Returns a {@link PreviewManager} to interact with preview.
   */
  protected static PreviewManager getPreviewManager() {
    return previewHttpServer.getPreviewManager();
  }

  /**
   * Returns a {@link FieldLineageAdmin} to interact with field lineage.
   */
  protected static FieldLineageAdmin getFieldLineageAdmin() {
    return fieldLineageAdmin;
  }

  /**
   * Returns a {@link LineageAdmin} to interact with field lineage.
   */
  protected static LineageAdmin getLineageAdmin() {
    return lineageAdmin;
  }

  /**
   * Returns the {@link CConfiguration} used in tests.
   */
  protected static CConfiguration getConfiguration() {
    return cConf;
  }

  /**
   * Returns the {@link PreferencesService} used in tests.
   */
  public static PreferencesService getPreferencesService() {
    return preferencesService;
  }

  /**
   * Deletes all applications in the specified namespace.
   *
   * @param namespaceId the namespace from which to delete all applications
   */
  protected static void deleteAllApplications(NamespaceId namespaceId) throws Exception {
    getTestManager().deleteAllApplications(namespaceId);
  }


  /**
   * Executes the given {@link HttpRequest}.
   */
  protected final HttpResponse executeHttp(HttpRequest request) throws IOException {
    return HttpRequests.execute(request, new DefaultHttpRequestConfig(false));
  }

  private static CConfiguration createPreviewConf(CConfiguration cConf) {
    CConfiguration previewCconf = CConfiguration.copy(cConf);

    // Change all services bind address to local host
    String localhost = InetAddress.getLoopbackAddress().getHostName();
    StreamSupport.stream(previewCconf.spliterator(), false)
        .map(Map.Entry::getKey)
        .filter(s -> s.endsWith(".bind.address"))
        .forEach(key -> previewCconf.set(key, localhost));

    Path previewDir = Paths.get(cConf.get(Constants.CFG_LOCAL_DATA_DIR), "preview")
        .toAbsolutePath();

    previewCconf.set(Constants.CFG_LOCAL_DATA_DIR, previewDir.toString());
    previewCconf.setIfUnset(Constants.CFG_DATA_LEVELDB_DIR, previewDir.toString());
    // Use No-SQL store for preview data
    previewCconf.set(Constants.Dataset.DATA_STORAGE_IMPLEMENTATION,
        Constants.Dataset.DATA_STORAGE_NOSQL);

    return previewCconf;
  }

  public static SparkCompat getCurrentSparkCompat() {
    return SparkCompat.SPARK3_2_12;
  }

  public static AppStateStore getAppStateStore(String namespace, String application) {
    return appStateStoreProvider.getStateStore(namespace, application);
  }

  /**
   * Populates {@link SecurityRequestContext} with {@code userId} and, when security/internal
   * authentication is enabled, a signed {@link UserIdentity.IdentifierType#EXTERNAL} credential so
   * unit tests authenticate as that external user rather than falling back to the master
   * {@code SYSTEM} principal. Resets the context when {@code userId} is {@code null}.
   *
   * @param userId external username, or {@code null} to reset context
   */
  protected static void actAsExternalUser(@Nullable String userId) throws IOException {
    if (userId == null) {
      SecurityRequestContext.reset();
      return;
    }
    SecurityRequestContext.setUserId(userId);
    if (tokenManager != null && injector != null) {
      SecurityRequestContext.setUserCredential(signExternalCredential(userId));
    }
  }

  /**
   * Executes an HTTP request against an in-memory service, attaching {@code CDAP-UserId} and, when
   * security or internal authentication is enabled, a signed {@code CDAP-External} (or
   * {@code CDAP-External-Encrypted} when credential encryption is active)
   * {@code X-CDAP-Runtime-Token} header so strict-mode services authenticate the test caller.
   *
   * @param builder request builder without auth headers
   * @param userId optional explicit user ID, falling back to {@link SecurityRequestContext} or the
   *     current OS user when auth is enabled
   * @return HTTP response
   */
  protected static HttpResponse executeAuthenticatedHttp(HttpRequest.Builder builder,
      @Nullable String userId) throws IOException {
    if (tokenManager != null && injector != null) {
      String effectiveUser = userId;
      if (effectiveUser == null) {
        effectiveUser = SecurityRequestContext.getUserId();
      }
      if (effectiveUser == null) {
        effectiveUser = System.getProperty("user.name");
      }
      Credential credential = signExternalCredential(effectiveUser);
      builder.addHeader(Constants.Security.Headers.USER_ID, effectiveUser);
      builder.addHeader(Constants.Security.Headers.RUNTIME_TOKEN,
          credential.getType().getQualifiedName() + " " + credential.getValue());
    } else if (userId != null) {
      builder.addHeader(Constants.Security.Headers.USER_ID, userId);
    }
    return HttpRequests.execute(builder.build(), new DefaultHttpRequestConfig(false));
  }

  /**
   * Mints a signed {@link UserIdentity.IdentifierType#EXTERNAL} credential for {@code userId},
   * wrapping it in user-bound AEAD encryption whenever {@link CredentialCipherService} has
   * encryption enabled.
   */
  private static Credential signExternalCredential(String userId) throws IOException {
    Codec<AccessToken> codec = injector.getInstance(
        Key.get(new TypeLiteral<Codec<AccessToken>>() { }));
    long ttlMs = TimeUnit.HOURS.toMillis(1);
    long now = System.currentTimeMillis();
    UserIdentity identity = new UserIdentity(userId, UserIdentity.IdentifierType.EXTERNAL,
        Collections.emptyList(), now, now + ttlMs);
    AccessToken token = tokenManager.signIdentifier(identity);
    String encoded = Base64.getEncoder().encodeToString(codec.encode(token));
    CredentialCipherService cipherService = injector.getInstance(CredentialCipherService.class);
    if (cipherService.isEncryptionEnabled()) {
      try {
        return cipherService.wrapExternalCredential(userId, encoded, ttlMs);
      } catch (CipherException e) {
        throw new IOException("Failed to encrypt test external credential", e);
      }
    }
    return new Credential(encoded, Credential.CredentialType.EXTERNAL);
  }

  /**
   * Returns a Guice module supplying user credential AEAD encryption for {@link TestBase}. When
   * internal authentication is enabled and the test did not configure an explicit AEAD cipher,
   * installs an in-memory {@link FakeAeadCipher} and marks user credential encryption active on
   * {@code cConf} (after {@link PreviewConfigModule} has copied its own {@code previewCConf}) so
   * fail-closed worker/preview credential wrapping works end-to-end.
   */
  private static Module createUserCredentialEncryptionModule(CConfiguration cConf)
      throws NoSuchAlgorithmException {
    boolean internalAuthEnabled = SecurityUtil.isInternalAuthEnabled(cConf);
    String cipherName = cConf.getTrimmed(
        Constants.Security.Encryption.USER_CREDENTIAL_ENCRYPTION_CIPHER_NAME);
    boolean cipherConfigured = cipherName != null && !cipherName.isEmpty()
        && !"NONE".equalsIgnoreCase(cipherName);
    if (!internalAuthEnabled || cipherConfigured) {
      return new UserCredentialAeadEncryptionModule();
    }

    FakeAeadCipher testCipher = new FakeAeadCipher();
    testCipher.initialize();
    cConf.set(Constants.Security.Encryption.USER_CREDENTIAL_ENCRYPTION_CIPHER_NAME, "test-aead");
    return new PrivateModule() {
      @Override
      protected void configure() {
        bind(AeadCipher.class)
            .annotatedWith(
                Names.named(UserCredentialAeadEncryptionModule.USER_CREDENTIAL_ENCRYPTION))
            .toInstance(testCipher);
        bind(CredentialCipherService.class)
            .to(AeadCredentialCipherService.class).in(Scopes.SINGLETON);
        expose(AeadCipher.class)
            .annotatedWith(
                Names.named(UserCredentialAeadEncryptionModule.USER_CREDENTIAL_ENCRYPTION));
        expose(CredentialCipherService.class);
      }
    };
  }

  /**
   * Single-JVM {@link CommonNettyHttpServiceFactory} used exclusively by {@link TestBase}.
   * In-memory user-namespace services share the master {@code SystemAuthenticationContext} rather
   * than running in an isolated program container with a run-bound {@code RUNTIME} token; when a
   * test sends a signed {@code X-CDAP-Runtime-Token} to a {@code USER_PROGRAM_SERVICE} endpoint,
   * this factory verifies it via {@link StrictCredentialVerifier} so downstream dataset access
   * checks evaluate the caller's verified principal while preserving {@link UserProgramServiceVerifier}
   * fallback when no runtime token is supplied.
   */
  private static final class InMemoryNettyHttpServiceFactory extends CommonNettyHttpServiceFactory {

    private final CredentialVerifier inMemoryUserServiceVerifier;

    @Inject
    InMemoryNettyHttpServiceFactory(
        CConfiguration cConf,
        MetricsCollectionService metricsCollectionService,
        AuditLogWriter auditLogWriter,
        @Named(UserCredentialAeadEncryptionModule.USER_CREDENTIAL_ENCRYPTION)
        AeadCipher userEncryptionAeadCipher,
        Map<ChannelAuthenticationMode, Provider<CredentialVerifier>> verifierProviders,
        @Named(StrictCredentialVerifier.BINDING_NAME) CredentialVerifier strictVerifier,
        UserProgramServiceVerifier userProgramServiceVerifier) {
      super(cConf, metricsCollectionService, auditLogWriter, userEncryptionAeadCipher,
          verifierProviders);
      Objects.requireNonNull(strictVerifier, "strictVerifier");
      Objects.requireNonNull(userProgramServiceVerifier, "userProgramServiceVerifier");
      this.inMemoryUserServiceVerifier = new CredentialVerifier() {
        @Override
        public VerifiedCaller verify(AuthenticationRequest request, EndpointAuthRule rule)
            throws UnauthenticatedException, UnauthorizedException {
          String runtimeToken = request.getRuntimeTokenHeader();
          if (runtimeToken != null && !runtimeToken.trim().isEmpty()) {
            return strictVerifier.verify(request, rule);
          }
          return userProgramServiceVerifier.verify(request, rule);
        }
      };
    }

    @Override
    public CommonNettyHttpServiceBuilder builder(String serviceName,
        ChannelAuthenticationMode mode, ServiceEndpointAuthPolicy policy,
        @Nullable CredentialVerifier verifierOverride) {
      if (mode == ChannelAuthenticationMode.USER_PROGRAM_SERVICE && verifierOverride == null) {
        return super.builder(serviceName, mode, policy, inMemoryUserServiceVerifier);
      }
      return super.builder(serviceName, mode, policy, verifierOverride);
    }
  }
}
