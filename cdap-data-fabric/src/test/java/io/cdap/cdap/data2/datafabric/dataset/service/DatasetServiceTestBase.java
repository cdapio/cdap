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

package io.cdap.cdap.data2.datafabric.dataset.service;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.gson.reflect.TypeToken;
import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.Scopes;
import com.google.inject.Singleton;
import com.google.inject.TypeLiteral;
import io.cdap.cdap.api.dataset.DatasetSpecification;
import io.cdap.cdap.api.dataset.module.DatasetModule;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.discovery.EndpointStrategy;
import io.cdap.cdap.common.discovery.RandomEndpointStrategy;
import io.cdap.cdap.common.discovery.URIScheme;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.guice.InMemoryDiscoveryModule;
import io.cdap.cdap.common.guice.NamespaceAdminTestModule;
import io.cdap.cdap.common.guice.NonCustomLocationUnitTestModule;
import io.cdap.cdap.common.guice.RemoteAuthenticatorModules;
import io.cdap.cdap.common.http.CommonNettyHttpServiceFactory;
import io.cdap.cdap.common.http.DefaultHttpRequestConfig;
import io.cdap.cdap.common.io.Locations;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.common.namespace.NamespaceAdmin;
import io.cdap.cdap.common.namespace.NamespacePathLocator;
import io.cdap.cdap.common.namespace.NamespaceQueryAdmin;
import io.cdap.cdap.common.security.auth.ChannelAuthenticationMode;
import io.cdap.cdap.common.security.auth.ImpersonationCredentialIssuer;
import io.cdap.cdap.common.security.auth.InternalCallAuthorizer;
import io.cdap.cdap.common.security.auth.InternalSystemContextRunner;
import io.cdap.cdap.common.utils.DirUtils;
import io.cdap.cdap.data.dataset.SystemDatasetInstantiatorFactory;
import io.cdap.cdap.data.runtime.StorageModule;
import io.cdap.cdap.data.runtime.SystemDatasetRuntimeModule;
import io.cdap.cdap.data2.datafabric.dataset.RemoteDatasetFramework;
import io.cdap.cdap.data2.datafabric.dataset.instance.DatasetInstanceManager;
import io.cdap.cdap.data2.datafabric.dataset.service.executor.DatasetAdminOpHTTPHandler;
import io.cdap.cdap.data2.datafabric.dataset.service.executor.DatasetAdminService;
import io.cdap.cdap.data2.datafabric.dataset.service.executor.DatasetOpExecutor;
import io.cdap.cdap.data2.datafabric.dataset.service.executor.DatasetOpExecutorService;
import io.cdap.cdap.data2.datafabric.dataset.service.executor.InMemoryDatasetOpExecutor;
import io.cdap.cdap.data2.datafabric.dataset.service.mds.DatasetTypeTable;
import io.cdap.cdap.data2.datafabric.dataset.type.DatasetTypeManager;
import io.cdap.cdap.data2.dataset2.DatasetDefinitionRegistryFactory;
import io.cdap.cdap.data2.dataset2.DefaultDatasetDefinitionRegistryFactory;
import io.cdap.cdap.data2.dataset2.InMemoryDatasetFramework;
import io.cdap.cdap.data2.metadata.writer.NoOpMetadataServiceClient;
import io.cdap.cdap.data2.transaction.DelegatingTransactionSystemClientService;
import io.cdap.cdap.data2.transaction.TransactionSystemClientService;
import io.cdap.cdap.proto.DatasetModuleMeta;
import io.cdap.cdap.proto.NamespaceMeta;
import io.cdap.cdap.proto.id.DatasetModuleId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.context.AuthenticationContextModules;
import io.cdap.cdap.security.authorization.AuthorizationEnforcementModule;
import io.cdap.cdap.security.authorization.AuthorizationTestModule;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.guice.HttpServerSecurityModule;
import io.cdap.cdap.security.impersonation.DefaultImpersonator;
import io.cdap.cdap.security.impersonation.DefaultOwnerAdmin;
import io.cdap.cdap.security.impersonation.Impersonator;
import io.cdap.cdap.security.impersonation.InMemoryOwnerStore;
import io.cdap.cdap.security.impersonation.OwnerAdmin;
import io.cdap.cdap.security.impersonation.OwnerStore;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.spi.data.StructuredTableAdmin;
import io.cdap.cdap.spi.data.transaction.TransactionRunner;
import io.cdap.cdap.spi.data.transaction.TransactionRunners;
import io.cdap.cdap.store.StoreDefinition;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpRequestConfig;
import io.cdap.common.http.HttpRequests;
import io.cdap.common.http.HttpResponse;
import io.cdap.common.http.ObjectResponse;
import io.cdap.http.HttpHandler;
import java.io.File;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.MalformedURLException;
import java.net.URL;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import javax.annotation.Nullable;
import org.apache.tephra.TransactionManager;
import org.apache.tephra.TransactionSystemClient;
import org.apache.tephra.runtime.TransactionInMemoryModule;
import org.apache.twill.discovery.Discoverable;
import org.apache.twill.discovery.DiscoveryService;
import org.apache.twill.discovery.DiscoveryServiceClient;
import org.apache.twill.filesystem.LocalLocationFactory;
import org.apache.twill.filesystem.Location;
import org.apache.twill.filesystem.LocationFactory;
import org.apache.twill.internal.Services;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.ClassRule;
import org.junit.rules.TemporaryFolder;

/**
 * Base class for unit-tests that require running of {@link DatasetService}
 */
public abstract class DatasetServiceTestBase {
  @ClassRule
  public static final TemporaryFolder TMP_FOLDER = new TemporaryFolder();

  protected static final HttpRequestConfig REQUEST_CONFIG = new DefaultHttpRequestConfig(false);

  protected static LocationFactory locationFactory;
  protected static NamespaceAdmin namespaceAdmin;
  protected static TransactionManager txManager;
  protected static RemoteDatasetFramework dsFramework;
  protected static InMemoryDatasetFramework inMemoryDatasetFramework;
  protected static DatasetInstanceService instanceService;
  protected static DatasetDefinitionRegistryFactory registryFactory;
  protected static Injector injector;
  protected static TransactionRunner transactionRunner;

  private static DiscoveryServiceClient discoveryServiceClient;
  private static DatasetOpExecutorService opExecutorService;
  private static DatasetService service;
  private static TokenManager tokenManager;
  protected static OwnerAdmin ownerAdmin;
  private static DatasetInstanceManager instanceManager;
  private static Supplier<DefaultDatasetTypeService> typeServiceSupplier;

  /**
   * Dataset modules used by the tests. They are registered in the system namespace, in the same
   * way as the default dataset modules.
   */
  protected static final Map<String, DatasetModule> FIXTURE_MODULES = ImmutableMap.of(
    "module1", new TestModule1(),
    "module2", new TestModule2());

  private int port = -1;

  protected static void initialize() throws Exception {
    locationFactory = new LocalLocationFactory(TMP_FOLDER.newFolder());
    initializeAndStartService(createCconf());
  }

  @AfterClass
  public static void tearDown() throws Exception {
    if (service != null && opExecutorService != null && txManager != null) {
      Services.chainStop(service, opExecutorService, txManager);
    }
    if (tokenManager != null) {
      tokenManager.stopAsync().awaitTerminated();
    }
    if (namespaceAdmin != null) {
      namespaceAdmin.delete(NamespaceId.DEFAULT);
    }
    if (locationFactory != null) {
      Locations.deleteQuietly(locationFactory.create(NamespaceId.DEFAULT.getNamespace()));
    }
  }

  protected static void initializeAndStartService(CConfiguration cConf) throws Exception {
    // TODO: this whole method is a mess. Streamline it!
    injector = Guice.createInjector(
      new ConfigModule(cConf),
      new IOModule(),
      RemoteAuthenticatorModules.getNoOpModule(),
      new InMemoryDiscoveryModule(),
      new NonCustomLocationUnitTestModule(),
      new NamespaceAdminTestModule(),
      new SystemDatasetRuntimeModule().getInMemoryModules(),
      new TransactionInMemoryModule(),
      new AuthorizationTestModule(),
      new StorageModule(),
      new AuthorizationEnforcementModule().getInMemoryModules(),
      new CoreSecurityRuntimeModule().getInMemoryModules(),
      new HttpServerSecurityModule(HttpServerSecurityModule.Profile.STRICT),
      new AuthenticationContextModules().getMasterModule(),
      new AbstractModule() {
        @Override
        protected void configure() {
          bind(MetricsCollectionService.class).to(NoOpMetricsCollectionService.class).in(Singleton.class);
          bind(DatasetDefinitionRegistryFactory.class)
            .to(DefaultDatasetDefinitionRegistryFactory.class).in(Scopes.SINGLETON);
          // through the injector, we only need RemoteDatasetFramework in these tests
          bind(RemoteDatasetFramework.class);
          bind(OwnerStore.class).to(InMemoryOwnerStore.class);
          bind(OwnerAdmin.class).to(DefaultOwnerAdmin.class);
        }
      });

    transactionRunner = injector.getInstance(TransactionRunner.class);
    tokenManager = injector.getInstance(TokenManager.class);
    tokenManager.startAsync().awaitRunning();
    discoveryServiceClient = injector.getInstance(DiscoveryServiceClient.class);
    dsFramework = injector.getInstance(RemoteDatasetFramework.class);
    // Tx Manager to support working with datasets
    txManager = injector.getInstance(TransactionManager.class);
    txManager.startAsync().awaitRunning();
    StructuredTableAdmin structuredTableAdmin = injector.getInstance(StructuredTableAdmin.class);
    StoreDefinition.createAllTables(structuredTableAdmin);

    SystemDatasetInstantiatorFactory datasetInstantiatorFactory =
      new SystemDatasetInstantiatorFactory(dsFramework);

    // the fixture modules are registered as system modules, together with the default modules
    Map<String, DatasetModule> defaultModules = new LinkedHashMap<>(
      injector.getInstance(Key.get(new TypeLiteral<Map<String, DatasetModule>>() { },
                                   Constants.Dataset.Manager.DefaultDatasetModules.class)));
    defaultModules.putAll(FIXTURE_MODULES);

    // ok to pass null, since the impersonator won't actually be called, if kerberos security is not enabled
    Impersonator impersonator = new DefaultImpersonator(cConf, null);
    DatasetAdminService datasetAdminService =
      new DatasetAdminService(dsFramework, cConf, datasetInstantiatorFactory, impersonator, defaultModules);
    InternalCallAuthorizer internalCallAuthorizer =
      injector.getInstance(InternalCallAuthorizer.class);
    ImmutableSet<HttpHandler> handlers =
      ImmutableSet.<HttpHandler>of(new DatasetAdminOpHTTPHandler(datasetAdminService, internalCallAuthorizer));
    CommonNettyHttpServiceFactory commonNettyHttpServiceFactory =
      injector.getInstance(CommonNettyHttpServiceFactory.class);
    DiscoveryService discoveryService = injector.getInstance(DiscoveryService.class);

    opExecutorService = new DatasetOpExecutorService(cConf, SConfiguration.create(),
                                                     discoveryService, commonNettyHttpServiceFactory,
                                                     ChannelAuthenticationMode.STRICT,
                                                     handlers);
    opExecutorService.startAsync().awaitRunning();

    ImmutableMap<String, DatasetModule> modules = ImmutableMap.<String, DatasetModule>builder()
      .putAll(defaultModules)
      .build();

    registryFactory = injector.getInstance(DatasetDefinitionRegistryFactory.class);
    inMemoryDatasetFramework = new InMemoryDatasetFramework(registryFactory, modules);

    namespaceAdmin = injector.getInstance(NamespaceAdmin.class);
    namespaceAdmin.create(NamespaceMeta.DEFAULT);
    ownerAdmin = injector.getInstance(OwnerAdmin.class);
    NamespaceQueryAdmin namespaceQueryAdmin = injector.getInstance(NamespaceQueryAdmin.class);
    DatasetTypeManager typeManager = new DatasetTypeManager(locationFactory, impersonator, transactionRunner);
    DatasetOpExecutor opExecutor = new InMemoryDatasetOpExecutor(dsFramework);
    instanceManager = new DatasetInstanceManager(transactionRunner);

    AccessEnforcer authEnforcer = injector.getInstance(AccessEnforcer.class);
    AuthenticationContext authenticationContext = injector.getInstance(AuthenticationContext.class);
    NamespacePathLocator namespacePathLocator = injector.getInstance(NamespacePathLocator.class);
    TransactionSystemClient txSystemClient = injector.getInstance(TransactionSystemClient.class);
    TransactionSystemClientService txSystemClientService =
      new DelegatingTransactionSystemClientService(txSystemClient);

    DatasetTypeService noAuthTypeService = new DefaultDatasetTypeService(
      typeManager, namespaceAdmin, cConf, txSystemClientService, transactionRunner, defaultModules);
    typeServiceSupplier = () -> new DefaultDatasetTypeService(
      typeManager, namespaceAdmin, cConf, new DelegatingTransactionSystemClientService(txSystemClient),
      transactionRunner, defaultModules);
    DatasetTypeService typeService = new AuthorizationDatasetTypeService(noAuthTypeService, authEnforcer,
                                                                         authenticationContext);

    instanceService = new DatasetInstanceService(typeService, noAuthTypeService,
                                                 instanceManager, opExecutor,
                                                 namespaceQueryAdmin, ownerAdmin, authEnforcer,
                                                 authenticationContext,
                                                 new NoOpMetadataServiceClient());

    ImpersonationCredentialIssuer impersonationCredentialIssuer =
        injector.getInstance(ImpersonationCredentialIssuer.class);
    InternalSystemContextRunner contextRunner =
        injector.getInstance(InternalSystemContextRunner.class);
    service = new DatasetService(cConf, SConfiguration.create(),
                                 discoveryService, discoveryServiceClient, commonNettyHttpServiceFactory,
                                 ChannelAuthenticationMode.STRICT,
                                 new HashSet<>(), typeService, instanceService,
                                 internalCallAuthorizer, impersonationCredentialIssuer,
                                 contextRunner);

    // Start dataset service, wait for it to be discoverable
    service.startAsync().awaitRunning();
    waitForService(Constants.Service.DATASET_EXECUTOR);
    waitForService(Constants.Service.DATASET_MANAGER);
    // this usually happens while creating a namespace, however not doing that in data fabric tests
    Locations.mkdirsIfNotExists(namespacePathLocator.get(NamespaceId.DEFAULT));
  }

  private static void waitForService(String service) {
    EndpointStrategy endpointStrategy = new RandomEndpointStrategy(() -> discoveryServiceClient.discover(service));
    Preconditions.checkNotNull(endpointStrategy.pick(5, TimeUnit.SECONDS),
                               "%s service is not up after 5 seconds", service);
  }

  @Nullable
  private synchronized Discoverable getDiscoverable() {
    Discoverable discoverable = new RandomEndpointStrategy(
      () -> discoveryServiceClient.discover(Constants.Service.DATASET_MANAGER))
      .pick(10, TimeUnit.SECONDS);

    Preconditions.checkNotNull(discoverable, "No endpoint discovered for service %s",
                               Constants.Service.DATASET_MANAGER);
    return discoverable;
  }

  protected static CConfiguration createCconf() throws IOException {
    CConfiguration cConf = CConfiguration.create();
    File dataDir = new File(TMP_FOLDER.newFolder(), "data");
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, dataDir.getAbsolutePath());
    if (!DirUtils.mkdirs(dataDir)) {
      throw new RuntimeException(String.format("Could not create DatasetFramework output dir %s", dataDir));
    }
    cConf.set(Constants.Dataset.Manager.OUTPUT_DIR, dataDir.getAbsolutePath());
    cConf.set(Constants.Service.MASTER_SERVICES_BIND_ADDRESS, "localhost");
    cConf.setBoolean(Constants.Dangerous.UNRECOVERABLE_RESET, true);
    return cConf;
  }

  protected URL getUrl(String path) throws MalformedURLException {
    return getUrl(NamespaceId.DEFAULT.getNamespace(), path);
  }

  protected URL getUrl(String namespace, String path) throws MalformedURLException {
    return URIScheme.createURI(getDiscoverable(), "%s/namespaces/%s%s",
                               Constants.Gateway.API_VERSION_3_TOKEN, namespace, path).toURL();
  }

  /**
   * Creates a new, not yet started, instance of the dataset type service that operates on the same store as
   * the running dataset service.
   */
  protected static DefaultDatasetTypeService createTypeService() {
    return typeServiceSupplier.get();
  }

  /**
   * Writes the given dataset module directly to the dataset type store of the given namespace,
   * without going through the dataset service.
   */
  protected static void writeModule(NamespaceId namespaceId, DatasetModuleMeta moduleMeta) {
    TransactionRunners.run(transactionRunner, context -> {
      DatasetTypeTable.create(context).writeModule(namespaceId, moduleMeta);
    });
  }

  /**
   * Writes the given dataset specification directly to the dataset instance store of the given
   * namespace, without going through the dataset service.
   */
  protected static void writeInstance(NamespaceId namespaceId, DatasetSpecification spec) {
    instanceManager.add(namespaceId, spec);
  }

  /**
   * Creates an empty file to be used as the jar location of a dataset module.
   */
  protected static Location createModuleJar(String moduleName) throws IOException {
    Location jar = locationFactory.create(moduleName).append(moduleName + ".jar");
    Locations.mkdirsIfNotExists(Locations.getParent(jar));
    Assert.assertTrue(jar.createNew());
    return jar;
  }

  protected ObjectResponse<List<DatasetModuleMeta>> getModules() throws IOException {
    return getModules(NamespaceId.DEFAULT);
  }

  protected ObjectResponse<List<DatasetModuleMeta>> getModules(NamespaceId namespace) throws IOException {
    return ObjectResponse.fromJsonBody(makeModulesRequest(namespace),
                                       new TypeToken<List<DatasetModuleMeta>>() { }.getType());
  }

  protected HttpResponse makeModulesRequest(NamespaceId namespaceId) throws IOException {
    HttpRequest request = HttpRequest.get(getUrl(namespaceId.getEntityName(), "/data/modules")).build();
    return HttpRequests.execute(request, REQUEST_CONFIG);
  }

  protected HttpResponse deleteModule(String moduleName) throws Exception {
    return deleteModule(NamespaceId.DEFAULT.datasetModule(moduleName));
  }

  protected HttpResponse deleteModule(DatasetModuleId module) throws Exception {
    return HttpRequests.execute(
      HttpRequest.delete(getUrl(module.getNamespace(), "/data/modules/" + module.getEntityName())).build(),
      REQUEST_CONFIG);
  }

  protected HttpResponse deleteModules() throws IOException {
    return deleteModules(NamespaceId.DEFAULT);
  }

  protected HttpResponse deleteModules(NamespaceId namespace) throws IOException {
    return HttpRequests.execute(HttpRequest.delete(getUrl(namespace.getEntityName(), "/data/modules/")).build(),
                                REQUEST_CONFIG);
  }

  protected void assertNamespaceNotFound(HttpResponse response, NamespaceId namespaceId) {
    Assert.assertEquals(HttpURLConnection.HTTP_NOT_FOUND, response.getResponseCode());
    Assert.assertTrue(response.getResponseBodyAsString().contains(namespaceId.toString()));
  }
}
