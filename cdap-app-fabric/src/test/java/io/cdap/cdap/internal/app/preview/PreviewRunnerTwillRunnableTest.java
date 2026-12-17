/*
 * Copyright © 2020 Cask Data, Inc.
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

import com.google.gson.Gson;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.name.Names;
import io.cdap.cdap.api.auditlogging.AuditLogWriter;
import io.cdap.cdap.api.dataset.DatasetProperties;
import io.cdap.cdap.api.service.ServiceUnavailableException;
import io.cdap.cdap.app.preview.DefaultPreviewRunnerManager;
import io.cdap.cdap.app.preview.PreviewRunner;
import io.cdap.cdap.app.preview.PreviewRunnerManager;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.discovery.URIScheme;
import io.cdap.cdap.common.http.CommonNettyHttpServiceBuilder;
import io.cdap.cdap.common.http.CommonNettyHttpServiceFactory;
import io.cdap.cdap.common.http.DefaultHttpRequestConfig;
import io.cdap.cdap.common.internal.remote.InternalAuthenticator;
import io.cdap.cdap.common.internal.remote.NoOpInternalAuthenticator;
import io.cdap.cdap.common.internal.remote.RemoteClient;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.logging.ComponentLoggingContext;
import io.cdap.cdap.common.logging.ServiceLoggingContext;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.common.namespace.NamespaceAdmin;
import io.cdap.cdap.common.security.auth.ChannelAuthenticationMode;
import io.cdap.cdap.common.security.auth.InternalCallAuthorizer;
import io.cdap.cdap.common.security.auth.ServiceEndpointAuthPolicy;
import io.cdap.cdap.common.security.auth.SidecarWorkerRoleTokenSupplier;
import io.cdap.cdap.common.service.ServiceDiscoverable;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.data2.datafabric.dataset.service.DatasetService;
import io.cdap.cdap.data2.datafabric.dataset.service.executor.DatasetOpExecutorService;
import io.cdap.cdap.data2.dataset2.DatasetFramework;
import io.cdap.cdap.data2.dataset2.lib.table.leveldb.LevelDBTableService;
import io.cdap.cdap.features.Feature;
import io.cdap.cdap.internal.app.runtime.distributed.MockMasterEnvironment;
import io.cdap.cdap.internal.app.runtime.k8s.PreviewRequestPollerInfo;
import io.cdap.cdap.master.environment.MasterEnvironments;
import io.cdap.cdap.proto.NamespaceMeta;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.proto.id.DatasetId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.auth.MessagingAuditLogWriter;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.spi.data.StructuredTableAdmin;
import io.cdap.cdap.store.StoreDefinition;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.net.InetSocketAddress;
import java.net.URL;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.ws.rs.GET;
import javax.ws.rs.POST;
import javax.ws.rs.PUT;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import org.apache.hadoop.conf.Configuration;
import org.apache.twill.discovery.DiscoveryService;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Unit test for {@link PreviewRunnerTwillRunnable}.
 */
public class PreviewRunnerTwillRunnableTest {

  private static final Gson GSON = new Gson();

  @Rule
  public final TemporaryFolder tmpFolder = new TemporaryFolder();

  @Test
  public void testNoSQLInjector() {
    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.Dataset.DATA_STORAGE_IMPLEMENTATION, Constants.Dataset.DATA_STORAGE_NOSQL);
    Injector injector = PreviewRunnerTwillRunnable.createInjector(cConf, new Configuration(),
                                                                  new PreviewRequestPollerInfo(0, "testuid", null));
    DefaultPreviewRunnerManager defaultPreviewRunnerManager = (DefaultPreviewRunnerManager) injector
      .getInstance(PreviewRunnerManager.class);
    Injector previewInjector = defaultPreviewRunnerManager.createPreviewInjector();
    previewInjector.getInstance(PreviewRunner.class);
  }

  @Test
  public void testPostgresQLInjector() {
    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.Dataset.DATA_STORAGE_IMPLEMENTATION, Constants.Dataset.DATA_STORAGE_SQL);
    Injector injector = PreviewRunnerTwillRunnable.createInjector(cConf, new Configuration(),
                                                                  new PreviewRequestPollerInfo(0, "testuid", null));
    DefaultPreviewRunnerManager defaultPreviewRunnerManager = (DefaultPreviewRunnerManager) injector
      .getInstance(PreviewRunnerManager.class);
    Injector previewInjector = defaultPreviewRunnerManager.createPreviewInjector();
    previewInjector.getInstance(PreviewRunner.class);
  }

  @Test
  public void testIsAllowedServiceLoggingContext() {
    Assert.assertTrue(PreviewRunnerTwillRunnable.isAllowedServiceLoggingContext(
        new ServiceLoggingContext(NamespaceId.SYSTEM.getNamespace(),
            Constants.Logging.COMPONENT_NAME, PreviewRunnerTwillApplication.NAME)));
    Assert.assertTrue(PreviewRunnerTwillRunnable.isAllowedServiceLoggingContext(
        new ServiceLoggingContext(NamespaceId.SYSTEM.getNamespace(),
            Constants.Logging.COMPONENT_NAME, Constants.Service.PREVIEW_HTTP)));
    Assert.assertFalse(PreviewRunnerTwillRunnable.isAllowedServiceLoggingContext(
        new ServiceLoggingContext("userns",
            Constants.Logging.COMPONENT_NAME, PreviewRunnerTwillApplication.NAME)));
    Assert.assertFalse(PreviewRunnerTwillRunnable.isAllowedServiceLoggingContext(
        new ServiceLoggingContext(NamespaceId.SYSTEM.getNamespace(),
            Constants.Logging.COMPONENT_NAME, Constants.Service.APP_FABRIC_HTTP)));
    Assert.assertFalse(PreviewRunnerTwillRunnable.isAllowedServiceLoggingContext(
        new ComponentLoggingContext(NamespaceId.SYSTEM.getNamespace(),
            Constants.Logging.COMPONENT_NAME) {
        }));
    Assert.assertFalse(PreviewRunnerTwillRunnable.isAllowedServiceLoggingContext(null));
  }

  /**
   * Verifies that the production {@link PreviewRunnerTwillRunnable#createInjector} factory under
   * {@code security.enabled=true} and {@code security.internal.auth.enabled=true} remains strictly
   * secret-less (no {@link TokenManager} or {@code SYSTEM} authenticator bindings), does not bind
   * {@link MessagingAuditLogWriter}, and keeps loopback-local dataset authentication modes.
   */
  @Test
  public void testSecuredInjectorHasNoTokenManagerOrSystemAuthenticator() {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.KERBEROS_ENABLED, false);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.setBoolean("feature." + Feature.DATAPLANE_AUDIT_LOGGING.getFeatureFlagString(), true);
    MasterEnvironments.setMasterEnvironment(new MockMasterEnvironment());
    try {
      Injector injector = PreviewRunnerTwillRunnable.createInjector(
          cConf, new Configuration(), new PreviewRequestPollerInfo(0, "testuid", null));
      Assert.assertNotNull(injector.getInstance(InternalCallAuthorizer.class));
      Assert.assertNull("PreviewRunner pod injector must not bind TokenManager",
          injector.getExistingBinding(Key.get(TokenManager.class)));
      Assert.assertFalse("PreviewRunner pod injector must not expose TokenManager",
          injector.getAllBindings().containsKey(Key.get(TokenManager.class)));
      Key<InternalAuthenticator> systemAuthKey = Key.get(InternalAuthenticator.class,
          Names.named(Constants.Security.Authentication.SYSTEM_INTERNAL_AUTHENTICATOR));
      Assert.assertNull("PreviewRunner pod injector must not bind system InternalAuthenticator",
          injector.getExistingBinding(systemAuthKey));
      Assert.assertFalse("PreviewRunner pod injector must not bind MessagingAuditLogWriter",
          injector.getInstance(AuditLogWriter.class) instanceof MessagingAuditLogWriter);
      Assert.assertEquals(ChannelAuthenticationMode.LOOPBACK_LOCAL,
          injector.getInstance(Key.get(ChannelAuthenticationMode.class,
              Names.named(Constants.Service.DATASET_MANAGER))));
      Assert.assertEquals(ChannelAuthenticationMode.LOOPBACK_LOCAL,
          injector.getInstance(Key.get(ChannelAuthenticationMode.class,
              Names.named(Constants.Service.DATASET_EXECUTOR))));

      DefaultPreviewRunnerManager runnerManager =
          (DefaultPreviewRunnerManager) injector.getInstance(PreviewRunnerManager.class);
      Injector previewInjector = runnerManager.createPreviewInjector();
      Assert.assertNotNull(previewInjector.getInstance(CommonNettyHttpServiceFactory.class));
      Assert.assertNotNull(previewInjector.getInstance(PreviewRunner.class));
      Assert.assertNull("Preview runner child injector must not bind system InternalAuthenticator",
          previewInjector.getExistingBinding(systemAuthKey));
      Assert.assertFalse("Preview runner child injector must not bind MessagingAuditLogWriter",
          previewInjector.getInstance(AuditLogWriter.class) instanceof MessagingAuditLogWriter);
      Assert.assertEquals(ChannelAuthenticationMode.LOOPBACK_LOCAL,
          previewInjector.getInstance(Key.get(ChannelAuthenticationMode.class,
              Names.named(Constants.Service.DATASET_MANAGER))));
      Assert.assertEquals(ChannelAuthenticationMode.LOOPBACK_LOCAL,
          previewInjector.getInstance(Key.get(ChannelAuthenticationMode.class,
              Names.named(Constants.Service.DATASET_EXECUTOR))));
    } finally {
      MasterEnvironments.setMasterEnvironment(null);
    }
  }

  /**
   * Verifies that inside {@link DefaultPreviewRunnerManager#createPreviewInjector()} when
   * {@code internal.router.client.enabled=true}, {@code dataset.service} and
   * {@code dataset.executor} bypass the internal router and stay pinned to preview-local
   * discovery (even before local registration), while master-bound services and the outer
   * injector's {@code dataset.service} client continue routing via {@code internal.router}.
   */
  @Test
  public void testInternalRouterBypassesPreviewLocalDatasetServices() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, tmpFolder.newFolder("local-data").getAbsolutePath());
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.KERBEROS_ENABLED, false);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.setBoolean(Constants.InternalRouter.SERVER_ENABLED, true);
    cConf.setBoolean(Constants.InternalRouter.CLIENT_ENABLED, true);

    MockMasterEnvironment masterEnv = new MockMasterEnvironment();
    DiscoveryService masterDiscovery = masterEnv.getDiscoveryServiceSupplier().get();
    masterDiscovery.register(URIScheme.HTTP.createDiscoverable(
        Constants.Service.INTERNAL_ROUTER, new InetSocketAddress("127.0.0.1", 19000)));
    masterDiscovery.register(URIScheme.HTTP.createDiscoverable(
        Constants.Service.DATASET_MANAGER, new InetSocketAddress("127.0.0.1", 19001)));
    masterDiscovery.register(URIScheme.HTTP.createDiscoverable(
        Constants.Service.DATASET_EXECUTOR, new InetSocketAddress("127.0.0.1", 19002)));

    MasterEnvironments.setMasterEnvironment(masterEnv);
    try {
      Injector outerInjector = PreviewRunnerTwillRunnable.createInjector(
          cConf, new Configuration(), new PreviewRequestPollerInfo(0, "testuid", null));

      // Outer injector (used by actualDatasetFramework) must still route dataset.service via
      // internal.router to reach Master DatasetService.
      RemoteClientFactory outerFactory = outerInjector.getInstance(RemoteClientFactory.class);
      URL outerDatasetUrl = outerFactory.createRemoteClient(
          Constants.Service.DATASET_MANAGER, new DefaultHttpRequestConfig(false),
          Constants.Gateway.API_VERSION_3).resolve("namespaces/default/data/datasets/real_ds");
      Assert.assertEquals(19000, outerDatasetUrl.getPort());
      Assert.assertEquals(
          "/v3Internal/router/services/dataset.service/v3/namespaces/default/data/datasets/real_ds",
          outerDatasetUrl.getPath());

      DefaultPreviewRunnerManager runnerManager =
          (DefaultPreviewRunnerManager) outerInjector.getInstance(PreviewRunnerManager.class);
      Injector previewInjector = runnerManager.createPreviewInjector();
      RemoteClientFactory previewFactory = previewInjector.getInstance(RemoteClientFactory.class);

      // Before local dataset services register, preview's dataset.service and dataset.executor
      // clients must not fall back to Master discovery or route through internal.router.
      RemoteClient localDatasetClient = previewFactory.createRemoteClient(
          Constants.Service.DATASET_MANAGER, new DefaultHttpRequestConfig(false),
          Constants.Gateway.API_VERSION_3);
      RemoteClient localExecutorClient = previewFactory.createRemoteClient(
          Constants.Service.DATASET_EXECUTOR, new DefaultHttpRequestConfig(false),
          Constants.Gateway.API_VERSION_3, new NoOpInternalAuthenticator());
      try {
        localDatasetClient.resolve("namespaces/default/data/datasets/preview_ds");
        Assert.fail("Expected ServiceUnavailableException before local dataset.service registers");
      } catch (ServiceUnavailableException expected) {
        // expected
      }
      try {
        localExecutorClient.resolve("namespaces/default/data/datasets/preview_ds/admin/create");
        Assert.fail(
            "Expected ServiceUnavailableException before local dataset.executor registers");
      } catch (ServiceUnavailableException expected) {
        // expected
      }

      // Master-bound calls from the preview injector must continue routing via internal.router.
      URL appFabricUrl = previewFactory.createRemoteClient(
          Constants.Service.APP_FABRIC_HTTP, new DefaultHttpRequestConfig(false),
          Constants.Gateway.API_VERSION_3).resolve("namespaces/default/preferences");
      Assert.assertEquals(19000, appFabricUrl.getPort());
      Assert.assertEquals(
          "/v3Internal/router/services/appfabric/v3/namespaces/default/preferences",
          appFabricUrl.getPath());

      String studioService = ServiceDiscoverable.getName(
          "system", "pipeline", ProgramType.SERVICE, "studio");
      URL studioUrl = previewFactory.createRemoteClient(
          studioService, new DefaultHttpRequestConfig(false), "/methods/v1")
          .resolve("contexts/default/connections/gcs");
      Assert.assertEquals(19000, studioUrl.getPort());
      Assert.assertEquals(
          "/v3Internal/router/services/" + studioService
              + "/methods/v1/contexts/default/connections/gcs",
          studioUrl.getPath());

      // Once local dataset services register in PreviewDiscoveryService, the previously
      // constructed clients must resolve directly to those local loopback ports.
      DiscoveryService previewDiscovery = previewInjector.getInstance(DiscoveryService.class);
      previewDiscovery.register(URIScheme.HTTP.createDiscoverable(
          Constants.Service.DATASET_MANAGER, new InetSocketAddress("127.0.0.1", 19101)));
      previewDiscovery.register(URIScheme.HTTP.createDiscoverable(
          Constants.Service.DATASET_EXECUTOR, new InetSocketAddress("127.0.0.1", 19102)));

      URL resolvedLocalDataset =
          localDatasetClient.resolve("namespaces/default/data/datasets/preview_ds");
      Assert.assertEquals(19101, resolvedLocalDataset.getPort());
      Assert.assertEquals("/v3/namespaces/default/data/datasets/preview_ds",
          resolvedLocalDataset.getPath());

      URL resolvedLocalExecutor =
          localExecutorClient.resolve("namespaces/default/data/datasets/preview_ds/admin/create");
      Assert.assertEquals(19102, resolvedLocalExecutor.getPort());
      Assert.assertEquals("/v3/namespaces/default/data/datasets/preview_ds/admin/create",
          resolvedLocalExecutor.getPath());
    } finally {
      MasterEnvironments.setMasterEnvironment(null);
    }
  }

  /**
   * End-to-end verification that creating a new dataset through {@link DatasetFramework} inside
   * the preview runner injector with {@code internal.router.client.enabled=true} executes against
   * the preview pod's loopback {@link DatasetService} and {@link DatasetOpExecutorService} without
   * sending dataset writes or executor RPCs to the master internal router.
   */
  @Test
  public void testPreviewDatasetCreationStaysLocalWhenInternalRouterEnabled() throws Exception {
    RecordingMasterInternalRouterHandler routerHandler = new RecordingMasterInternalRouterHandler();
    NettyHttpService masterRouter = new CommonNettyHttpServiceBuilder(
        CConfiguration.create(), "test-master-internal-router",
        new NoOpMetricsCollectionService(), ChannelAuthenticationMode.LOOPBACK_LOCAL,
        new ServiceEndpointAuthPolicy(), null, auditLogContexts -> { })
        .setHost("127.0.0.1")
        .setHttpHandlers(routerHandler)
        .build();
    NettyHttpService stubSidecar = new CommonNettyHttpServiceBuilder(
        CConfiguration.create(), "test-worker-sidecar",
        new NoOpMetricsCollectionService(), ChannelAuthenticationMode.LOOPBACK_LOCAL,
        new ServiceEndpointAuthPolicy(), null, auditLogContexts -> { })
        .setHost("127.0.0.1")
        .setHttpHandlers(new StubRoleTokenSidecarHandler())
        .build();

    masterRouter.start();
    stubSidecar.start();

    DatasetOpExecutorService dsOpExecService = null;
    DatasetService datasetService = null;
    LevelDBTableService levelDBTableService = null;
    MockMasterEnvironment masterEnv = new MockMasterEnvironment();
    masterEnv.getDiscoveryServiceSupplier().get().register(
        URIScheme.createDiscoverable(Constants.Service.INTERNAL_ROUTER, masterRouter));

    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, tmpFolder.newFolder("e2e-preview").getAbsolutePath());
    cConf.set(Constants.Dataset.DATA_STORAGE_IMPLEMENTATION, Constants.Dataset.DATA_STORAGE_NOSQL);
    cConf.setInt(Constants.ArtifactLocalizer.PORT, stubSidecar.getBindAddress().getPort());
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.KERBEROS_ENABLED, false);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.setBoolean(Constants.InternalRouter.SERVER_ENABLED, true);
    cConf.setBoolean(Constants.InternalRouter.CLIENT_ENABLED, true);

    String prevUserId = SecurityRequestContext.getUserId();
    Credential prevCredential = SecurityRequestContext.getUserCredential();
    MasterEnvironments.setMasterEnvironment(masterEnv);
    try {
      Injector outerInjector = PreviewRunnerTwillRunnable.createInjector(
          cConf, new Configuration(), new PreviewRequestPollerInfo(0, "testuid", null));
      DefaultPreviewRunnerManager runnerManager =
          (DefaultPreviewRunnerManager) outerInjector.getInstance(PreviewRunnerManager.class);
      Injector previewInjector = runnerManager.createPreviewInjector();

      levelDBTableService = previewInjector.getInstance(LevelDBTableService.class);
      StoreDefinition.createAllTables(previewInjector.getInstance(StructuredTableAdmin.class));

      dsOpExecService = previewInjector.getInstance(DatasetOpExecutorService.class);
      datasetService = previewInjector.getInstance(DatasetService.class);
      Services.startAndWait(dsOpExecService);
      Services.startAndWait(datasetService);

      // DatasetService announces itself asynchronously after notifyStarted(); wait for local
      // registration before issuing dataset requests.
      RemoteClient localProbe = previewInjector.getInstance(RemoteClientFactory.class)
          .createRemoteClient(Constants.Service.DATASET_MANAGER,
              new DefaultHttpRequestConfig(false), Constants.Gateway.API_VERSION_3);
      long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (true) {
        try {
          localProbe.resolve("namespaces/default/data/datasets");
          break;
        } catch (ServiceUnavailableException e) {
          if (System.nanoTime() >= deadlineNanos) {
            throw e;
          }
          Thread.sleep(50);
        }
      }

      previewInjector.getInstance(NamespaceAdmin.class).create(NamespaceMeta.DEFAULT);

      // Simulate an active preview request carrying a worker-wrapped user credential.
      SecurityRequestContext.setUserId("alice");
      SecurityRequestContext.setUserCredential(
          new Credential("w1:PR:test-wrapped", Credential.CredentialType.EXTERNAL_ENCRYPTED));

      DatasetFramework previewDatasetFramework =
          previewInjector.getInstance(DatasetFramework.class);
      DatasetId externalDatasetId = NamespaceId.DEFAULT.dataset("preview_external_ds");

      // Existence check must query Master via internal.router (returns 404) and then local
      // loopback DatasetService (also 404).
      Assert.assertFalse(previewDatasetFramework.hasInstance(externalDatasetId));
      Assert.assertTrue("Expected actualDatasetFramework GET to route through internal.router",
          routerHandler.getDatasetGetCount() >= 1);

      // Creating the dataset must stay strictly inside local loopback DatasetService +
      // DatasetOpExecutorService and never send PUT or dataset.executor calls to internal.router.
      previewDatasetFramework.addInstance(
          "externalDataset", externalDatasetId, DatasetProperties.EMPTY, null);

      Assert.assertTrue(previewDatasetFramework.hasInstance(externalDatasetId));
      Assert.assertEquals("Preview dataset PUT must not route to master internal.router",
          0, routerHandler.getDatasetPutCount());
      Assert.assertEquals("Preview dataset.executor RPC must not route to master internal.router",
          0, routerHandler.getDatasetExecutorCount());
    } finally {
      SecurityRequestContext.setUserId(prevUserId);
      SecurityRequestContext.setUserCredential(prevCredential);
      MasterEnvironments.setMasterEnvironment(null);
      if (datasetService != null) {
        Services.stopAndWait(datasetService);
      }
      if (dsOpExecService != null) {
        Services.stopAndWait(dsOpExecService);
      }
      if (levelDBTableService != null) {
        levelDBTableService.close();
      }
      stubSidecar.stop();
      masterRouter.stop();
    }
  }

  /**
   * Stub internal router emulating Master rejecting preview-runner dataset mutations and
   * {@code dataset.executor} traffic with HTTP 403 Forbidden while answering dataset GETs with 404.
   */
  @Path(Constants.Gateway.INTERNAL_API_VERSION_3 + "/router/services")
  public static final class RecordingMasterInternalRouterHandler extends AbstractHttpHandler {

    private final AtomicInteger datasetGetCount = new AtomicInteger();
    private final AtomicInteger datasetPutCount = new AtomicInteger();
    private final AtomicInteger datasetExecutorCount = new AtomicInteger();

    @GET
    @Path("/dataset.service/v3/namespaces/{ns}/data/datasets/{name}")
    public void getDataset(HttpRequest request, HttpResponder responder,
        @PathParam("ns") String namespace, @PathParam("name") String name) {
      datasetGetCount.incrementAndGet();
      responder.sendString(HttpResponseStatus.NOT_FOUND, "Dataset not found");
    }

    @PUT
    @Path("/dataset.service/v3/namespaces/{ns}/data/datasets/{name}")
    public void putDataset(FullHttpRequest request, HttpResponder responder,
        @PathParam("ns") String namespace, @PathParam("name") String name) {
      datasetPutCount.incrementAndGet();
      responder.sendString(HttpResponseStatus.FORBIDDEN, "Forbidden");
    }

    @POST
    @Path("/dataset.executor/**")
    public void postDatasetExecutor(FullHttpRequest request, HttpResponder responder) {
      datasetExecutorCount.incrementAndGet();
      responder.sendString(HttpResponseStatus.FORBIDDEN, "Forbidden");
    }

    int getDatasetGetCount() {
      return datasetGetCount.get();
    }

    int getDatasetPutCount() {
      return datasetPutCount.get();
    }

    int getDatasetExecutorCount() {
      return datasetExecutorCount.get();
    }
  }

  /**
   * Stub loopback sidecar serving a short-lived worker role token payload for
   * {@link SidecarWorkerRoleTokenSupplier}.
   */
  @Path(Constants.Gateway.INTERNAL_API_VERSION_3 + "/sidecar")
  public static final class StubRoleTokenSidecarHandler extends AbstractHttpHandler {

    @GET
    @Path("/role-token")
    public void getRoleToken(HttpRequest request, HttpResponder responder) {
      SidecarWorkerRoleTokenSupplier.RoleTokenPayload payload =
          new SidecarWorkerRoleTokenSupplier.RoleTokenPayload(
              "preview-runner", "test-preview-role-token",
              System.currentTimeMillis() + TimeUnit.MINUTES.toMillis(5));
      responder.sendJson(HttpResponseStatus.OK, GSON.toJson(payload));
    }
  }
}
