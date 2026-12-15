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

package io.cdap.cdap.internal.app.worker;

import com.google.inject.Guice;
import io.cdap.cdap.api.annotation.Category;
import io.cdap.cdap.api.annotation.Description;
import io.cdap.cdap.api.annotation.Macro;
import io.cdap.cdap.api.annotation.Metadata;
import io.cdap.cdap.api.annotation.MetadataProperty;
import io.cdap.cdap.api.annotation.Name;
import io.cdap.cdap.api.annotation.Plugin;
import io.cdap.cdap.api.annotation.Requirements;
import io.cdap.cdap.api.plugin.PluginConfig;
import io.cdap.cdap.api.service.worker.RunnableTaskContext;
import io.cdap.cdap.api.service.worker.RunnableTaskRequest;
import io.cdap.cdap.app.program.ManifestFields;
import io.cdap.cdap.common.InvalidArtifactException;
import io.cdap.cdap.common.ServiceException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.discovery.URIScheme;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.http.CommonNettyHttpServiceBuilder;
import io.cdap.cdap.common.id.Id;
import io.cdap.cdap.common.internal.remote.DefaultInternalAuthenticator;
import io.cdap.cdap.common.internal.remote.DefaultRemoteTaskExecutorFactory;
import io.cdap.cdap.common.internal.remote.RemoteClient;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.internal.remote.RemoteTaskExecutor;
import io.cdap.cdap.common.internal.remote.RemoteTaskExecutorFactory;
import io.cdap.cdap.common.internal.remote.TaskWorkerHttpHandlerInternal;
import io.cdap.cdap.common.io.Locations;
import io.cdap.cdap.common.lang.jar.BundleJarUtil;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.common.namespace.InMemoryNamespaceAdmin;
import io.cdap.cdap.common.namespace.NamespaceAdmin;
import io.cdap.cdap.common.namespace.NamespacePathLocator;
import io.cdap.cdap.common.security.auth.ChannelAuthenticationMode;
import io.cdap.cdap.common.security.auth.ServiceEndpointAuthPolicy;
import io.cdap.cdap.common.test.AppJarHelper;
import io.cdap.cdap.common.test.PluginJarHelper;
import io.cdap.cdap.gateway.handlers.ArtifactHttpHandlerInternal;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactClassLoaderFactory;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactClassesWithMetadata;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactDescriptor;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactInspectionCodec;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactInspectionRequest;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactInspector;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactRepository;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactStore;
import io.cdap.cdap.internal.app.runtime.artifact.DefaultArtifactInspector;
import io.cdap.cdap.internal.app.runtime.artifact.DefaultArtifactRepository;
import io.cdap.cdap.internal.app.runtime.artifact.app.inspection.InspectionApp;
import io.cdap.cdap.internal.app.runtime.artifact.app.plugin.PluginTestApp;
import io.cdap.cdap.internal.app.runtime.artifact.app.plugin.PluginTestRunnable;
import io.cdap.cdap.internal.app.worker.sidecar.ArtifactLocalizer;
import io.cdap.cdap.internal.app.worker.sidecar.ArtifactLocalizerClient;
import io.cdap.cdap.internal.app.worker.sidecar.ArtifactLocalizerHttpHandlerInternal;
import io.cdap.cdap.proto.NamespaceMeta;
import io.cdap.cdap.proto.id.ArtifactId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.security.auth.context.AuthenticationTestContext;
import io.cdap.cdap.security.impersonation.DefaultImpersonator;
import io.cdap.cdap.security.impersonation.EntityImpersonator;
import io.cdap.cdap.security.impersonation.Impersonator;
import io.cdap.common.http.HttpMethod;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpRequestConfig;
import io.cdap.common.http.HttpRequests;
import io.cdap.common.http.HttpResponse;
import io.cdap.http.ChannelPipelineModifier;
import io.cdap.http.NettyHttpService;
import io.netty.channel.ChannelPipeline;
import io.netty.handler.codec.http.HttpContentDecompressor;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.SocketTimeoutException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.jar.Manifest;
import javax.annotation.Nullable;
import org.apache.hadoop.conf.Configuration;
import org.apache.twill.discovery.InMemoryDiscoveryService;
import org.apache.twill.filesystem.LocalLocationFactory;
import org.apache.twill.filesystem.Location;
import org.apache.twill.filesystem.LocationFactory;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Mockito;

/**
 * Unit and end-to-end tests for {@link ArtifactInspectionTask} and staged artifact transport.
 */
public class ArtifactInspectionTaskTest {

  @ClassRule
  public static final TemporaryFolder TEMP_FOLDER = new TemporaryFolder();

  private static CConfiguration cConf;
  private static Impersonator impersonator;
  private static LocationFactory locationFactory;
  private static ArtifactStore artifactStore;
  private static ArtifactLocalizer mockLocalizer;
  private static InMemoryDiscoveryService discoveryService;
  private static NettyHttpService httpService;
  private static DefaultArtifactInspector localInspector;

  /**
   * Test plugin with metadata, requirements, category, macro, and nullable config fields.
   */
  @Plugin(type = "testType")
  @Name("annotatedPlugin")
  @Category("transform")
  @Description("Plugin inspected in task worker")
  @Requirements(datasetTypes = {"table"}, capabilities = {"cdc"})
  @Metadata(
      tags = {"tagA", "tagB"},
      properties = {@MetadataProperty(key = "propKey", value = "propVal")}
  )
  public static class WorkerInspectedPlugin extends PluginTestRunnable {

    private final WorkerPluginConfig config;

    public WorkerInspectedPlugin(WorkerPluginConfig config) {
      this.config = config;
    }

    @Override
    public void run() {
    }

    /**
     * Config for {@link WorkerInspectedPlugin}.
     */
    public static class WorkerPluginConfig extends PluginConfig {
      @Macro
      @Description("Required string field")
      private String requiredField;

      @Nullable
      @Name("optional_name")
      private Integer optionalField;
    }
  }

  @BeforeClass
  public static void setUpClass() throws Exception {
    cConf = CConfiguration.create();
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, TEMP_FOLDER.newFolder().getAbsolutePath());
    cConf.setInt(Constants.TaskWorker.CONTAINER_KILL_AFTER_REQUEST_COUNT, 0);
    impersonator = new DefaultImpersonator(cConf, null);

    locationFactory = new LocalLocationFactory(TEMP_FOLDER.newFolder());
    NamespacePathLocator pathLocator = new NamespacePathLocator() {
      @Override
      public Location get(NamespaceId namespace) throws IOException {
        return locationFactory.create("namespaces").append(namespace.getNamespace());
      }

      @Override
      public Location get(NamespaceMeta namespaceMeta) throws IOException {
        return get(namespaceMeta.getNamespaceId());
      }
    };
    artifactStore = new ArtifactStore(cConf, pathLocator, locationFactory, impersonator, null);

    NamespaceAdmin namespaceAdmin = new InMemoryNamespaceAdmin();
    namespaceAdmin.create(NamespaceMeta.SYSTEM);
    namespaceAdmin.create(NamespaceMeta.DEFAULT);

    ArtifactRepository mockRepo = Mockito.mock(ArtifactRepository.class);
    mockLocalizer = Mockito.mock(ArtifactLocalizer.class);
    discoveryService = new InMemoryDiscoveryService();

    httpService = new CommonNettyHttpServiceBuilder(
        cConf, "test-artifact-inspection", new NoOpMetricsCollectionService(),
        ChannelAuthenticationMode.STRICT, new ServiceEndpointAuthPolicy(),
        null, auditLogContexts -> { })
        .setHttpHandlers(
            new TaskWorkerHttpHandlerInternal(cConf, discoveryService, discoveryService,
                className -> { }, new NoOpMetricsCollectionService(),
                request -> HttpResponseStatus.OK),
            new ArtifactHttpHandlerInternal(mockRepo, namespaceAdmin, artifactStore),
            new ArtifactLocalizerHttpHandlerInternal(mockLocalizer)
        )
        .setChannelPipelineModifier(new ChannelPipelineModifier() {
          @Override
          public void modify(ChannelPipeline pipeline) {
            pipeline.addAfter("compressor", "decompressor", new HttpContentDecompressor());
          }
        })
        .build();
    httpService.start();

    cConf.setInt(Constants.ArtifactLocalizer.PORT, httpService.getBindAddress().getPort());
    discoveryService.register(
        URIScheme.createDiscoverable(Constants.Service.APP_FABRIC_HTTP, httpService));
    discoveryService.register(
        URIScheme.createDiscoverable(Constants.Service.TASK_WORKER, httpService));

    localInspector = new DefaultArtifactInspector(
        cConf, new ArtifactClassLoaderFactory(cConf, null), impersonator);
  }

  @AfterClass
  public static void tearDownClass() throws Exception {
    if (httpService != null) {
      httpService.stop();
    }
  }

  @Test
  public void testInspectApplicationEndToEnd() throws Exception {
    Manifest manifest = new Manifest();
    manifest.getMainAttributes().put(
        ManifestFields.EXPORT_PACKAGE, InspectionApp.class.getPackage().getName());
    Location appJarLoc = AppJarHelper.createDeploymentJar(
        locationFactory, InspectionApp.class, manifest);
    File appJar = new File(appJarLoc.toURI());

    Id.Artifact artifactId = Id.Artifact.from(Id.Namespace.DEFAULT, "InspectionApp", "1.0.0");
    EntityImpersonator entityImpersonator =
        new EntityImpersonator(artifactId.toEntityId(), impersonator);
    String stagingId = artifactStore.stageArtifact(artifactId, appJar, entityImpersonator);
    try {
      ArtifactClassesWithMetadata expected = localInspector.inspectArtifact(
          artifactId, appJar, Collections.emptyList(), Collections.emptySet());

      ArtifactInspectionRequest request = new ArtifactInspectionRequest(
          artifactId.toEntityId(), stagingId, Collections.emptyList(), Collections.emptySet());
      RunnableTaskContext context = runInspectionTask(request);

      Assert.assertTrue(context.isTerminateOnComplete());
      ArtifactClassesWithMetadata actual = ArtifactInspectionCodec.GSON.fromJson(
          StandardCharsets.UTF_8.decode(context.getResult()).toString(),
          ArtifactClassesWithMetadata.class);
      Assert.assertEquals(expected, actual);
      Assert.assertEquals(1, actual.getArtifactClasses().getApps().size());
    } finally {
      artifactStore.deleteStagedArtifact(NamespaceId.DEFAULT, stagingId, entityImpersonator);
    }
  }

  @Test
  public void testInspectPluginWithParentAndMetadataEndToEnd() throws Exception {
    // Build parent artifact exporting PluginTestRunnable package and unpack it for localizer
    Manifest parentManifest = new Manifest();
    parentManifest.getMainAttributes().put(
        ManifestFields.EXPORT_PACKAGE, PluginTestRunnable.class.getPackage().getName());
    Location parentJar = AppJarHelper.createDeploymentJar(
        locationFactory, PluginTestApp.class, parentManifest);
    File unpackedParentDir = TEMP_FOLDER.newFolder();
    BundleJarUtil.unJar(parentJar, unpackedParentDir);

    ArtifactId parentId = NamespaceId.SYSTEM.artifact("PluginTestParent", "1.0.0");
    Mockito.when(mockLocalizer.getAndUnpackArtifact(parentId)).thenReturn(unpackedParentDir);

    // Build child plugin artifact
    Manifest pluginManifest = new Manifest();
    pluginManifest.getMainAttributes().put(
        ManifestFields.EXPORT_PACKAGE, WorkerInspectedPlugin.class.getPackage().getName());
    Location pluginJarLoc = PluginJarHelper.createPluginJar(
        locationFactory, pluginManifest, WorkerInspectedPlugin.class);
    File pluginJar = new File(pluginJarLoc.toURI());

    Id.Artifact pluginArtifactId = Id.Artifact.from(Id.Namespace.DEFAULT, "ChildPlugin", "1.0.0");
    EntityImpersonator entityImpersonator =
        new EntityImpersonator(pluginArtifactId.toEntityId(), impersonator);
    String stagingId = artifactStore.stageArtifact(pluginArtifactId, pluginJar, entityImpersonator);
    try {
      ArtifactDescriptor parentDescriptor = new ArtifactDescriptor(
          parentId.getNamespace(), parentId.toApiArtifactId(),
          Locations.toLocation(unpackedParentDir));
      ArtifactClassesWithMetadata expected = localInspector.inspectArtifact(
          pluginArtifactId, pluginJar, Collections.singletonList(parentDescriptor),
          Collections.emptySet());

      ArtifactInspectionRequest request = new ArtifactInspectionRequest(
          pluginArtifactId.toEntityId(), stagingId,
          Collections.singletonList(parentId), Collections.emptySet());
      RunnableTaskContext context = runInspectionTask(request);

      Assert.assertTrue(context.isTerminateOnComplete());
      ArtifactClassesWithMetadata actual = ArtifactInspectionCodec.GSON.fromJson(
          StandardCharsets.UTF_8.decode(context.getResult()).toString(),
          ArtifactClassesWithMetadata.class);

      Assert.assertEquals(expected, actual);
      Assert.assertEquals(1, actual.getArtifactClasses().getPlugins().size());
      Assert.assertEquals(1, actual.getMutations().size());
      Mockito.verify(mockLocalizer).getAndUnpackArtifact(parentId);
    } finally {
      artifactStore.deleteStagedArtifact(NamespaceId.DEFAULT, stagingId, entityImpersonator);
    }
  }

  @Test
  public void testFullRemoteRepositoryInspectionOverTaskWorkerHttp() throws Exception {
    CConfiguration poolConf = CConfiguration.copy(cConf);
    poolConf.setBoolean(Constants.TaskWorker.POOL_ENABLE, true);

    RemoteClientFactory remoteClientFactory = new RemoteClientFactory(
        discoveryService, new DefaultInternalAuthenticator(new AuthenticationTestContext()));
    CredentialCipherService cipherService = Guice.createInjector(
        new ConfigModule(poolConf, new Configuration(), SConfiguration.create()),
        new UserCredentialAeadEncryptionModule())
        .getInstance(CredentialCipherService.class);
    RemoteTaskExecutorFactory taskExecutorFactory = new DefaultRemoteTaskExecutorFactory(
        poolConf, new NoOpMetricsCollectionService(), remoteClientFactory, cipherService);
    DefaultArtifactRepository repo = new DefaultArtifactRepository(
        poolConf, artifactStore, null, null, impersonator, taskExecutorFactory);

    Manifest manifest = new Manifest();
    manifest.getMainAttributes().put(
        ManifestFields.EXPORT_PACKAGE, InspectionApp.class.getPackage().getName());
    Location appJarLoc = AppJarHelper.createDeploymentJar(
        locationFactory, InspectionApp.class, manifest);
    File appJar = new File(appJarLoc.toURI());

    Id.Artifact artifactId = Id.Artifact.from(Id.Namespace.DEFAULT, "RemoteEndToEnd", "1.0.0");
    // Verify via RemoteTaskExecutor -> TaskWorkerHttpHandlerInternal -> ArtifactInspectionTask
    ArtifactInspector inspector = new DefaultArtifactInspector(
        poolConf, new ArtifactClassLoaderFactory(poolConf, null), impersonator);
    ArtifactClassesWithMetadata expected = inspector.inspectArtifact(
        artifactId, appJar, Collections.emptyList(), Collections.emptySet());

    Assert.assertNotNull(repo);
    RemoteTaskExecutor executor = taskExecutorFactory.create(RemoteTaskExecutor.Type.TASK_WORKER);
    EntityImpersonator entityImpersonator =
        new EntityImpersonator(artifactId.toEntityId(), impersonator);
    String stagingId = artifactStore.stageArtifact(artifactId, appJar, entityImpersonator);
    try {
      ArtifactInspectionRequest request = new ArtifactInspectionRequest(
          artifactId.toEntityId(), stagingId, Collections.emptyList(), Collections.emptySet());
      RunnableTaskRequest taskRequest = RunnableTaskRequest
          .getBuilder(ArtifactInspectionTask.class.getName())
          .withParam(ArtifactInspectionCodec.GSON.toJson(request))
          .withNamespace(NamespaceId.DEFAULT.getNamespace())
          .build();
      byte[] responseBytes = executor.runTask(taskRequest);
      ArtifactClassesWithMetadata actual = ArtifactInspectionCodec.GSON.fromJson(
          new String(responseBytes, StandardCharsets.UTF_8), ArtifactClassesWithMetadata.class);
      Assert.assertEquals(expected, actual);
    } finally {
      artifactStore.deleteStagedArtifact(NamespaceId.DEFAULT, stagingId, entityImpersonator);
    }
  }

  @Test
  public void testCorruptJarThrowsInvalidArtifactAndMarksTerminate() throws Exception {
    File badFile = TEMP_FOLDER.newFile("corrupt.jar");
    Files.write(badFile.toPath(), "not-a-zip".getBytes(StandardCharsets.UTF_8));

    Id.Artifact artifactId = Id.Artifact.from(Id.Namespace.DEFAULT, "CorruptApp", "1.0.0");
    EntityImpersonator entityImpersonator =
        new EntityImpersonator(artifactId.toEntityId(), impersonator);
    String stagingId = artifactStore.stageArtifact(artifactId, badFile, entityImpersonator);
    try {
      ArtifactInspectionRequest request = new ArtifactInspectionRequest(
          artifactId.toEntityId(), stagingId, Collections.emptyList(), Collections.emptySet());
      RunnableTaskRequest taskRequest = RunnableTaskRequest
          .getBuilder(ArtifactInspectionTask.class.getName())
          .withParam(ArtifactInspectionCodec.GSON.toJson(request))
          .withNamespace(NamespaceId.DEFAULT.getNamespace())
          .build();
      RunnableTaskContext context = new RunnableTaskContext(taskRequest);
      ArtifactInspectionTask task = new ArtifactInspectionTask(
          cConf, discoveryService, discoveryService, new NoOpMetricsCollectionService());
      try {
        task.run(context);
        Assert.fail("Expected InvalidArtifactException");
      } catch (InvalidArtifactException e) {
        Assert.assertTrue("Unexpected message: " + e.getMessage(),
            e.getMessage().contains("valid jar file") || e.getMessage().contains("valid zip file"));
      } finally {
        Assert.assertTrue(context.isTerminateOnComplete());
      }
    } finally {
      artifactStore.deleteStagedArtifact(NamespaceId.DEFAULT, stagingId, entityImpersonator);
    }
  }

  @Test
  public void testStagedArtifactEndpointValidation() throws Exception {
    String baseUrl = String.format("http://%s:%d%s",
        httpService.getBindAddress().getHostName(),
        httpService.getBindAddress().getPort(),
        Constants.Gateway.INTERNAL_API_VERSION_3);

    // Invalid (non-UUID) staging id -> 400
    HttpResponse invalidIdResp = HttpRequests.execute(HttpRequest.get(
        new URL(baseUrl + "/namespaces/default/artifact-staging/not-a-uuid/download")).build());
    Assert.assertEquals(HttpURLConnection.HTTP_BAD_REQUEST, invalidIdResp.getResponseCode());

    // System namespace -> 400
    HttpResponse systemNsResp = HttpRequests.execute(HttpRequest.get(
        new URL(baseUrl + "/namespaces/system/artifact-staging/"
            + UUID.randomUUID() + "/download")).build());
    Assert.assertEquals(HttpURLConnection.HTTP_BAD_REQUEST, systemNsResp.getResponseCode());

    // Missing staged id -> 404
    HttpResponse missingResp = HttpRequests.execute(HttpRequest.get(
        new URL(baseUrl + "/namespaces/default/artifact-staging/"
            + UUID.randomUUID() + "/download")).build());
    Assert.assertEquals(HttpURLConnection.HTTP_NOT_FOUND, missingResp.getResponseCode());

    // Valid staged file -> 200 with exact bytes
    byte[] payload = "staged-jar-content".getBytes(StandardCharsets.UTF_8);
    File stagedFile = TEMP_FOLDER.newFile("staged-endpoint-test.jar");
    Files.write(stagedFile.toPath(), payload);
    Id.Artifact artifactId = Id.Artifact.from(Id.Namespace.DEFAULT, "StagedEndpoint", "1.0.0");
    EntityImpersonator entityImpersonator =
        new EntityImpersonator(artifactId.toEntityId(), impersonator);
    String stagingId = artifactStore.stageArtifact(artifactId, stagedFile, entityImpersonator);
    try {
      HttpResponse okResp = HttpRequests.execute(HttpRequest.get(
          new URL(baseUrl + "/namespaces/default/artifact-staging/"
              + stagingId + "/download")).build());
      Assert.assertEquals(HttpURLConnection.HTTP_OK, okResp.getResponseCode());
      Assert.assertArrayEquals(payload, okResp.getResponseBody());
    } finally {
      artifactStore.deleteStagedArtifact(NamespaceId.DEFAULT, stagingId, entityImpersonator);
    }
  }

  @Test
  public void testParameterValidationAndInjectorBinding() throws Exception {
    for (String badParam : Arrays.asList(null, "")) {
      try {
        runTaskWithRawParam(badParam);
        Assert.fail("Expected IllegalArgumentException");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage().contains("task parameter must not be null or empty"));
      }
    }

    ArtifactId artifactId = NamespaceId.DEFAULT.artifact("valid", "1.0.0");
    for (ArtifactInspectionRequest badRequest : Arrays.asList(
        new ArtifactInspectionRequest(null, UUID.randomUUID().toString(), null, null),
        new ArtifactInspectionRequest(artifactId, null, null, null),
        new ArtifactInspectionRequest(artifactId, "", null, null),
        new ArtifactInspectionRequest(artifactId, "../escape", null, null))) {
      try {
        runTaskWithRawParam(ArtifactInspectionCodec.GSON.toJson(badRequest));
        Assert.fail("Expected IllegalArgumentException");
      } catch (IllegalArgumentException e) {
        // expected
      }
    }

    ArtifactInspectionTask task = new ArtifactInspectionTask(
        cConf, discoveryService, discoveryService, new NoOpMetricsCollectionService());
    Assert.assertNotNull(
        task.createInjector().getInstance(ArtifactInspectionTask.ArtifactInspectionTaskRunner.class));
  }

  @Test
  public void testDownloadRetriesTransientErrorsAndFailsFastOnNonRetryable() throws Exception {
    CConfiguration retryConf = CConfiguration.copy(cConf);
    retryConf.set(Constants.Service.TASK_WORKER + ".retry.policy.type", "fixed.delay");
    retryConf.setLong(Constants.Service.TASK_WORKER + ".retry.policy.base.delay.ms", 5L);
    retryConf.setInt(Constants.Service.TASK_WORKER + ".retry.policy.max.retries", 5);

    RemoteClient mockClient = Mockito.mock(RemoteClient.class);
    RemoteClientFactory mockClientFactory = Mockito.mock(RemoteClientFactory.class);
    Mockito.when(mockClientFactory.createRemoteClient(
        Mockito.eq(Constants.Service.APP_FABRIC_HTTP),
        Mockito.any(HttpRequestConfig.class),
        Mockito.eq(Constants.Gateway.INTERNAL_API_VERSION_3)))
        .thenReturn(mockClient);

    byte[] expectedBytes = "retried-jar-bytes".getBytes(StandardCharsets.UTF_8);
    HttpURLConnection badGatewayConn = Mockito.mock(HttpURLConnection.class);
    Mockito.when(badGatewayConn.getResponseCode()).thenReturn(HttpURLConnection.HTTP_BAD_GATEWAY);
    Mockito.when(badGatewayConn.getErrorStream()).thenReturn(
        new ByteArrayInputStream("bad gateway".getBytes(StandardCharsets.UTF_8)));

    HttpURLConnection okConn = Mockito.mock(HttpURLConnection.class);
    Mockito.when(okConn.getResponseCode()).thenReturn(HttpURLConnection.HTTP_OK);
    Mockito.when(okConn.getInputStream()).thenReturn(new ByteArrayInputStream(expectedBytes));

    AtomicInteger attempts = new AtomicInteger();
    Mockito.when(mockClient.openConnection(Mockito.eq(HttpMethod.GET), Mockito.anyString()))
        .thenAnswer(invocation -> {
          int attempt = attempts.incrementAndGet();
          if (attempt == 1) {
            throw new SocketTimeoutException("transient read timeout");
          }
          if (attempt == 2) {
            return badGatewayConn;
          }
          return okConn;
        });

    ArtifactInspectionTask.ArtifactInspectionTaskRunner runner =
        new ArtifactInspectionTask.ArtifactInspectionTaskRunner(
            retryConf, impersonator, Mockito.mock(ArtifactLocalizerClient.class),
            mockClientFactory);
    Path downloadDir = TEMP_FOLDER.newFolder().toPath();
    File downloaded = runner.downloadStagedArtifact(
        NamespaceId.DEFAULT.getNamespace(), UUID.randomUUID().toString(), downloadDir);

    Assert.assertEquals(3, attempts.get());
    Assert.assertArrayEquals(expectedBytes, Files.readAllBytes(downloaded.toPath()));

    // Non-retryable HTTP 403 must fail fast on the first attempt without retrying
    HttpURLConnection forbiddenConn = Mockito.mock(HttpURLConnection.class);
    Mockito.when(forbiddenConn.getResponseCode()).thenReturn(HttpURLConnection.HTTP_FORBIDDEN);
    Mockito.when(forbiddenConn.getErrorStream()).thenReturn(
        new ByteArrayInputStream("forbidden".getBytes(StandardCharsets.UTF_8)));
    AtomicInteger forbiddenAttempts = new AtomicInteger();
    Mockito.when(mockClient.openConnection(Mockito.eq(HttpMethod.GET), Mockito.anyString()))
        .thenAnswer(invocation -> {
          forbiddenAttempts.incrementAndGet();
          return forbiddenConn;
        });

    try {
      runner.downloadStagedArtifact(
          NamespaceId.DEFAULT.getNamespace(), UUID.randomUUID().toString(), downloadDir);
      Assert.fail("Expected ServiceException for HTTP 403");
    } catch (ServiceException e) {
      Assert.assertEquals(HttpURLConnection.HTTP_FORBIDDEN, e.getStatusCode());
    }
    Assert.assertEquals(1, forbiddenAttempts.get());
  }

  private RunnableTaskContext runInspectionTask(ArtifactInspectionRequest request)
      throws Exception {
    RunnableTaskRequest taskRequest = RunnableTaskRequest
        .getBuilder(ArtifactInspectionTask.class.getName())
        .withParam(ArtifactInspectionCodec.GSON.toJson(request))
        .withNamespace(request.getArtifactId().getNamespace())
        .build();
    RunnableTaskContext context = new RunnableTaskContext(taskRequest);
    ArtifactInspectionTask task = new ArtifactInspectionTask(
        cConf, discoveryService, discoveryService, new NoOpMetricsCollectionService());
    task.run(context);
    return context;
  }

  private void runTaskWithRawParam(@Nullable String param) throws Exception {
    RunnableTaskRequest.Builder builder = RunnableTaskRequest
        .getBuilder(ArtifactInspectionTask.class.getName())
        .withNamespace(NamespaceId.DEFAULT.getNamespace());
    if (param != null) {
      builder.withParam(param);
    }
    RunnableTaskContext context = new RunnableTaskContext(builder.build());
    ArtifactInspectionTask task = new ArtifactInspectionTask(
        cConf, discoveryService, discoveryService, new NoOpMetricsCollectionService());
    try {
      task.run(context);
    } finally {
      Assert.assertTrue(context.isTerminateOnComplete());
    }
  }
}
