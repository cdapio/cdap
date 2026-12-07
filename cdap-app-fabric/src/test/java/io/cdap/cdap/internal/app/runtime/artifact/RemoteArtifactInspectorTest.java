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

package io.cdap.cdap.internal.app.runtime.artifact;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.cdap.cdap.api.artifact.ApplicationClass;
import io.cdap.cdap.api.artifact.ArtifactClasses;
import io.cdap.cdap.api.data.schema.Schema;
import io.cdap.cdap.api.metadata.MetadataScope;
import io.cdap.cdap.api.plugin.PluginClass;
import io.cdap.cdap.api.plugin.PluginPropertyField;
import io.cdap.cdap.api.plugin.Requirements;
import io.cdap.cdap.api.service.worker.RemoteExecutionException;
import io.cdap.cdap.api.service.worker.RunnableTaskRequest;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.InvalidArtifactException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.id.Id;
import io.cdap.cdap.common.internal.remote.RemoteTaskExecutor;
import io.cdap.cdap.common.namespace.NamespacePathLocator;
import io.cdap.cdap.internal.app.worker.ArtifactInspectionTask;
import io.cdap.cdap.proto.BasicThrowable;
import io.cdap.cdap.proto.NamespaceMeta;
import io.cdap.cdap.proto.id.ArtifactId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.PluginId;
import io.cdap.cdap.security.impersonation.DefaultImpersonator;
import io.cdap.cdap.security.impersonation.Impersonator;
import io.cdap.cdap.spi.metadata.Metadata;
import io.cdap.cdap.spi.metadata.MetadataMutation;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.twill.filesystem.LocalLocationFactory;
import org.apache.twill.filesystem.Location;
import org.apache.twill.filesystem.LocationFactory;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Mockito;

/**
 * Unit tests for {@link RemoteArtifactInspector}.
 */
public class RemoteArtifactInspectorTest {

  @Rule
  public final TemporaryFolder tmpFolder = new TemporaryFolder();

  private CConfiguration cConf;
  private Impersonator impersonator;
  private ArtifactStore artifactStore;
  private ArtifactInspector localInspector;
  private RemoteTaskExecutor remoteTaskExecutor;

  @Before
  public void setUp() throws Exception {
    cConf = CConfiguration.create();
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, tmpFolder.newFolder().getAbsolutePath());
    impersonator = new DefaultImpersonator(cConf, null);
    LocationFactory locationFactory = new LocalLocationFactory(tmpFolder.newFolder());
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
    localInspector = Mockito.mock(ArtifactInspector.class);
    remoteTaskExecutor = Mockito.mock(RemoteTaskExecutor.class);
  }

  @Test
  public void testSystemArtifactInspectsLocally() throws Exception {
    cConf.setBoolean(Constants.TaskWorker.POOL_ENABLE, true);
    RemoteArtifactInspector inspector = new RemoteArtifactInspector(
        cConf, artifactStore, impersonator, localInspector, remoteTaskExecutor);

    Id.Artifact systemArtifactId = Id.Artifact.from(Id.Namespace.SYSTEM, "sys-app", "1.0.0");
    File jarFile = createDummyJar("sys-app.jar");
    ArtifactClassesWithMetadata expected = new ArtifactClassesWithMetadata(
        ArtifactClasses.builder().build(), Collections.emptyList());
    Mockito.when(localInspector.inspectArtifact(
        systemArtifactId, jarFile, Collections.emptyList(), Collections.emptySet()))
        .thenReturn(expected);

    ArtifactClassesWithMetadata actual = inspector.inspectArtifact(
        systemArtifactId, jarFile, Collections.emptyList(), Collections.emptySet());

    Assert.assertSame(expected, actual);
    Mockito.verify(localInspector).inspectArtifact(
        systemArtifactId, jarFile, Collections.emptyList(), Collections.emptySet());
    Mockito.verifyNoInteractions(remoteTaskExecutor);
  }

  @Test
  public void testUserArtifactInspectsLocallyWhenPoolDisabled() throws Exception {
    cConf.setBoolean(Constants.TaskWorker.POOL_ENABLE, false);
    RemoteArtifactInspector inspector = new RemoteArtifactInspector(
        cConf, artifactStore, impersonator, localInspector, remoteTaskExecutor);

    Id.Artifact userArtifactId = Id.Artifact.from(Id.Namespace.DEFAULT, "user-app", "1.0.0");
    File jarFile = createDummyJar("user-app.jar");
    ArtifactClassesWithMetadata expected = new ArtifactClassesWithMetadata(
        ArtifactClasses.builder().build(), Collections.emptyList());
    Mockito.when(localInspector.inspectArtifact(
        userArtifactId, jarFile, Collections.emptyList(), Collections.emptySet()))
        .thenReturn(expected);

    ArtifactClassesWithMetadata actual = inspector.inspectArtifact(
        userArtifactId, jarFile, Collections.emptyList(), Collections.emptySet());

    Assert.assertSame(expected, actual);
    Mockito.verify(localInspector).inspectArtifact(
        userArtifactId, jarFile, Collections.emptyList(), Collections.emptySet());
    Mockito.verifyNoInteractions(remoteTaskExecutor);
  }

  @Test
  public void testUserArtifactOffloadsAndCleansUpStaging() throws Exception {
    cConf.setBoolean(Constants.TaskWorker.POOL_ENABLE, true);
    RemoteArtifactInspector inspector = new RemoteArtifactInspector(
        cConf, artifactStore, impersonator, localInspector, remoteTaskExecutor);

    Id.Artifact userArtifactId = Id.Artifact.from(Id.Namespace.DEFAULT, "my-plugin", "1.0.0");
    File jarFile = createDummyJar("my-plugin.jar");
    Id.Artifact parentId = Id.Artifact.from(Id.Namespace.SYSTEM, "parent-app", "2.0.0");
    List<ArtifactDescriptor> parentDescriptors = Collections.singletonList(
        new ArtifactDescriptor(parentId.getNamespace().getId(),
            parentId.toArtifactId(), jarFile.toURI()));
    PluginClass additionalPlugin = PluginClass.builder()
        .setName("extra")
        .setType("jdbc")
        .setDescription("desc")
        .setClassName("com.example.Driver")
        .setProperties(Collections.emptyMap())
        .build();
    Set<PluginClass> additionalPlugins = Collections.singleton(additionalPlugin);

    Schema configSchema = Schema.recordOf("MyConfig",
        Schema.Field.of("name", Schema.of(Schema.Type.STRING)));
    ApplicationClass appClass = new ApplicationClass(
        "com.example.App", "", configSchema, new Requirements(ImmutableSet.of("table")));
    PluginClass discoveredPlugin = PluginClass.builder()
        .setName("myPlugin")
        .setType("transform")
        .setCategory("cat")
        .setClassName("com.example.MyPlugin")
        .setConfigFieldName("config")
        .setProperties(ImmutableMap.of(
            "prop", new PluginPropertyField("prop", "desc", "string", true, true)))
        .setRequirements(new Requirements(ImmutableSet.of("table"), ImmutableSet.of("cdc")))
        .setDescription("plugin desc")
        .build();
    PluginId pluginId = new PluginId("default", "my-plugin", "1.0.0", "myPlugin", "transform");
    MetadataMutation mutation = new MetadataMutation.Create(
        pluginId.toMetadataEntity(),
        new Metadata(MetadataScope.SYSTEM, ImmutableSet.of("tag1"),
            ImmutableMap.of("k1", "v1")),
        MetadataMutation.Create.CREATE_DIRECTIVES);
    ArtifactClassesWithMetadata expected = new ArtifactClassesWithMetadata(
        ArtifactClasses.builder().addApp(appClass).addPlugin(discoveredPlugin).build(),
        Collections.singletonList(mutation));

    AtomicReference<String> capturedStagingId = new AtomicReference<>();
    Mockito.when(remoteTaskExecutor.runTask(Mockito.any(RunnableTaskRequest.class)))
        .thenAnswer(invocation -> {
          RunnableTaskRequest taskRequest = invocation.getArgument(0);
          Assert.assertEquals(ArtifactInspectionTask.class.getName(), taskRequest.getClassName());
          Assert.assertEquals(NamespaceId.DEFAULT.getNamespace(), taskRequest.getNamespace());
          ArtifactInspectionRequest inspectionRequest = ArtifactInspectionCodec.GSON.fromJson(
              taskRequest.getParam().getSimpleParam(), ArtifactInspectionRequest.class);
          Assert.assertEquals(userArtifactId.toEntityId(), inspectionRequest.getArtifactId());
          Assert.assertEquals(
              Collections.singletonList(new ArtifactId("system", "parent-app", "2.0.0")),
              inspectionRequest.getParentArtifactIds());
          Assert.assertEquals(additionalPlugins, inspectionRequest.getAdditionalPlugins());
          String stagingId = inspectionRequest.getStagingId();
          capturedStagingId.set(stagingId);
          // Staged file must exist while the worker is executing
          Location stagedLocation = artifactStore.getStagedArtifactLocation(
              NamespaceId.DEFAULT, stagingId);
          Assert.assertTrue(stagedLocation.exists());
          return ArtifactInspectionCodec.GSON.toJson(expected).getBytes(StandardCharsets.UTF_8);
        });

    ArtifactClassesWithMetadata actual = inspector.inspectArtifact(
        userArtifactId, jarFile, parentDescriptors, additionalPlugins);

    Assert.assertEquals(expected, actual);
    Assert.assertNotNull(capturedStagingId.get());
    // Staged file must be deleted after completion
    Assert.assertFalse(artifactStore.getStagedArtifactLocation(
        NamespaceId.DEFAULT, capturedStagingId.get()).exists());
    Mockito.verifyNoInteractions(localInspector);
  }

  @Test
  public void testInvalidArtifactExceptionPropagatedAndStagingCleanedUp() throws Exception {
    cConf.setBoolean(Constants.TaskWorker.POOL_ENABLE, true);
    RemoteArtifactInspector inspector = new RemoteArtifactInspector(
        cConf, artifactStore, impersonator, localInspector, remoteTaskExecutor);

    Id.Artifact userArtifactId = Id.Artifact.from(Id.Namespace.DEFAULT, "bad-app", "1.0.0");
    File jarFile = createDummyJar("bad-app.jar");

    AtomicReference<String> capturedStagingId = new AtomicReference<>();
    Mockito.when(remoteTaskExecutor.runTask(Mockito.any(RunnableTaskRequest.class)))
        .thenAnswer(invocation -> {
          RunnableTaskRequest taskRequest = invocation.getArgument(0);
          ArtifactInspectionRequest req = ArtifactInspectionCodec.GSON.fromJson(
              taskRequest.getParam().getSimpleParam(), ArtifactInspectionRequest.class);
          capturedStagingId.set(req.getStagingId());
          BasicThrowable basicThrowable = new BasicThrowable(
              new InvalidArtifactException("Artifact is not a valid zip file."));
          throw RemoteExecutionException.fromBasicThrowable(basicThrowable);
        });

    try {
      inspector.inspectArtifact(
          userArtifactId, jarFile, Collections.emptyList(), Collections.emptySet());
      Assert.fail("Expected InvalidArtifactException");
    } catch (InvalidArtifactException e) {
      Assert.assertTrue(e.getMessage().contains("Artifact is not a valid zip file."));
    }

    Assert.assertNotNull(capturedStagingId.get());
    Assert.assertFalse(artifactStore.getStagedArtifactLocation(
        NamespaceId.DEFAULT, capturedStagingId.get()).exists());
  }

  @Test
  public void testBadRequestExceptionMappedToInvalidArtifactException() throws Exception {
    cConf.setBoolean(Constants.TaskWorker.POOL_ENABLE, true);
    RemoteArtifactInspector inspector = new RemoteArtifactInspector(
        cConf, artifactStore, impersonator, localInspector, remoteTaskExecutor);

    Id.Artifact userArtifactId = Id.Artifact.from(Id.Namespace.DEFAULT, "bad-req", "1.0.0");
    File jarFile = createDummyJar("bad-req.jar");

    Mockito.when(remoteTaskExecutor.runTask(Mockito.any(RunnableTaskRequest.class)))
        .thenThrow(RemoteExecutionException.fromBasicThrowable(
            new BasicThrowable(new BadRequestException("Invalid plugin metadata"))));

    try {
      inspector.inspectArtifact(
          userArtifactId, jarFile, Collections.emptyList(), Collections.emptySet());
      Assert.fail("Expected InvalidArtifactException");
    } catch (InvalidArtifactException e) {
      Assert.assertTrue(e.getMessage().contains("Invalid plugin metadata"));
    }
  }

  @Test
  public void testEmptyResponseThrowsIoExceptionAndCleansUpStaging() throws Exception {
    cConf.setBoolean(Constants.TaskWorker.POOL_ENABLE, true);
    RemoteArtifactInspector inspector = new RemoteArtifactInspector(
        cConf, artifactStore, impersonator, localInspector, remoteTaskExecutor);

    Id.Artifact userArtifactId = Id.Artifact.from(Id.Namespace.DEFAULT, "empty-resp", "1.0.0");
    File jarFile = createDummyJar("empty-resp.jar");

    AtomicReference<String> capturedStagingId = new AtomicReference<>();
    Mockito.when(remoteTaskExecutor.runTask(Mockito.any(RunnableTaskRequest.class)))
        .thenAnswer(invocation -> {
          RunnableTaskRequest taskRequest = invocation.getArgument(0);
          ArtifactInspectionRequest req = ArtifactInspectionCodec.GSON.fromJson(
              taskRequest.getParam().getSimpleParam(), ArtifactInspectionRequest.class);
          capturedStagingId.set(req.getStagingId());
          return new byte[0];
        });

    try {
      inspector.inspectArtifact(
          userArtifactId, jarFile, Collections.emptyList(), Collections.emptySet());
      Assert.fail("Expected IOException");
    } catch (IOException e) {
      Assert.assertTrue(e.getMessage().contains("empty response"));
    }

    Assert.assertNotNull(capturedStagingId.get());
    Assert.assertFalse(artifactStore.getStagedArtifactLocation(
        NamespaceId.DEFAULT, capturedStagingId.get()).exists());
  }

  @Test
  public void testCleanupRuntimeExceptionDoesNotMaskPrimaryException() throws Exception {
    cConf.setBoolean(Constants.TaskWorker.POOL_ENABLE, true);
    ArtifactStore failingCleanupStore = Mockito.spy(artifactStore);
    Mockito.doThrow(new RuntimeException("Simulated storage client failure"))
        .when(failingCleanupStore)
        .deleteStagedArtifact(Mockito.any(), Mockito.anyString(), Mockito.any());

    RemoteArtifactInspector inspector = new RemoteArtifactInspector(
        cConf, failingCleanupStore, impersonator, localInspector, remoteTaskExecutor);

    Id.Artifact userArtifactId = Id.Artifact.from(Id.Namespace.DEFAULT, "cleanup-fail", "1.0.0");
    File jarFile = createDummyJar("cleanup-fail.jar");
    Mockito.when(remoteTaskExecutor.runTask(Mockito.any(RunnableTaskRequest.class)))
        .thenThrow(RemoteExecutionException.fromBasicThrowable(
            new BasicThrowable(new InvalidArtifactException("Primary inspection failure"))));

    try {
      inspector.inspectArtifact(
          userArtifactId, jarFile, Collections.emptyList(), Collections.emptySet());
      Assert.fail("Expected InvalidArtifactException");
    } catch (InvalidArtifactException e) {
      Assert.assertTrue(e.getMessage().contains("Primary inspection failure"));
    }

    Mockito.verify(failingCleanupStore)
        .deleteStagedArtifact(Mockito.eq(NamespaceId.DEFAULT), Mockito.anyString(), Mockito.any());
  }

  private File createDummyJar(String name) throws IOException {
    File file = tmpFolder.newFile(name);
    Files.write(file.toPath(), "dummy-jar-bytes".getBytes(StandardCharsets.UTF_8));
    return file;
  }
}
