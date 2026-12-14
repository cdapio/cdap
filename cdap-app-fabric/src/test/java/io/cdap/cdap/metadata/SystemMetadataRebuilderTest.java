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

package io.cdap.cdap.metadata;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.inject.Injector;
import io.cdap.cdap.AllProgramsApp;
import io.cdap.cdap.api.app.ApplicationSpecification;
import io.cdap.cdap.api.artifact.ArtifactId;
import io.cdap.cdap.api.artifact.ArtifactSummary;
import io.cdap.cdap.api.metadata.MetadataEntity;
import io.cdap.cdap.api.metadata.MetadataScope;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.api.plugin.Plugin;
import io.cdap.cdap.api.plugin.PluginClass;
import io.cdap.cdap.api.plugin.PluginProperties;
import io.cdap.cdap.api.plugin.Requirements;
import io.cdap.cdap.app.store.Store;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.metadata.MetadataStorageException;
import io.cdap.cdap.common.utils.ProjectInfo;
import io.cdap.cdap.common.utils.Tasks;
import io.cdap.cdap.data2.metadata.system.DatasetSystemMetadataProvider;
import io.cdap.cdap.internal.app.DefaultApplicationSpecification;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactStore;
import io.cdap.cdap.internal.app.services.http.AppFabricTestBase;
import io.cdap.cdap.internal.app.store.ApplicationMeta;
import io.cdap.cdap.internal.app.store.DefaultStore;
import io.cdap.cdap.messaging.spi.MessagingService;
import io.cdap.cdap.proto.ApplicationDetail;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.proto.artifact.ChangeDetail;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.PluginId;
import io.cdap.cdap.spi.data.StructuredTable;
import io.cdap.cdap.spi.data.table.StructuredTableId;
import io.cdap.cdap.spi.data.table.field.Fields;
import io.cdap.cdap.spi.data.transaction.TransactionRunner;
import io.cdap.cdap.spi.data.transaction.TransactionRunners;
import io.cdap.cdap.spi.metadata.Metadata;
import io.cdap.cdap.spi.metadata.MetadataConstants;
import io.cdap.cdap.spi.metadata.MetadataMutation;
import io.cdap.cdap.spi.metadata.MetadataStorage;
import io.cdap.cdap.spi.metadata.MutationOptions;
import io.cdap.cdap.spi.metadata.Read;
import io.cdap.cdap.store.StoreDefinition;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.SocketTimeoutException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import javax.annotation.Nullable;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Tests for {@link SystemMetadataRebuilder}, and for the check of the
 * {@link MetadataSubscriberService} that starts it.
 */
public class SystemMetadataRebuilderTest extends AppFabricTestBase {

  private static final String USER_TAG = "usertag";

  private MetadataStorage storage;
  private ArtifactSummary artifact;
  private MetadataEntity app;
  private MetadataEntity workflow;
  private MetadataEntity artifactEntity;
  private MetadataEntity dataset;
  // the system metadata of the entities after the deployment of the application
  private Map<MetadataEntity, Metadata> deployed;

  @Before
  public void deployApplication() throws Exception {
    storage = getInjector().getInstance(MetadataStorage.class);
    deploy(AllProgramsApp.class, 200);
    ApplicationDetail detail = getAppDetails(NamespaceId.DEFAULT.getNamespace(),
        AllProgramsApp.NAME);
    ApplicationId appId = NamespaceId.DEFAULT.app(AllProgramsApp.NAME, detail.getAppVersion());
    artifact = detail.getArtifact();
    app = appId.toMetadataEntity();
    dataset = NamespaceId.DEFAULT.dataset(AllProgramsApp.DATASET_NAME).toMetadataEntity();
    workflow = appId.program(ProgramType.WORKFLOW,
        AllProgramsApp.NoOpWorkflow.NAME).toMetadataEntity();
    artifactEntity = NamespaceId.DEFAULT.artifact(
        artifact.getName(), artifact.getVersion()).toMetadataEntity();

    // The deployment writes the metadata in the background. The profile of the workflow is the
    // last item.
    Tasks.waitFor(true, () -> readSystem(workflow).getProperties(MetadataScope.SYSTEM)
            .containsKey("profile") && !readSystem(dataset).getProperties().isEmpty()
            && !readSystem(app).getProperties().isEmpty()
            && !readSystem(artifactEntity).getProperties().isEmpty(),
        20, TimeUnit.SECONDS, 100, TimeUnit.MILLISECONDS);
    deployed = new LinkedHashMap<>();
    for (MetadataEntity entity : new MetadataEntity[]{app, workflow, artifactEntity, dataset}) {
      deployed.put(entity, readSystem(entity));
    }

    storage.apply(new MetadataMutation.Update(app,
        new Metadata(MetadataScope.USER, ImmutableSet.of(USER_TAG))), MutationOptions.DEFAULT);
    for (MetadataEntity entity : deployed.keySet()) {
      storage.apply(new MetadataMutation.Remove(entity, MetadataScope.SYSTEM),
          MutationOptions.DEFAULT);
      Assert.assertEquals(Metadata.EMPTY, readSystem(entity));
    }
  }

  @After
  public void restoreDeployedMetadata() throws Exception {
    if (deployed != null) {
      for (Map.Entry<MetadataEntity, Metadata> entry : deployed.entrySet()) {
        storage.apply(new MetadataMutation.Remove(entry.getKey(), MetadataScope.SYSTEM),
            MutationOptions.DEFAULT);
        storage.apply(new MetadataMutation.Update(entry.getKey(), entry.getValue()),
            MutationOptions.DEFAULT);
      }
    }
  }

  @Test
  public void testRebuildRestoresSystemMetadata() throws Exception {
    Assert.assertEquals(0, createRebuilder(storage).rebuild());

    assertSystemMetadataRestored();
    Assert.assertEquals(ImmutableSet.of(USER_TAG),
        storage.read(new Read(app, MetadataScope.USER)).getTags(MetadataScope.USER));
  }

  @Test
  public void testFreshStorageIsRebuiltOnce() throws Exception {
    // A new index records that a rebuild is required
    AtomicBoolean rebuildRequired = new AtomicBoolean(true);
    AtomicInteger checks = new AtomicInteger();
    SystemMetadataRebuilder rebuilder =
        createRebuilder(createFlaggedStorage(rebuildRequired, checks, 0));

    rebuilder.rebuildIfRequired();
    assertSystemMetadataRestored();
    Assert.assertFalse(rebuildRequired.get());

    storage.apply(new MetadataMutation.Remove(app, MetadataScope.SYSTEM), MutationOptions.DEFAULT);
    rebuilder.rebuildIfRequired();
    Assert.assertEquals(Metadata.EMPTY, readSystem(app));
    Assert.assertEquals(2, checks.get());
  }

  @Test
  public void testRebuildPreservesExistingCreationTimeAndExtraSystemMetadata() throws Exception {
    Map<MetadataEntity, String> existingCreationTimes = ImmutableMap.of(
        app, "1001",
        workflow, "1002",
        artifactEntity, "1003");
    for (Map.Entry<MetadataEntity, String> entry : existingCreationTimes.entrySet()) {
      Map<String, String> props =
          new HashMap<>(deployed.get(entry.getKey()).getProperties(MetadataScope.SYSTEM));
      props.put(MetadataConstants.CREATION_TIME_KEY, entry.getValue());
      storage.apply(new MetadataMutation.Update(entry.getKey(),
          new Metadata(MetadataScope.SYSTEM,
              deployed.get(entry.getKey()).getTags(MetadataScope.SYSTEM), props)),
          MutationOptions.DEFAULT);
    }
    // Add system metadata that the rebuild cannot regenerate from the stores.
    storage.apply(new MetadataMutation.Update(app,
        new Metadata(MetadataScope.SYSTEM, ImmutableSet.of("emitted-tag"),
            ImmutableMap.of("emitted-prop", "emitted-val"))),
        MutationOptions.DEFAULT);

    Assert.assertEquals(0, createRebuilder(storage).rebuild());

    for (Map.Entry<MetadataEntity, String> entry : existingCreationTimes.entrySet()) {
      Assert.assertEquals(entry.getKey().toString(), entry.getValue(),
          readSystem(entry.getKey()).getProperties(MetadataScope.SYSTEM)
              .get(MetadataConstants.CREATION_TIME_KEY));
    }
    Metadata rebuiltApp = readSystem(app);
    Assert.assertEquals("emitted-val",
        rebuiltApp.getProperties(MetadataScope.SYSTEM).get("emitted-prop"));
    Set<String> expectedAppTags = new HashSet<>(deployed.get(app).getTags(MetadataScope.SYSTEM));
    expectedAppTags.add("emitted-tag");
    Assert.assertEquals(expectedAppTags, rebuiltApp.getTags(MetadataScope.SYSTEM));
  }

  @Test
  public void testRebuildUsesLatestApplicationVersionAndMergesSharedPlugins() throws Exception {
    checkLatestVersionAndSharedPlugins(
        () -> Assert.assertEquals(0, createRebuilder(storage).rebuild()));
  }

  @Test
  public void testRebuildReadsApplicationsInPages() throws Exception {
    // One application in each page, so that the plugin metadata is written over several pages
    checkLatestVersionAndSharedPlugins(
        () -> Assert.assertEquals(0, createRebuilder(storage, 1).rebuild()));
  }

  /**
   * Adds two versions of an application and another application that share a plugin, rebuilds,
   * and checks the metadata of the latest version and of the plugin.
   */
  private void checkLatestVersionAndSharedPlugins(ThrowingRunnable rebuild) throws Exception {
    Store store = getInjector().getInstance(DefaultStore.class);
    ArtifactId apiArtifactId =
        NamespaceId.DEFAULT.artifact(artifact.getName(), artifact.getVersion()).toApiArtifactId();
    PluginClass pluginClass = PluginClass.builder()
        .setName("SharedPlugin").setType("transform").setDescription("shared plugin")
        .setClassName("io.cdap.test.SharedPlugin").setRequirements(Requirements.EMPTY).build();
    Plugin sharedPlugin = new Plugin(Collections.emptyList(), apiArtifactId, pluginClass,
        PluginProperties.builder().build());

    // Older version sorts lexicographically after latest version, to verify latestOnly filtering.
    ApplicationId olderAppId = NamespaceId.DEFAULT.app("VersionedPluginApp", "v2-older");
    ApplicationId latestAppId = NamespaceId.DEFAULT.app("VersionedPluginApp", "v1-latest");
    ApplicationId secondAppId = NamespaceId.DEFAULT.app("SecondPluginApp", "v1");
    PluginId sharedPluginId = new PluginId(NamespaceId.DEFAULT.getNamespace(), sharedPlugin);

    store.addLatestApplication(olderAppId, new ApplicationMeta(olderAppId.getApplication(),
        createAppSpec(olderAppId, apiArtifactId, "older description",
            ImmutableMap.of("p1", sharedPlugin)),
        new ChangeDetail(null, null, null, 2000L)));
    store.addLatestApplication(latestAppId, new ApplicationMeta(latestAppId.getApplication(),
        createAppSpec(latestAppId, apiArtifactId, "latest description",
            ImmutableMap.of("p1", sharedPlugin, "p2", sharedPlugin)),
        new ChangeDetail(null, null, null, 3000L)));
    store.addLatestApplication(secondAppId, new ApplicationMeta(secondAppId.getApplication(),
        createAppSpec(secondAppId, apiArtifactId, "second app",
            ImmutableMap.of("p1", sharedPlugin)),
        new ChangeDetail(null, null, null, 4000L)));

    try {
      rebuild.run();

      Map<String, String> rebuiltVersionedProps =
          readSystem(latestAppId.toMetadataEntity()).getProperties(MetadataScope.SYSTEM);
      Assert.assertEquals("latest description",
          rebuiltVersionedProps.get(MetadataConstants.DESCRIPTION_KEY));
      Assert.assertEquals("v1-latest", rebuiltVersionedProps.get("version"));
      Assert.assertEquals("3000",
          rebuiltVersionedProps.get(MetadataConstants.CREATION_TIME_KEY));

      Map<String, String> pluginProps =
          readSystem(sharedPluginId.toMetadataEntity()).getProperties(MetadataScope.SYSTEM);
      Assert.assertEquals(ImmutableMap.of(
          "default:VersionedPluginApp", "2",
          "default:SecondPluginApp", "1"), pluginProps);
    } finally {
      store.removeApplication(olderAppId);
      store.removeApplication(latestAppId);
      store.removeApplication(secondAppId);
      storage.apply(new MetadataMutation.Drop(latestAppId.toMetadataEntity()),
          MutationOptions.DEFAULT);
      storage.apply(new MetadataMutation.Drop(secondAppId.toMetadataEntity()),
          MutationOptions.DEFAULT);
      storage.apply(new MetadataMutation.Drop(sharedPluginId.toMetadataEntity()),
          MutationOptions.DEFAULT);
    }
  }

  @Test
  public void testSubscriberRebuildsOnceIfStorageRequiresIt() throws Exception {
    AtomicBoolean rebuildRequired = new AtomicBoolean(true);
    AtomicInteger checks = new AtomicInteger();
    MetadataStorage flaggedStorage = createFlaggedStorage(rebuildRequired, checks, 0);
    MetadataSubscriberService subscriber = createSubscriber(flaggedStorage);
    try {
      subscriber.preProcess();
      // The rebuild runs in the background
      Tasks.waitFor(false, subscriber::isRebuildRunning, 60, TimeUnit.SECONDS);

      Assert.assertFalse(rebuildRequired.get());
      assertSystemMetadataRestored();

      subscriber.preProcess();
      subscriber.preProcess();
      Assert.assertEquals(1, checks.get());
    } finally {
      subscriber.doShutdown();
    }
  }

  @Test
  public void testSubscriberSkipsRebuildWhenNotRequired() throws Exception {
    AtomicBoolean rebuildRequired = new AtomicBoolean(false);
    AtomicInteger checks = new AtomicInteger();
    MetadataStorage cleanStorage = createFlaggedStorage(rebuildRequired, checks, 0);
    MetadataSubscriberService subscriber = createSubscriber(cleanStorage);
    try {
      subscriber.preProcess();
      Tasks.waitFor(false, subscriber::isRebuildRunning, 60, TimeUnit.SECONDS);
      subscriber.preProcess();
      subscriber.preProcess();

      Assert.assertEquals(1, checks.get());
      Assert.assertEquals(Metadata.EMPTY, readSystem(app));
    } finally {
      subscriber.doShutdown();
    }
  }

  @Test
  public void testSubscriberDelaysRetryAfterRebuildCheckFails() throws Exception {
    AtomicBoolean rebuildRequired = new AtomicBoolean(true);
    AtomicInteger checks = new AtomicInteger();
    MetadataStorage failingOnceStorage = createFlaggedStorage(rebuildRequired, checks, 1);
    MetadataSubscriberService subscriber = createSubscriber(failingOnceStorage);
    try {
      subscriber.preProcess();
      Tasks.waitFor(false, subscriber::isRebuildRunning, 60, TimeUnit.SECONDS);
      Assert.assertEquals(1, checks.get());
      Assert.assertTrue(rebuildRequired.get());
      Assert.assertEquals(Metadata.EMPTY, readSystem(app));

      // The next runs see the failure and wait before they check again
      subscriber.preProcess();
      subscriber.preProcess();
      Assert.assertFalse(subscriber.isRebuildRunning());
      Assert.assertEquals(1, checks.get());
      Assert.assertTrue(rebuildRequired.get());
      Assert.assertEquals(Metadata.EMPTY, readSystem(app));
    } finally {
      subscriber.doShutdown();
    }
  }

  @Test
  public void testRebuildSkipsInvalidEntity() throws Exception {
    AtomicBoolean rebuildRequired = new AtomicBoolean(true);
    MetadataStorage refusingStorage =
        createStatusFailingStorage(entity -> entity.equals(dataset), 400, rebuildRequired, null);

    Assert.assertEquals(1, createRebuilder(refusingStorage).rebuild());

    Assert.assertFalse(rebuildRequired.get());
    Assert.assertEquals(Metadata.EMPTY, readSystem(dataset));
    for (MetadataEntity entity : new MetadataEntity[]{app, workflow, artifactEntity}) {
      Assert.assertFalse(entity.toString(), readSystem(entity).getProperties().isEmpty());
    }
    // The workflow has its profile too, which is written together with its system metadata
    Assert.assertTrue(readSystem(workflow).getProperties(MetadataScope.SYSTEM)
        .containsKey("profile"));
  }

  @Test
  public void testRebuildFallsBackToSingleWritesOnBatchTooLarge() throws Exception {
    AtomicBoolean rebuildRequired = new AtomicBoolean(true);
    AtomicInteger applyCalls = new AtomicInteger();
    MetadataStorage batchTooLargeStorage = (MetadataStorage) Proxy.newProxyInstance(
        getClass().getClassLoader(), new Class<?>[]{MetadataStorage.class},
        (proxy, method, args) -> {
          switch (method.getName()) {
            case "batch":
              throw new MetadataStorageException("batch too large", null, 413);
            case "apply":
              applyCalls.incrementAndGet();
              break;
            case "markRebuilt":
              rebuildRequired.set(false);
              return null;
            default:
              break;
          }
          try {
            return method.invoke(storage, args);
          } catch (InvocationTargetException e) {
            throw e.getCause();
          }
        });

    Assert.assertEquals(0, createRebuilder(batchTooLargeStorage).rebuild());
    Assert.assertFalse(rebuildRequired.get());
    Assert.assertTrue(applyCalls.get() > 0);
    assertSystemMetadataRestored();
  }

  @Test
  public void testRebuildRetriesTransientErrorsOnBatch() throws Exception {
    AtomicBoolean rebuildRequired = new AtomicBoolean(true);
    AtomicInteger batchCalls = new AtomicInteger();
    AtomicInteger applyCalls = new AtomicInteger();
    MetadataStorage flakyStorage = (MetadataStorage) Proxy.newProxyInstance(
        getClass().getClassLoader(), new Class<?>[]{MetadataStorage.class},
        (proxy, method, args) -> {
          switch (method.getName()) {
            case "batch":
              if (batchCalls.incrementAndGet() % 2 == 1) {
                throw new MetadataStorageException("throttled", null, 429);
              }
              break;
            case "apply":
              applyCalls.incrementAndGet();
              break;
            case "markRebuilt":
              rebuildRequired.set(false);
              return null;
            default:
              break;
          }
          try {
            return method.invoke(storage, args);
          } catch (InvocationTargetException e) {
            throw e.getCause();
          }
        });

    Assert.assertEquals(0, createRebuilder(flakyStorage).rebuild());
    Assert.assertFalse(rebuildRequired.get());
    // Retries happen at batch level without splitting into single-entity writes
    Assert.assertEquals(0, applyCalls.get());
    assertSystemMetadataRestored();
  }

  @Test
  public void testRebuildRetriesTransportErrorWithoutStatus() throws Exception {
    AtomicBoolean rebuildRequired = new AtomicBoolean(true);
    AtomicInteger batchCalls = new AtomicInteger();
    MetadataStorage timeoutStorage = (MetadataStorage) Proxy.newProxyInstance(
        getClass().getClassLoader(), new Class<?>[]{MetadataStorage.class},
        (proxy, method, args) -> {
          if ("batch".equals(method.getName()) && batchCalls.incrementAndGet() == 1) {
            throw new SocketTimeoutException("socket timeout");
          }
          if ("markRebuilt".equals(method.getName())) {
            rebuildRequired.set(false);
            return null;
          }
          try {
            return method.invoke(storage, args);
          } catch (InvocationTargetException e) {
            throw e.getCause();
          }
        });

    Assert.assertEquals(0, createRebuilder(timeoutStorage).rebuild());
    Assert.assertFalse(rebuildRequired.get());
    assertSystemMetadataRestored();
  }

  @Test
  public void testRebuildAbortsOnPersistentTransientError() throws Exception {
    AtomicBoolean rebuildRequired = new AtomicBoolean(true);
    MetadataStorage failingStorage = createStatusFailingStorage(
        entity -> !MetadataEntity.ARTIFACT.equals(entity.getType()), 503, rebuildRequired, null);

    try {
      createRebuilder(failingStorage).rebuild();
      Assert.fail("Expected rebuild to abort on persistent 503");
    } catch (IOException e) {
      // expected
    }
    Assert.assertFalse(readSystem(artifactEntity).getProperties().isEmpty());
    Assert.assertTrue(rebuildRequired.get());
  }

  @Test
  public void testRebuildAbortsOnSingleEntityTransientError() throws Exception {
    // Even if only one entity fails with 503 among successes, it must abort rather than skip
    AtomicBoolean rebuildRequired = new AtomicBoolean(true);
    MetadataStorage failingStorage =
        createStatusFailingStorage(entity -> entity.equals(dataset), 503, rebuildRequired, null);

    try {
      createRebuilder(failingStorage).rebuild();
      Assert.fail("Expected rebuild to abort when a single entity fails with 503");
    } catch (IOException e) {
      // expected
    }
    Assert.assertTrue(rebuildRequired.get());
  }

  @Test
  public void testRebuildAbortsImmediatelyOnClusterBlock() throws Exception {
    AtomicBoolean rebuildRequired = new AtomicBoolean(true);
    AtomicInteger attempts = new AtomicInteger();
    MetadataStorage blockedStorage =
        createStatusFailingStorage(entity -> true, 403, rebuildRequired, attempts);

    try {
      createRebuilder(blockedStorage).rebuild();
      Assert.fail("Expected rebuild to abort on 403");
    } catch (IOException e) {
      // expected
    }
    Assert.assertEquals(1, attempts.get());
    Assert.assertTrue(rebuildRequired.get());
  }

  @Test
  public void testRebuildAbortsWhenSkippedCapExceeded() throws Exception {
    AtomicBoolean rebuildRequired = new AtomicBoolean(true);
    MetadataStorage refusingStorage =
        createStatusFailingStorage(entity -> true, 400, rebuildRequired, null);

    try {
      createRebuilder(refusingStorage, 200, 1).rebuild();
      Assert.fail("Expected rebuild to abort once refused entities exceed maxSkipped");
    } catch (IOException e) {
      // expected
    }
    Assert.assertTrue(rebuildRequired.get());
  }

  @Test
  public void testRebuildCountsRefusedSharedPluginOnce() throws Exception {
    Store store = getInjector().getInstance(DefaultStore.class);
    ArtifactId apiArtifactId =
        NamespaceId.DEFAULT.artifact(artifact.getName(), artifact.getVersion()).toApiArtifactId();
    PluginClass pluginClass = PluginClass.builder()
        .setName("SharedPlugin").setType("transform").setDescription("shared plugin")
        .setClassName("io.cdap.test.SharedPlugin").setRequirements(Requirements.EMPTY).build();
    Plugin sharedPlugin = new Plugin(Collections.emptyList(), apiArtifactId, pluginClass,
        PluginProperties.builder().build());
    MetadataEntity pluginEntity =
        new PluginId(NamespaceId.DEFAULT.getNamespace(), sharedPlugin).toMetadataEntity();
    List<ApplicationId> appIds = Arrays.asList(NamespaceId.DEFAULT.app("PluginAppA", "v1"),
        NamespaceId.DEFAULT.app("PluginAppB", "v1"), NamespaceId.DEFAULT.app("PluginAppC", "v1"));
    for (ApplicationId appId : appIds) {
      store.addLatestApplication(appId, new ApplicationMeta(appId.getApplication(),
          createAppSpec(appId, apiArtifactId, "plugin app", ImmutableMap.of("p1", sharedPlugin)),
          new ChangeDetail(null, null, null, 1000L)));
    }
    // The storage refuses the plugin, as for a plugin that more applications use than the storage
    // accepts. One application in each page, so that each page writes the plugin again.
    AtomicBoolean rebuildRequired = new AtomicBoolean(true);
    AtomicInteger attempts = new AtomicInteger();
    MetadataStorage refusingStorage = createStatusFailingStorage(
        entity -> entity.equals(pluginEntity), 400, rebuildRequired, null);
    MetadataStorage countingStorage = (MetadataStorage) Proxy.newProxyInstance(
        getClass().getClassLoader(), new Class<?>[]{MetadataStorage.class},
        (proxy, method, args) -> {
          if ("apply".equals(method.getName())
              && ((MetadataMutation) args[0]).getEntity().equals(pluginEntity)) {
            attempts.incrementAndGet();
          }
          try {
            return method.invoke(refusingStorage, args);
          } catch (InvocationTargetException e) {
            throw e.getCause();
          }
        });

    try {
      Assert.assertEquals(1, createRebuilder(countingStorage, 1, 1).rebuild());

      Assert.assertFalse(rebuildRequired.get());
      Assert.assertEquals(1, attempts.get());
      Assert.assertEquals(Metadata.EMPTY, readSystem(pluginEntity));
      for (ApplicationId appId : appIds) {
        Assert.assertFalse(appId.toString(),
            readSystem(appId.toMetadataEntity()).getProperties().isEmpty());
      }
    } finally {
      for (ApplicationId appId : appIds) {
        store.removeApplication(appId);
        storage.apply(new MetadataMutation.Drop(appId.toMetadataEntity()),
            MutationOptions.DEFAULT);
      }
    }
  }

  @Test
  public void testSubscriberRetryDelayDoublesAndCaps() {
    long delay = TimeUnit.MINUTES.toMillis(1);
    Assert.assertEquals(TimeUnit.MINUTES.toMillis(2),
        MetadataSubscriberService.getNextRebuildRetryDelay(delay));
    Assert.assertEquals(TimeUnit.MINUTES.toMillis(4),
        MetadataSubscriberService.getNextRebuildRetryDelay(TimeUnit.MINUTES.toMillis(2)));
    Assert.assertEquals(TimeUnit.MINUTES.toMillis(30),
        MetadataSubscriberService.getNextRebuildRetryDelay(TimeUnit.MINUTES.toMillis(16)));
    Assert.assertEquals(TimeUnit.MINUTES.toMillis(30),
        MetadataSubscriberService.getNextRebuildRetryDelay(TimeUnit.MINUTES.toMillis(30)));
  }

  @Test
  public void testSubscriberDoesNotWaitForRebuild() throws Exception {
    // A storage that holds the check whether a rebuild is required until the test releases it
    CountDownLatch release = new CountDownLatch(1);
    MetadataStorage blockingStorage = (MetadataStorage) Proxy.newProxyInstance(
        getClass().getClassLoader(), new Class<?>[]{MetadataStorage.class},
        (proxy, method, args) -> {
          if ("isRebuildRequired".equals(method.getName())) {
            release.await();
            return false;
          }
          try {
            return method.invoke(storage, args);
          } catch (InvocationTargetException e) {
            throw e.getCause();
          }
        });
    MetadataSubscriberService subscriber = createSubscriber(blockingStorage);
    try {
      // Messages are processed while the rebuild runs
      subscriber.preProcess();
      Assert.assertTrue(subscriber.isRebuildRunning());
      subscriber.preProcess();
      Assert.assertTrue(subscriber.isRebuildRunning());
      release.countDown();
      Tasks.waitFor(false, subscriber::isRebuildRunning, 60, TimeUnit.SECONDS);
    } finally {
      release.countDown();
      subscriber.doShutdown();
    }
  }

  @Test
  public void testShutdownStopsRunningRebuildAndKeepsFlag() throws Exception {
    CountDownLatch inBatch = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    AtomicBoolean rebuildRequired = new AtomicBoolean(true);
    MetadataStorage blockingStorage = (MetadataStorage) Proxy.newProxyInstance(
        getClass().getClassLoader(), new Class<?>[]{MetadataStorage.class},
        (proxy, method, args) -> {
          switch (method.getName()) {
            case "isRebuildRequired":
              return rebuildRequired.get();
            case "markRebuilt":
              rebuildRequired.set(false);
              return null;
            case "batch":
              if (Thread.currentThread().getName().startsWith("system-metadata-rebuild")) {
                inBatch.countDown();
                try {
                  release.await();
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  throw new IOException("interrupted", e);
                }
              }
              break;
            default:
              break;
          }
          try {
            return method.invoke(storage, args);
          } catch (InvocationTargetException e) {
            throw e.getCause();
          }
        });
    MetadataSubscriberService subscriber = createSubscriber(blockingStorage);
    try {
      subscriber.preProcess();
      Assert.assertTrue(inBatch.await(10, TimeUnit.SECONDS));
    } finally {
      // Stopping the subscriber interrupts the running rebuild and waits for it to finish
      subscriber.doShutdown();
      release.countDown();
    }
    Assert.assertFalse(subscriber.isRebuildRunning());
    Assert.assertTrue(rebuildRequired.get());
  }

  @Test
  public void testRebuildDeduplicatesPre68Versions() throws Exception {
    Store store = getInjector().getInstance(Store.class);
    TransactionRunner txRunner = getInjector().getInstance(TransactionRunner.class);
    ArtifactId artifactId = new ArtifactId(artifact.getName(),
        new io.cdap.cdap.api.artifact.ArtifactVersion(artifact.getVersion()), artifact.getScope());
    ApplicationId snapshotApp = NamespaceId.DEFAULT.app("pre68App", ApplicationId.DEFAULT_VERSION);
    ApplicationId v1App = NamespaceId.DEFAULT.app("pre68App", "1.0");
    try {
      store.addApplication(v1App, new ApplicationMeta("pre68App",
          createAppSpec(v1App, artifactId, "old version", Collections.emptyMap()),
          new ChangeDetail("old", null, null, 1000L)), true);
      store.addApplication(snapshotApp, new ApplicationMeta("pre68App",
          createAppSpec(snapshotApp, artifactId, "snapshot version", Collections.emptyMap()),
          new ChangeDetail("snapshot", null, null, 2000L)), true);
      // Mark both versions as latest so scanApplications(latestOnly=true) returns both rows,
      // exercising the duplicate-version and cross-page deduplication path.
      TransactionRunners.run(txRunner, context -> {
        StructuredTable table =
            context.getTable(StoreDefinition.AppMetadataStore.APPLICATION_SPECIFICATIONS);
        table.update(Arrays.asList(
            Fields.stringField(StoreDefinition.AppMetadataStore.NAMESPACE_FIELD,
                v1App.getNamespace()),
            Fields.stringField(StoreDefinition.AppMetadataStore.APPLICATION_FIELD,
                v1App.getApplication()),
            Fields.stringField(StoreDefinition.AppMetadataStore.VERSION_FIELD, v1App.getVersion()),
            Fields.booleanField(StoreDefinition.AppMetadataStore.LATEST_FIELD, true)));
      });

      // Both single-page and page-size-1 (cross-boundary) rebuilds write the app once with -SNAPSHOT
      for (int pageSize : new int[]{200, 1}) {
        storage.dropIndex();
        storage.createIndex();
        AtomicInteger appWrites = new AtomicInteger();
        MetadataStorage countingStorage = (MetadataStorage) Proxy.newProxyInstance(
            getClass().getClassLoader(), new Class<?>[]{MetadataStorage.class},
            (proxy, method, args) -> {
              if ("batch".equals(method.getName())) {
                for (Object m : (List<?>) args[0]) {
                  MetadataEntity entity = ((MetadataMutation) m).getEntity();
                  if (MetadataEntity.APPLICATION.equals(entity.getType())
                      && "pre68App".equals(entity.getValue(MetadataEntity.APPLICATION))) {
                    appWrites.incrementAndGet();
                  }
                }
              }
              try {
                return method.invoke(storage, args);
              } catch (InvocationTargetException e) {
                throw e.getCause();
              }
            });

        createRebuilder(countingStorage, pageSize).rebuild();
        // 1 write for system metadata + 1 write for creation-time = at most 2, never 2x versions
        Assert.assertTrue("pageSize=" + pageSize + " appWrites=" + appWrites.get(),
            appWrites.get() <= 2);
        Assert.assertEquals("pageSize=" + pageSize, "snapshot version",
            readSystem(snapshotApp.toMetadataEntity())
                .getProperties(MetadataScope.SYSTEM).get("description"));
      }
    } finally {
      store.removeApplication(snapshotApp.getAppReference());
    }
  }

  @Test
  public void testRebuildSkipsCorruptApplicationRow() throws Exception {
    Store store = getInjector().getInstance(Store.class);
    TransactionRunner txRunner = getInjector().getInstance(TransactionRunner.class);
    ApplicationId corruptApp = NamespaceId.DEFAULT.app("corruptApp");
    try {
      // Insert a row whose JSON decodes with a null ApplicationSpecification
      TransactionRunners.run(txRunner, context -> {
        StructuredTable table =
            context.getTable(StoreDefinition.AppMetadataStore.APPLICATION_SPECIFICATIONS);
        table.upsert(Arrays.asList(
            Fields.stringField(StoreDefinition.AppMetadataStore.NAMESPACE_FIELD,
                corruptApp.getNamespace()),
            Fields.stringField(StoreDefinition.AppMetadataStore.APPLICATION_FIELD,
                corruptApp.getApplication()),
            Fields.stringField(StoreDefinition.AppMetadataStore.VERSION_FIELD,
                corruptApp.getVersion()),
            Fields.stringField(StoreDefinition.AppMetadataStore.APPLICATION_DATA_FIELD, "{}"),
            Fields.booleanField(StoreDefinition.AppMetadataStore.LATEST_FIELD, true)));
      });

      AtomicBoolean rebuildRequired = new AtomicBoolean(true);
      MetadataStorage trackingStorage = createFlaggedStorage(rebuildRequired, new AtomicInteger(), 0);
      int skipped = createRebuilder(trackingStorage).rebuild();
      Assert.assertEquals(1, skipped);
      Assert.assertFalse(rebuildRequired.get());
      assertSystemMetadataRestored();
    } finally {
      store.removeApplication(corruptApp.getAppReference());
    }
  }

  @Test
  public void testRebuildSkipsMalformedApplicationJson() throws Exception {
    Store store = getInjector().getInstance(Store.class);
    TransactionRunner txRunner = getInjector().getInstance(TransactionRunner.class);
    ApplicationId corruptApp = NamespaceId.DEFAULT.app("malformedJsonApp");
    try {
      TransactionRunners.run(txRunner, context -> {
        StructuredTable table =
            context.getTable(StoreDefinition.AppMetadataStore.APPLICATION_SPECIFICATIONS);
        table.upsert(Arrays.asList(
            Fields.stringField(StoreDefinition.AppMetadataStore.NAMESPACE_FIELD,
                corruptApp.getNamespace()),
            Fields.stringField(StoreDefinition.AppMetadataStore.APPLICATION_FIELD,
                corruptApp.getApplication()),
            Fields.stringField(StoreDefinition.AppMetadataStore.VERSION_FIELD,
                corruptApp.getVersion()),
            Fields.stringField(StoreDefinition.AppMetadataStore.APPLICATION_DATA_FIELD,
                "{not valid json"),
            Fields.booleanField(StoreDefinition.AppMetadataStore.LATEST_FIELD, true)));
      });

      AtomicBoolean rebuildRequired = new AtomicBoolean(true);
      MetadataStorage trackingStorage = createFlaggedStorage(rebuildRequired, new AtomicInteger(), 0);
      Assert.assertEquals(1, createRebuilder(trackingStorage).rebuild());
      Assert.assertFalse(rebuildRequired.get());
      assertSystemMetadataRestored();
    } finally {
      store.removeApplication(corruptApp.getAppReference());
    }
  }

  @Test
  public void testRebuildPropagatesStorageRuntimeError() throws Exception {
    Predicate<Object[]> isLatestLookup = args -> args.length == 4
        && Integer.valueOf(1).equals(args[1])
        && StoreDefinition.AppMetadataStore.CREATION_TIME_FIELD.equals(args[2]);
    List<RuntimeException> failures = Arrays.asList(
        new RuntimeException("DEADLINE_EXCEEDED"),
        new IllegalStateException("Connection is closed"),
        new NullPointerException("driver error"));
    for (RuntimeException failure : failures) {
      assertStoreErrorPropagates(StoreDefinition.AppMetadataStore.APPLICATION_SPECIFICATIONS,
          isLatestLookup, failure);
      assertStoreErrorPropagates(StoreDefinition.ProgramScheduleStore.PROGRAM_SCHEDULE_TABLE,
          args -> true, failure);
    }
  }

  private void assertStoreErrorPropagates(StructuredTableId tableId,
      Predicate<Object[]> failScanArgs, RuntimeException failure) throws IOException {
    AtomicBoolean injected = new AtomicBoolean();
    AtomicBoolean rebuildRequired = new AtomicBoolean(true);
    MetadataStorage trackingStorage = createFlaggedStorage(rebuildRequired, new AtomicInteger(), 0);
    TransactionRunner delegate = getInjector().getInstance(TransactionRunner.class);
    TransactionRunner failingTxRunner = runnable -> delegate.run(context -> runnable.run(
        id -> tableId.equals(id)
            ? wrapTableWithFailingScan(context.getTable(id), failScanArgs, failure, injected)
            : context.getTable(id)));
    try {
      createRebuilder(trackingStorage, failingTxRunner).rebuild();
      Assert.fail("Expected rebuild to propagate " + failure);
    } catch (RuntimeException e) {
      Assert.assertSame(failure, e);
    }
    Assert.assertTrue(injected.get());
    Assert.assertTrue(rebuildRequired.get());
  }

  private StructuredTable wrapTableWithFailingScan(StructuredTable table,
      Predicate<Object[]> failScanArgs, RuntimeException failure, AtomicBoolean injected) {
    return (StructuredTable) Proxy.newProxyInstance(
        getClass().getClassLoader(), new Class<?>[]{StructuredTable.class},
        (proxy, method, args) -> {
          if ("scan".equals(method.getName()) && failScanArgs.test(args)) {
            injected.set(true);
            throw failure;
          }
          try {
            return method.invoke(table, args);
          } catch (InvocationTargetException e) {
            throw e.getCause();
          }
        });
  }

  /**
   * Returns a storage that fails writes of the given entities with the given HTTP status, and
   * records whether a rebuild is required.
   */
  private MetadataStorage createStatusFailingStorage(Predicate<MetadataEntity> failing,
      int status, AtomicBoolean rebuildRequired, @Nullable AtomicInteger attempts) {
    return (MetadataStorage) Proxy.newProxyInstance(
        getClass().getClassLoader(), new Class<?>[]{MetadataStorage.class},
        (proxy, method, args) -> {
          switch (method.getName()) {
            case "batch":
              if (attempts != null) {
                attempts.incrementAndGet();
              }
              for (Object mutation : (List<?>) args[0]) {
                if (failing.test(((MetadataMutation) mutation).getEntity())) {
                  throw new MetadataStorageException("failed batch", null, status);
                }
              }
              break;
            case "apply":
              if (attempts != null) {
                attempts.incrementAndGet();
              }
              if (failing.test(((MetadataMutation) args[0]).getEntity())) {
                throw new MetadataStorageException("failed entity", null, status);
              }
              break;
            case "markRebuilt":
              rebuildRequired.set(false);
              return null;
            default:
              break;
          }
          try {
            return method.invoke(storage, args);
          } catch (InvocationTargetException e) {
            throw e.getCause();
          }
        });
  }

  private SystemMetadataRebuilder createRebuilder(MetadataStorage targetStorage) {
    return createRebuilder(targetStorage, 200, 100);
  }

  private SystemMetadataRebuilder createRebuilder(MetadataStorage targetStorage,
      int appPageSize) {
    return createRebuilder(targetStorage, appPageSize, 100);
  }

  private SystemMetadataRebuilder createRebuilder(MetadataStorage targetStorage,
      int appPageSize, int maxSkipped) {
    return createRebuilder(targetStorage, getInjector().getInstance(TransactionRunner.class),
        appPageSize, maxSkipped);
  }

  private SystemMetadataRebuilder createRebuilder(MetadataStorage targetStorage,
      TransactionRunner txRunner) {
    return createRebuilder(targetStorage, txRunner, 200, 100);
  }

  private SystemMetadataRebuilder createRebuilder(MetadataStorage targetStorage,
      TransactionRunner txRunner, int appPageSize, int maxSkipped) {
    Injector injector = getInjector();
    // No delay between the attempts to write an entity, so that refused writes do not slow tests.
    return new SystemMetadataRebuilder(targetStorage, txRunner,
        injector.getInstance(ArtifactStore.class),
        injector.getInstance(MetricsCollectionService.class), 0, appPageSize, maxSkipped);
  }

  private MetadataStorage createFlaggedStorage(AtomicBoolean rebuildRequired,
      AtomicInteger checks, int initialFailures) {
    AtomicInteger remainingFailures = new AtomicInteger(initialFailures);
    return (MetadataStorage) Proxy.newProxyInstance(
        getClass().getClassLoader(), new Class<?>[]{MetadataStorage.class},
        (proxy, method, args) -> {
          switch (method.getName()) {
            case "isRebuildRequired":
              checks.incrementAndGet();
              if (remainingFailures.getAndDecrement() > 0) {
                throw new IOException("storage temporarily unavailable");
              }
              return rebuildRequired.get();
            case "markRebuilt":
              rebuildRequired.set(false);
              return null;
            default:
              try {
                return method.invoke(storage, args);
              } catch (InvocationTargetException e) {
                throw e.getCause();
              }
          }
        });
  }

  private MetadataSubscriberService createSubscriber(MetadataStorage targetStorage) {
    Injector injector = getInjector();
    TransactionRunner transactionRunner = injector.getInstance(TransactionRunner.class);
    MetricsCollectionService metrics = injector.getInstance(MetricsCollectionService.class);
    return new MetadataSubscriberService(
        injector.getInstance(CConfiguration.class), injector.getInstance(MessagingService.class),
        metrics, targetStorage, transactionRunner, createRebuilder(targetStorage));
  }

  /**
   * A runnable that can throw.
   */
  private interface ThrowingRunnable {
    void run() throws Exception;
  }

  private static ApplicationSpecification createAppSpec(ApplicationId appId,
      ArtifactId artifactId, String description,
      Map<String, Plugin> plugins) {
    return new DefaultApplicationSpecification(
        appId.getApplication(), appId.getVersion(), ProjectInfo.getVersion().toString(),
        description, "", artifactId,
        Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(),
        Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(),
        Collections.emptyMap(), Collections.emptyMap(), plugins);
  }

  private Metadata readSystem(MetadataEntity entity) throws IOException {
    return storage.read(new Read(entity, MetadataScope.SYSTEM));
  }

  private void assertSystemMetadataRestored() throws IOException {
    for (Map.Entry<MetadataEntity, Metadata> entry : deployed.entrySet()) {
      MetadataEntity entity = entry.getKey();
      Map<String, String> expected =
          new HashMap<>(entry.getValue().getProperties(MetadataScope.SYSTEM));
      Metadata rebuilt = readSystem(entity);
      Map<String, String> actual = new HashMap<>(rebuilt.getProperties(MetadataScope.SYSTEM));
      expected.remove(MetadataConstants.CREATION_TIME_KEY);
      if (entity.equals(dataset)) {
        // The rebuild reads the dataset specification without instantiating the dataset or knowing
        // when it was created: it gets the current time, and the instance-derived "batch" tag stays
        // absent.
        String rebuiltCreationTime = actual.remove(MetadataConstants.CREATION_TIME_KEY);
        Assert.assertNotNull(entity.toString(), rebuiltCreationTime);
        Assert.assertTrue(entity.toString(), Long.parseLong(rebuiltCreationTime) > 0);
        Assert.assertEquals(entity.toString(), expected, actual);
        Set<String> expectedTags = new HashSet<>(entry.getValue().getTags(MetadataScope.SYSTEM));
        expectedTags.remove(DatasetSystemMetadataProvider.BATCH_TAG);
        Assert.assertEquals(entity.toString(), expectedTags,
            rebuilt.getTags(MetadataScope.SYSTEM));
        continue;
      }
      // Missing creation-time must be populated from the application store or current time.
      String rebuiltCreationTime = actual.remove(MetadataConstants.CREATION_TIME_KEY);
      Assert.assertNotNull(entity.toString(), rebuiltCreationTime);
      Assert.assertTrue(entity.toString(), Long.parseLong(rebuiltCreationTime) > 0);
      Assert.assertEquals(entity.toString(), expected, actual);
      Assert.assertEquals(entity.toString(), entry.getValue().getTags(MetadataScope.SYSTEM),
          rebuilt.getTags(MetadataScope.SYSTEM));
    }
  }
}
