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

import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.id.Id;
import io.cdap.cdap.common.io.Locations;
import io.cdap.cdap.common.namespace.InMemoryNamespaceAdmin;
import io.cdap.cdap.common.namespace.NamespaceAdmin;
import io.cdap.cdap.common.namespace.NamespacePathLocator;
import io.cdap.cdap.proto.NamespaceMeta;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.security.impersonation.DefaultImpersonator;
import io.cdap.cdap.security.impersonation.EntityImpersonator;
import io.cdap.cdap.security.impersonation.Impersonator;
import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.concurrent.TimeUnit;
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
 * Unit tests for {@link StagedArtifactCleanupService} and staged artifact TTL sweeping in
 * {@link ArtifactStore}.
 */
public class StagedArtifactCleanupServiceTest {

  @Rule
  public final TemporaryFolder tmpFolder = new TemporaryFolder();

  private CConfiguration cConf;
  private Impersonator impersonator;
  private NamespaceAdmin namespaceAdmin;
  private ArtifactStore artifactStore;

  @Before
  public void setUp() throws Exception {
    cConf = CConfiguration.create();
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, tmpFolder.newFolder().getAbsolutePath());
    impersonator = new DefaultImpersonator(cConf, null);
    namespaceAdmin = new InMemoryNamespaceAdmin();
    namespaceAdmin.create(NamespaceMeta.SYSTEM);
    namespaceAdmin.create(NamespaceMeta.DEFAULT);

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
  }

  @Test
  public void testDeletesExpiredStagedArtifactsAndPreservesActiveAndOtherFiles() throws Exception {
    NamespaceId ns2 = new NamespaceId("ns2");
    namespaceAdmin.create(new NamespaceMeta.Builder().setName(ns2).build());

    File dummyJar = createDummyJar("sample.jar");
    Id.Artifact ns1Artifact = Id.Artifact.from(Id.Namespace.DEFAULT, "app1", "1.0.0");
    EntityImpersonator ns1Impersonator =
        new EntityImpersonator(ns1Artifact.toEntityId(), impersonator);
    String expiredNs1Id = artifactStore.stageArtifact(ns1Artifact, dummyJar, ns1Impersonator);
    String activeNs1Id = artifactStore.stageArtifact(ns1Artifact, dummyJar, ns1Impersonator);

    Id.Artifact ns2Artifact = Id.Artifact.from(Id.Namespace.from("ns2"), "app2", "1.0.0");
    EntityImpersonator ns2Impersonator =
        new EntityImpersonator(ns2Artifact.toEntityId(), impersonator);
    String expiredNs2Id = artifactStore.stageArtifact(ns2Artifact, dummyJar, ns2Impersonator);

    Location expiredNs1Loc =
        artifactStore.getStagedArtifactLocation(NamespaceId.DEFAULT, expiredNs1Id);
    Location activeNs1Loc =
        artifactStore.getStagedArtifactLocation(NamespaceId.DEFAULT, activeNs1Id);
    final Location expiredNs2Loc = artifactStore.getStagedArtifactLocation(ns2, expiredNs2Id);

    // Verify staged artifact naming uses the .staged.jar suffix
    Assert.assertTrue(expiredNs1Loc.getName().endsWith(ArtifactStore.STAGED_ARTIFACT_SUFFIX));
    Assert.assertTrue(activeNs1Loc.getName().endsWith(ArtifactStore.STAGED_ARTIFACT_SUFFIX));
    Assert.assertTrue(expiredNs2Loc.getName().endsWith(ArtifactStore.STAGED_ARTIFACT_SUFFIX));

    // Place an unrelated file in the staging directory to confirm it is ignored
    Location unrelatedLoc = Locations.getParent(expiredNs1Loc).append("unrelated.txt");
    try (OutputStream out = unrelatedLoc.getOutputStream()) {
      out.write("keep".getBytes(StandardCharsets.UTF_8));
    }

    long nowMillis = System.currentTimeMillis();
    long twoHoursAgo = nowMillis - TimeUnit.HOURS.toMillis(2);
    long fiveMinutesAgo = nowMillis - TimeUnit.MINUTES.toMillis(5);
    Assert.assertTrue(new File(expiredNs1Loc.toURI()).setLastModified(twoHoursAgo));
    Assert.assertTrue(new File(activeNs1Loc.toURI()).setLastModified(fiveMinutesAgo));
    Assert.assertTrue(new File(expiredNs2Loc.toURI()).setLastModified(twoHoursAgo));
    Assert.assertTrue(new File(unrelatedLoc.toURI()).setLastModified(twoHoursAgo));

    cConf.setLong(Constants.AppFabric.STAGED_ARTIFACT_TTL_SECONDS, 3600L);
    Clock fixedClock = Clock.fixed(Instant.ofEpochMilli(nowMillis), ZoneOffset.UTC);
    StagedArtifactCleanupService service =
        new StagedArtifactCleanupService(cConf, artifactStore, namespaceAdmin, fixedClock);

    int deleted = service.cleanupExpiredStagedArtifacts();

    Assert.assertEquals(2, deleted);
    Assert.assertFalse(expiredNs1Loc.exists());
    Assert.assertFalse(expiredNs2Loc.exists());
    Assert.assertTrue(activeNs1Loc.exists());
    Assert.assertTrue(unrelatedLoc.exists());
  }

  @Test
  public void testFailureInOneNamespaceDoesNotBlockOtherNamespaces() throws Exception {
    NamespaceId ns2 = new NamespaceId("ns2");
    namespaceAdmin.create(new NamespaceMeta.Builder().setName(ns2).build());

    File dummyJar = createDummyJar("sample2.jar");
    Id.Artifact ns2Artifact = Id.Artifact.from(Id.Namespace.from("ns2"), "app2", "1.0.0");
    EntityImpersonator ns2Impersonator =
        new EntityImpersonator(ns2Artifact.toEntityId(), impersonator);
    String expiredNs2Id = artifactStore.stageArtifact(ns2Artifact, dummyJar, ns2Impersonator);
    Location expiredNs2Loc = artifactStore.getStagedArtifactLocation(ns2, expiredNs2Id);

    long nowMillis = System.currentTimeMillis();
    Assert.assertTrue(new File(expiredNs2Loc.toURI())
        .setLastModified(nowMillis - TimeUnit.HOURS.toMillis(2)));

    ArtifactStore spyStore = Mockito.spy(artifactStore);
    Mockito.doThrow(new IOException("Simulated failure in default namespace"))
        .when(spyStore)
        .deleteExpiredStagedArtifacts(Mockito.eq(NamespaceId.DEFAULT), Mockito.anyLong());

    cConf.setLong(Constants.AppFabric.STAGED_ARTIFACT_TTL_SECONDS, 3600L);
    Clock fixedClock = Clock.fixed(Instant.ofEpochMilli(nowMillis), ZoneOffset.UTC);
    StagedArtifactCleanupService service =
        new StagedArtifactCleanupService(cConf, spyStore, namespaceAdmin, fixedClock);

    int deleted = service.cleanupExpiredStagedArtifacts();

    Assert.assertEquals(1, deleted);
    Assert.assertFalse(expiredNs2Loc.exists());
  }

  @Test
  public void testServiceLifecycleEnabledAndDisabled() {
    CConfiguration disabledConf = CConfiguration.copy(cConf);
    disabledConf.setLong(Constants.AppFabric.STAGED_ARTIFACT_CLEANUP_INTERVAL_SECONDS, 0L);
    StagedArtifactCleanupService disabledService =
        new StagedArtifactCleanupService(disabledConf, artifactStore, namespaceAdmin);
    disabledService.startAsync().awaitRunning();
    Assert.assertTrue(disabledService.isRunning());
    disabledService.stopAsync().awaitTerminated();

    CConfiguration enabledConf = CConfiguration.copy(cConf);
    enabledConf.setLong(Constants.AppFabric.STAGED_ARTIFACT_CLEANUP_INTERVAL_SECONDS, 3600L);
    enabledConf.setLong(Constants.AppFabric.STAGED_ARTIFACT_TTL_SECONDS, 3600L);
    StagedArtifactCleanupService enabledService =
        new StagedArtifactCleanupService(enabledConf, artifactStore, namespaceAdmin);
    enabledService.startAsync().awaitRunning();
    Assert.assertTrue(enabledService.isRunning());
    enabledService.stopAsync().awaitTerminated();
  }

  private File createDummyJar(String name) throws IOException {
    File file = tmpFolder.newFile(name);
    Files.write(file.toPath(), "staged-jar".getBytes(StandardCharsets.UTF_8));
    return file;
  }
}
