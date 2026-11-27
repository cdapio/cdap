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

import com.google.common.base.Stopwatch;
import com.google.common.collect.Lists;
import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.cdap.cdap.api.app.ApplicationSpecification;
import io.cdap.cdap.api.artifact.ApplicationClass;
import io.cdap.cdap.api.artifact.ArtifactInfo;
import io.cdap.cdap.api.artifact.ArtifactScope;
import io.cdap.cdap.api.dataset.DatasetProperties;
import io.cdap.cdap.api.dataset.DatasetSpecification;
import io.cdap.cdap.api.metadata.MetadataEntity;
import io.cdap.cdap.api.metadata.MetadataScope;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.app.store.ScanApplicationsRequest;
import io.cdap.cdap.data2.datafabric.dataset.DatasetsUtil;
import io.cdap.cdap.data2.datafabric.dataset.instance.DatasetInstanceManager;
import io.cdap.cdap.data2.metadata.system.ArtifactSystemMetadataWriter;
import io.cdap.cdap.data2.metadata.system.DatasetSystemMetadataProvider;
import io.cdap.cdap.data2.metadata.system.DelegateSystemMetadataWriter;
import io.cdap.cdap.data2.metadata.writer.MetadataServiceClient;
import io.cdap.cdap.data2.metadata.writer.NoOpMetadataServiceClient;
import io.cdap.cdap.internal.app.deploy.pipeline.MetadataWriterStage;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactDetail;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactStore;
import io.cdap.cdap.internal.app.store.AppMetadataStore;
import io.cdap.cdap.internal.app.store.ApplicationMeta;
import io.cdap.cdap.metadata.profile.ProfileMetadataMessageProcessor;
import io.cdap.cdap.proto.NamespaceMeta;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.ArtifactId;
import io.cdap.cdap.proto.id.DatasetId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.spi.data.transaction.TransactionRunner;
import io.cdap.cdap.spi.data.transaction.TransactionRunners;
import io.cdap.cdap.spi.metadata.Metadata;
import io.cdap.cdap.spi.metadata.MetadataChange;
import io.cdap.cdap.spi.metadata.MetadataConstants;
import io.cdap.cdap.spi.metadata.MetadataMutation;
import io.cdap.cdap.spi.metadata.MetadataStorage;
import io.cdap.cdap.spi.metadata.MutationOptions;
import io.cdap.cdap.spi.metadata.ScopedName;
import io.cdap.cdap.store.DefaultNamespaceStore;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Writes the metadata that CDAP derives from its own stores to the metadata storage again: the
 * system metadata of all artifacts, applications, programs and datasets, the plugin metadata of
 * the applications, and the profile metadata of programs and schedules.
 *
 * <p>Use this after the metadata storage lost metadata. All writes add to the metadata that the
 * storage has. They remove nothing and keep the creation time of an entity that the storage
 * knows. Thus it is safe to run this when the storage is complete and more than one time. An
 * entity deleted while this runs can reappear with only its system metadata; delete it again, or
 * rebuild while no applications or datasets are deleted.
 *
 * <p>The metadata storage is the only store of these items. If the storage lost them, they stay
 * lost:
 * <ul>
 *   <li>tags and properties that users added;</li>
 *   <li>system metadata that an application emitted when it was deployed;</li>
 *   <li>system metadata that needs an instance of a dataset, for example its "batch" tag;</li>
 *   <li>the creation time of datasets. An artifact gets the time of the rebuild as its creation
 *   time.</li>
 * </ul>
 */
@Singleton
public class SystemMetadataRebuilder {

  private static final Logger LOG = LoggerFactory.getLogger(SystemMetadataRebuilder.class);
  private static final int BATCH_SIZE = 100;
  // A storage that refuses this many writes in a row is not usable, rather than refusing entities
  private static final int MAX_CONSECUTIVE_FAILURES = 10;
  private static final int MAX_LOGGED_SKIPPED = 10;
  private static final ScopedName CREATION_TIME =
      new ScopedName(MetadataScope.SYSTEM, MetadataConstants.CREATION_TIME_KEY);
  // No need to wait until a search sees each write.
  private static final MutationOptions WRITE_OPTIONS =
      MutationOptions.builder().setAsynchronous(true).build();
  // The system metadata writers need a client for a method that this class does not call.
  private static final MetadataServiceClient UNUSED_CLIENT = new NoOpMetadataServiceClient();

  private final MetadataStorage metadataStorage;
  private final TransactionRunner transactionRunner;
  private final ArtifactStore artifactStore;
  private final MetricsCollectionService metricsCollectionService;
  private final ReentrantLock lock = new ReentrantLock();

  @Inject
  SystemMetadataRebuilder(MetadataStorage metadataStorage, TransactionRunner transactionRunner,
      ArtifactStore artifactStore, MetricsCollectionService metricsCollectionService) {
    this.metadataStorage = metadataStorage;
    this.transactionRunner = transactionRunner;
    this.artifactStore = artifactStore;
    this.metricsCollectionService = metricsCollectionService;
  }

  /**
   * Writes the metadata of all entities to the metadata storage, unless a rebuild is running
   * already. Does not wait for a running rebuild, so that callers are not blocked while it runs.
   *
   * @param drop whether to first delete all metadata, also the metadata that users added. Use
   *     this if the index of the metadata storage is not usable.
   * @return false if a rebuild is running already, true after this rebuild completed
   * @throws IOException if the index cannot be dropped or created again, or if the rebuild fails,
   *     as for {@link #rebuild()}
   */
  public boolean tryRebuild(boolean drop) throws IOException {
    if (!lock.tryLock()) {
      return false;
    }
    try {
      if (drop) {
        LOG.warn("Deleting all metadata from the metadata storage.");
        metadataStorage.dropIndex();
      }
      try {
        if (drop) {
          metadataStorage.createIndex();
        }
        doRebuild(!drop);
      } catch (IOException | RuntimeException e) {
        if (drop) {
          // The new index does not record that a rebuild is required, so nothing retries it.
          LOG.error("Failed to write the system metadata after deleting all metadata. The "
              + "metadata storage stays incomplete until a rebuild succeeds.", e);
        }
        throw e;
      }
      return true;
    } finally {
      lock.unlock();
    }
  }

  /**
   * Writes the metadata of all entities to the metadata storage, and records in the storage that
   * this is complete. Waits for a rebuild that is running already.
   *
   * @throws IOException if a store cannot be read, or if the metadata storage refuses many writes
   *     in a row, for example because it is not available. Entities that the storage refuses
   *     are skipped and logged. The metadata that was written before a failure stays.
   */
  public void rebuild() throws IOException {
    lock.lock();
    try {
      doRebuild(true);
    } finally {
      lock.unlock();
    }
  }

  private void doRebuild(boolean preserveExistingCreationTime) throws IOException {
    LOG.info("Writing the system metadata of all entities to the metadata storage again.");
    final Stopwatch stopwatch = Stopwatch.createStarted();
    List<NamespaceId> namespaces = listNamespaces();
    // Artifacts go first: the metadata of an application needs the classes of its artifact.
    Map<ArtifactId, ArtifactDetail> artifacts = readArtifacts(namespaces);
    Progress progress = new Progress(preserveExistingCreationTime);
    writeCreates("artifacts", collectArtifactMetadata(artifacts), progress);

    for (NamespaceId namespace : namespaces) {
      String in = " in namespace " + namespace.getNamespace();
      // Programs get system metadata from their application and from the profiles. Merge both, so
      // that every entity is written one time.
      List<MetadataMutation> updates =
          toUpdates(collectApplicationMetadata(namespace, artifacts), progress);
      updates.addAll(collectProfileMetadata(namespace));
      write("applications, programs, schedules and plugins" + in, mergeUpdates(updates),
          progress);
      writeCreates("datasets" + in, collectDatasetMetadata(namespace), progress);
    }
    progress.logSkipped();
    metadataStorage.markRebuilt();
    LOG.info("Finished writing the system metadata of all entities to the metadata storage in {} "
        + "seconds.", stopwatch.elapsed(TimeUnit.SECONDS));
  }

  /**
   * Returns the system namespace and the namespaces in the namespace store. The system namespace
   * has artifacts and applications, but is not in the namespace store.
   */
  private List<NamespaceId> listNamespaces() {
    List<NamespaceId> namespaces = new ArrayList<>();
    namespaces.add(NamespaceId.SYSTEM);
    for (NamespaceMeta meta : new DefaultNamespaceStore(transactionRunner).list()) {
      namespaces.add(meta.getNamespaceId());
    }
    return namespaces;
  }

  private Map<ArtifactId, ArtifactDetail> readArtifacts(List<NamespaceId> namespaces)
      throws IOException {
    Map<ArtifactId, ArtifactDetail> artifacts = new HashMap<>();
    for (NamespaceId namespace : namespaces) {
      for (ArtifactDetail artifact : artifactStore.getArtifacts(namespace)) {
        artifacts.put(artifactKey(namespace, artifact.getDescriptor().getArtifactId()), artifact);
      }
    }
    return artifacts;
  }

  private static List<MetadataMutation.Create> collectArtifactMetadata(
      Map<ArtifactId, ArtifactDetail> artifacts) {
    List<MetadataMutation.Create> mutations = new ArrayList<>();
    artifacts.forEach((artifactId, artifact) -> mutations.add(
        new ArtifactSystemMetadataWriter(UNUSED_CLIENT, artifactId, new ArtifactInfo(
            artifact.getDescriptor().getArtifactId(), artifact.getMeta().getClasses(),
            artifact.getMeta().getProperties())).getMetadataMutation()));
    return mutations;
  }

  private List<MetadataMutation.Create> collectApplicationMetadata(NamespaceId namespace,
      Map<ArtifactId, ArtifactDetail> artifacts) throws IOException {
    return TransactionRunners.run(transactionRunner, context -> {
      List<MetadataMutation.Create> mutations = new ArrayList<>();
      AppMetadataStore.create(context).scanApplications(
          // All versions of an application share its metadata. The latest version counts.
          ScanApplicationsRequest.builder().setNamespaceId(namespace).setLatestOnly(true).build(),
          entry -> {
            ApplicationId appId = entry.getKey();
            ApplicationMeta meta = entry.getValue();
            // An application that has no record of its creation gets the current time, in the
            // same way as a new application.
            long creationTime = meta.getChange() == null ? System.currentTimeMillis()
                : meta.getChange().getCreationTimeMillis();
            mutations.addAll(MetadataWriterStage.createSystemMetadataMutations(
                UNUSED_CLIENT, appId, meta.getSpec(),
                getApplicationClass(appId, meta.getSpec(), artifacts),
                String.valueOf(creationTime), null));
            return true;
          });
      return mutations;
    }, IOException.class);
  }

  /**
   * Returns the application class of an application. The metadata uses it for the capabilities
   * that the application requires.
   *
   * <p>The application store does not record the name of the class. Therefore this method can
   * only tell the class if the artifact has exactly one application class, which is the usual
   * case. Otherwise it returns a class without requirements.
   */
  private static ApplicationClass getApplicationClass(ApplicationId appId,
      ApplicationSpecification appSpec,
      Map<ArtifactId, ArtifactDetail> artifacts) {
    NamespaceId artifactNamespace = appSpec.getArtifactId().getScope() == ArtifactScope.SYSTEM
        ? NamespaceId.SYSTEM : appId.getNamespaceId();
    ArtifactDetail artifact =
        artifacts.get(artifactKey(artifactNamespace, appSpec.getArtifactId()));
    if (artifact != null) {
      Set<ApplicationClass> classes = artifact.getMeta().getClasses().getApps();
      if (classes.size() == 1) {
        return classes.iterator().next();
      }
    }
    return new ApplicationClass(appSpec.getName(), "", null);
  }

  private static ArtifactId artifactKey(NamespaceId namespace,
      io.cdap.cdap.api.artifact.ArtifactId artifactId) {
    return namespace.artifact(artifactId.getName(), artifactId.getVersion().getVersion());
  }

  private List<MetadataMutation.Create> collectDatasetMetadata(NamespaceId namespace) {
    List<MetadataMutation.Create> mutations = new ArrayList<>();
    for (DatasetSpecification spec : new DatasetInstanceManager(transactionRunner)
        .getAll(namespace)) {
      DatasetId datasetId = namespace.dataset(spec.getName());
      // Only user datasets have system metadata.
      if (!DatasetsUtil.isUserDataset(datasetId)) {
        continue;
      }
      Map<String, String> properties = spec.getOriginalProperties() == null
          ? spec.getProperties() : spec.getOriginalProperties();
      mutations.add(new DelegateSystemMetadataWriter(UNUSED_CLIENT, datasetId,
          new DatasetSystemMetadataProvider(datasetId, DatasetProperties.of(properties), null,
              spec.getType(), spec.getDescription())).getMetadataMutation());
    }
    return mutations;
  }

  /**
   * Returns the profile metadata of the programs and schedules of a namespace, and the plugin
   * metadata of its applications. Reads in a transaction, so that the writes, which can take
   * long, happen after it.
   */
  private List<MetadataMutation> collectProfileMetadata(NamespaceId namespace)
      throws IOException {
    return TransactionRunners.run(transactionRunner, context -> {
      return new ProfileMetadataMessageProcessor(metadataStorage, context,
          metricsCollectionService).collectMetadata(namespace);
    }, IOException.class);
  }

  /**
   * Turns the mutations of the writers of system metadata into updates. Such a mutation creates
   * the system metadata of an entity: it removes the system metadata that it does not contain,
   * and it keeps the creation time that the storage has. An update removes nothing, but it
   * replaces all properties that it contains. Therefore, unless the rebuild started from an empty
   * index, the update leaves out the creation time, and {@link #writeCreationTimes} writes it
   * afterwards for the entities that had none. This avoids reading every entity before writing it.
   */
  private static List<MetadataMutation> toUpdates(List<MetadataMutation.Create> creates,
      Progress progress) {
    List<MetadataMutation> updates = new ArrayList<>(creates.size());
    for (MetadataMutation.Create create : creates) {
      Metadata metadata = create.getMetadata();
      String creationTime = metadata.getProperties().get(CREATION_TIME);
      if (progress.preserveExistingCreationTime && creationTime != null) {
        Map<ScopedName, String> properties = new HashMap<>(metadata.getProperties());
        properties.remove(CREATION_TIME);
        metadata = new Metadata(metadata.getTags(), properties);
        progress.creationTimes.put(create.getEntity(), creationTime);
      }
      updates.add(new MetadataMutation.Update(create.getEntity(), metadata));
    }
    return updates;
  }

  /**
   * Merges the updates for the same entity into one update, so that every entity occurs one time
   * in a batch of writes.
   */
  private static List<MetadataMutation> mergeUpdates(List<MetadataMutation> updates) {
    Map<MetadataEntity, Metadata> merged = new LinkedHashMap<>();
    List<MetadataMutation> nonUpdates = new ArrayList<>();
    for (MetadataMutation mutation : updates) {
      if (!(mutation instanceof MetadataMutation.Update)) {
        nonUpdates.add(mutation);
        continue;
      }
      Metadata metadata = ((MetadataMutation.Update) mutation).getUpdates();
      merged.merge(mutation.getEntity(), metadata, (first, second) -> {
        Set<ScopedName> tags = new HashSet<>(first.getTags());
        tags.addAll(second.getTags());
        Map<ScopedName, String> properties = new HashMap<>(first.getProperties());
        properties.putAll(second.getProperties());
        return new Metadata(tags, properties);
      });
    }
    List<MetadataMutation> result = new ArrayList<>(merged.size() + nonUpdates.size());
    merged.forEach((entity, metadata) -> result.add(new MetadataMutation.Update(entity, metadata)));
    result.addAll(nonUpdates);
    return result;
  }

  private void writeCreates(String description, List<MetadataMutation.Create> creates,
      Progress progress) throws IOException {
    write(description, toUpdates(creates, progress), progress);
  }

  private void write(String description, List<MetadataMutation> updates, Progress progress)
      throws IOException {
    int writtenBefore = progress.written;
    for (List<MetadataMutation> batch : Lists.partition(updates, BATCH_SIZE)) {
      List<MetadataChange> changes;
      try {
        changes = metadataStorage.batch(batch, WRITE_OPTIONS);
        progress.consecutiveFailures = 0;
      } catch (IOException e) {
        // The storage can refuse a single entity, for example one that exceeds a limit of the
        // index. Write the entities one by one, so that one entity cannot stop the rebuild.
        LOG.warn("Unable to write a batch of {} entities, writing them one by one",
            batch.size(), e);
        changes = writeEach(batch, progress);
      }
      progress.written += changes.size();
      writeCreationTimes(changes, progress);
    }
    LOG.info("Wrote the system metadata of {} entities: {}.", progress.written - writtenBefore,
        description);
  }

  private void writeCreationTimes(List<MetadataChange> changes, Progress progress)
      throws IOException {
    List<MetadataMutation> updates = new ArrayList<>();
    for (MetadataChange change : changes) {
      String creationTime = progress.creationTimes.remove(change.getEntity());
      if (creationTime != null
          && !change.getBefore().getProperties().containsKey(CREATION_TIME)) {
        updates.add(new MetadataMutation.Update(change.getEntity(), new Metadata(
            Collections.emptySet(), Collections.singletonMap(CREATION_TIME, creationTime))));
      }
    }
    if (updates.isEmpty()) {
      return;
    }
    try {
      metadataStorage.batch(updates, WRITE_OPTIONS);
      progress.consecutiveFailures = 0;
    } catch (IOException e) {
      LOG.warn("Unable to write the creation time of {} entities, writing them one by one",
          updates.size(), e);
      writeEach(updates, progress);
    }
  }

  /**
   * Writes each mutation by itself, and records the entity of each mutation that fails.
   *
   * @return the changes of the mutations that succeeded
   * @throws IOException if the storage refuses too many writes in a row. The rebuild then fails.
   */
  private List<MetadataChange> writeEach(List<MetadataMutation> mutations, Progress progress)
      throws IOException {
    List<MetadataChange> changes = new ArrayList<>(mutations.size());
    for (MetadataMutation mutation : mutations) {
      try {
        changes.add(metadataStorage.apply(mutation, WRITE_OPTIONS));
        progress.consecutiveFailures = 0;
      } catch (IOException e) {
        if (++progress.consecutiveFailures >= MAX_CONSECUTIVE_FAILURES) {
          throw e;
        }
        LOG.warn("Unable to write the system metadata of {}: {}", mutation.getEntity(),
            e.getMessage());
        progress.failed.add(mutation.getEntity());
      }
    }
    return changes;
  }

  private static final class Progress {
    private final boolean preserveExistingCreationTime;
    private int written;
    private int consecutiveFailures;
    private final List<MetadataEntity> failed = new ArrayList<>();
    private final Map<MetadataEntity, String> creationTimes = new HashMap<>();

    private Progress(boolean preserveExistingCreationTime) {
      this.preserveExistingCreationTime = preserveExistingCreationTime;
    }

    private void logSkipped() {
      if (!failed.isEmpty()) {
        LOG.error("Skipped {} writes that the metadata storage refused, for example for {}.",
            failed.size(),
            failed.subList(0, Math.min(MAX_LOGGED_SKIPPED, failed.size())));
      }
    }
  }
}
