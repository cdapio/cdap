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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Stopwatch;
import com.google.common.collect.Lists;
import com.google.gson.JsonParseException;
import com.google.inject.Inject;
import com.google.inject.Singleton;
import com.google.inject.name.Named;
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
import io.cdap.cdap.common.metadata.MetadataStorageException;
import io.cdap.cdap.common.metadata.MetadataUtil;
import io.cdap.cdap.data.runtime.DataSetsModules;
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
import io.cdap.cdap.proto.id.ApplicationReference;
import io.cdap.cdap.proto.id.ArtifactId;
import io.cdap.cdap.proto.id.DatasetId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProfileId;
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
import java.io.InterruptedIOException;
import java.net.HttpURLConnection;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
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
 * rebuild while no applications or datasets are deleted. Likewise, a change written while this
 * runs, such as a redeployment of an application or a change of a profile, can be overwritten
 * with the state that this read before, until the entity is written again.
 *
 * <p>The metadata storage is the only store of these items. If the storage lost them, they stay
 * lost:
 * <ul>
 *   <li>tags and properties that users added;</li>
 *   <li>system metadata that an application emitted when it was deployed;</li>
 *   <li>system metadata that needs an instance of a dataset, for example its "batch" tag;</li>
 *   <li>the creation time of artifacts and datasets. They get the time of the rebuild as their
 *   creation time.</li>
 * </ul>
 */
@Singleton
public class SystemMetadataRebuilder {

  private static final Logger LOG = LoggerFactory.getLogger(SystemMetadataRebuilder.class);
  // Entities in a write request. Larger requests need fewer round trips to the storage.
  private static final int BATCH_SIZE = 200;
  // Applications that one transaction reads. Bounds the memory and the length of the transactions.
  private static final int DEFAULT_APP_PAGE_SIZE = 200;
  // A storage that refuses more entities is not usable, for example because of broken mappings
  private static final int DEFAULT_MAX_SKIPPED = 100;
  // Attempts for a write, so that temporary errors of the storage, such as throttling or an
  // unavailable shard, do not fail the rebuild. The delays are 1, 2, 4 and 8 seconds.
  private static final int WRITE_ATTEMPTS = 5;
  private static final long DEFAULT_RETRY_DELAY_MILLIS = 1000;
  private static final int MAX_LOGGED_SKIPPED = 10;
  private static final ScopedName CREATION_TIME =
      new ScopedName(MetadataScope.SYSTEM, MetadataConstants.CREATION_TIME_KEY);
  // No need to wait until a search sees each write: the periodic refresh of the index makes the
  // writes visible.
  private static final MutationOptions WRITE_OPTIONS =
      MutationOptions.builder().setAsynchronous(true).build();
  // The system metadata writers need a client for a method that this class does not call.
  private static final MetadataServiceClient UNUSED_CLIENT = new NoOpMetadataServiceClient();

  private final MetadataStorage metadataStorage;
  private final TransactionRunner transactionRunner;
  private final ArtifactStore artifactStore;
  private final MetricsCollectionService metricsCollectionService;
  private final long retryDelayMillis;
  private final int appPageSize;
  private final int maxSkipped;

  /**
   * Uses the base metadata storage rather than the audited one, so that rewriting the metadata of
   * all entities does not publish an audit message for each of them.
   */
  @Inject
  SystemMetadataRebuilder(@Named(DataSetsModules.SPI_BASE_IMPL) MetadataStorage metadataStorage,
      TransactionRunner transactionRunner, ArtifactStore artifactStore,
      MetricsCollectionService metricsCollectionService) {
    this(metadataStorage, transactionRunner, artifactStore, metricsCollectionService,
        DEFAULT_RETRY_DELAY_MILLIS, DEFAULT_APP_PAGE_SIZE, DEFAULT_MAX_SKIPPED);
  }

  @VisibleForTesting
  SystemMetadataRebuilder(MetadataStorage metadataStorage, TransactionRunner transactionRunner,
      ArtifactStore artifactStore, MetricsCollectionService metricsCollectionService,
      long retryDelayMillis, int appPageSize, int maxSkipped) {
    this.metadataStorage = metadataStorage;
    this.transactionRunner = transactionRunner;
    this.artifactStore = artifactStore;
    this.metricsCollectionService = metricsCollectionService;
    this.retryDelayMillis = retryDelayMillis;
    this.appPageSize = appPageSize;
    this.maxSkipped = maxSkipped;
  }

  /**
   * Writes the metadata of all entities to the metadata storage, and records in the storage that
   * this is complete.
   *
   * @return the number of entities that were skipped: entities that the metadata storage refused
   *     as invalid, and applications that cannot be read
   * @throws IOException if a store cannot be read, if the metadata storage cannot write after
   *     retries or cannot accept writes, for example because it is not available, or if it
   *     refuses many entities. Entities that the storage refuses as invalid are skipped and
   *     logged. The metadata that was written before a failure stays.
   */
  @VisibleForTesting
  int rebuild() throws IOException {
    return doRebuild();
  }

  /**
   * Writes the metadata of all entities to the metadata storage if the storage records that this
   * is required.
   *
   * @throws IOException if the record cannot be read, or as for {@link #rebuild()}
   */
  public void rebuildIfRequired() throws IOException {
    if (metadataStorage.isRebuildRequired()) {
      doRebuild();
    }
  }

  private int doRebuild() throws IOException {
    LOG.info("Writing the system metadata of all entities to the metadata storage again.");
    final Stopwatch stopwatch = Stopwatch.createStarted();
    List<NamespaceId> namespaces = listNamespaces();
    Progress progress = new Progress();
    // Artifacts go first: the metadata of an application needs the class of its artifact.
    Map<ArtifactId, ApplicationClass> appClasses = new HashMap<>();
    for (NamespaceId namespace : namespaces) {
      checkInterrupted();
      writeCreates("artifacts in namespace " + namespace.getNamespace(),
          collectArtifactMetadata(namespace, appClasses), progress);
    }
    for (NamespaceId namespace : namespaces) {
      writeApplications(namespace, appClasses, progress);
      checkInterrupted();
      writeCreates("datasets in namespace " + namespace.getNamespace(),
          collectDatasetMetadata(namespace, progress), progress);
    }
    progress.logSkipped();
    metadataStorage.markRebuilt();
    LOG.info("Finished writing the system metadata of all entities to the metadata storage in {} "
        + "seconds.", stopwatch.elapsed(TimeUnit.SECONDS));
    return progress.failed.size();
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

  /**
   * Returns the metadata of the artifacts of a namespace, and adds the application class of each
   * artifact that has exactly one to the given map. The metadata of an application needs only that
   * class, so the artifacts themselves are not kept.
   */
  private List<MetadataMutation.Create> collectArtifactMetadata(NamespaceId namespace,
      Map<ArtifactId, ApplicationClass> appClasses) throws IOException {
    List<MetadataMutation.Create> mutations = new ArrayList<>();
    for (ArtifactDetail artifact : artifactStore.getArtifacts(namespace)) {
      ArtifactId artifactId = artifactKey(namespace, artifact.getDescriptor().getArtifactId());
      mutations.add(new ArtifactSystemMetadataWriter(UNUSED_CLIENT, artifactId, new ArtifactInfo(
          artifact.getDescriptor().getArtifactId(), artifact.getMeta().getClasses(),
          artifact.getMeta().getProperties())).getMetadataMutation());
      Set<ApplicationClass> classes = artifact.getMeta().getClasses().getApps();
      if (classes.size() == 1) {
        appClasses.put(artifactId, classes.iterator().next());
      }
    }
    return mutations;
  }

  /**
   * Writes the metadata of the applications of a namespace, of their programs and schedules, and
   * of the plugins that they use. Reads and writes a page of applications at a time, so that the
   * memory and the transactions that the rebuild needs do not grow with the number of
   * applications.
   */
  private void writeApplications(NamespaceId namespace,
      Map<ArtifactId, ApplicationClass> appClasses, Progress progress) throws IOException {
    String description = "applications, programs, schedules and plugins in namespace "
        + namespace.getNamespace();
    ApplicationId scanFrom = null;
    ApplicationReference lastAppRef = null;
    while (true) {
      checkInterrupted();
      ApplicationPage page = readApplications(namespace, scanFrom, lastAppRef, appClasses);
      for (ApplicationId failed : page.failed) {
        progress.failed.add(failed.toMetadataEntity());
      }
      // Programs get system metadata from their application and from the profiles. Merge both, so
      // that every entity is written one time.
      write(description, mergeUpdates(toUpdates(page.mutations, progress)), progress);
      if (page.last == null || page.count < appPageSize) {
        return;
      }
      scanFrom = page.last;
      lastAppRef = page.last.getAppReference();
    }
  }

  /**
   * Reads a page of applications in one transaction, and returns the metadata of the applications,
   * of their programs and schedules, and of the plugins that they use. An application whose
   * metadata cannot be derived, for example because its specification cannot be read, is skipped.
   */
  private ApplicationPage readApplications(NamespaceId namespace, @Nullable ApplicationId scanFrom,
      @Nullable ApplicationReference previousAppRef, Map<ArtifactId, ApplicationClass> appClasses)
      throws IOException {
    return TransactionRunners.run(transactionRunner, context -> {
      // The scan cannot throw an IOException, so read the page first.
      List<Map.Entry<ApplicationId, ApplicationMeta>> apps = new ArrayList<>();
      ScanApplicationsRequest.Builder request = ScanApplicationsRequest.builder()
          // All versions of an application share its metadata. The latest version counts.
          .setNamespaceId(namespace).setLatestOnly(true).setLimit(appPageSize);
      if (scanFrom != null) {
        request.setScanFrom(scanFrom);
      }
      AppMetadataStore appStore = AppMetadataStore.create(context);
      appStore.scanApplications(request.build(), entry -> {
        apps.add(entry);
        return true;
      });
      ApplicationPage page = new ApplicationPage();
      if (apps.isEmpty()) {
        return page;
      }
      page.count = apps.size();
      page.last = apps.get(apps.size() - 1).getKey();

      // Pre-6.8 rows have latest=null, so setLatestOnly(true) can return several versions of the
      // same application. Count occurrences so we resolve multi-version and boundary apps with
      // getLatest(), which uses CDAP's standard latest-version rule.
      Map<ApplicationReference, Integer> occurrences = new HashMap<>();
      for (Map.Entry<ApplicationId, ApplicationMeta> entry : apps) {
        occurrences.merge(entry.getKey().getAppReference(), 1, Integer::sum);
      }
      boolean mayHaveMorePages = apps.size() == appPageSize;
      ApplicationReference firstAppRef = apps.get(0).getKey().getAppReference();
      ApplicationReference lastAppRef = page.last.getAppReference();

      ProfileMetadataMessageProcessor profiles =
          new ProfileMetadataMessageProcessor(metadataStorage, context, metricsCollectionService);
      ProfileId namespaceProfile = profiles.getNamespaceProfile(namespace);
      Set<ApplicationReference> processed = new HashSet<>();
      for (Map.Entry<ApplicationId, ApplicationMeta> entry : apps) {
        ApplicationId appId = entry.getKey();
        ApplicationReference appRef = appId.getAppReference();
        if (appRef.equals(previousAppRef) || !processed.add(appRef)) {
          continue;
        }
        boolean needsLatestLookup = occurrences.get(appRef) > 1
            || appRef.equals(firstAppRef)
            || (mayHaveMorePages && appRef.equals(lastAppRef));
        collectApplicationMetadata(entry, needsLatestLookup, appStore, appClasses, profiles,
            namespaceProfile, page);
      }
      return page;
    }, IOException.class);
  }

  /**
   * Adds the metadata of an application to the page. Skips an application whose specification
   * cannot be read. Failures of the stores propagate, so that the transaction is retried or the
   * rebuild fails without recording that it completed.
   */
  private void collectApplicationMetadata(Map.Entry<ApplicationId, ApplicationMeta> entry,
      boolean needsLatestLookup, AppMetadataStore appStore,
      Map<ArtifactId, ApplicationClass> appClasses,
      ProfileMetadataMessageProcessor profiles, ProfileId namespaceProfile, ApplicationPage page)
      throws IOException {
    ApplicationId appId = entry.getKey();
    ApplicationMeta meta;
    boolean useSpecVersion = false;
    try {
      // Reading the scanned value deserializes it, so only read the version that is used
      if (needsLatestLookup) {
        ApplicationReference appRef = appId.getAppReference();
        meta = appStore.getLatest(appRef);
        if (meta == null) {
          // getLatest() finds no version for rows of versions without "-SNAPSHOT" written before
          // 6.8, whose latest flag is not set: use the highest version, as getLatest() intends
          appId = Collections.max(appStore.getAllAppVersionsAppIds(appRef),
              Comparator.comparing(ApplicationId::getVersion));
          meta = appStore.getApplication(appId);
        } else {
          useSpecVersion = true;
        }
      } else {
        meta = entry.getValue();
      }
    } catch (JsonParseException e) {
      LOG.warn("Unable to read the specification of application {}: {}", appId, e.getMessage());
      page.failed.add(appId);
      return;
    }

    List<MetadataMutation> mutations;
    try {
      // Pure in-memory derivation (no store calls): any RuntimeException here is corrupt spec data.
      ApplicationSpecification spec = meta.getSpec();
      Objects.requireNonNull(spec.getPlugins(), "missing plugins");
      if (useSpecVersion) {
        appId = appId.getAppReference().app(spec.getAppVersion());
      }
      // An application that has no record of its creation gets the current time, in the same
      // way as a new application.
      long creationTime = meta.getChange() == null ? System.currentTimeMillis()
          : meta.getChange().getCreationTimeMillis();
      // Add nothing for an application whose metadata cannot be derived completely
      mutations = new ArrayList<>(
          MetadataWriterStage.createSystemMetadataMutations(UNUSED_CLIENT, appId, spec,
              getApplicationClass(appId, spec, appClasses),
              String.valueOf(creationTime), null));
    } catch (RuntimeException e) {
      LOG.warn("Unable to derive the system metadata of application {}: {}", appId,
          e.getMessage());
      page.failed.add(appId);
      return;
    }
    mutations.addAll(profiles.collectMetadata(appId, meta.getSpec(), namespaceProfile));
    page.mutations.addAll(mutations);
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
      ApplicationSpecification appSpec, Map<ArtifactId, ApplicationClass> appClasses) {
    NamespaceId artifactNamespace = appSpec.getArtifactId().getScope() == ArtifactScope.SYSTEM
        ? NamespaceId.SYSTEM : appId.getNamespaceId();
    ApplicationClass appClass =
        appClasses.get(artifactKey(artifactNamespace, appSpec.getArtifactId()));
    return appClass == null ? new ApplicationClass(appSpec.getName(), "", null) : appClass;
  }

  private static ArtifactId artifactKey(NamespaceId namespace,
      io.cdap.cdap.api.artifact.ArtifactId artifactId) {
    return namespace.artifact(artifactId.getName(), artifactId.getVersion().getVersion());
  }

  private List<MetadataMutation.Create> collectDatasetMetadata(NamespaceId namespace,
      Progress progress) {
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
      try {
        mutations.add(new DelegateSystemMetadataWriter(UNUSED_CLIENT, datasetId,
            // The dataset store does not record when a dataset was created. Use the current time,
            // as for artifacts. The rebuild keeps a creation time that the storage has.
            new DatasetSystemMetadataProvider(datasetId, DatasetProperties.of(properties),
                System.currentTimeMillis(), null, spec.getType(), spec.getDescription()))
            .getMetadataMutation());
      } catch (RuntimeException e) {
        // For example a property with an invalid value
        LOG.warn("Unable to derive the system metadata of dataset {}: {}", datasetId,
            e.getMessage());
        progress.failed.add(datasetId.toMetadataEntity());
      }
    }
    return mutations;
  }

  private static void checkInterrupted() throws InterruptedIOException {
    if (Thread.currentThread().isInterrupted()) {
      throw new InterruptedIOException("The rebuild of the system metadata was interrupted");
    }
  }

  /**
   * Turns the mutations of the writers of system metadata into updates. Such a mutation creates
   * the system metadata of an entity: it removes the system metadata that it does not contain,
   * and it keeps the creation time that the storage has. An update removes nothing, but it
   * replaces all properties that it contains. Therefore the update leaves out the creation time,
   * and {@link #writeCreationTimes} writes it afterwards for the entities that had none. This
   * avoids reading every entity before writing it.
   */
  private static List<MetadataMutation> toUpdates(List<? extends MetadataMutation> mutations,
      Progress progress) {
    List<MetadataMutation> updates = new ArrayList<>(mutations.size());
    for (MetadataMutation mutation : mutations) {
      if (!(mutation instanceof MetadataMutation.Create)) {
        updates.add(mutation);
        continue;
      }
      MetadataMutation.Create create = (MetadataMutation.Create) mutation;
      Metadata metadata = create.getMetadata();
      String creationTime = metadata.getProperties().get(CREATION_TIME);
      if (creationTime != null) {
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
   * Merges the updates for the same entity (ignoring application version, matching how the storage
   * derives document ids) into one update, so that every document occurs one time in a batch.
   */
  private static List<MetadataMutation> mergeUpdates(List<MetadataMutation> updates) {
    Map<MetadataEntity, MetadataMutation.Update> merged = new LinkedHashMap<>();
    List<MetadataMutation> nonUpdates = new ArrayList<>();
    for (MetadataMutation mutation : updates) {
      if (!(mutation instanceof MetadataMutation.Update)) {
        nonUpdates.add(mutation);
        continue;
      }
      MetadataMutation.Update update = (MetadataMutation.Update) mutation;
      MetadataEntity key = withoutVersion(update.getEntity());
      merged.merge(key, update, (first, second) -> {
        Set<ScopedName> tags = new HashSet<>(first.getUpdates().getTags());
        tags.addAll(second.getUpdates().getTags());
        Map<ScopedName, String> properties = new HashMap<>(first.getUpdates().getProperties());
        properties.putAll(second.getUpdates().getProperties());
        return new MetadataMutation.Update(first.getEntity(), new Metadata(tags, properties));
      });
    }
    List<MetadataMutation> result = new ArrayList<>(merged.size() + nonUpdates.size());
    result.addAll(merged.values());
    result.addAll(nonUpdates);
    return result;
  }

  private static MetadataEntity withoutVersion(MetadataEntity entity) {
    if (!MetadataUtil.isVersionedEntityType(entity.getType())) {
      return entity;
    }
    MetadataEntity.Builder builder = MetadataEntity.builder();
    for (MetadataEntity.KeyValue kv : entity) {
      if (MetadataEntity.VERSION.equalsIgnoreCase(kv.getKey())) {
        continue;
      }
      if (kv.getKey().equals(entity.getType())) {
        builder.appendAsType(kv.getKey(), kv.getValue());
      } else {
        builder.append(kv.getKey(), kv.getValue());
      }
    }
    return builder.build();
  }

  private void writeCreates(String description, List<MetadataMutation.Create> creates,
      Progress progress) throws IOException {
    write(description, toUpdates(creates, progress), progress);
  }

  private void write(String description, List<MetadataMutation> updates, Progress progress)
      throws IOException {
    int writtenBefore = progress.written;
    for (List<MetadataMutation> batch : Lists.partition(updates, BATCH_SIZE)) {
      checkInterrupted();
      List<MetadataChange> changes = writeBatch(batch, progress);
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
    if (!updates.isEmpty()) {
      writeBatch(updates, progress);
    }
  }

  /**
   * Writes a batch of mutations, and retries it if the storage cannot write it right now. If the
   * storage refuses the batch because it is too large or has invalid entities, writes the
   * mutations one by one, so that only the invalid entities are skipped. Does not write entities
   * that the storage refused before, because it would refuse them again, for example the plugin
   * metadata of a plugin that more applications use than the storage accepts.
   *
   * @return the changes of the mutations that were written
   * @throws IOException if the storage cannot write after retries, or cannot accept writes at
   *     all. The rebuild then fails without recording that it completed, so that it runs again.
   */
  private List<MetadataChange> writeBatch(List<MetadataMutation> mutations, Progress progress)
      throws IOException {
    List<MetadataMutation> batch = excludeRefusedEntities(mutations, progress);
    if (batch.isEmpty()) {
      return Collections.emptyList();
    }
    try {
      return callWithRetries(() -> metadataStorage.batch(batch, WRITE_OPTIONS));
    } catch (IOException e) {
      if (classify(e) != Action.SKIP) {
        throw e;
      }
      LOG.warn("The metadata storage refused a batch of {} entities, writing them one by one: {}",
          batch.size(), e.getMessage());
    }
    List<MetadataChange> changes = new ArrayList<>(batch.size());
    for (MetadataMutation mutation : batch) {
      checkInterrupted();
      try {
        changes.add(callWithRetries(() -> metadataStorage.apply(mutation, WRITE_OPTIONS)));
      } catch (IOException e) {
        if (classify(e) != Action.SKIP) {
          throw e;
        }
        LOG.warn("Skipping the system metadata of {}, which the metadata storage refused: {}",
            mutation.getEntity(), e.getMessage());
        progress.failed.add(mutation.getEntity());
        progress.refused.add(mutation.getEntity());
        if (progress.refused.size() > maxSkipped) {
          throw new IOException(String.format("The metadata storage refused more than %d "
              + "entities. It may not accept any write, for example because of its mappings.",
              maxSkipped), e);
        }
      }
    }
    return changes;
  }

  /**
   * Returns the mutations whose entities the storage has not refused in this rebuild.
   */
  private static List<MetadataMutation> excludeRefusedEntities(List<MetadataMutation> mutations,
      Progress progress) {
    List<MetadataMutation> result = new ArrayList<>(mutations.size());
    for (MetadataMutation mutation : mutations) {
      if (!progress.refused.contains(mutation.getEntity())) {
        result.add(mutation);
      }
    }
    return result;
  }

  /**
   * Calls the storage, and calls it again with a growing delay as long as it fails with an error
   * that a retry can resolve, up to {@link #WRITE_ATTEMPTS} times.
   */
  private <T> T callWithRetries(StorageCall<T> call) throws IOException {
    for (int attempt = 1; ; attempt++) {
      try {
        return call.call();
      } catch (IOException e) {
        if (classify(e) != Action.RETRY || attempt >= WRITE_ATTEMPTS) {
          throw e;
        }
        try {
          TimeUnit.MILLISECONDS.sleep(retryDelayMillis << (attempt - 1));
        } catch (InterruptedException ie) {
          Thread.currentThread().interrupt();
          throw new InterruptedIOException("Interrupted while retrying a write to the metadata "
              + "storage");
        }
      }
    }
  }

  /**
   * Tells what to do about a failed write: skip the entities if the storage proves that they are
   * invalid, retry if the storage can accept the write later, and abort otherwise.
   */
  @VisibleForTesting
  static Action classify(IOException e) {
    for (Throwable t = e; t != null; t = t.getCause()) {
      // SocketTimeoutException extends InterruptedIOException, so exclude it from interruption
      if ((t instanceof InterruptedIOException && !(t instanceof SocketTimeoutException))
          || t instanceof InterruptedException) {
        Thread.currentThread().interrupt();
        return Action.ABORT;
      }
    }
    if (Thread.currentThread().isInterrupted()) {
      return Action.ABORT;
    }
    // A failure without a status, such as a timeout, did not reach the storage or got no answer
    if (!(e instanceof MetadataStorageException)) {
      return Action.RETRY;
    }
    int status = ((MetadataStorageException) e).getStatusCode();
    if (status == HttpURLConnection.HTTP_BAD_REQUEST
        || status == HttpURLConnection.HTTP_ENTITY_TOO_LARGE) {
      return Action.SKIP;
    }
    if (status == HttpURLConnection.HTTP_CLIENT_TIMEOUT
        || status == HttpURLConnection.HTTP_CONFLICT || status == 429 || status >= 500) {
      return Action.RETRY;
    }
    // For example, the storage is read-only, the request is not permitted, or the index is missing
    return Action.ABORT;
  }

  /**
   * What to do about a failed write.
   */
  @VisibleForTesting
  enum Action {
    SKIP, RETRY, ABORT
  }

  /**
   * A call to the metadata storage.
   */
  private interface StorageCall<T> {
    T call() throws IOException;
  }

  /**
   * A page of applications and the metadata derived from them.
   */
  private static final class ApplicationPage {
    private final List<MetadataMutation> mutations = new ArrayList<>();
    private final List<ApplicationId> failed = new ArrayList<>();
    private int count;
    @Nullable
    private ApplicationId last;
  }

  private static final class Progress {
    private int written;
    // Entities that the storage refused. Applications that cannot be read are not counted.
    private final Set<MetadataEntity> refused = new HashSet<>();
    private final List<MetadataEntity> failed = new ArrayList<>();
    private final Map<MetadataEntity, String> creationTimes = new HashMap<>();

    private void logSkipped() {
      if (!failed.isEmpty()) {
        LOG.error("Skipped the system metadata of {} entities that the metadata storage refused or "
            + "whose application cannot be read, for example for {}.", failed.size(),
            failed.subList(0, Math.min(MAX_LOGGED_SKIPPED, failed.size())));
      }
    }
  }
}
