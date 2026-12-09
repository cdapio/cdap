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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.AbstractIdleService;
import com.google.inject.Inject;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.namespace.NamespaceQueryAdmin;
import io.cdap.cdap.proto.NamespaceMeta;
import io.cdap.cdap.proto.id.NamespaceId;
import java.time.Clock;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.twill.common.Threads;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Periodically cleans up expired staged artifact jars left behind if app-fabric terminates
 * unexpectedly or fails to delete a staged jar after task worker inspection.
 */
public class StagedArtifactCleanupService extends AbstractIdleService {

  private static final Logger LOG = LoggerFactory.getLogger(StagedArtifactCleanupService.class);
  private static final long DEFAULT_CLEANUP_INTERVAL_SECONDS = 3600L;
  private static final long DEFAULT_TTL_SECONDS = 3600L;
  private static final long MAX_INITIAL_DELAY_SECONDS = 60L;

  private final ArtifactStore artifactStore;
  private final NamespaceQueryAdmin namespaceQueryAdmin;
  private final Clock clock;
  private final long cleanupIntervalSeconds;
  private final long ttlSeconds;
  private ScheduledExecutorService executor;

  /**
   * Creates a {@link StagedArtifactCleanupService}.
   */
  @Inject
  public StagedArtifactCleanupService(CConfiguration cConf,
      ArtifactStore artifactStore,
      NamespaceQueryAdmin namespaceQueryAdmin) {
    this(cConf, artifactStore, namespaceQueryAdmin, Clock.systemUTC());
  }

  @VisibleForTesting
  StagedArtifactCleanupService(CConfiguration cConf,
      ArtifactStore artifactStore,
      NamespaceQueryAdmin namespaceQueryAdmin,
      Clock clock) {
    this.artifactStore = artifactStore;
    this.namespaceQueryAdmin = namespaceQueryAdmin;
    this.clock = clock;
    this.cleanupIntervalSeconds = cConf.getLong(
        Constants.AppFabric.STAGED_ARTIFACT_CLEANUP_INTERVAL_SECONDS,
        DEFAULT_CLEANUP_INTERVAL_SECONDS);
    this.ttlSeconds = cConf.getLong(
        Constants.AppFabric.STAGED_ARTIFACT_TTL_SECONDS,
        DEFAULT_TTL_SECONDS);
  }

  @Override
  protected void startUp() {
    if (cleanupIntervalSeconds <= 0 || ttlSeconds <= 0) {
      LOG.info("Staged artifact cleanup disabled (interval={}s, ttl={}s)",
          cleanupIntervalSeconds, ttlSeconds);
      return;
    }
    executor = Executors.newSingleThreadScheduledExecutor(
        Threads.createDaemonThreadFactory("staged-artifact-cleanup"));
    long initialDelaySeconds = Math.min(MAX_INITIAL_DELAY_SECONDS, cleanupIntervalSeconds);
    executor.scheduleWithFixedDelay(this::runCleanupSafely,
        initialDelaySeconds, cleanupIntervalSeconds, TimeUnit.SECONDS);
    LOG.info("Started staged artifact cleanup service (initialDelay={}s, interval={}s, ttl={}s)",
        initialDelaySeconds, cleanupIntervalSeconds, ttlSeconds);
  }

  @Override
  protected void shutDown() {
    if (executor != null) {
      executor.shutdownNow();
    }
  }

  private void runCleanupSafely() {
    try {
      cleanupExpiredStagedArtifacts();
    } catch (Throwable t) {
      LOG.warn("Unexpected error during staged artifact cleanup", t);
    }
  }

  @VisibleForTesting
  int cleanupExpiredStagedArtifacts() {
    if (ttlSeconds <= 0) {
      return 0;
    }
    long cutoffTimeMillis = clock.millis() - TimeUnit.SECONDS.toMillis(ttlSeconds);
    List<NamespaceMeta> namespaces;
    try {
      namespaces = namespaceQueryAdmin.list();
    } catch (Exception e) {
      LOG.warn("Failed to list namespaces for staged artifact cleanup", e);
      return 0;
    }

    int totalDeleted = 0;
    for (NamespaceMeta namespaceMeta : namespaces) {
      NamespaceId namespaceId = namespaceMeta.getNamespaceId();
      if (NamespaceId.SYSTEM.equals(namespaceId)) {
        continue;
      }
      try {
        totalDeleted += artifactStore.deleteExpiredStagedArtifacts(namespaceId, cutoffTimeMillis);
      } catch (Exception e) {
        LOG.warn("Failed to clean up expired staged artifacts in namespace {}", namespaceId, e);
      }
    }
    if (totalDeleted > 0) {
      LOG.info("Deleted {} expired staged artifact(s)", totalDeleted);
    }
    return totalDeleted;
  }
}
