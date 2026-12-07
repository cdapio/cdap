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
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.api.plugin.PluginClass;
import io.cdap.cdap.api.service.worker.RemoteExecutionException;
import io.cdap.cdap.api.service.worker.RemoteTaskException;
import io.cdap.cdap.api.service.worker.RunnableTaskRequest;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.InvalidArtifactException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.encryption.AeadCipher;
import io.cdap.cdap.common.id.Id;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.internal.remote.RemoteTaskExecutor;
import io.cdap.cdap.internal.app.worker.ArtifactInspectionTask;
import io.cdap.cdap.proto.id.ArtifactId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.security.impersonation.EntityImpersonator;
import io.cdap.cdap.security.impersonation.Impersonator;
import io.cdap.common.http.HttpRequestConfig;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@link ArtifactInspector} that offloads inspection of untrusted user artifacts to a task worker
 * when the task worker pool is enabled, while keeping system artifacts and standalone runs local.
 */
final class RemoteArtifactInspector implements ArtifactInspector {

  private static final Logger LOG = LoggerFactory.getLogger(RemoteArtifactInspector.class);

  private final CConfiguration cConf;
  private final ArtifactStore artifactStore;
  private final Impersonator impersonator;
  private final ArtifactInspector localInspector;
  private final RemoteTaskExecutor remoteTaskExecutor;

  RemoteArtifactInspector(CConfiguration cConf,
      ArtifactStore artifactStore,
      Impersonator impersonator,
      ArtifactInspector localInspector,
      MetricsCollectionService metricsCollectionService,
      RemoteClientFactory remoteClientFactory,
      AeadCipher userEncryptionAeadCipher) {
    this(cConf, artifactStore, impersonator, localInspector,
        createRemoteTaskExecutor(cConf, metricsCollectionService, remoteClientFactory,
            userEncryptionAeadCipher));
  }

  @VisibleForTesting
  RemoteArtifactInspector(CConfiguration cConf,
      ArtifactStore artifactStore,
      Impersonator impersonator,
      ArtifactInspector localInspector,
      RemoteTaskExecutor remoteTaskExecutor) {
    this.cConf = cConf;
    this.artifactStore = artifactStore;
    this.impersonator = impersonator;
    this.localInspector = localInspector;
    this.remoteTaskExecutor = remoteTaskExecutor;
  }

  private static RemoteTaskExecutor createRemoteTaskExecutor(
      CConfiguration cConf,
      MetricsCollectionService metricsCollectionService,
      RemoteClientFactory remoteClientFactory,
      AeadCipher userEncryptionAeadCipher) {
    int connectTimeout = cConf.getInt(
        Constants.TaskWorker.CONFIGURATOR_HTTP_CLIENT_CONNECTION_TIMEOUT_MS);
    int readTimeout = cConf.getInt(
        Constants.TaskWorker.CONFIGURATOR_HTTP_CLIENT_READ_TIMEOUT_MS);
    HttpRequestConfig httpRequestConfig = new HttpRequestConfig(connectTimeout, readTimeout, false);
    return new RemoteTaskExecutor(cConf, metricsCollectionService, remoteClientFactory,
        RemoteTaskExecutor.Type.TASK_WORKER, httpRequestConfig, userEncryptionAeadCipher);
  }

  @Override
  public ArtifactClassesWithMetadata inspectArtifact(Id.Artifact artifactId, File artifactFile,
      List<ArtifactDescriptor> parentDescriptors,
      Set<PluginClass> additionalPlugins)
      throws IOException, InvalidArtifactException {
    if (Id.Namespace.SYSTEM.equals(artifactId.getNamespace())
        || !cConf.getBoolean(Constants.TaskWorker.POOL_ENABLE)) {
      return localInspector.inspectArtifact(
          artifactId, artifactFile, parentDescriptors, additionalPlugins);
    }

    NamespaceId namespaceId = artifactId.getNamespace().toEntityId();
    EntityImpersonator entityImpersonator = new EntityImpersonator(
        artifactId.toEntityId(), impersonator);
    String stagingId = artifactStore.stageArtifact(artifactId, artifactFile, entityImpersonator);
    try {
      List<ArtifactId> parentArtifactIds = new ArrayList<>(parentDescriptors.size());
      for (ArtifactDescriptor descriptor : parentDescriptors) {
        parentArtifactIds.add(new ArtifactId(
            descriptor.getNamespace(),
            descriptor.getArtifactId().getName(),
            descriptor.getArtifactId().getVersion().getVersion()));
      }

      ArtifactInspectionRequest request = new ArtifactInspectionRequest(
          artifactId.toEntityId(), stagingId, parentArtifactIds, additionalPlugins);
      RunnableTaskRequest taskRequest = RunnableTaskRequest
          .getBuilder(ArtifactInspectionTask.class.getName())
          .withParam(ArtifactInspectionCodec.GSON.toJson(request))
          .withNamespace(namespaceId.getNamespace())
          .build();

      byte[] resultBytes = executeInspectionTask(artifactId, taskRequest);
      if (resultBytes == null || resultBytes.length == 0) {
        throw new IOException(String.format(
            "Received empty response from task worker while inspecting artifact %s", artifactId));
      }
      ArtifactClassesWithMetadata result = ArtifactInspectionCodec.GSON.fromJson(
          new String(resultBytes, StandardCharsets.UTF_8), ArtifactClassesWithMetadata.class);
      if (result == null || result.getArtifactClasses() == null) {
        throw new IOException(String.format(
            "Received invalid inspection response from task worker for artifact %s", artifactId));
      }
      return result;
    } finally {
      try {
        artifactStore.deleteStagedArtifact(namespaceId, stagingId, entityImpersonator);
      } catch (IOException e) {
        LOG.warn("Failed to delete staged artifact {} for {}", stagingId, artifactId, e);
      }
    }
  }

  private byte[] executeInspectionTask(Id.Artifact artifactId, RunnableTaskRequest taskRequest)
      throws IOException, InvalidArtifactException {
    try {
      return remoteTaskExecutor.runTask(taskRequest);
    } catch (RemoteExecutionException e) {
      RemoteTaskException cause = e.getCause();
      String remoteClass = cause != null ? cause.getRemoteExceptionClassName() : null;
      String message = cause != null && cause.getMessage() != null
          ? cause.getMessage() : e.getMessage();
      if (InvalidArtifactException.class.getName().equals(remoteClass)
          || BadRequestException.class.getName().equals(remoteClass)) {
        throw new InvalidArtifactException(message, e);
      }
      throw new IOException(String.format(
          "Failed to inspect artifact %s on task worker: %s", artifactId, message), e);
    } catch (IOException | InvalidArtifactException e) {
      throw e;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException("Interrupted while inspecting artifact " + artifactId, e);
    } catch (Exception e) {
      throw new IOException(
          "Failed to inspect artifact " + artifactId + " on task worker", e);
    }
  }
}
