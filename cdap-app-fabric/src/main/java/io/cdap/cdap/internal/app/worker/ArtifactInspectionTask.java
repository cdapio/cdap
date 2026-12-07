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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Strings;
import com.google.common.io.CharStreams;
import com.google.inject.Guice;
import com.google.inject.Inject;
import com.google.inject.Injector;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.api.retry.RetryableException;
import io.cdap.cdap.api.service.ServiceUnavailableException;
import io.cdap.cdap.api.service.worker.RunnableTask;
import io.cdap.cdap.api.service.worker.RunnableTaskContext;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.NotFoundException;
import io.cdap.cdap.common.ServiceException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.LocalLocationModule;
import io.cdap.cdap.common.guice.RemoteAuthenticatorModules;
import io.cdap.cdap.common.http.HttpCodes;
import io.cdap.cdap.common.id.Id;
import io.cdap.cdap.common.internal.remote.RemoteClient;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.internal.remote.RunnableTaskModule;
import io.cdap.cdap.common.io.Locations;
import io.cdap.cdap.common.service.Retries;
import io.cdap.cdap.common.service.RetryStrategies;
import io.cdap.cdap.common.service.RetryStrategy;
import io.cdap.cdap.common.utils.DirUtils;
import io.cdap.cdap.internal.app.runtime.ProgramRuntimeProviderLoader;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactClassLoaderFactory;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactClassesWithMetadata;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactDescriptor;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactInspectionCodec;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactInspectionRequest;
import io.cdap.cdap.internal.app.runtime.artifact.DefaultArtifactInspector;
import io.cdap.cdap.internal.app.worker.sidecar.ArtifactLocalizerClient;
import io.cdap.cdap.proto.id.ArtifactId;
import io.cdap.cdap.security.auth.context.AuthenticationContextModules;
import io.cdap.cdap.security.impersonation.Impersonator;
import io.cdap.common.http.HttpMethod;
import io.cdap.common.http.HttpRequestConfig;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.net.HttpURLConnection;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.apache.twill.discovery.DiscoveryService;
import org.apache.twill.discovery.DiscoveryServiceClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@link RunnableTask} that downloads a staged user artifact jar from app-fabric, localizes any
 * parent artifacts, and inspects the jar inside an isolated task worker pod.
 */
public class ArtifactInspectionTask implements RunnableTask {

  private static final Logger LOG = LoggerFactory.getLogger(ArtifactInspectionTask.class);

  private final CConfiguration cConf;
  private final DiscoveryService discoveryService;
  private final DiscoveryServiceClient discoveryServiceClient;
  private final MetricsCollectionService metricsCollectionService;

  @Inject
  ArtifactInspectionTask(CConfiguration cConf,
      DiscoveryService discoveryService,
      DiscoveryServiceClient discoveryServiceClient,
      MetricsCollectionService metricsCollectionService) {
    this.cConf = cConf;
    this.discoveryService = discoveryService;
    this.discoveryServiceClient = discoveryServiceClient;
    this.metricsCollectionService = metricsCollectionService;
  }

  @VisibleForTesting
  Injector createInjector() {
    return Guice.createInjector(
        new ConfigModule(cConf),
        RemoteAuthenticatorModules.getDefaultModule(),
        new LocalLocationModule(),
        new ConfiguratorTaskModule(),
        new AuthenticationContextModules().getMasterWorkerModule(),
        new RunnableTaskModule(discoveryService, discoveryServiceClient, metricsCollectionService));
  }

  @Override
  public void run(RunnableTaskContext context) throws Exception {
    // Inspection loads user artifact classes and may execute static initializers; always mark the
    // worker for termination so no untrusted state survives across requests.
    context.setTerminateOnComplete(true);

    String param = context.getParam();
    if (Strings.isNullOrEmpty(param)) {
      throw new IllegalArgumentException(
          "Invalid ArtifactInspectionRequest: task parameter must not be null or empty.");
    }
    ArtifactInspectionRequest request =
        ArtifactInspectionCodec.GSON.fromJson(param, ArtifactInspectionRequest.class);
    validateRequest(request);

    Injector injector = createInjector();
    ArtifactClassesWithMetadata result =
        injector.getInstance(ArtifactInspectionTaskRunner.class).inspect(request);
    context.writeResult(ArtifactInspectionCodec.GSON.toJson(result)
        .getBytes(StandardCharsets.UTF_8));
  }

  private static void validateRequest(ArtifactInspectionRequest request) {
    if (request == null) {
      throw new IllegalArgumentException("Invalid ArtifactInspectionRequest: request is null.");
    }
    if (request.getArtifactId() == null) {
      throw new IllegalArgumentException("Invalid ArtifactInspectionRequest: artifactId is null.");
    }
    String stagingId = request.getStagingId();
    if (Strings.isNullOrEmpty(stagingId)) {
      throw new IllegalArgumentException(
          "Invalid ArtifactInspectionRequest: stagingId must not be null or empty.");
    }
    UUID parsed = UUID.fromString(stagingId);
    if (!parsed.toString().equals(stagingId)) {
      throw new IllegalArgumentException(
          "Invalid ArtifactInspectionRequest: invalid stagingId " + stagingId);
    }
  }

  /**
   * Executes staged artifact download, parent localization, and local reflection inspection.
   */
  @VisibleForTesting
  static class ArtifactInspectionTaskRunner {

    private final CConfiguration cConf;
    private final Impersonator impersonator;
    private final ArtifactLocalizerClient artifactLocalizerClient;
    private final RemoteClient remoteClient;
    private final RetryStrategy retryStrategy;

    @Inject
    ArtifactInspectionTaskRunner(CConfiguration cConf,
        Impersonator impersonator,
        ArtifactLocalizerClient artifactLocalizerClient,
        RemoteClientFactory remoteClientFactory) {
      this.cConf = cConf;
      this.impersonator = impersonator;
      this.artifactLocalizerClient = artifactLocalizerClient;
      int connectTimeout = cConf.getInt(
          Constants.TaskWorker.CONFIGURATOR_HTTP_CLIENT_CONNECTION_TIMEOUT_MS);
      int readTimeout = cConf.getInt(
          Constants.TaskWorker.CONFIGURATOR_HTTP_CLIENT_READ_TIMEOUT_MS);
      HttpRequestConfig requestConfig = new HttpRequestConfig(connectTimeout, readTimeout, false);
      this.remoteClient = remoteClientFactory.createRemoteClient(
          Constants.Service.APP_FABRIC_HTTP, requestConfig,
          Constants.Gateway.INTERNAL_API_VERSION_3);
      this.retryStrategy = RetryStrategies.fromConfiguration(
          cConf, Constants.Service.TASK_WORKER + ".");
    }

    ArtifactClassesWithMetadata inspect(ArtifactInspectionRequest request) throws Exception {
      Path tmpDir = Paths.get(cConf.get(Constants.CFG_LOCAL_DATA_DIR),
          cConf.get(Constants.AppFabric.TEMP_DIR)).toAbsolutePath();
      Files.createDirectories(tmpDir);
      Path downloadDir = Files.createTempDirectory(tmpDir, "artifact-inspect-");
      try {
        ArtifactId artifactId = request.getArtifactId();
        File stagedJarFile = downloadStagedArtifact(
            artifactId.getNamespace(), request.getStagingId(), downloadDir);

        List<ArtifactDescriptor> parentDescriptors = new ArrayList<>();
        for (ArtifactId parentId : request.getParentArtifactIds()) {
          File parentLocation = artifactLocalizerClient.getUnpackedArtifactLocation(parentId);
          parentDescriptors.add(new ArtifactDescriptor(
              parentId.getNamespace(),
              parentId.toApiArtifactId(),
              Locations.toLocation(parentLocation)));
        }

        ArtifactClassLoaderFactory classLoaderFactory = new ArtifactClassLoaderFactory(
            cConf, new ProgramRuntimeProviderLoader(cConf));
        DefaultArtifactInspector inspector = new DefaultArtifactInspector(
            cConf, classLoaderFactory, impersonator);
        return inspector.inspectArtifact(
            Id.Artifact.fromEntityId(artifactId),
            stagedJarFile,
            parentDescriptors,
            request.getAdditionalPlugins());
      } finally {
        try {
          DirUtils.deleteDirectoryContents(downloadDir.toFile());
        } catch (Exception e) {
          LOG.warn("Failed to delete temporary inspection directory {}", downloadDir, e);
        }
      }
    }

    @VisibleForTesting
    File downloadStagedArtifact(String namespace, String stagingId, Path downloadDir)
        throws Exception {
      String url = String.format("namespaces/%s/artifact-staging/%s/download",
          namespace, stagingId);
      Path destination = downloadDir.resolve(stagingId + ".jar");
      return Retries.callWithRetries(() -> {
        HttpURLConnection urlConn = remoteClient.openConnection(HttpMethod.GET, url);
        try {
          int responseCode = urlConn.getResponseCode();
          if (responseCode != HttpURLConnection.HTTP_OK) {
            String errMsg = readErrorMessage(urlConn);
            if (responseCode == HttpURLConnection.HTTP_NOT_FOUND) {
              throw new NotFoundException(errMsg);
            }
            if (responseCode == HttpURLConnection.HTTP_BAD_REQUEST) {
              throw new BadRequestException(errMsg);
            }
            if (responseCode == HttpURLConnection.HTTP_UNAVAILABLE) {
              throw new ServiceUnavailableException(Constants.Service.APP_FABRIC_HTTP, errMsg);
            }
            if (HttpCodes.isRetryable(responseCode)
                || responseCode == HttpResponseStatus.TOO_MANY_REQUESTS.code()) {
              throw new RetryableException(String.format(
                  "Transient error fetching staged artifact %s in namespace %s (HTTP %d): %s",
                  stagingId, namespace, responseCode, errMsg));
            }
            throw new ServiceException(String.format(
                "Failed to fetch staged artifact %s in namespace %s (HTTP %d): %s",
                stagingId, namespace, responseCode, errMsg),
                null, HttpResponseStatus.valueOf(responseCode));
          }
          try (InputStream in = urlConn.getInputStream()) {
            Files.copy(in, destination, StandardCopyOption.REPLACE_EXISTING);
          }
          return destination.toFile();
        } finally {
          urlConn.disconnect();
        }
      }, retryStrategy, t -> t instanceof RetryableException || t instanceof IOException);
    }

    private static String readErrorMessage(HttpURLConnection urlConn) throws IOException {
      InputStream errorStream = urlConn.getErrorStream();
      if (errorStream == null) {
        return "";
      }
      try (Reader reader = new InputStreamReader(errorStream, StandardCharsets.UTF_8)) {
        return CharStreams.toString(reader);
      }
    }
  }
}
