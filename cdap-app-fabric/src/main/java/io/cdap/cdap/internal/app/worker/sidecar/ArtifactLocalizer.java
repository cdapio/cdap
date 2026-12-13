/*
 * Copyright © 2021 Cask Data, Inc.
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 *
 */

package io.cdap.cdap.internal.app.worker.sidecar;

import com.google.common.util.concurrent.Striped;
import com.google.inject.Inject;
import io.cdap.cdap.api.artifact.ArtifactInfo;
import io.cdap.cdap.api.artifact.ArtifactManager;
import io.cdap.cdap.api.artifact.ArtifactVersion;
import io.cdap.cdap.api.retry.RetryableException;
import io.cdap.cdap.common.ArtifactNotFoundException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.internal.remote.InternalAuthenticator;
import io.cdap.cdap.common.internal.remote.RemoteClient;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.lang.jar.BundleJarUtil;
import io.cdap.cdap.common.lang.jar.ClassLoaderFolder;
import io.cdap.cdap.common.service.Retries;
import io.cdap.cdap.common.service.RetryStrategies;
import io.cdap.cdap.common.utils.DirUtils;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactManagerFactory;
import io.cdap.cdap.proto.id.ArtifactId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.security.impersonation.SecurityUtil;
import io.cdap.cdap.security.spi.authentication.UnauthenticatedException;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.locks.Lock;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * ArtifactLocalizer is responsible for fetching, caching and unpacking artifacts requested by the
 * worker pod. The HTTP endpoints are defined in {@link ArtifactLocalizerHttpHandlerInternal}. This
 * class will run in the sidecar container that is defined by {@link
 * ArtifactLocalizerTwillRunnable}.
 *
 * <p>
 * Artifacts will be cached using the following file structure:
 * {@code /DATA_DIRECTORY/artifacts/<namespace>/<artifact-name>/<artifact-version>/<last-modified-timestamp>.jar}
 * </p>
 *
 * <p>
 * Artifacts will be unpacked using the following file structure:
 * {@code /DATA_DIRECTORY/unpacked/<namespace>/<artifact-name>/<artifact-version>/<last-modified-timestamp>/...}
 * </p>
 *
 * <p>
 * The procedure for fetching an artifact is:<br>
 * 1. Check if there is a locally cached version of the artifact, if so fetch the lastModified
 * timestamp from the filename.<br>
 * 2. Send a request to the
 * {@link io.cdap.cdap.gateway.handlers.ArtifactHttpHandlerInternal#getArtifactBytes}
 * endpoint in appfabric and provide the lastModified timestamp (if available) <br>
 * 3. If a lastModified timestamp was not specified, or there is a newer version of the artifact: appfabric will stream
 * the bytes for the newest version of the jar and pass the new lastModified timestamp in the
 * response headers <br>
 * OR <br>
 * If the provided lastModified timestamp matches the newest version of the artifact: appfabric will
 * return NOT_MODIFIED <br>
 * 4. Return the local path to the newest version of the artifact jar. <br>
 * NOTE: There is no need to invalidate the cache at any point since we will always need to call
 * appfabric to confirm that the cached version is the newest version available.
 * </p>
 */
public class ArtifactLocalizer extends AbstractArtifactLocalizer {

  private static final Logger LOG = LoggerFactory.getLogger(ArtifactLocalizer.class);
  // Shared across ArtifactLocalizer instances in the JVM so concurrent unpacks of the same path
  // serialize while unrelated artifacts rarely collide.
  private static final Striped<Lock> UNPACK_LOCKS = Striped.lazyWeakLock(1024);

  private final CConfiguration cConf;
  private final ArtifactManagerFactory artifactManagerFactory;
  private final RemoteClientFactory remoteClientFactory;
  private final RemoteClient remoteClient;
  private final boolean workerSidecarMode;
  private final boolean internalAuthEnabled;

  /**
   * Constructor for ArtifactLocalizer.
   */
  @Inject
  public ArtifactLocalizer(CConfiguration cConf, RemoteClientFactory remoteClientFactory,
      ArtifactManagerFactory artifactManagerFactory) {
    super(cConf.get(Constants.CFG_LOCAL_DATA_DIR),
        RetryStrategies.fromConfiguration(cConf, Constants.Service.TASK_WORKER + "."));
    this.cConf = cConf;
    this.artifactManagerFactory = artifactManagerFactory;
    this.remoteClientFactory = remoteClientFactory;
    this.workerSidecarMode = WorkerTokenIssuer.resolveWorkerSidecarRole(cConf) != null;
    this.internalAuthEnabled = SecurityUtil.isInternalAuthEnabled(cConf);
    // TODO (CDAP-18047) verify SSL cert should be enabled.
    this.remoteClient = remoteClientFactory.createRemoteClient(Constants.Service.APP_FABRIC_HTTP,
        RemoteClientFactory.NO_VERIFY_HTTP_REQUEST_CONFIG,
        Constants.Gateway.INTERNAL_API_VERSION_3);
  }

  /**
   * Gets the location on the local filesystem for the given artifact. This method handles fetching
   * the artifact as well as caching it.
   *
   * @param artifactId The ArtifactId of the artifact to fetch
   * @return The Local Location for this artifact
   * @throws IOException if there was an exception while fetching or caching the artifact
   * @throws Exception if there was an unexpected error
   */
  public File getArtifact(ArtifactId artifactId) throws Exception {
    return getArtifact(artifactId, CallerAuthHeaders.EMPTY);
  }

  /**
   * Gets the local cached jar for the given artifact using caller-scoped authentication when
   * running in worker-sidecar mode.
   *
   * @param artifactId artifact identifier to localize
   * @param callerHeaders inbound caller authentication headers from the loopback request
   * @return local path to the cached artifact jar
   * @throws Exception if fetching, authenticating, or caching fails
   */
  File getArtifact(ArtifactId artifactId, CallerAuthHeaders callerHeaders) throws Exception {
    RemoteClient clientForFetch = resolveRemoteClient(artifactId, callerHeaders);
    File artifactDir = getArtifactDirLocation(artifactId);
    return Retries.callWithRetries(() -> fetchArtifact(artifactId, clientForFetch, artifactDir),
        retryStrategy);
  }

  /**
   * Gets the location on the local filesystem for the directory that contains the unpacked
   * artifact. This method handles fetching, caching and unpacking the artifact.
   *
   * @param artifactId The ArtifactId of the artifact to fetch and unpack
   * @return The Local Location of the directory that contains the unpacked artifact files
   * @throws ArtifactNotFoundException if the given artifact does not exist
   * @throws IOException if there was an exception while fetching, caching or unpacking the
   *     artifact
   * @throws Exception if there was an unexpected error
   */
  public File getAndUnpackArtifact(ArtifactId artifactId) throws Exception {
    return getAndUnpackArtifact(artifactId, CallerAuthHeaders.EMPTY);
  }

  /**
   * Gets and unpacks the given artifact using caller-scoped authentication when running in
   * worker-sidecar mode.
   *
   * @param artifactId artifact identifier to localize and unpack
   * @param callerHeaders inbound caller authentication headers from the loopback request
   * @return local directory containing the unpacked artifact files
   * @throws Exception if fetching, authenticating, or unpacking fails
   */
  File getAndUnpackArtifact(ArtifactId artifactId, CallerAuthHeaders callerHeaders)
      throws Exception {
    File jarLocation = getArtifact(artifactId, callerHeaders);
    File unpackDir = getUnpackLocalPath(artifactId,
        Long.parseLong(jarLocation.getName().split("\\.")[0]));
    if (unpackDir.exists()) {
      LOG.debug("Found unpack directory as {}", unpackDir);
      return unpackDir;
    }

    Lock unpackLock = UNPACK_LOCKS.get(unpackDir.toPath().toAbsolutePath().normalize());
    unpackLock.lock();
    try {
      if (unpackDir.exists()) {
        LOG.debug("Found unpack directory as {}", unpackDir);
        return unpackDir;
      }

      LOG.debug("Unpack directory doesn't exist, unpacking into {}", unpackDir);

      // Ensure the path leading to the unpack directory is created so we can create a temp directory
      if (!DirUtils.mkdirs(unpackDir.getParentFile())) {
        throw new IOException(
            String.format("Failed to create one or more directories along the path %s",
                unpackDir.getParentFile().getPath()));
      }

      // jarLocation is guaranteed to be a file; unpack into a sibling temp directory and atomically
      // rename it so concurrent readers never observe a partially unpacked directory.
      try (ClassLoaderFolder classLoaderFolder = BundleJarUtil.prepareClassLoaderFolder(
          jarLocation, () -> DirUtils.createTempDir(unpackDir.getParentFile()))) {
        Files.move(classLoaderFolder.getDir().toPath(), unpackDir.toPath(),
            StandardCopyOption.ATOMIC_MOVE,
            StandardCopyOption.REPLACE_EXISTING);
      }
      return unpackDir;
    } finally {
      unpackLock.unlock();
    }
  }

  /**
   * fetchArtifact attempts to connect to app fabric to download the given artifact. This method
   * will throw {@link RetryableException} in certain circumstances.
   *
   * @param artifactId The ArtifactId of the artifact to fetch
   * @return The Local Location for this artifact
   * @throws IOException If an unexpected error occurs while writing the artifact to the
   *     filesystem
   * @throws ArtifactNotFoundException If the given artifact does not exist
   */
  public File fetchArtifact(ArtifactId artifactId) throws IOException, ArtifactNotFoundException {
    File artifactDir = getArtifactDirLocation(artifactId);
    return fetchArtifact(artifactId, remoteClient, artifactDir);
  }

  /**
   * Resolves the {@link RemoteClient} to fetch the target artifact for an inbound loopback request.
   * Whenever the loopback caller provides credentials, those headers are forwarded directly to
   * AppFabric (preserving caller identity/RBAC and avoiding {@code SystemAuthenticationContext}
   * calls on a {@code LOOPBACK_LOCAL} request thread). In worker-sidecar mode with internal auth
   * enabled, missing caller credentials fail closed and NEVER escalate to the sidecar's
   * {@code SYSTEM} credential. Off-request-thread startup preloading uses
   * {@link #fetchArtifact(ArtifactId)} directly.
   *
   * @param artifactId target artifact identifier
   * @param callerHeaders inbound caller authentication headers from the loopback request
   * @return {@link RemoteClient} configured with the caller's forwarded credentials
   * @throws UnauthenticatedException if internal auth is enabled in worker-sidecar mode and caller
   *     credentials are missing
   */
  private RemoteClient resolveRemoteClient(ArtifactId artifactId, CallerAuthHeaders callerHeaders)
      throws UnauthenticatedException {
    if (callerHeaders.hasUserCredential()) {
      InternalAuthenticator callerForwarder = headerSetter -> {
        headerSetter.accept(Constants.Security.Headers.USER_ID, callerHeaders.userId);
        headerSetter.accept(Constants.Security.Headers.RUNTIME_TOKEN, callerHeaders.runtimeToken);
        if (callerHeaders.userIp != null && !callerHeaders.userIp.isEmpty()) {
          headerSetter.accept(Constants.Security.Headers.USER_IP, callerHeaders.userIp);
        }
      };
      return remoteClientFactory.createRemoteClient(Constants.Service.APP_FABRIC_HTTP,
          RemoteClientFactory.NO_VERIFY_HTTP_REQUEST_CONFIG,
          Constants.Gateway.INTERNAL_API_VERSION_3,
          callerForwarder);
    }
    if (!workerSidecarMode) {
      return remoteClient;
    }
    if (internalAuthEnabled) {
      throw new UnauthenticatedException(String.format(
          "Artifact localization for %s requires a verified caller credential.",
          artifactId));
    }
    return remoteClient;
  }

  private Path getLocalPath(String dirName, ArtifactId artifactId) {
    return Paths.get(dataDir, dirName, artifactId.getNamespace(), artifactId.getArtifact(),
        artifactId.getVersion());
  }

  /**
   * Returns a {@link File} representing the cache directory jars for the given artifact. The file
   * path is: {@literal /DATA_DIRECTORY/artifacts/<namespace>/<artifact-name>/<artifact-version>/}
   */
  private File getArtifactDirLocation(ArtifactId artifactId) {
    return getLocalPath("artifacts", artifactId).toFile();
  }

  /**
   * Returns a {@link File} representing the directory containing the unpacked contents of the jar
   * for the given artifact and timestamp. The file path is:
   * {@code /DATA_DIRECTORY/unpacked/<namespace>/<artifact-name>/<artifact-version>/<last-modified-timestamp>}
   */
  private File getUnpackLocalPath(ArtifactId artifactId, long lastModifiedTimestamp) {
    return getLocalPath("unpacked", artifactId)
        .resolve(String.valueOf(lastModifiedTimestamp))
        .toFile();
  }

  /**
   * Immutable snapshot of caller authentication headers received by the loopback
   * {@link ArtifactLocalizerHttpHandlerInternal}.
   */
  static final class CallerAuthHeaders {
    static final CallerAuthHeaders EMPTY = new CallerAuthHeaders(null, null, null);

    @Nullable
    final String userId;
    @Nullable
    final String runtimeToken;
    @Nullable
    final String userIp;

    CallerAuthHeaders(@Nullable String userId, @Nullable String runtimeToken,
        @Nullable String userIp) {
      this.userId = userId;
      this.runtimeToken = runtimeToken;
      this.userIp = userIp;
    }

    boolean hasUserCredential() {
      return userId != null && !userId.trim().isEmpty()
          && runtimeToken != null && !runtimeToken.trim().isEmpty();
    }

    /**
     * Returns {@code true} when no caller authentication headers were provided.
     */
    boolean isEmpty() {
      return userId == null && runtimeToken == null && userIp == null;
    }
  }

  /**
   * Preloads the latest version of selected artifacts.
   *
   * @param artifactNames list of artifact names to be preloaded in cache
   * @param versionCount number of versions to be cached
   */
  public void preloadArtifacts(Set<String> artifactNames, int versionCount)
      throws IOException {
    ArtifactManager artifactManager = artifactManagerFactory.create(
        NamespaceId.SYSTEM,
        RetryStrategies.fromConfiguration(cConf, Constants.Service.TASK_WORKER + "."));


    List<ArtifactInfo> allArtifacts = artifactManager.listArtifacts();
    for (String artifactName : artifactNames) {
      List<ArtifactInfo> artifactsToPreload = allArtifacts.stream()
          .filter(artifactInfo -> artifactInfo.getName().equals(artifactName))
          .sorted(Comparator.comparing((ArtifactInfo artifactInfo) ->
              new ArtifactVersion(artifactInfo.getVersion())).reversed())
          .limit(versionCount)
          .collect(Collectors.toList());

      if (artifactsToPreload.isEmpty()) {
          LOG.warn("Found no artifact to preload for {}", artifactName);
      }

      for (ArtifactInfo artifactInfo : artifactsToPreload) {
        LOG.info("Preloading artifact {}:{}-{}", artifactInfo.getScope(),
            artifactInfo.getName(),
            artifactInfo.getVersion());

        ArtifactId artifactId = NamespaceId.SYSTEM.artifact(artifactInfo.getName(),
            artifactInfo.getVersion());
        try {
          fetchArtifact(artifactId);
        } catch (Exception e) {
          LOG.debug("Failed to preload artifact {}", artifactId);
        }
      }
    }
  }
}
