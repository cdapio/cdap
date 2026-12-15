/*
 * Copyright © 2021 Cask Data, Inc.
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

package io.cdap.cdap.internal.app.worker.sidecar;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.AbstractIdleService;
import com.google.inject.Inject;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.DisabledCredentialCipherService;
import io.cdap.cdap.common.http.CommonNettyHttpServiceFactory;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.security.auth.ChannelAuthenticationMode;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.spi.authenticator.RemoteAuthenticator;
import io.cdap.http.HttpHandler;
import io.cdap.http.NettyHttpService;
import java.net.InetAddress;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.apache.twill.common.Threads;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Launches an HTTP server for receiving and unpacking and caching artifacts.
 */
public class ArtifactLocalizerService extends AbstractIdleService {

  private static final Logger LOG = LoggerFactory.getLogger(ArtifactLocalizerService.class);

  private final CConfiguration cConf;
  private final ArtifactLocalizer artifactLocalizer;
  private final NettyHttpService httpService;
  private final ArtifactLocalizerCleaner cleaner;
  private final int cacheCleanupInterval;
  private ScheduledExecutorService scheduledExecutorService;

  /**
   * Creates an {@link ArtifactLocalizerService} with optional worker role token issuance (when
   * {@code security.authentication.sidecar.worker.role} is {@code TASK_WORKER} or
   * {@code PREVIEW_RUNNER}) and task worker client token validation (when internal auth is
   * enabled).
   */
  @Inject
  public ArtifactLocalizerService(CConfiguration cConf,
      ArtifactLocalizer artifactLocalizer,
      CommonNettyHttpServiceFactory commonNettyHttpServiceFactory,
      RemoteClientFactory remoteClientFactory,
      RemoteAuthenticator remoteAuthenticator,
      TokenManager tokenManager,
      Codec<AccessToken> accessTokenCodec,
      TokenClaimsCodec claimsCodec,
      CredentialCipherService credentialCipherService) {
    this(cConf, artifactLocalizer, commonNettyHttpServiceFactory, remoteClientFactory,
        remoteAuthenticator,
        createWorkerTokenIssuerIfEnabled(cConf, tokenManager, accessTokenCodec, claimsCodec),
        createClientAuthHandlerIfEnabled(cConf, tokenManager, accessTokenCodec),
        credentialCipherService);
  }

  /**
   * Creates an {@link ArtifactLocalizerService} without worker role token issuance or client token
   * validation (for non-worker callers and tests with internal auth disabled).
   */
  public ArtifactLocalizerService(CConfiguration cConf,
      ArtifactLocalizer artifactLocalizer,
      CommonNettyHttpServiceFactory commonNettyHttpServiceFactory,
      RemoteClientFactory remoteClientFactory, RemoteAuthenticator remoteAuthenticator) {
    this(cConf, artifactLocalizer, commonNettyHttpServiceFactory, remoteClientFactory,
        remoteAuthenticator, null, null, new DisabledCredentialCipherService());
  }

  private ArtifactLocalizerService(CConfiguration cConf,
      ArtifactLocalizer artifactLocalizer,
      CommonNettyHttpServiceFactory commonNettyHttpServiceFactory,
      RemoteClientFactory remoteClientFactory,
      RemoteAuthenticator remoteAuthenticator,
      @Nullable WorkerTokenIssuer workerTokenIssuer,
      @Nullable TaskWorkerClientAuthHttpHandler clientAuthHttpHandler,
      CredentialCipherService credentialCipherService) {
    this.cConf = cConf;
    this.artifactLocalizer = artifactLocalizer;
    List<HttpHandler> handlers = new ArrayList<>(4);
    handlers.add(new ArtifactLocalizerHttpHandlerInternal(artifactLocalizer));
    handlers.add(new GcpMetadataHttpHandlerInternal(
        cConf, remoteClientFactory, remoteAuthenticator, credentialCipherService));
    if (workerTokenIssuer != null) {
      handlers.add(new WorkerRoleTokenHttpHandlerInternal(workerTokenIssuer));
      LOG.info("Enabled loopback worker role token endpoint for role {}",
          workerTokenIssuer.getWorkerRole());
    }
    if (clientAuthHttpHandler != null) {
      handlers.add(clientAuthHttpHandler);
    }
    this.httpService = commonNettyHttpServiceFactory.builder(Constants.Service.ARTIFACT_LOCALIZER,
            ChannelAuthenticationMode.LOOPBACK_LOCAL)
        .setHost(InetAddress.getLoopbackAddress().getHostName())
        .setPort(cConf.getInt(Constants.ArtifactLocalizer.PORT))
        .setBossThreadPoolSize(cConf.getInt(Constants.ArtifactLocalizer.BOSS_THREADS))
        .setWorkerThreadPoolSize(cConf.getInt(Constants.ArtifactLocalizer.WORKER_THREADS))
        .setHttpHandlers(handlers)
        .build();

    this.cacheCleanupInterval = cConf.getInt(
        Constants.ArtifactLocalizer.CACHE_CLEANUP_INTERVAL_MIN);
    String cacheDir = cConf.get(Constants.CFG_LOCAL_DATA_DIR);
    this.cleaner = new ArtifactLocalizerCleaner(Paths.get(cacheDir).resolve("artifacts"),
        cacheCleanupInterval);
  }

  /**
   * Instantiates {@link WorkerTokenIssuer} strictly when this sidecar is configured as a
   * {@code TASK_WORKER} or {@code PREVIEW_RUNNER} sidecar.
   */
  @Nullable
  private static WorkerTokenIssuer createWorkerTokenIssuerIfEnabled(CConfiguration cConf,
      @Nullable TokenManager tokenManager,
      @Nullable Codec<AccessToken> accessTokenCodec,
      @Nullable TokenClaimsCodec claimsCodec) {
    UserIdentity.IdentifierType role = WorkerTokenIssuer.resolveWorkerSidecarRole(cConf);
    if (role == null) {
      return null;
    }
    if (tokenManager == null || accessTokenCodec == null || claimsCodec == null) {
      throw new IllegalStateException(
          "Worker sidecar role " + role + " requires TokenManager, Codec<AccessToken>, and "
              + "TokenClaimsCodec");
    }
    return new WorkerTokenIssuer(cConf, tokenManager, accessTokenCodec, claimsCodec);
  }

  /**
   * Instantiates {@link TaskWorkerClientAuthHttpHandler} when internal authentication is enabled
   * so the sidecar validates incoming {@code X-CDAP-Worker-Client-Token} headers over loopback.
   */
  @Nullable
  private static TaskWorkerClientAuthHttpHandler createClientAuthHandlerIfEnabled(
      CConfiguration cConf,
      @Nullable TokenManager tokenManager,
      @Nullable Codec<AccessToken> accessTokenCodec) {
    if (!cConf.getBoolean(Constants.Security.INTERNAL_AUTH_ENABLED)) {
      return null;
    }
    UserIdentity.IdentifierType role = WorkerTokenIssuer.resolveWorkerSidecarRole(cConf);
    if (role != null && role != UserIdentity.IdentifierType.TASK_WORKER) {
      return null;
    }
    if (tokenManager == null || accessTokenCodec == null) {
      throw new IllegalStateException(
          "Internal authentication requires TokenManager and Codec<AccessToken> on "
              + "ArtifactLocalizerService");
    }
    return new TaskWorkerClientAuthHttpHandler(cConf, tokenManager, accessTokenCodec);
  }

  @VisibleForTesting
  public int getPort() {
    return httpService.getBindAddress().getPort();
  }

  @Override
  protected void startUp() throws Exception {
    LOG.debug("Starting ArtifactLocalizerService");
    httpService.start();
    scheduledExecutorService = Executors
        .newSingleThreadScheduledExecutor(
            Threads.createDaemonThreadFactory("artifact-localizer-cleaner"));
    scheduledExecutorService.scheduleAtFixedRate(cleaner, cacheCleanupInterval,
        cacheCleanupInterval, TimeUnit.MINUTES);

    artifactLocalizer.preloadArtifacts(
        new HashSet<>(cConf.getTrimmedStringCollection(Constants.ArtifactLocalizer.PRELOAD_LIST)),
        cConf.getInt(Constants.ArtifactLocalizer.PRELOAD_VERSION_LIMIT));

    LOG.debug("Starting ArtifactLocalizerService has completed");
  }

  @Override
  protected void shutDown() throws Exception {
    LOG.debug("Shutting down ArtifactLocalizerService");
    httpService.stop(5, 5, TimeUnit.SECONDS);
    scheduledExecutorService.shutdownNow();
    LOG.debug("Shutting down ArtifactLocalizerService has completed");
  }

  @VisibleForTesting
  void forceCleanup() {
    try {
      scheduledExecutorService.submit(cleaner).get();
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }
}
