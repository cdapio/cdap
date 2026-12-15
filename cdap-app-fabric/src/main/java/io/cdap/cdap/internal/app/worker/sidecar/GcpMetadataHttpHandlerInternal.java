/*
 * Copyright © 2023 Cask Data, Inc.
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
import com.google.common.base.Strings;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonSyntaxException;
import com.google.inject.Singleton;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.ForbiddenException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.DisabledCredentialCipherService;
import io.cdap.cdap.common.encryption.UnwrappedWorkerCredential;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.security.auth.CredentialDigestUtil;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.common.service.Retries;
import io.cdap.cdap.common.service.RetryStrategies;
import io.cdap.cdap.common.service.RetryStrategy;
import io.cdap.cdap.gateway.handlers.util.AbstractAppFabricHttpHandler;
import io.cdap.cdap.internal.namespace.credential.RemoteNamespaceCredentialProvider;
import io.cdap.cdap.proto.BasicThrowable;
import io.cdap.cdap.proto.codec.BasicThrowableCodec;
import io.cdap.cdap.proto.credential.NamespaceCredentialProvider;
import io.cdap.cdap.proto.credential.NotFoundException;
import io.cdap.cdap.proto.credential.ProvisionedCredential;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.GcpMetadataTaskContext;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.impersonation.SecurityUtil;
import io.cdap.cdap.security.spi.authenticator.RemoteAuthenticator;
import io.cdap.cdap.security.spi.encryption.CipherException;
import io.cdap.http.HttpHandler;
import io.cdap.http.HttpResponder;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.annotation.Nullable;
import javax.ws.rs.DELETE;
import javax.ws.rs.GET;
import javax.ws.rs.PUT;
import javax.ws.rs.Path;
import javax.ws.rs.QueryParam;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Internal {@link HttpHandler} for Artifact Localizer serving task-isolated GCP workload identity
 * metadata tokens on loopback.
 */
@Singleton
@Path("/")
public class GcpMetadataHttpHandlerInternal extends AbstractAppFabricHttpHandler {
  protected static final String METADATA_FLAVOR_HEADER_KEY = "Metadata-Flavor";
  protected static final String METADATA_FLAVOR_HEADER_VALUE = "Google";
  private static final String DEFAULT_TASK_KEY = "default";
  private static final Logger LOG = LoggerFactory.getLogger(GcpMetadataHttpHandlerInternal.class);
  private static final Gson GSON = new GsonBuilder().registerTypeAdapter(BasicThrowable.class,
      new BasicThrowableCodec()).create();
  // Retry transient App Fabric 503s up to 3 times (100ms, 200ms, 400ms backoff), well within
  // the worker's 10s /set-context read timeout in GcpMetadataTaskContextUtil.
  private static final RetryStrategy VERIFY_USER_ACCESS_RETRY_STRATEGY =
      RetryStrategies.limit(3,
          RetryStrategies.exponentialDelay(100, 1000, TimeUnit.MILLISECONDS));
  private final CConfiguration cConf;
  private final Clock clock;
  private final RemoteClientFactory remoteClientFactory;
  private final RemoteAuthenticator remoteAuthenticator;
  private final CredentialCipherService credentialCipherService;
  @Nullable
  private final WorkerScope expectedWorkerScope;
  private final boolean internalAuthEnabled;
  private final ConcurrentMap<String, TaskContextEntry> taskContexts = new ConcurrentHashMap<>();
  private final LoadingCache<ProvisionedCredentialCacheKey, CachedToken> credentialLoadingCache;

  /**
   * Constructs the {@link GcpMetadataHttpHandlerInternal}.
   *
   * @param cConf CConfiguration
   */
  public GcpMetadataHttpHandlerInternal(CConfiguration cConf,
      RemoteClientFactory remoteClientFactory, RemoteAuthenticator remoteAuthenticator) {
    this(cConf, remoteClientFactory, remoteAuthenticator, new DisabledCredentialCipherService(),
        Clock.systemUTC());
  }

  /**
   * Constructs the {@link GcpMetadataHttpHandlerInternal} with AEAD verification for worker
   * sidecar context registration.
   *
   * @param cConf cluster configuration
   * @param remoteClientFactory remote client factory
   * @param remoteAuthenticator remote authenticator for fallback metadata requests
   * @param credentialCipherService cipher service verifying {@code w1:} worker envelopes
   */
  public GcpMetadataHttpHandlerInternal(CConfiguration cConf,
      RemoteClientFactory remoteClientFactory, RemoteAuthenticator remoteAuthenticator,
      CredentialCipherService credentialCipherService) {
    this(cConf, remoteClientFactory, remoteAuthenticator, credentialCipherService,
        Clock.systemUTC());
  }

  @VisibleForTesting
  GcpMetadataHttpHandlerInternal(CConfiguration cConf, RemoteClientFactory remoteClientFactory,
      RemoteAuthenticator remoteAuthenticator, Clock clock) {
    this(cConf, remoteClientFactory, remoteAuthenticator, new DisabledCredentialCipherService(),
        clock);
  }

  @VisibleForTesting
  GcpMetadataHttpHandlerInternal(CConfiguration cConf, RemoteClientFactory remoteClientFactory,
      RemoteAuthenticator remoteAuthenticator, CredentialCipherService credentialCipherService,
      Clock clock) {
    this.cConf = Objects.requireNonNull(cConf, "cConf");
    this.clock = Objects.requireNonNull(clock, "clock");
    this.remoteClientFactory = Objects.requireNonNull(remoteClientFactory, "remoteClientFactory");
    this.remoteAuthenticator = Objects.requireNonNull(remoteAuthenticator, "remoteAuthenticator");
    this.credentialCipherService = Objects.requireNonNull(credentialCipherService,
        "credentialCipherService");
    UserIdentity.IdentifierType sidecarRole = WorkerTokenIssuer.resolveWorkerSidecarRole(cConf);
    this.expectedWorkerScope = sidecarRole == UserIdentity.IdentifierType.TASK_WORKER
        ? WorkerScope.TASK_WORKER
        : sidecarRole == UserIdentity.IdentifierType.PREVIEW_RUNNER
            ? WorkerScope.PREVIEW_RUNNER
            : null;
    this.internalAuthEnabled = SecurityUtil.isInternalAuthEnabled(cConf);
    // Token expiry is checked against CachedToken.expiry; this TTL only drops entries nobody
    // requests again. It must not be shorter than a token's 60-minute lifetime, or it would evict
    // a still-valid token before it expires.
    this.credentialLoadingCache = CacheBuilder.newBuilder()
        .expireAfterWrite(1, TimeUnit.HOURS)
        .build(new CacheLoader<ProvisionedCredentialCacheKey, CachedToken>() {
          @Override
          public CachedToken load(ProvisionedCredentialCacheKey
              provisionedCredentialCacheKey) throws Exception {
            return fetchTokenFromCredentialProvider(
                provisionedCredentialCacheKey.getGcpMetadataTaskContext(),
                provisionedCredentialCacheKey.getScopes());
          }

          // Guava logs a failed refresh under its own logger at WARN, which CDAP's default log
          // configuration drops, so log it here. Rethrowing keeps the cached token.
          @Override
          public ListenableFuture<CachedToken> reload(ProvisionedCredentialCacheKey key,
              CachedToken oldValue) throws Exception {
            try {
              return Futures.immediateFuture(load(key));
            } catch (Exception e) {
              LOG.warn("Failed to refresh token; keeping cached token (expires at {})",
                  oldValue.getExpiry(), e);
              throw e;
            }
          }
        });
  }

  /**
   * Returns the status of metadata server.
   *
   * @param request The {@link HttpRequest}.
   * @param responder a {@link HttpResponder} for sending response.
   * @throws Exception if there is any error.
   */
  @GET
  @Path("/")
  public void status(HttpRequest request, HttpResponder responder) throws Exception {
    requireMetadataFlavorHeader(request);
    responder.sendStatus(HttpResponseStatus.OK,
        new DefaultHttpHeaders().add(METADATA_FLAVOR_HEADER_KEY, METADATA_FLAVOR_HEADER_VALUE));
  }

  /**
   * Returns the token of metadata server scoped to the requesting task context.
   *
   * @param request The {@link HttpRequest}.
   * @param responder a {@link HttpResponder} for sending response.
   * @throws Exception if there is any error.
   */
  @GET
  @Path("/computeMetadata/v1/instance/service-accounts/default/token")
  public void token(HttpRequest request, HttpResponder responder,
      @QueryParam("scopes") String scopes) throws Exception {
    requireMetadataFlavorHeader(request);

    ResolvedTaskContext resolved = resolveTaskContextForToken();
    if (resolved == null) {
      // needed when initializing
      // io.cdap.cdap.common.guice.DFSLocationModule$LocationFactoryProvider#get
      // in io.cdap.cdap.internal.app.worker.TaskWorkerTwillRunnable.
      LOG.warn("The GCP Metadata Task Context has been identified as null.");
      GcpTokenResponse gcpTokenResponse = new GcpTokenResponse("Bearer", "invalidToken", 3599);
      responder.sendJson(HttpResponseStatus.OK, GSON.toJson(gcpTokenResponse));
      return;
    }
    TaskContextEntry contextEntry = resolved.entry;
    long maxExpiryEpochMs = resolved.minExpiryEpochMs;

    if (contextEntry.credentialIdentityPresent.get()) {
      try {
        GcpTokenResponse gcpTokenResponse = capResponseExpiry(
            getTokenResponse(new ProvisionedCredentialCacheKey(
                contextEntry.context, scopes, contextEntry.credentialDigest)),
            maxExpiryEpochMs);
        responder.sendJson(HttpResponseStatus.OK, GSON.toJson(gcpTokenResponse));
        return;
      } catch (ExecutionException e) {
        if (!(e.getCause() instanceof NotFoundException)) {
          LOG.error("Failed to fetch token from credential provider", e.getCause());
          throw e;
        }
        // if credential identity not found for this task's namespace,
        // fallback to gcp metadata server for backward compatibility.
        contextEntry.credentialIdentityPresent.set(false);
      }
    }

    try {
      GcpTokenResponse gcpTokenResponse;
      if (Strings.isNullOrEmpty(scopes)) {
        gcpTokenResponse =
            convert(remoteAuthenticator.getCredentials()).toResponse(clock.instant());
      } else {
        gcpTokenResponse = getTokenResponse(new ProvisionedCredentialCacheKey(null, scopes));
      }
      responder.sendJson(HttpResponseStatus.OK,
          GSON.toJson(capResponseExpiry(gcpTokenResponse, maxExpiryEpochMs)));
    } catch (ExecutionException ex) {
      LOG.error("Failed to fetch token from metadata server", ex.getCause());
      responder.sendJson(HttpResponseStatus.INTERNAL_SERVER_ERROR, exceptionToJson(ex));
    }
  }

  /**
   * Caps {@code response}'s {@code expires_in} so served GCP tokens never advertise a lifetime
   * extending past the verified {@code w1:} worker envelope expiration.
   */
  private GcpTokenResponse capResponseExpiry(GcpTokenResponse response, long maxExpiryEpochMs)
      throws ForbiddenException {
    if (maxExpiryEpochMs == Long.MAX_VALUE) {
      return response;
    }
    long remainingMs = maxExpiryEpochMs - clock.millis();
    if (remainingMs <= 0L) {
      throw new ForbiddenException("Worker metadata context credential envelope has expired.");
    }
    long remainingSecs = Math.max(1L, TimeUnit.MILLISECONDS.toSeconds(remainingMs));
    if (response.expiresInSecs <= remainingSecs) {
      return response;
    }
    return new GcpTokenResponse(response.tokenType, response.accessToken, remainingSecs);
  }

  /**
   * Returns the token for the key. A cached token within {@link CachedToken#TOKEN_REFRESH_BUFFER} of expiry
   * is refreshed first; if the refresh fails, the cached token keeps being served for as long as
   * it is valid. An expired token, including one that expires while its refresh is failing, is
   * reloaded, and a failure to load it is propagated. A newly fetched token is returned even if
   * it is itself close to expiry, with its real {@code expires_in}, so the caller refreshes it on
   * its own schedule instead of this method retrying in a loop.
   */
  private GcpTokenResponse getTokenResponse(ProvisionedCredentialCacheKey key)
      throws ExecutionException {
    CachedToken cached = credentialLoadingCache.getIfPresent(key);
    if (cached != null) {
      refreshIfDue(key, cached);
      removeIfExpired(key, cached);
    }
    return credentialLoadingCache.get(key).toResponse(clock.instant());
  }

  /**
   * Refreshes a valid token that is close to expiry. A failed refresh keeps the cached token.
   */
  private void refreshIfDue(ProvisionedCredentialCacheKey key, CachedToken cached) {
    if (cached.isDueForRefresh(clock.instant())) {
      credentialLoadingCache.refresh(key);
    }
  }

  /**
   * Removes the token if it has expired, so that the next get loads a new one. This runs after
   * the refresh because a failing refresh can block long enough for the token to expire. Only
   * this entry is removed, so a token loaded by the refresh or by a concurrent request is kept.
   */
  private void removeIfExpired(ProvisionedCredentialCacheKey key, CachedToken cached) {
    if (cached.isExpired(clock.instant())) {
      credentialLoadingCache.asMap().remove(key, cached);
    }
  }

  /**
   * Provisions a GCP token using a per-request immutable authenticator snapshot bound to the
   * specified {@link GcpMetadataTaskContext} so concurrent tasks cannot cross-contaminate
   * credentials.
   */
  private CachedToken fetchTokenFromCredentialProvider(
      @Nullable GcpMetadataTaskContext gcpMetadataTaskContext, String scopes) throws Exception {
    if (gcpMetadataTaskContext == null) {
      return convert(remoteAuthenticator.getCredentials(scopes));
    }

    NamespaceCredentialProvider requestCredentialProvider = new RemoteNamespaceCredentialProvider(
        remoteClientFactory, new GcpWorkloadIdentityInternalAuthenticator(gcpMetadataTaskContext));
    ProvisionedCredential provisionedCredential = Retries.callWithRetries(() ->
            requestCredentialProvider.provision(gcpMetadataTaskContext.getNamespace(), scopes),
        RetryStrategies.fromConfiguration(cConf, Constants.Service.TASK_WORKER + "."));
    return convert(provisionedCredential);
  }

  private CachedToken convert(ProvisionedCredential provisionedCredential) {
    return new CachedToken("Bearer", provisionedCredential.get(),
        provisionedCredential.getExpiration());
  }

  private CachedToken convert(@Nullable Credential credential) throws IOException {
    if (credential == null || Strings.isNullOrEmpty(credential.getValue())) {
      throw new IOException("Unable to fetch credential");
    }
    if (credential.getExpirationTimeSecs() == null) {
      throw new IOException("Fetched credential has no expiration time");
    }
    // The remote authenticator reports expiry as epoch seconds, not as a remaining lifetime.
    return new CachedToken(credential.getType().getQualifiedName(), credential.getValue(),
        Instant.ofEpochSecond(credential.getExpirationTimeSecs()));
  }

  /**
   * Sets the CDAP Namespace information scoped to {@code X-CDAP-Task-Id} (or default scope when
   * omitted).
   *
   * @param request The {@link HttpRequest}.
   * @param responder a {@link HttpResponder} for sending response.
   */
  @PUT
  @Path("/set-context")
  public void setContext(FullHttpRequest request, HttpResponder responder)
      throws Exception {
    requireMetadataFlavorHeader(request);
    GcpMetadataTaskContext context = getGcpMetadataTaskContext(request);
    String explicitTaskId = extractExplicitTaskId(request);
    UnwrappedWorkerCredential unwrapped = verifyWorkerContextEnvelope(context, explicitTaskId);
    evictExpiredContexts();
    String credentialDigest = computeCredentialDigest(context, unwrapped);
    long expiryEpochMs = unwrapped != null ? unwrapped.getExpiryEpochMs() : Long.MAX_VALUE;
    String taskKey = explicitTaskId != null ? explicitTaskId : DEFAULT_TASK_KEY;

    // If replacing an existing context or sharing the same namespace concurrently with another
    // (userId, credentialDigest), verify PROVISION_CREDENTIAL access for every distinct caller
    // credential before admitting the joining context.
    boolean needsAccessCheck = false;
    List<TaskContextEntry> unverifiedSameNamespacePeers = new ArrayList<>();
    TaskContextEntry current = taskContexts.get(taskKey);
    if (current != null && !sameCallerIdentity(current, context.getUserId(), credentialDigest)) {
      needsAccessCheck = true;
    }
    for (Map.Entry<String, TaskContextEntry> entry : taskContexts.entrySet()) {
      if (taskKey.equals(entry.getKey())) {
        continue;
      }
      TaskContextEntry peer = entry.getValue();
      if (Objects.equals(peer.context.getNamespace(), context.getNamespace())
          && !sameCallerIdentity(peer, context.getUserId(), credentialDigest)) {
        needsAccessCheck = true;
        if (!peer.accessVerified.get()) {
          unverifiedSameNamespacePeers.add(peer);
        }
      }
    }
    if (needsAccessCheck) {
      verifyUserAccess(context, credentialDigest);
      for (TaskContextEntry peer : unverifiedSameNamespacePeers) {
        verifyUserAccess(peer.context, peer.credentialDigest);
        peer.accessVerified.set(true);
      }
    }
    TaskContextEntry newEntry = new TaskContextEntry(context, credentialDigest, expiryEpochMs);
    if (needsAccessCheck) {
      newEntry.accessVerified.set(true);
    }
    taskContexts.put(taskKey, newEntry);
    responder.sendJson(HttpResponseStatus.OK,
        String.format("Context was set successfully with namespace '%s'.",
            context.getNamespace()));
  }

  /**
   * In worker-sidecar mode with internal authentication enabled, verifies that {@code context}
   * carries a valid, unexpired, AEAD-authenticated {@code w1:} worker envelope matching this
   * sidecar's worker role, user ID, credential type, target namespace, and mandatory
   * {@code X-CDAP-Task-Id} header.
   *
   * @return verified {@link UnwrappedWorkerCredential}, or {@code null} outside worker-sidecar mode
   */
  @Nullable
  private UnwrappedWorkerCredential verifyWorkerContextEnvelope(GcpMetadataTaskContext context,
      @Nullable String explicitTaskId) throws ForbiddenException {
    if (expectedWorkerScope == null || !internalAuthEnabled) {
      return null;
    }
    if (!credentialCipherService.isEncryptionEnabled()) {
      throw new ForbiddenException("Worker credential encryption is not enabled.");
    }
    if (explicitTaskId == null) {
      throw new ForbiddenException(
          "Worker metadata context requires " + Constants.Security.Headers.TASK_ID + " header.");
    }
    String userId = context.getUserId();
    Credential credential = context.getUserCredential();
    if (userId == null || userId.trim().isEmpty()
        || credential == null || credential.getType() == null || credential.getValue() == null) {
      throw new ForbiddenException(
          "Worker metadata context requires an authenticated wrapped user credential.");
    }
    UnwrappedWorkerCredential unwrapped;
    try {
      unwrapped = credentialCipherService.unwrapForWorker(userId, credential.getValue());
    } catch (CipherException e) {
      throw new ForbiddenException("Invalid worker credential envelope in metadata context.");
    }
    if (unwrapped.getWorkerScope() != expectedWorkerScope) {
      throw new ForbiddenException("Worker credential scope does not match sidecar role.");
    }
    if (credential.getType() != unwrapped.getInnerCredential().getType()) {
      throw new ForbiddenException(
          "Worker credential type does not match unwrapped envelope credential type.");
    }
    if (!Objects.equals(context.getNamespace(), unwrapped.getNamespace())) {
      throw new ForbiddenException(
          "Metadata context namespace does not match worker credential envelope.");
    }
    if (!Objects.equals(explicitTaskId, unwrapped.getTaskId())) {
      throw new ForbiddenException(
          "Metadata context task ID does not match worker credential envelope.");
    }
    if (clock.millis() >= unwrapped.getExpiryEpochMs()) {
      throw new ForbiddenException("Worker credential envelope in metadata context has expired.");
    }
    return unwrapped;
  }

  /**
   * Computes a stable SHA-256 digest of the unwrapped credential so randomized AEAD ciphertexts
   * of the same bearer token share cache entries while distinct credentials for the same user are
   * isolated.
   */
  @Nullable
  private String computeCredentialDigest(GcpMetadataTaskContext context,
      @Nullable UnwrappedWorkerCredential unwrapped) throws ForbiddenException {
    if (unwrapped != null) {
      Credential inner = unwrapped.getInnerCredential();
      if (inner.getType() == Credential.CredentialType.EXTERNAL_ENCRYPTED) {
        try {
          Credential plaintext = credentialCipherService.unwrapExternalCredential(
              context.getUserId(), inner);
          return CredentialDigestUtil.sha256ExternalEncrypted(plaintext.getValue());
        } catch (CipherException e) {
          throw new ForbiddenException(
              "Failed to unwrap inner external credential in worker metadata context.");
        }
      }
      return CredentialDigestUtil.sha256RawCredential(
          inner.getType() + ":" + inner.getValue());
    }
    return null;
  }

  /**
   * Returns {@code true} when {@code entry} belongs to the same user and credential digest.
   */
  private boolean sameCallerIdentity(TaskContextEntry entry, @Nullable String userId,
      @Nullable String credentialDigest) {
    return Objects.equals(entry.context.getUserId(), userId)
        && Objects.equals(entry.credentialDigest, credentialDigest);
  }

  /**
   * Verifies that a joining user or credential can provision a credential for the namespace before
   * admitting or replacing a context entry. Uses a separate authenticator so concurrent token
   * requests under the previous user are unaffected while the check runs or if it fails.
   */
  private void verifyUserAccess(GcpMetadataTaskContext joining,
      @Nullable String credentialDigest) throws Exception {
    ProvisionedCredentialCacheKey key =
        new ProvisionedCredentialCacheKey(joining, null, credentialDigest);
    CachedToken cached = credentialLoadingCache.getIfPresent(key);
    if (cached != null && !cached.isExpired(clock.instant())) {
      return;
    }
    NamespaceCredentialProvider provider = new RemoteNamespaceCredentialProvider(
        remoteClientFactory, new GcpWorkloadIdentityInternalAuthenticator(joining));
    try {
      ProvisionedCredential provisioned = Retries.callWithRetries(
          () -> provider.provision(joining.getNamespace(), null),
          VERIFY_USER_ACCESS_RETRY_STRATEGY);
      credentialLoadingCache.put(key, convert(provisioned));
    } catch (NotFoundException e) {
      // Namespace has no service account (fallback mode); switching context is allowed.
    }
  }

  /**
   * Clears the CDAP Namespace information for the given {@code X-CDAP-Task-Id} (or default scope
   * when omitted) and invalidates cached tokens belonging to that task context.
   *
   * @param request The {@link HttpRequest}.
   * @param responder a {@link HttpResponder} for sending response.
   */
  @DELETE
  @Path("/clear-context")
  public void clearContext(HttpRequest request, HttpResponder responder)
      throws ForbiddenException {
    requireMetadataFlavorHeader(request);
    String explicitTaskId = extractExplicitTaskId(request);
    if (explicitTaskId == null) {
      taskContexts.clear();
      credentialLoadingCache.invalidateAll();
    } else {
      TaskContextEntry removed = taskContexts.remove(explicitTaskId);
      if (removed != null) {
        invalidateContextCacheEntries(removed.context);
      }
    }
    LOG.trace("Context cleared.");
    responder.sendStatus(HttpResponseStatus.OK);
  }

  /**
   * Evicts any registered task contexts whose verified worker envelope has expired and invalidates
   * their cached credentials so expired contexts can never continue minting tokens or fallback SA
   * credentials.
   */
  private void evictExpiredContexts() {
    long now = clock.millis();
    for (Map.Entry<String, TaskContextEntry> entry : taskContexts.entrySet()) {
      TaskContextEntry value = entry.getValue();
      if (value.isExpired(now) && taskContexts.remove(entry.getKey(), value)) {
        invalidateContextCacheEntries(value.context);
      }
    }
  }

  /**
   * Resolves the active non-expired task context for a metadata token request. Admits concurrent
   * tasks in the same namespace when either all active entries share the same
   * {@code (userId, credentialDigest)} or every distinct caller has passed
   * {@code PROVISION_CREDENTIAL} authorization in {@link #setContext}. Fails closed with
   * {@link ForbiddenException} when active contexts span different namespaces or contain an
   * unverified distinct caller.
   */
  @Nullable
  private ResolvedTaskContext resolveTaskContextForToken() throws ForbiddenException {
    evictExpiredContexts();
    List<TaskContextEntry> snapshot = new ArrayList<>(taskContexts.values());
    if (snapshot.isEmpty()) {
      return null;
    }
    TaskContextEntry first = snapshot.get(0);
    String expectedNamespace = first.context.getNamespace();
    String expectedUserId = first.context.getUserId();
    String expectedDigest = first.credentialDigest;
    long minExpiry = first.expiryEpochMs;
    boolean hasDistinctCaller = false;
    for (int i = 1; i < snapshot.size(); i++) {
      TaskContextEntry entry = snapshot.get(i);
      if (!Objects.equals(expectedNamespace, entry.context.getNamespace())) {
        throw new ForbiddenException(
            "Ambiguous metadata token request across concurrent task contexts.");
      }
      if (!Objects.equals(expectedUserId, entry.context.getUserId())
          || !Objects.equals(expectedDigest, entry.credentialDigest)) {
        hasDistinctCaller = true;
      }
      minExpiry = Math.min(minExpiry, entry.expiryEpochMs);
    }
    if (hasDistinctCaller) {
      for (TaskContextEntry entry : snapshot) {
        if (!entry.accessVerified.get()) {
          throw new ForbiddenException(
              "Ambiguous metadata token request across concurrent unverified task contexts.");
        }
      }
    }
    return new ResolvedTaskContext(first, minExpiry);
  }

  /**
   * Evicts cached provisioned credentials belonging to {@code clearedContext}'s namespace and user.
   */
  private void invalidateContextCacheEntries(GcpMetadataTaskContext clearedContext) {
    for (ProvisionedCredentialCacheKey key : credentialLoadingCache.asMap().keySet()) {
      GcpMetadataTaskContext keyContext = key.getGcpMetadataTaskContext();
      if (keyContext != null
          && Objects.equals(clearedContext.getNamespace(), keyContext.getNamespace())
          && Objects.equals(clearedContext.getUserId(), keyContext.getUserId())) {
        credentialLoadingCache.invalidate(key);
      }
    }
  }

  /**
   * Extracts the trimmed, non-empty {@code X-CDAP-Task-Id} header value, or {@code null} if absent
   * or blank.
   */
  @Nullable
  private static String extractExplicitTaskId(HttpRequest request) {
    return Optional.ofNullable(request.headers().get(Constants.Security.Headers.TASK_ID))
        .map(String::trim)
        .filter(id -> !id.isEmpty())
        .orElse(null);
  }

  private static final class ResolvedTaskContext {
    private final TaskContextEntry entry;
    private final long minExpiryEpochMs;

    private ResolvedTaskContext(TaskContextEntry entry, long minExpiryEpochMs) {
      this.entry = entry;
      this.minExpiryEpochMs = minExpiryEpochMs;
    }
  }

  private static final class TaskContextEntry {
    private final GcpMetadataTaskContext context;
    @Nullable
    private final String credentialDigest;
    private final long expiryEpochMs;
    private final AtomicBoolean credentialIdentityPresent = new AtomicBoolean(true);
    private final AtomicBoolean accessVerified = new AtomicBoolean(false);

    private TaskContextEntry(GcpMetadataTaskContext context, @Nullable String credentialDigest,
        long expiryEpochMs) {
      this.context = context;
      this.credentialDigest = credentialDigest;
      this.expiryEpochMs = expiryEpochMs;
    }

    private boolean isExpired(long nowMillis) {
      return expiryEpochMs != Long.MAX_VALUE && nowMillis >= expiryEpochMs;
    }
  }

  /**
   * Rejects a request that does not carry the {@code Metadata-Flavor: Google} header, as the
   * status and token endpoints do.
   */
  private static void requireMetadataFlavorHeader(HttpRequest request)
      throws ForbiddenException {
    if (!request.headers().contains(METADATA_FLAVOR_HEADER_KEY,
        METADATA_FLAVOR_HEADER_VALUE, true)) {
      throw new ForbiddenException(
          String.format("Request is missing required %s header. To access the metadata server, "
              + "you must add the %s: %s header to your request.", METADATA_FLAVOR_HEADER_KEY,
              METADATA_FLAVOR_HEADER_KEY, METADATA_FLAVOR_HEADER_VALUE));
    }
  }

  /**
   * Return json representation of an exception. Used to propagate exception across network for
   * better surfacing errors and debuggability.
   */
  private String exceptionToJson(Exception ex) {
    BasicThrowable basicThrowable = new BasicThrowable(ex);
    return GSON.toJson(basicThrowable);
  }

  /**
   * Parses and validates the {@link GcpMetadataTaskContext} from the request body.
   */
  private GcpMetadataTaskContext getGcpMetadataTaskContext(FullHttpRequest httpRequest)
      throws BadRequestException {
    GcpMetadataTaskContext context;
    try {
      context = parseBody(httpRequest, GcpMetadataTaskContext.class);
    } catch (JsonSyntaxException e) {
      throw new BadRequestException("Invalid json object provided in request body.");
    }
    if (context == null || Strings.isNullOrEmpty(context.getNamespace())) {
      throw new BadRequestException("Request body must be a task context with a namespace.");
    }
    return context;
  }

}
