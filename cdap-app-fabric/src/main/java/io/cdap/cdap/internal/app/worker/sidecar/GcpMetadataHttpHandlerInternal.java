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
import com.google.common.collect.Iterators;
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
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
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
import io.cdap.cdap.security.spi.authenticator.RemoteAuthenticator;
import io.cdap.http.HttpHandler;
import io.cdap.http.HttpResponder;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.time.Clock;
import java.time.Instant;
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
  private final ConcurrentMap<String, TaskContextEntry> taskContexts = new ConcurrentHashMap<>();
  private final LoadingCache<ProvisionedCredentialCacheKey, CachedToken> credentialLoadingCache;

  /**
   * Constructs the {@link GcpMetadataHttpHandlerInternal}.
   *
   * @param cConf CConfiguration
   */
  public GcpMetadataHttpHandlerInternal(CConfiguration cConf,
      RemoteClientFactory remoteClientFactory, RemoteAuthenticator remoteAuthenticator) {
    this(cConf, remoteClientFactory, remoteAuthenticator, Clock.systemUTC());
  }

  @VisibleForTesting
  GcpMetadataHttpHandlerInternal(CConfiguration cConf, RemoteClientFactory remoteClientFactory,
      RemoteAuthenticator remoteAuthenticator, Clock clock) {
    this.cConf = cConf;
    this.clock = clock;
    this.remoteClientFactory = remoteClientFactory;
    this.remoteAuthenticator = remoteAuthenticator;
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

    TaskContextEntry contextEntry = resolveTaskContextForToken();
    if (contextEntry == null) {
      // needed when initializing
      // io.cdap.cdap.common.guice.DFSLocationModule$LocationFactoryProvider#get
      // in io.cdap.cdap.internal.app.worker.TaskWorkerTwillRunnable.
      LOG.warn("The GCP Metadata Task Context has been identified as null.");
      GcpTokenResponse gcpTokenResponse = new GcpTokenResponse("Bearer", "invalidToken", 3599);
      responder.sendJson(HttpResponseStatus.OK, GSON.toJson(gcpTokenResponse));
      return;
    }

    if (contextEntry.credentialIdentityPresent.get()) {
      try {
        GcpTokenResponse gcpTokenResponse =
            getTokenResponse(new ProvisionedCredentialCacheKey(contextEntry.context, scopes));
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
      responder.sendJson(HttpResponseStatus.OK, GSON.toJson(gcpTokenResponse));
    } catch (ExecutionException ex) {
      LOG.error("Failed to fetch token from metadata server", ex.getCause());
      responder.sendJson(HttpResponseStatus.INTERNAL_SERVER_ERROR, exceptionToJson(ex));
    }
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
    String taskKey = extractTaskKey(request);
    TaskContextEntry current = taskContexts.get(taskKey);
    if (current != null && !Objects.equals(current.context.getUserId(), context.getUserId())) {
      verifyUserAccess(context);
    }
    taskContexts.put(taskKey, new TaskContextEntry(context));
    responder.sendJson(HttpResponseStatus.OK,
        String.format("Context was set successfully with namespace '%s'.",
            context.getNamespace()));
  }

  /**
   * Verifies that a different user joining an active context can provision a credential for the
   * namespace before overwriting the shared context. Uses a separate authenticator so concurrent
   * token requests under the previous user are unaffected while the check runs or if it fails.
   */
  private void verifyUserAccess(GcpMetadataTaskContext joining) throws Exception {
    ProvisionedCredentialCacheKey key = new ProvisionedCredentialCacheKey(joining, null);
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
   * Resolves the sole active task context for a metadata token request (whether default-keyed
   * under a sticky namespace lease or task-keyed in unleased mode), failing closed with
   * {@link ForbiddenException} if multiple distinct concurrent task contexts are active.
   */
  @Nullable
  private TaskContextEntry resolveTaskContextForToken() throws ForbiddenException {
    try {
      return Iterators.getOnlyElement(taskContexts.values().iterator(), null);
    } catch (IllegalArgumentException e) {
      // Fail closed when multiple distinct concurrent task contexts are active simultaneously.
      LOG.debug("Rejected ambiguous GCP metadata token request while {} tasks active.",
          taskContexts.size());
      throw new ForbiddenException(
          "Ambiguous metadata token request across concurrent task contexts.");
    }
  }

  private void invalidateContextCacheEntries(GcpMetadataTaskContext clearedContext) {
    for (ProvisionedCredentialCacheKey key : credentialLoadingCache.asMap().keySet()) {
      if (clearedContext.equals(key.getGcpMetadataTaskContext())
          || (key.getGcpMetadataTaskContext() != null
              && Objects.equals(clearedContext.getNamespace(),
                  key.getGcpMetadataTaskContext().getNamespace())
              && Objects.equals(clearedContext.getUserId(),
                  key.getGcpMetadataTaskContext().getUserId()))) {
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

  /**
   * Resolves the map key for {@code setContext}, falling back to {@link #DEFAULT_TASK_KEY} when
   * {@code X-CDAP-Task-Id} is absent or blank.
   */
  private static String extractTaskKey(HttpRequest request) {
    String explicitTaskId = extractExplicitTaskId(request);
    return explicitTaskId != null ? explicitTaskId : DEFAULT_TASK_KEY;
  }

  private static final class TaskContextEntry {
    private final GcpMetadataTaskContext context;
    private final AtomicBoolean credentialIdentityPresent = new AtomicBoolean(true);

    private TaskContextEntry(GcpMetadataTaskContext context) {
      this.context = context;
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
