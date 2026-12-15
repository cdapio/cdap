/*
 * Copyright © 2017-2026 Cask Data, Inc.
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

package io.cdap.cdap.security.authorization;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Function;
import com.google.common.base.Preconditions;
import com.google.common.base.Predicate;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Maps;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.reflect.TypeToken;
import com.google.inject.Inject;
import com.google.inject.name.Named;
import io.cdap.cdap.api.security.AccessException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.http.DefaultCallerIdentityAccessor;
import io.cdap.cdap.common.http.DefaultHttpRequestConfig;
import io.cdap.cdap.common.internal.remote.InternalAuthenticator;
import io.cdap.cdap.common.internal.remote.RemoteClient;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.security.AuthEnforceUtil;
import io.cdap.cdap.common.security.auth.CallerIdentityAccessor;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.CredentialDigestUtil;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.proto.codec.EntityIdTypeAdapter;
import io.cdap.cdap.proto.element.EntityType;
import io.cdap.cdap.proto.id.EntityId;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.proto.security.AuthorizationPrivilege;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Permission;
import io.cdap.cdap.proto.security.PermissionAdapterFactory;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.proto.security.VisibilityRequest;
import io.cdap.cdap.security.impersonation.SecurityUtil;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.authorization.AuditLogContext;
import io.cdap.cdap.security.spi.authorization.AuthorizationResponse;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.cdap.security.spi.encryption.CipherException;
import io.cdap.common.http.HttpMethod;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpResponse;
import java.io.IOException;
import java.lang.reflect.Type;
import java.net.HttpURLConnection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import javax.annotation.ParametersAreNonnullByDefault;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Remote implementation of the AuthorizationEnforcer. Contacts master for authorization enforcement
 * and then caches the results if caching is enabled.
 */
public class RemoteAccessEnforcer extends AbstractAccessEnforcer {

  private static final Logger LOG = LoggerFactory.getLogger(RemoteAccessEnforcer.class);

  private static final Gson GSON = new GsonBuilder()
      .registerTypeAdapter(EntityId.class, new EntityIdTypeAdapter())
      .registerTypeAdapterFactory(new PermissionAdapterFactory())
      .enableComplexMapKeySerialization()
      .create();

  private static final Type AUDIT_LOG_QUEUE_TYPE =
      new TypeToken<LinkedBlockingDeque<AuditLogContext>>() { }.getType();

  private static final Type MAP_ENTITY_TYPE =
      new TypeToken<Map<EntityId, AuthorizationResponse>>() { }.getType();

  private static final Function<VisibilityKey, EntityId> VISIBILITY_KEY_ENTITY_ID_FUNCTION =
      VisibilityKey::getEntityId;

  private static final Predicate<Map.Entry<VisibilityKey, VisibilityValue>>
      VISIBILITY_KEYS_IS_VISIBLE_FILTER = input -> input.getValue().isVisible();

  private final RemoteClient remoteClient;
  private final boolean internalAuthEnabled;
  private final boolean cacheEnabled;
  private final TrustTierAccessPolicy trustTierPolicy = new TrustTierAccessPolicy();
  private final LoadingCache<ScopedPrivilegeKey, EnforcementResponse> authPolicyCache;
  private final LoadingCache<VisibilityKey, VisibilityValue> visibilityCache;
  private volatile CallerIdentityAccessor callerIdentityAccessor =
      new DefaultCallerIdentityAccessor();
  @Nullable
  private volatile CredentialCipherService credentialCipherService;

  private static final class EnforcementResponse {

    private final boolean success;
    private final Exception exception;
    private final Queue<AuditLogContext> auditLogContexts;

    EnforcementResponse(boolean success, @Nullable Queue<AuditLogContext> auditLogContexts,
        @Nullable Exception exception) {
      this.success = success;
      this.auditLogContexts = auditLogContexts;
      this.exception = exception;
    }

    /**
     * Returns whether the enforcement was successful or not.
     *
     * @return Whether authorization succeeded
     */
    public boolean isSuccess() {
      return success;
    }

    /**
     * If the response failed due to some non-authorization reason, this will return the exception.
     *
     * @return The failure exception
     */
    public Exception getException() {
      return exception;
    }

    /**
     * Get the queue of audit log contexts that was set on an operation previously.
     *
     * @return auditLogContexts
     */
    public Queue<AuditLogContext> getAuditLogContexts() {
      return auditLogContexts;
    }
  }

  /**
   * Guice-injected constructor authenticating outbound {@code /v1/execute/*} calls with the
   * service's own internal identity ({@code SYSTEM} in master services, {@code RUNTIME} in program
   * containers) while keeping the subject {@link Principal} inside the JSON request body.
   *
   * @param cConf cluster configuration
   * @param remoteClientFactory remote client factory
   * @param serviceAuthenticator service internal authenticator
   */
  @Inject
  public RemoteAccessEnforcer(CConfiguration cConf, RemoteClientFactory remoteClientFactory,
      @Named(Constants.Security.Authentication.SERVICE_INTERNAL_AUTHENTICATOR)
      InternalAuthenticator serviceAuthenticator) {
    this(cConf, remoteClientFactory.createRemoteClient(Constants.Service.APP_FABRIC_HTTP,
        new DefaultHttpRequestConfig(false), "/v1/execute/", serviceAuthenticator));
  }

  /**
   * Non-injected convenience constructor for tests providing a preconfigured
   * {@link RemoteClientFactory}.
   *
   * @param cConf cluster configuration
   * @param remoteClientFactory remote client factory
   */
  public RemoteAccessEnforcer(CConfiguration cConf, RemoteClientFactory remoteClientFactory) {
    this(cConf, remoteClientFactory.createRemoteClient(Constants.Service.APP_FABRIC_HTTP,
        new DefaultHttpRequestConfig(false), "/v1/execute/"));
  }

  /**
   * Shared constructor configuring both enforcement and visibility caches identically across
   * injected and test entry points.
   */
  private RemoteAccessEnforcer(CConfiguration cConf, RemoteClient remoteClient) {
    super(cConf);
    this.remoteClient = Objects.requireNonNull(remoteClient, "remoteClient");
    this.internalAuthEnabled = SecurityUtil.isInternalAuthEnabled(cConf);
    int cacheTTLSecs = cConf.getInt(Constants.Security.Authorization.CACHE_TTL_SECS);
    int cacheMaxEntries = cConf.getInt(Constants.Security.Authorization.CACHE_MAX_ENTRIES);
    // Cache can be disabled by setting the number of entries to <= 0.
    this.cacheEnabled = cacheMaxEntries > 0;
    int perCacheSize = cacheMaxEntries / 3 + 1;

    this.authPolicyCache = CacheBuilder.newBuilder()
        .expireAfterWrite(cacheTTLSecs, TimeUnit.SECONDS)
        .maximumSize(perCacheSize)
        .build(new CacheLoader<ScopedPrivilegeKey, EnforcementResponse>() {
          @Override
          @ParametersAreNonnullByDefault
          public EnforcementResponse load(ScopedPrivilegeKey key) throws IOException {
            LOG.trace("Cache miss for {}", key);
            return doEnforce(key.getPrivilege());
          }
        });

    this.visibilityCache = CacheBuilder.newBuilder()
        .expireAfterWrite(cacheTTLSecs, TimeUnit.SECONDS)
        .maximumSize(perCacheSize)
        .build(new CacheLoader<VisibilityKey, VisibilityValue>() {
          @Override
          @ParametersAreNonnullByDefault
          public VisibilityValue load(VisibilityKey key) throws Exception {
            LOG.trace("Visibility cache miss for {}", key);
            return loadVisibility(Collections.singleton(key)).get(key);
          }

          @Override
          @ParametersAreNonnullByDefault
          public Map<VisibilityKey, VisibilityValue> loadAll(
              Iterable<? extends VisibilityKey> keys) throws Exception {
            LOG.trace("Visibility cache miss for {}", keys);
            return loadVisibility(keys);
          }
        });
  }

  /**
   * Optionally injects {@link CallerIdentityAccessor} so cache keys reuse the cryptographically
   * verified caller scope and underlying credential digest established at the Netty edge.
   *
   * @param callerIdentityAccessor caller identity accessor
   */
  @Inject(optional = true)
  void setCallerIdentityAccessor(CallerIdentityAccessor callerIdentityAccessor) {
    this.callerIdentityAccessor = Objects.requireNonNull(
        callerIdentityAccessor, "callerIdentityAccessor");
  }

  /**
   * Optionally injects {@link CredentialCipherService} so {@code EXTERNAL_ENCRYPTED} credentials
   * checked outside an inbound HTTP request can still be AEAD-verified and stably keyed by their
   * decrypted bearer digest (bypassing cache if AEAD verification fails).
   *
   * @param credentialCipherService credential cipher service
   */
  @Inject(optional = true)
  void setCredentialCipherService(CredentialCipherService credentialCipherService) {
    this.credentialCipherService = credentialCipherService;
  }

  @Override
  public void enforce(EntityId entity, Principal principal, Set<? extends Permission> permissions)
      throws AccessException {
    boolean authorizationEnabled = isSecurityAuthorizationEnabled();
    if (!authorizationEnabled && !internalAuthEnabled) {
      return;
    }

    VerifiedCaller activeCaller = findMatchingActiveCaller(principal);
    if (activeCaller != null) {
      enforceLocalActiveCallerPolicy(entity, principal, permissions, activeCaller);
      if (!authorizationEnabled) {
        return;
      }
    } else if (!authorizationEnabled) {
      if (callerIdentityAccessor.isRequestThread()) {
        throw new UnauthorizedException(principal, permissions, entity);
      }
      return;
    }

    AuthorizationPrivilege authorizationPrivilege = new AuthorizationPrivilege(principal, entity,
        permissions, null);

    try {
      CallerScopeKey scopeKey = cacheEnabled ? resolveCallerScopeKey(principal) : null;
      EnforcementResponse res = scopeKey != null
          ? authPolicyCache.get(new ScopedPrivilegeKey(authorizationPrivilege, scopeKey))
          : doEnforce(authorizationPrivilege);

      if (res.getAuditLogContexts() != null && !res.getAuditLogContexts().isEmpty()) {
        SecurityRequestContext.enqueueAuditLogContext(res.getAuditLogContexts());
      }

      if (!res.isSuccess()) {
        throw res.getException();
      }
    } catch (Exception e) {
      throw AuthEnforceUtil.propagateAccessException(e);
    }
  }

  @Override
  public void enforceOnParent(EntityType entityType, EntityId parentId, Principal principal,
      Permission permission) throws AccessException {
    boolean authorizationEnabled = isSecurityAuthorizationEnabled();
    if (!authorizationEnabled && !internalAuthEnabled) {
      return;
    }

    VerifiedCaller activeCaller = findMatchingActiveCaller(principal);
    if (activeCaller != null) {
      enforceLocalActiveCallerParentPolicy(entityType, parentId, principal, permission,
          activeCaller);
      if (!authorizationEnabled) {
        return;
      }
    } else if (!authorizationEnabled) {
      if (callerIdentityAccessor.isRequestThread()) {
        throw new UnauthorizedException(principal, Collections.singleton(permission), parentId);
      }
      return;
    }

    AuthorizationPrivilege authorizationPrivilege = new AuthorizationPrivilege(principal, parentId,
        Collections.singleton(permission), entityType);

    try {
      CallerScopeKey scopeKey = cacheEnabled ? resolveCallerScopeKey(principal) : null;
      EnforcementResponse res = scopeKey != null
          ? authPolicyCache.get(new ScopedPrivilegeKey(authorizationPrivilege, scopeKey))
          : doEnforce(authorizationPrivilege);

      if (res.getAuditLogContexts() != null && !res.getAuditLogContexts().isEmpty()) {
        SecurityRequestContext.enqueueAuditLogContext(res.getAuditLogContexts());
      }

      if (!res.isSuccess()) {
        throw res.getException();
      }
    } catch (Exception e) {
      throw AuthEnforceUtil.propagateAccessException(e);
    }
  }

  @Override
  public Set<? extends EntityId> isVisible(Set<? extends EntityId> entityIds, Principal principal)
      throws AccessException {
    boolean authorizationEnabled = isSecurityAuthorizationEnabled();
    if (!authorizationEnabled && !internalAuthEnabled) {
      return entityIds;
    }

    Preconditions.checkNotNull(entityIds, "entityIds cannot be null");

    Set<? extends EntityId> scopedEntityIds = entityIds;
    VerifiedCaller activeCaller = findMatchingActiveCaller(principal);
    if (activeCaller != null) {
      CallerTrustTier tier = activeCaller.getTrustTier();
      if (tier == CallerTrustTier.EXTERNAL_USER) {
        if (activeCaller.isDelegatedViaWorker()) {
          String boundNs = activeCaller.getBoundNamespace().orElse("");
          scopedEntityIds = trustTierPolicy.filterWorkerDelegatedVisibleEntities(entityIds,
              boundNs);
        }
        if (!authorizationEnabled) {
          return scopedEntityIds;
        }
      } else if (tier == CallerTrustTier.SYSTEM) {
        if (!authorizationEnabled) {
          return entityIds;
        }
      } else {
        Set<? extends EntityId> allowed =
            trustTierPolicy.filterNonExternalTierVisibleEntities(entityIds, activeCaller);
        if (!authorizationEnabled || allowed.isEmpty()) {
          return allowed;
        }
        scopedEntityIds = allowed;
      }
      if (scopedEntityIds.isEmpty()) {
        return Collections.emptySet();
      }
    } else if (!authorizationEnabled) {
      return callerIdentityAccessor.isRequestThread() ? Collections.emptySet() : entityIds;
    }

    try {
      CallerScopeKey scopeKey = cacheEnabled ? resolveCallerScopeKey(principal) : null;
      if (scopeKey != null) {
        Iterable<VisibilityKey> visibilityKeys =
            toVisibilityKeys(principal, scopedEntityIds, scopeKey);
        ImmutableMap<VisibilityKey, VisibilityValue> visibilityMap =
            visibilityCache.getAll(visibilityKeys);

        visibilityMap.values().forEach(visibilityValue -> {
          if (visibilityValue.getAuditLogContext() != null
              && visibilityValue.getAuditLogContext().isAuditLoggingRequired()) {
            SecurityRequestContext.enqueueAuditLogContext(visibilityValue.getAuditLogContext());
          }
        });

        return toEntityIds(
            Maps.filterEntries(visibilityMap, VISIBILITY_KEYS_IS_VISIBLE_FILTER).keySet());
      }

      Map<? extends EntityId, AuthorizationResponse> entityAuthMap =
          visibilityCheckCall(new VisibilityRequest(principal, scopedEntityIds));
      entityAuthMap.values().forEach(authRes -> {
        if (authRes != null && authRes.getAuditLogContext() != null
            && authRes.getAuditLogContext().isAuditLoggingRequired()) {
          SecurityRequestContext.enqueueAuditLogContext(authRes.getAuditLogContext());
        }
      });

      return entityAuthMap.entrySet()
          .stream()
          .filter(entry -> entry.getValue() != null
              && entry.getValue().isAuthorized() != null
              && entry.getValue().isAuthorized()
                  != AuthorizationResponse.AuthorizationStatus.UNAUTHORIZED)
          .map(Map.Entry::getKey)
          .collect(Collectors.toSet());
    } catch (Exception e) {
      throw AuthEnforceUtil.propagateAccessException(e);
    }
  }

  /**
   * Returns the active HTTP request's {@link VerifiedCaller} when its principal name and
   * credential match {@code principal}.
   */
  @Nullable
  private VerifiedCaller findMatchingActiveCaller(@Nullable Principal principal) {
    if (principal == null) {
      return null;
    }
    VerifiedCaller activeCaller = callerIdentityAccessor.getVerifiedCaller().orElse(null);
    if (activeCaller != null
        && Objects.equals(activeCaller.getPrincipalName(), principal.getName())
        && credentialsEqual(activeCaller.getCredential().orElse(null),
            principal.getFullCredential())) {
      return activeCaller;
    }
    return null;
  }

  /**
   * Enforces local trust-tier and worker-delegated {@code boundNamespace} containment for an
   * active verified HTTP caller before cache lookup or remote RPC.
   */
  private void enforceLocalActiveCallerPolicy(EntityId entity, Principal principal,
      Set<? extends Permission> permissions, VerifiedCaller activeCaller)
      throws UnauthorizedException {
    CallerTrustTier tier = activeCaller.getTrustTier();
    if (tier == CallerTrustTier.SYSTEM) {
      return;
    }
    if (tier == CallerTrustTier.EXTERNAL_USER) {
      if (activeCaller.isDelegatedViaWorker()) {
        String boundNs = activeCaller.getBoundNamespace().orElse("");
        if (!trustTierPolicy.isWorkerDelegatedEntityAllowed(entity, permissions, boundNs)) {
          throw new UnauthorizedException(principal, permissions, entity);
        }
      }
      return;
    }
    if (!trustTierPolicy.isNonExternalTierAllowed(entity, permissions, activeCaller)) {
      throw new UnauthorizedException(principal, permissions, entity);
    }
  }

  /**
   * Enforces local parent-level trust-tier and worker-delegated {@code boundNamespace} containment
   * for an active verified HTTP caller before cache lookup or remote RPC.
   */
  private void enforceLocalActiveCallerParentPolicy(EntityType entityType, EntityId parentId,
      Principal principal, Permission permission, VerifiedCaller activeCaller)
      throws UnauthorizedException {
    CallerTrustTier tier = activeCaller.getTrustTier();
    if (tier == CallerTrustTier.SYSTEM) {
      return;
    }
    if (tier == CallerTrustTier.EXTERNAL_USER) {
      if (activeCaller.isDelegatedViaWorker()) {
        String boundNs = activeCaller.getBoundNamespace().orElse("");
        if (!trustTierPolicy.isWorkerDelegatedParentAllowed(entityType, parentId, permission,
            boundNs)) {
          throw new UnauthorizedException(principal, Collections.singleton(permission), parentId);
        }
      }
      return;
    }
    if (!trustTierPolicy.isNonExternalTierAllowedOnParent(entityType, parentId, permission,
        activeCaller)) {
      throw new UnauthorizedException(principal, Collections.singleton(permission), parentId);
    }
  }

  @VisibleForTesting
  public void clearCache() {
    authPolicyCache.invalidateAll();
    visibilityCache.invalidateAll();
  }

  private EnforcementResponse doEnforce(AuthorizationPrivilege authorizationPrivilege)
      throws IOException {
    HttpRequest request = remoteClient.requestBuilder(HttpMethod.POST, "enforce")
        .withBody(GSON.toJson(authorizationPrivilege))
        .build();
    LOG.trace("Remotely enforcing on authorization privilege {}", authorizationPrivilege);
    try {
      HttpResponse response = remoteClient.execute(request);
      if (response.getResponseCode() == HttpURLConnection.HTTP_OK) {
        Queue<AuditLogContext> deserializedQueue = GSON.fromJson(response.getResponseBodyAsString(),
            AUDIT_LOG_QUEUE_TYPE);
        return new EnforcementResponse(true, deserializedQueue, null);
      }
      throw new IOException(String.format("Failed to enforce with code %d: %s",
          response.getResponseCode(),
          response.getResponseBodyAsString()));
    } catch (UnauthorizedException e) {
      try {
        Queue<AuditLogContext> deserializedQueue = GSON.fromJson(e.getMessage(),
            AUDIT_LOG_QUEUE_TYPE);
        return new EnforcementResponse(false,
            deserializedQueue,
            new UnauthorizedException(
                authorizationPrivilege.getPrincipal(),
                authorizationPrivilege.getPermissions(),
                authorizationPrivilege.getEntity(),
                true, false));
      } catch (Exception ex) {
        // no-op
      }
      return new EnforcementResponse(false, null, e);
    }
  }

  private Map<? extends EntityId, AuthorizationResponse> visibilityCheckCall(
      VisibilityRequest visibilityRequest) throws IOException, UnauthorizedException {
    HttpRequest request = remoteClient.requestBuilder(HttpMethod.POST, "isVisible")
        .withBody(GSON.toJson(visibilityRequest))
        .build();
    LOG.trace("Remotely checking visibility on authorization privilege {}", visibilityRequest);
    HttpResponse response = remoteClient.execute(request);
    if (response.getResponseCode() != HttpURLConnection.HTTP_OK) {
      throw new IOException(String.format("Failed to check visibility with code %d: %s",
          response.getResponseCode(), response.getResponseBodyAsString()));
    }
    Map<? extends EntityId, AuthorizationResponse> result =
        GSON.fromJson(response.getResponseBodyAsString(), MAP_ENTITY_TYPE);
    return result != null ? result : Collections.emptyMap();
  }

  private Map<VisibilityKey, VisibilityValue> loadVisibility(Iterable<? extends VisibilityKey> keys)
      throws IOException, UnauthorizedException {
    if (!keys.iterator().hasNext()) {
      return Collections.emptyMap();
    }

    // It is okay to use the first principal here, since isVisible request will always come for a
    // single principal.
    Principal principal = keys.iterator().next().getPrincipal();
    Map<? extends EntityId, AuthorizationResponse> visibleEntitiesMap = visibilityCheckCall(
        new VisibilityRequest(principal, toEntityIds(keys)));

    Map<VisibilityKey, VisibilityValue> keyMap = new HashMap<>();
    for (VisibilityKey key : keys) {
      AuthorizationResponse response = visibleEntitiesMap.get(key.entityId);
      if (response == null || response.isAuthorized() == null) {
        keyMap.put(key, new VisibilityValue(false, null));
        continue;
      }
      boolean isVisible =
          !AuthorizationResponse.AuthorizationStatus.UNAUTHORIZED.equals(response.isAuthorized());
      keyMap.put(key, new VisibilityValue(isVisible, response.getAuditLogContext()));
    }
    return keyMap;
  }

  private Set<? extends EntityId> toEntityIds(Iterable<? extends VisibilityKey> keys) {
    return ImmutableSet.copyOf(Iterables.transform(keys, VISIBILITY_KEY_ENTITY_ID_FUNCTION));
  }

  private Iterable<VisibilityKey> toVisibilityKeys(final Principal principal,
      Set<? extends EntityId> entityIds, CallerScopeKey scopeKey) {
    return Iterables.transform(entityIds,
        entityId -> new VisibilityKey(principal, entityId, scopeKey));
  }

  /**
   * Resolves a cache-isolation {@link CallerScopeKey} for {@code principal}, returning {@code null}
   * to bypass caching whenever the credential is an unverified/ephemeral internal token (preventing
   * timestamped {@code SYSTEM}/{@code RUNTIME} tokens from churning and evicting
   * {@code EXTERNAL_USER} entries) or an unverifiable {@code EXTERNAL_ENCRYPTED} ciphertext.
   *
   * <p>When an active {@link VerifiedCaller} matches {@code principal}'s exact name and wire
   * credential:
   * <ul>
   *   <li>{@code SYSTEM}, {@code RUNTIME}, and {@code TASK_DELEGATION} callers are keyed strictly
   *       by their verified scope claims ({@code trustTier}, {@code boundRunId},
   *       {@code boundNamespace}, {@code allowedSecureKey}, {@code allowedOAuthCredential},
   *       {@code delegatedViaWorker}, {@code readOnlyDelegation}) without hashing ephemeral
   *       timestamped token bytes.</li>
   *   <li>{@code EXTERNAL_USER} callers are keyed by their verified scope plus the non-reversible
   *       SHA-256 digest of the decrypted bearer secret so randomized AEAD ciphertexts achieve
   *       cache hits while distinct bearer tokens stay isolated.</li>
   * </ul>
   */
  @Nullable
  private CallerScopeKey resolveCallerScopeKey(@Nullable Principal principal) {
    if (principal == null) {
      return CallerScopeKey.forRawCredential(null, null);
    }

    Credential principalCred = principal.getFullCredential();
    Credential.CredentialType credType = principalCred == null ? null : principalCred.getType();
    VerifiedCaller activeCaller = callerIdentityAccessor.getVerifiedCaller().orElse(null);
    if (activeCaller != null
        && Objects.equals(activeCaller.getPrincipalName(), principal.getName())
        && credentialsEqual(activeCaller.getCredential().orElse(null), principalCred)) {
      CallerTrustTier tier = activeCaller.getTrustTier();
      if (tier == CallerTrustTier.SYSTEM
          || tier == CallerTrustTier.RUNTIME
          || tier == CallerTrustTier.TASK_DELEGATION) {
        return CallerScopeKey.forVerifiedCaller(activeCaller, credType, null);
      }
      if (tier == CallerTrustTier.EXTERNAL_USER) {
        String digest = activeCaller.getCredentialDigest().orElse(null);
        if (digest == null) {
          if (credType == Credential.CredentialType.EXTERNAL_ENCRYPTED) {
            digest = unwrapExternalEncryptedDigest(principal.getName(), principalCred);
            if (digest == null) {
              return null;
            }
          } else {
            digest = computeRawCredentialDigest(principalCred);
          }
        }
        return CallerScopeKey.forVerifiedCaller(activeCaller, credType, digest);
      }
      // TASK_WORKER, PREVIEW_RUNNER, and ANONYMOUS are never authorized; bypass cache.
      return null;
    }

    if (credType == Credential.CredentialType.INTERNAL) {
      // Off-request-thread or unverified ephemeral INTERNAL tokens (for example newly minted
      // timestamped SYSTEM or RUNTIME tokens) bypass cache to avoid zero-hit eviction churn.
      return null;
    }

    if (credType == Credential.CredentialType.EXTERNAL_ENCRYPTED) {
      String digest = unwrapExternalEncryptedDigest(principal.getName(), principalCred);
      if (digest == null) {
        return null;
      }
      return CallerScopeKey.forUnwrappedExternalEncrypted(digest);
    }

    return CallerScopeKey.forRawCredential(credType, computeRawCredentialDigest(principalCred));
  }

  /**
   * Attempts to AEAD-unwrap an {@code EXTERNAL_ENCRYPTED} credential and return the shared SHA-256
   * digest of the decrypted bearer secret, or {@code null} if AEAD verification fails or no cipher
   * is configured.
   */
  @Nullable
  private String unwrapExternalEncryptedDigest(String principalName, Credential encrypted) {
    CredentialCipherService cipher = this.credentialCipherService;
    if (cipher == null || !cipher.isEncryptionEnabled()) {
      return null;
    }
    try {
      Credential unwrapped = cipher.unwrapExternalCredential(principalName, encrypted);
      return CredentialDigestUtil.sha256ExternalEncrypted(unwrapped.getValue());
    } catch (CipherException e) {
      LOG.debug("Bypassing authorization cache for unverifiable encrypted credential on '{}'",
          principalName);
      return null;
    }
  }

  /**
   * Value-based equality for {@link Credential} (which uses identity equality in
   * {@code cdap-proto}).
   */
  private boolean credentialsEqual(@Nullable Credential left, @Nullable Credential right) {
    if (left == right) {
      return true;
    }
    if (left == null || right == null) {
      return false;
    }
    return left.getType() == right.getType()
        && Objects.equals(left.getValue(), right.getValue());
  }

  /**
   * Computes a domain-separated SHA-256 Base64 digest over a raw wire credential value.
   */
  @Nullable
  private String computeRawCredentialDigest(@Nullable Credential credential) {
    if (credential == null || credential.getValue() == null) {
      return null;
    }
    return CredentialDigestUtil.sha256RawCredential(credential.getValue());
  }

  /**
   * Cache key binding {@link AuthorizationPrivilege} to a {@link CallerScopeKey} so cached
   * decisions can never be replayed across trust tiers, delegation/runtime scopes, or distinct
   * bearer secrets while still hitting across randomized AEAD ciphertexts of the same token.
   */
  private static final class ScopedPrivilegeKey {

    private final AuthorizationPrivilege privilege;
    private final CallerScopeKey callerScopeKey;

    ScopedPrivilegeKey(AuthorizationPrivilege privilege, CallerScopeKey callerScopeKey) {
      this.privilege = privilege;
      this.callerScopeKey = callerScopeKey;
    }

    AuthorizationPrivilege getPrivilege() {
      return privilege;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof ScopedPrivilegeKey)) {
        return false;
      }
      ScopedPrivilegeKey that = (ScopedPrivilegeKey) o;
      return Objects.equals(privilege, that.privilege)
          && Objects.equals(callerScopeKey, that.callerScopeKey);
    }

    @Override
    public int hashCode() {
      return Objects.hash(privilege, callerScopeKey);
    }

    @Override
    public String toString() {
      return "ScopedPrivilegeKey{privilege=" + privilege
          + ", callerScope=" + callerScopeKey + '}';
    }
  }

  /**
   * Cryptographic cache-isolation scope capturing verified caller tier, worker/runtime/delegation
   * bindings, OAuth credential claim, credential type, and a non-reversible SHA-256 digest of the
   * underlying secret when applicable.
   */
  private static final class CallerScopeKey {

    @Nullable
    private final CallerTrustTier trustTier;
    @Nullable
    private final WorkerScope delegatedViaWorker;
    @Nullable
    private final String boundNamespace;
    @Nullable
    private final ProgramRunId boundRunId;
    @Nullable
    private final String allowedSecureKey;
    @Nullable
    private final String allowedOAuthCredential;
    private final boolean readOnlyDelegation;
    @Nullable
    private final Credential.CredentialType credentialType;
    @Nullable
    private final String secretDigest;

    private CallerScopeKey(@Nullable CallerTrustTier trustTier,
        @Nullable WorkerScope delegatedViaWorker,
        @Nullable String boundNamespace,
        @Nullable ProgramRunId boundRunId,
        @Nullable String allowedSecureKey,
        @Nullable String allowedOAuthCredential,
        boolean readOnlyDelegation,
        @Nullable Credential.CredentialType credentialType,
        @Nullable String secretDigest) {
      this.trustTier = trustTier;
      this.delegatedViaWorker = delegatedViaWorker;
      this.boundNamespace = boundNamespace;
      this.boundRunId = boundRunId;
      this.allowedSecureKey = allowedSecureKey;
      this.allowedOAuthCredential = allowedOAuthCredential;
      this.readOnlyDelegation = readOnlyDelegation;
      this.credentialType = credentialType;
      this.secretDigest = secretDigest;
    }

    static CallerScopeKey forVerifiedCaller(VerifiedCaller caller,
        @Nullable Credential.CredentialType credentialType, @Nullable String secretDigest) {
      return new CallerScopeKey(
          caller.getTrustTier(),
          caller.getDelegatedViaWorker().orElse(null),
          caller.getBoundNamespace().orElse(null),
          caller.getBoundRunId().orElse(null),
          caller.getAllowedSecureKey().orElse(null),
          caller.getAllowedOAuthCredential().orElse(null),
          caller.isReadOnlyDelegation(),
          credentialType,
          secretDigest);
    }

    static CallerScopeKey forUnwrappedExternalEncrypted(String secretDigest) {
      return new CallerScopeKey(
          CallerTrustTier.EXTERNAL_USER,
          null,
          null,
          null,
          null,
          null,
          false,
          Credential.CredentialType.EXTERNAL_ENCRYPTED,
          secretDigest);
    }

    static CallerScopeKey forRawCredential(@Nullable Credential.CredentialType credentialType,
        @Nullable String secretDigest) {
      return new CallerScopeKey(null, null, null, null, null, null, false, credentialType,
          secretDigest);
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof CallerScopeKey)) {
        return false;
      }
      CallerScopeKey that = (CallerScopeKey) o;
      return readOnlyDelegation == that.readOnlyDelegation
          && trustTier == that.trustTier
          && delegatedViaWorker == that.delegatedViaWorker
          && Objects.equals(boundNamespace, that.boundNamespace)
          && Objects.equals(boundRunId, that.boundRunId)
          && Objects.equals(allowedSecureKey, that.allowedSecureKey)
          && Objects.equals(allowedOAuthCredential, that.allowedOAuthCredential)
          && credentialType == that.credentialType
          && Objects.equals(secretDigest, that.secretDigest);
    }

    @Override
    public int hashCode() {
      return Objects.hash(trustTier, delegatedViaWorker, boundNamespace, boundRunId,
          allowedSecureKey, allowedOAuthCredential, readOnlyDelegation, credentialType,
          secretDigest);
    }

    @Override
    public String toString() {
      return "CallerScopeKey{trustTier=" + trustTier
          + ", delegatedViaWorker=" + delegatedViaWorker
          + ", boundNamespace='" + boundNamespace + '\''
          + ", allowedOAuthCredential='" + allowedOAuthCredential + '\''
          + ", credentialType=" + credentialType + '}';
    }
  }

  private static class VisibilityKey {

    private final Principal principal;
    private final EntityId entityId;
    private final CallerScopeKey callerScopeKey;

    VisibilityKey(Principal principal, EntityId entityId, CallerScopeKey callerScopeKey) {
      this.principal = principal;
      this.entityId = entityId;
      this.callerScopeKey = callerScopeKey;
    }

    public Principal getPrincipal() {
      return principal;
    }

    public EntityId getEntityId() {
      return entityId;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      VisibilityKey that = (VisibilityKey) o;
      return Objects.equals(principal, that.principal)
          && Objects.equals(entityId, that.entityId)
          && Objects.equals(callerScopeKey, that.callerScopeKey);
    }

    @Override
    public int hashCode() {
      return Objects.hash(principal, entityId, callerScopeKey);
    }

    @Override
    public String toString() {
      return "VisibilityKey {"
          + "principal=" + principal
          + ", entityId=" + entityId
          + ", callerScope=" + callerScopeKey
          + '}';
    }
  }

  private static class VisibilityValue {
    private final boolean isVisible;
    private final AuditLogContext auditLogContext;

    private VisibilityValue(boolean isVisible, AuditLogContext auditLogContext) {
      this.isVisible = isVisible;
      this.auditLogContext = auditLogContext;
    }

    public boolean isVisible() {
      return isVisible;
    }

    public AuditLogContext getAuditLogContext() {
      return auditLogContext;
    }
  }
}
