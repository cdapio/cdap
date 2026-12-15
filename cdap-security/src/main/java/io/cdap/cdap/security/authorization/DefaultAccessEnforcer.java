/*
 * Copyright © 2016-2026 Cask Data, Inc.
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

import com.google.common.collect.Sets;
import com.google.inject.Inject;
import com.google.inject.Singleton;
import com.google.inject.name.Named;
import io.cdap.cdap.api.metrics.MetricsContext;
import io.cdap.cdap.api.security.AccessException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.http.DefaultCallerIdentityAccessor;
import io.cdap.cdap.common.security.auth.CallerIdentityAccessor;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.proto.element.EntityType;
import io.cdap.cdap.proto.id.EntityId;
import io.cdap.cdap.proto.id.InstanceId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Permission;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.security.auth.verifier.ResolvedPrincipal;
import io.cdap.cdap.security.auth.verifier.VerifiedPrincipalResolver;
import io.cdap.cdap.security.impersonation.SecurityUtil;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.AuthorizationResponse;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Master {@link AccessEnforcer} enforcing the signed caller trust-tier authorization matrix.
 *
 * <p>Resolves every subject {@link Principal} independently through
 * {@link VerifiedPrincipalResolver} whenever either external RBAC authorization or internal
 * authentication is enabled (never trusting thread-local channel state for body-supplied subjects
 * from {@code RemotePrivilegesHandler}):
 * <ul>
 *   <li>{@link CallerTrustTier#SYSTEM}: delegates to {@link InternalAccessEnforcer}.</li>
 *   <li>{@link CallerTrustTier#EXTERNAL_USER}: enforces worker-delegated {@code boundNamespace}
 *       containment (if delegated via a worker), then delegates to the configured RBAC
 *       authorization extension when {@code security.authorization.enabled=true}.</li>
 *   <li>{@link CallerTrustTier#RUNTIME}: enforces strict run-bound namespace/app scoping.</li>
 *   <li>{@link CallerTrustTier#TASK_DELEGATION}: enforces read-only bound-namespace scoping plus
 *       optional exact {@code key:<name>} secure-key access.</li>
 *   <li>{@link CallerTrustTier#TASK_WORKER}, {@link CallerTrustTier#PREVIEW_RUNNER},
 *       {@link CallerTrustTier#ANONYMOUS}: unconditionally rejected.</li>
 * </ul>
 */
@Singleton
public class DefaultAccessEnforcer extends AbstractAccessEnforcer {

  public static final String INTERNAL_ACCESS_ENFORCER = "internal";

  private static final Logger LOG = LoggerFactory.getLogger(DefaultAccessEnforcer.class);

  private final AccessControllerInstantiator accessControllerInstantiator;
  private final int logTimeTakenAsWarn;
  private final boolean internalAuthEnabled;
  private final AccessEnforcer internalAccessEnforcer;
  private final VerifiedPrincipalResolver verifiedPrincipalResolver;
  private final SecurityMetricsService securityMetricsService;
  private final TrustTierAccessPolicy trustTierPolicy = new TrustTierAccessPolicy();
  private volatile CallerIdentityAccessor callerIdentityAccessor =
      new DefaultCallerIdentityAccessor();

  /**
   * Package-private Guice constructor injecting {@link VerifiedPrincipalResolver} and the
   * configured {@link AccessEnforcer} collaborators.
   *
   * @param cConf cluster configuration
   * @param accessControllerInstantiator RBAC extension instantiator
   * @param internalAccessEnforcer internal SYSTEM access enforcer
   * @param verifiedPrincipalResolver cryptographic principal resolver
   * @param securityMetricsService security metrics service
   */
  @Inject
  DefaultAccessEnforcer(CConfiguration cConf,
      AccessControllerInstantiator accessControllerInstantiator,
      @Named(INTERNAL_ACCESS_ENFORCER) AccessEnforcer internalAccessEnforcer,
      VerifiedPrincipalResolver verifiedPrincipalResolver,
      SecurityMetricsService securityMetricsService) {
    super(cConf);
    this.accessControllerInstantiator = Objects.requireNonNull(accessControllerInstantiator,
        "accessControllerInstantiator");
    this.logTimeTakenAsWarn = cConf.getInt(
        Constants.Security.Authorization.EXTENSION_OPERATION_TIME_WARN_THRESHOLD);
    this.internalAuthEnabled = SecurityUtil.isInternalAuthEnabled(cConf);
    this.internalAccessEnforcer = Objects.requireNonNull(internalAccessEnforcer,
        "internalAccessEnforcer");
    this.verifiedPrincipalResolver = Objects.requireNonNull(verifiedPrincipalResolver,
        "verifiedPrincipalResolver");
    this.securityMetricsService = Objects.requireNonNull(securityMetricsService,
        "securityMetricsService");
  }

  /**
   * Optionally injects {@link CallerIdentityAccessor} so worker-delegated {@code EXTERNAL_USER}
   * requests whose {@code w1:} envelope was already unwrapped at the HTTP edge retain their
   * {@code boundNamespace} restriction during in-process enforcement.
   *
   * @param callerIdentityAccessor request caller identity accessor
   */
  @Inject(optional = true)
  void setCallerIdentityAccessor(CallerIdentityAccessor callerIdentityAccessor) {
    if (callerIdentityAccessor != null) {
      this.callerIdentityAccessor = callerIdentityAccessor;
    }
  }

  @Override
  public void enforce(EntityId entity, Principal principal, Set<? extends Permission> permissions)
      throws AccessException {
    boolean authorizationEnabled = isSecurityAuthorizationEnabled();
    if (!authorizationEnabled && !internalAuthEnabled) {
      return;
    }
    MetricsContext metricsContext = securityMetricsService.createEntityIdMetricsContext(entity);

    ResolvedPrincipal resolved = verifiedPrincipalResolver.resolve(principal);
    VerifiedCaller caller = resolved.getVerifiedCaller();
    if (caller.getTrustTier() == CallerTrustTier.EXTERNAL_USER) {
      enforceWorkerDelegatedNamespaceBound(entity, permissions, principal, caller);
      if (!authorizationEnabled) {
        return;
      }
      Principal unwrapped = resolved.getExtensionPrincipal();
      if (isEnforcingOnSamePrincipalId(entity, unwrapped)) {
        metricsContext.increment(Constants.Metrics.Authorization.EXTENSION_CHECK_BYPASS_COUNT, 1);
        return;
      }
      enforceExternal(metricsContext, entity, unwrapped, permissions);
      return;
    }
    enforceNonExternalTier(metricsContext, entity, principal, permissions, caller);
  }

  @Override
  public void enforceOnParent(EntityType entityType, EntityId parentId, Principal principal,
      Permission permission) throws AccessException {
    boolean authorizationEnabled = isSecurityAuthorizationEnabled();
    if (!authorizationEnabled && !internalAuthEnabled) {
      return;
    }
    MetricsContext metricsContext = securityMetricsService.createEntityIdMetricsContext(parentId);

    ResolvedPrincipal resolved = verifiedPrincipalResolver.resolve(principal);
    VerifiedCaller caller = resolved.getVerifiedCaller();
    if (caller.getTrustTier() == CallerTrustTier.EXTERNAL_USER) {
      enforceWorkerDelegatedParentNamespaceBound(entityType, parentId, permission, principal,
          caller);
      if (!authorizationEnabled) {
        return;
      }
      Principal unwrapped = resolved.getExtensionPrincipal();
      if (isEnforcingOnSamePrincipalId(parentId, unwrapped)) {
        metricsContext.increment(Constants.Metrics.Authorization.EXTENSION_CHECK_BYPASS_COUNT, 1);
        return;
      }
      enforceExternalOnParent(metricsContext, entityType, parentId, unwrapped, permission);
      return;
    }
    enforceNonExternalTierOnParent(metricsContext, entityType, parentId, principal, permission,
        caller);
  }

  @Override
  public Set<? extends EntityId> isVisible(Set<? extends EntityId> entityIds, Principal principal)
      throws AccessException {
    boolean authorizationEnabled = isSecurityAuthorizationEnabled();
    if (!authorizationEnabled && !internalAuthEnabled) {
      return entityIds;
    }
    MetricsContext metricsContext = securityMetricsService.createEntityIdMetricsContext(null);

    ResolvedPrincipal resolved;
    try {
      resolved = verifiedPrincipalResolver.resolve(principal);
    } catch (UnauthorizedException e) {
      LOG.debug("Visibility check rejected unverified principal '{}': {}",
          principal == null ? null : principal.getName(), e.getMessage());
      return Collections.emptySet();
    }

    VerifiedCaller caller = resolved.getVerifiedCaller();
    if (caller.getTrustTier() == CallerTrustTier.EXTERNAL_USER) {
      Set<? extends EntityId> scopedEntities =
          filterWorkerDelegatedVisibleEntities(entityIds, principal, caller);
      if (!authorizationEnabled) {
        return scopedEntities;
      }
      return isVisibleExternal(metricsContext, scopedEntities, resolved.getExtensionPrincipal());
    }
    return filterVisibleNonExternalTier(metricsContext, entityIds, principal, caller);
  }

  /**
   * Enforces {@code boundNamespace} containment for worker-delegated {@code EXTERNAL_USER} calls
   * on a single entity (allowing target entities in {@code boundNamespace}, read-only shared
   * system-readable entity types in {@code NamespaceId.SYSTEM}, and read-only
   * {@link InstanceId#SELF} metadata).
   */
  private void enforceWorkerDelegatedNamespaceBound(EntityId entity,
      Set<? extends Permission> permissions, Principal principal, VerifiedCaller resolvedCaller)
      throws UnauthorizedException {
    String boundNs = resolveWorkerDelegatedBoundNamespace(principal, resolvedCaller);
    if (boundNs != null
        && !trustTierPolicy.isWorkerDelegatedEntityAllowed(entity, permissions, boundNs)) {
      throw new UnauthorizedException(principal, permissions, entity);
    }
  }

  /**
   * Enforces {@code boundNamespace} containment for worker-delegated {@code EXTERNAL_USER} calls
   * on a parent entity.
   */
  private void enforceWorkerDelegatedParentNamespaceBound(EntityType entityType, EntityId parentId,
      Permission permission, Principal principal, VerifiedCaller resolvedCaller)
      throws UnauthorizedException {
    String boundNs = resolveWorkerDelegatedBoundNamespace(principal, resolvedCaller);
    if (boundNs != null && !trustTierPolicy.isWorkerDelegatedParentAllowed(entityType, parentId,
        permission, boundNs)) {
      throw new UnauthorizedException(principal, Collections.singleton(permission), parentId);
    }
  }

  /**
   * Filters visible entities by {@code boundNamespace} when the {@code EXTERNAL_USER} caller is
   * delegated via an untrusted worker.
   */
  private Set<? extends EntityId> filterWorkerDelegatedVisibleEntities(
      Set<? extends EntityId> entityIds, Principal principal, VerifiedCaller resolvedCaller) {
    String boundNs = resolveWorkerDelegatedBoundNamespace(principal, resolvedCaller);
    if (boundNs == null) {
      return entityIds;
    }
    return trustTierPolicy.filterWorkerDelegatedVisibleEntities(entityIds, boundNs);
  }

  /**
   * Returns the bound namespace if the subject {@code EXTERNAL_USER} principal arrived via a
   * worker-wrapped credential (either directly on {@code resolvedCaller} or on the active HTTP
   * request's {@link VerifiedCaller} matching the exact principal name and credential), or
   * {@code null} for direct non-worker callers. Returns an empty string to fail closed if a
   * worker-delegated caller lacks a bound namespace.
   */
  @Nullable
  private String resolveWorkerDelegatedBoundNamespace(Principal principal,
      VerifiedCaller resolvedCaller) {
    if (resolvedCaller.isDelegatedViaWorker()) {
      return resolvedCaller.getBoundNamespace().orElse("");
    }
    VerifiedCaller activeCaller = callerIdentityAccessor.getVerifiedCaller().orElse(null);
    if (activeCaller != null
        && activeCaller.isDelegatedViaWorker()
        && Objects.equals(activeCaller.getPrincipalName(), principal.getName())
        && credentialsEqual(activeCaller.getCredential().orElse(null),
            principal.getFullCredential())) {
      return activeCaller.getBoundNamespace().orElse("");
    }
    return null;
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
   * Enforces authorization rules for non-external verified caller tiers ({@code SYSTEM},
   * {@code RUNTIME}, {@code TASK_DELEGATION}), rejecting worker and anonymous callers.
   */
  private void enforceNonExternalTier(MetricsContext metricsContext, EntityId entity,
      Principal principal, Set<? extends Permission> permissions, VerifiedCaller caller)
      throws AccessException {
    if (caller.getTrustTier() == CallerTrustTier.SYSTEM) {
      enforceInternal(metricsContext, entity, principal, permissions);
      return;
    }
    if (!trustTierPolicy.isNonExternalTierAllowed(entity, permissions, caller)) {
      throw new UnauthorizedException(principal, permissions, entity);
    }
  }

  /**
   * Enforces parent-level authorization rules for non-external verified caller tiers.
   */
  private void enforceNonExternalTierOnParent(MetricsContext metricsContext, EntityType entityType,
      EntityId parentId, Principal principal, Permission permission, VerifiedCaller caller)
      throws AccessException {
    if (caller.getTrustTier() == CallerTrustTier.SYSTEM) {
      enforceInternalOnParent(metricsContext, entityType, parentId, principal, permission);
      return;
    }
    if (!trustTierPolicy.isNonExternalTierAllowedOnParent(entityType, parentId, permission,
        caller)) {
      throw new UnauthorizedException(principal, Collections.singleton(permission), parentId);
    }
  }

  /**
   * Filters visible entities for non-external verified caller tiers.
   */
  private Set<? extends EntityId> filterVisibleNonExternalTier(MetricsContext metricsContext,
      Set<? extends EntityId> entityIds, Principal principal, VerifiedCaller caller)
      throws AccessException {
    if (caller.getTrustTier() == CallerTrustTier.SYSTEM) {
      LOG.trace("Internal Principal isVisible({}, {})", entityIds, principal);
      metricsContext.increment(Constants.Metrics.Authorization.INTERNAL_VISIBILITY_CHECK_COUNT, 1);
      return internalAccessEnforcer.isVisible(entityIds, principal);
    }
    return trustTierPolicy.filterNonExternalTierVisibleEntities(entityIds, caller);
  }

  /**
   * Delegates a verified {@code SYSTEM} enforcement check to {@link InternalAccessEnforcer}.
   */
  private void enforceInternal(MetricsContext metricsContext, EntityId entity, Principal principal,
      Set<? extends Permission> permissions) throws AccessException {
    LOG.trace("Internal Principal enforce({}, {}, {})", entity, principal, permissions);
    try {
      internalAccessEnforcer.enforce(entity, principal, permissions);
      metricsContext.increment(Constants.Metrics.Authorization.INTERNAL_CHECK_SUCCESS_COUNT, 1);
    } catch (Throwable e) {
      metricsContext.increment(Constants.Metrics.Authorization.INTERNAL_CHECK_FAILURE_COUNT, 1);
      throw e;
    }
  }

  /**
   * Delegates a verified {@code SYSTEM} parent enforcement check to {@link InternalAccessEnforcer}.
   */
  private void enforceInternalOnParent(MetricsContext metricsContext, EntityType entityType,
      EntityId parentId, Principal principal, Permission permission) throws AccessException {
    LOG.trace("Internal Principal enforceOnParent({}, {}, {})", parentId, principal, permission);
    try {
      internalAccessEnforcer.enforceOnParent(entityType, parentId, principal, permission);
      metricsContext.increment(Constants.Metrics.Authorization.INTERNAL_CHECK_SUCCESS_COUNT, 1);
    } catch (Throwable e) {
      metricsContext.increment(Constants.Metrics.Authorization.INTERNAL_CHECK_FAILURE_COUNT, 1);
      throw e;
    }
  }

  /**
   * Delegates a verified {@code EXTERNAL_USER} enforcement check to the RBAC extension.
   */
  private void enforceExternal(MetricsContext metricsContext, EntityId entity,
      Principal unwrappedPrincipal, Set<? extends Permission> permissions) throws AccessException {
    LOG.trace("Enforcing permissions {} on {} for principal {}.", permissions, entity,
        unwrappedPrincipal);
    long startTime = System.nanoTime();
    try {
      AuthorizationResponse authorizationResponse =
          accessControllerInstantiator.get().enforce(entity, unwrappedPrincipal, permissions);
      AuthorizationUtil.incrementCheckMetricExtension(metricsContext, authorizationResponse);
      AuthorizationUtil.setAuthorizationDataInContext(authorizationResponse);
      AuthorizationUtil.throwIfUnauthorized(authorizationResponse);
    } catch (Throwable e) {
      metricsContext.increment(Constants.Metrics.Authorization.EXTENSION_CHECK_FAILURE_COUNT, 1);
      throw e;
    } finally {
      long timeTaken = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startTime);
      metricsContext.gauge(Constants.Metrics.Authorization.EXTENSION_CHECK_MILLIS, timeTaken);
      String logLine =
          "Enforced permissions {} on {} for principal {}. Time spent in enforcement was {} ms.";
      if (timeTaken > logTimeTakenAsWarn) {
        LOG.warn(logLine, permissions, entity, unwrappedPrincipal, timeTaken);
      } else {
        LOG.trace(logLine, permissions, entity, unwrappedPrincipal, timeTaken);
      }
    }
  }

  /**
   * Delegates a verified {@code EXTERNAL_USER} parent enforcement check to the RBAC extension.
   */
  private void enforceExternalOnParent(MetricsContext metricsContext, EntityType entityType,
      EntityId parentId, Principal unwrappedPrincipal, Permission permission)
      throws AccessException {
    LOG.trace("Enforcing permission {} on {} in {} for principal {}.", permission, entityType,
        parentId, unwrappedPrincipal);
    long startTime = System.nanoTime();
    try {
      AuthorizationResponse authorizationResponse = accessControllerInstantiator.get()
          .enforceOnParent(entityType, parentId, unwrappedPrincipal, permission);
      AuthorizationUtil.incrementCheckMetricExtension(metricsContext, authorizationResponse);
      AuthorizationUtil.setAuthorizationDataInContext(authorizationResponse);
      AuthorizationUtil.throwIfUnauthorized(authorizationResponse);
    } catch (Throwable e) {
      metricsContext.increment(Constants.Metrics.Authorization.EXTENSION_CHECK_FAILURE_COUNT, 1);
      throw e;
    } finally {
      long timeTaken = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startTime);
      metricsContext.gauge(Constants.Metrics.Authorization.EXTENSION_CHECK_MILLIS, timeTaken);
      String logLine =
          "Enforced permission {} on {} in {} for principal {}. Time spent in enforcement was {} ms.";
      if (timeTaken > logTimeTakenAsWarn) {
        LOG.warn(logLine, permission, entityType, parentId, unwrappedPrincipal, timeTaken);
      } else {
        LOG.trace(logLine, permission, entityType, parentId, unwrappedPrincipal, timeTaken);
      }
    }
  }

  /**
   * Delegates a verified {@code EXTERNAL_USER} visibility check to the RBAC extension.
   */
  private Set<? extends EntityId> isVisibleExternal(MetricsContext metricsContext,
      Set<? extends EntityId> entityIds, Principal unwrappedPrincipal) throws AccessException {
    metricsContext.increment(Constants.Metrics.Authorization.NON_INTERNAL_VISIBILITY_CHECK_COUNT,
        1);

    Set<EntityId> visibleEntities = new HashSet<>();
    for (EntityId entityId : entityIds) {
      if (isEnforcingOnSamePrincipalId(entityId, unwrappedPrincipal)) {
        visibleEntities.add(entityId);
      }
    }

    Set<? extends EntityId> difference = Sets.difference(entityIds, visibleEntities);
    LOG.trace("Checking visibility of {} for principal {}.", difference, unwrappedPrincipal);
    Set<? extends EntityId> moreVisibleEntities;
    long startTime = System.nanoTime();
    try {
      Map<? extends EntityId, AuthorizationResponse> mapOfEntityResult =
          accessControllerInstantiator.get().isVisible(difference, unwrappedPrincipal);
      AuthorizationUtil.setIsVisibleCheckResultsInContext(mapOfEntityResult);
      moreVisibleEntities = mapOfEntityResult.entrySet()
          .stream()
          .filter(entry -> entry.getValue().isAuthorized()
              != AuthorizationResponse.AuthorizationStatus.UNAUTHORIZED)
          .map(Map.Entry::getKey)
          .collect(Collectors.toSet());
    } finally {
      long timeTaken = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startTime);
      metricsContext.gauge(Constants.Metrics.Authorization.EXTENSION_VISIBILITY_MILLIS, timeTaken);
      String logLine =
          "Checked visibility of {} for principal {}. Time spent in visibility check was {} ms.";
      if (timeTaken > logTimeTakenAsWarn) {
        LOG.warn(logLine, difference, unwrappedPrincipal, timeTaken);
      } else {
        LOG.trace(logLine, difference, unwrappedPrincipal, timeTaken);
      }
    }
    visibleEntities.addAll(moreVisibleEntities);
    LOG.trace("Getting {} as visible entities", visibleEntities);
    return Collections.unmodifiableSet(visibleEntities);
  }

  /**
   * Permits a cryptographically verified principal to query its own Kerberos principal entity.
   */
  private boolean isEnforcingOnSamePrincipalId(EntityId entityId, Principal verifiedPrincipal) {
    return entityId.getEntityType().equals(EntityType.KERBEROSPRINCIPAL)
        && verifiedPrincipal.getName().equals(entityId.getEntityName());
  }
}
