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
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.proto.element.EntityType;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.EntityId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.NamespacedEntityId;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.proto.security.NamespacePermission;
import io.cdap.cdap.proto.security.Permission;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.cdap.security.auth.verifier.ResolvedPrincipal;
import io.cdap.cdap.security.auth.verifier.VerifiedPrincipalResolver;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.AuthorizationResponse;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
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
 * {@link VerifiedPrincipalResolver} (never trusting thread-local channel state for body-supplied
 * subjects from {@code RemotePrivilegesHandler}):
 * <ul>
 *   <li>{@link CallerTrustTier#SYSTEM}: delegates to {@link InternalAccessEnforcer}.</li>
 *   <li>{@link CallerTrustTier#EXTERNAL_USER}: unwraps user-bound AEAD credentials and delegates
 *       to the configured RBAC authorization extension.</li>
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
  private static final String OAUTH_REFRESH_TOKEN_KEY_PREFIX = "oauthrefreshtoken-";
  private static final Set<Permission> READ_ONLY_PERMISSIONS = Collections.unmodifiableSet(
      EnumSet.of(StandardPermission.GET, StandardPermission.LIST));
  private static final Set<Permission> RUNTIME_DATASET_PERMISSIONS = Collections.unmodifiableSet(
      new HashSet<>(Arrays.asList(
          StandardPermission.GET,
          StandardPermission.LIST,
          StandardPermission.CREATE,
          StandardPermission.UPDATE,
          StandardPermission.USE)));

  private final AccessControllerInstantiator accessControllerInstantiator;
  private final int logTimeTakenAsWarn;
  private final AccessEnforcer internalAccessEnforcer;
  private final VerifiedPrincipalResolver verifiedPrincipalResolver;
  private final SecurityMetricsService securityMetricsService;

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
    this.internalAccessEnforcer = internalAccessEnforcer;
    this.verifiedPrincipalResolver = Objects.requireNonNull(verifiedPrincipalResolver,
        "verifiedPrincipalResolver");
    this.securityMetricsService = Objects.requireNonNull(securityMetricsService,
        "securityMetricsService");
  }

  @Override
  public void enforce(EntityId entity, Principal principal, Set<? extends Permission> permissions)
      throws AccessException {
    if (!isSecurityAuthorizationEnabled()) {
      return;
    }
    MetricsContext metricsContext = securityMetricsService.createEntityIdMetricsContext(entity);

    ResolvedPrincipal resolved = verifiedPrincipalResolver.resolve(principal);
    VerifiedCaller caller = resolved.getVerifiedCaller();
    if (caller.getTrustTier() == CallerTrustTier.EXTERNAL_USER) {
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
    if (!isSecurityAuthorizationEnabled()) {
      return;
    }
    MetricsContext metricsContext = securityMetricsService.createEntityIdMetricsContext(parentId);

    ResolvedPrincipal resolved = verifiedPrincipalResolver.resolve(principal);
    VerifiedCaller caller = resolved.getVerifiedCaller();
    if (caller.getTrustTier() == CallerTrustTier.EXTERNAL_USER) {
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
    if (!isSecurityAuthorizationEnabled()) {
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
      return isVisibleExternal(metricsContext, entityIds, resolved.getExtensionPrincipal());
    }
    return filterVisibleNonExternalTier(metricsContext, entityIds, principal, caller);
  }

  /**
   * Enforces authorization rules for non-external verified caller tiers ({@code SYSTEM},
   * {@code RUNTIME}, {@code TASK_DELEGATION}), rejecting worker and anonymous callers.
   */
  private void enforceNonExternalTier(MetricsContext metricsContext, EntityId entity,
      Principal principal, Set<? extends Permission> permissions, VerifiedCaller caller)
      throws AccessException {
    switch (caller.getTrustTier()) {
      case SYSTEM:
        enforceInternal(metricsContext, entity, principal, permissions);
        return;

      case RUNTIME:
        if (!isRuntimeAllowed(entity, permissions, caller)) {
          LOG.debug("Denied RUNTIME enforce({}, {}) for run {}",
              entity, permissions, caller.getBoundRunId().orElse(null));
          throw new UnauthorizedException(principal, permissions, entity);
        }
        return;

      case TASK_DELEGATION:
        if (!isTaskDelegationAllowed(entity, permissions, caller)) {
          LOG.debug("Denied TASK_DELEGATION enforce({}, {}) for bound namespace {}",
              entity, permissions, caller.getBoundNamespace().orElse(null));
          throw new UnauthorizedException(principal, permissions, entity);
        }
        return;

      case TASK_WORKER:
      case PREVIEW_RUNNER:
      case ANONYMOUS:
      default:
        LOG.debug("Rejected {} principal '{}' in AccessEnforcer.enforce({})",
            caller.getTrustTier(), caller.getPrincipalName(), entity);
        throw new UnauthorizedException(principal, permissions, entity);
    }
  }

  /**
   * Enforces parent-level authorization rules for non-external verified caller tiers.
   */
  private void enforceNonExternalTierOnParent(MetricsContext metricsContext, EntityType entityType,
      EntityId parentId, Principal principal, Permission permission, VerifiedCaller caller)
      throws AccessException {
    switch (caller.getTrustTier()) {
      case SYSTEM:
        enforceInternalOnParent(metricsContext, entityType, parentId, principal, permission);
        return;

      case RUNTIME:
        if (!isRuntimeAllowedOnParent(entityType, parentId, permission, caller)) {
          LOG.debug("Denied RUNTIME enforceOnParent({}, {}, {}) for run {}",
              entityType, parentId, permission, caller.getBoundRunId().orElse(null));
          throw new UnauthorizedException(principal, Collections.singleton(permission), parentId);
        }
        return;

      case TASK_DELEGATION:
        if (!isTaskDelegationAllowedOnParent(entityType, parentId, permission, caller)) {
          LOG.debug("Denied TASK_DELEGATION enforceOnParent({}, {}, {}) for bound namespace {}",
              entityType, parentId, permission, caller.getBoundNamespace().orElse(null));
          throw new UnauthorizedException(principal, Collections.singleton(permission), parentId);
        }
        return;

      case TASK_WORKER:
      case PREVIEW_RUNNER:
      case ANONYMOUS:
      default:
        LOG.debug("Rejected {} principal '{}' in AccessEnforcer.enforceOnParent({}, {})",
            caller.getTrustTier(), caller.getPrincipalName(), entityType, parentId);
        throw new UnauthorizedException(principal, Collections.singleton(permission), parentId);
    }
  }

  /**
   * Filters visible entities for non-external verified caller tiers.
   */
  private Set<? extends EntityId> filterVisibleNonExternalTier(MetricsContext metricsContext,
      Set<? extends EntityId> entityIds, Principal principal, VerifiedCaller caller)
      throws AccessException {
    switch (caller.getTrustTier()) {
      case SYSTEM:
        LOG.trace("Internal Principal isVisible({}, {})", entityIds, principal);
        metricsContext.increment(Constants.Metrics.Authorization.INTERNAL_VISIBILITY_CHECK_COUNT, 1);
        return internalAccessEnforcer.isVisible(entityIds, principal);

      case RUNTIME:
        return entityIds.stream()
            .filter(id -> isRuntimeAllowed(id, Collections.singleton(StandardPermission.GET),
                caller))
            .collect(Collectors.toSet());

      case TASK_DELEGATION:
        return entityIds.stream()
            .filter(id -> isTaskDelegationAllowed(id, Collections.singleton(StandardPermission.GET),
                caller))
            .collect(Collectors.toSet());

      case TASK_WORKER:
      case PREVIEW_RUNNER:
      case ANONYMOUS:
      default:
        return Collections.emptySet();
    }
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
   * Evaluates the {@link CallerTrustTier#RUNTIME} tier policy: strictly run-scoped resources in the
   * bound run's namespace (including {@code GET} on named {@link EntityType#SYSTEM_APP_ENTITY}
   * connections), read-only access to {@code NamespaceId.SYSTEM} artifacts and system services,
   * and exact {@code GET} on the {@code NamespaceId.SYSTEM} OAuth refresh-token secure key matched
   * by an exchanged token's {@code oauth:<provider>/<credential>} claim. Cross-namespace entities,
   * {@code system} writes, and admin operations are rejected.
   */
  private boolean isRuntimeAllowed(EntityId entity, Set<? extends Permission> permissions,
      VerifiedCaller caller) {
    Optional<ProgramRunId> boundRunOpt = caller.getBoundRunId();
    if (!boundRunOpt.isPresent() || permissions.isEmpty()) {
      return false;
    }
    ProgramRunId boundRun = boundRunOpt.get();
    String boundNs = boundRun.getNamespace();
    String targetNs = extractNamespace(entity);
    if (targetNs == null) {
      return false;
    }

    boolean readOnly = READ_ONLY_PERMISSIONS.containsAll(permissions);
    if (NamespaceId.SYSTEM.getNamespace().equals(targetNs)) {
      if (entity.getEntityType() == EntityType.SECUREKEY) {
        // Allow GET strictly on the exact OAuth refresh-token key authorized by the short-lived
        // exchanged RUNTIME token's oauth:<provider>/<credential> claim.
        return permissions.equals(Collections.singleton(StandardPermission.GET))
            && matchesAllowedOAuthRefreshKey(entity.getEntityName(), caller);
      }
      // Read-only access to system artifacts, system namespace metadata, and system services.
      return readOnly && isSystemReadableByScopedCaller(entity.getEntityType());
    }

    if (!boundNs.equals(targetNs)) {
      return false;
    }

    EntityType type = entity.getEntityType();
    if (type == EntityType.SYSTEM_APP_ENTITY) {
      // Allow GET on named system-app entities (such as connections) in the bound namespace;
      // LIST and mutations remain denied.
      return permissions.equals(Collections.singleton(StandardPermission.GET));
    }
    if (type == EntityType.DATASET) {
      if (RUNTIME_DATASET_PERMISSIONS.containsAll(permissions)) {
        return true;
      }
      // Allow DELETE strictly on workflow-local datasets suffixed with ".<runId>".
      return permissions.contains(StandardPermission.DELETE)
          && isWorkflowLocalDataset(entity.getEntityName(), boundRun)
          && permissions.stream().allMatch(
              p -> p == StandardPermission.DELETE || RUNTIME_DATASET_PERMISSIONS.contains(p));
    }
    if (type == EntityType.APPLICATION) {
      if (readOnly) {
        return true;
      }
      // App state writes/deletes (enforced as UPDATE) are allowed strictly on the run's own app.
      ApplicationId boundApp = boundRun.getParent().getParent();
      boolean sameApp = entity instanceof ApplicationId
          && boundApp.getNamespace().equals(((ApplicationId) entity).getNamespace())
          && boundApp.getApplication().equals(((ApplicationId) entity).getApplication());
      return sameApp && EnumSet.of(StandardPermission.GET, StandardPermission.LIST,
          StandardPermission.UPDATE).containsAll(permissions);
    }
    return readOnly && isNamespaceReadableByRuntime(type);
  }

  /**
   * Evaluates parent-level permissions for {@link CallerTrustTier#RUNTIME} callers.
   */
  private boolean isRuntimeAllowedOnParent(EntityType childType, EntityId parentId,
      Permission permission, VerifiedCaller caller) {
    Optional<ProgramRunId> boundRunOpt = caller.getBoundRunId();
    if (!boundRunOpt.isPresent() || permission == null) {
      return false;
    }
    String boundNs = boundRunOpt.get().getNamespace();
    String parentNs = extractNamespace(parentId);
    if (parentNs == null) {
      return false;
    }
    boolean readOnly = READ_ONLY_PERMISSIONS.contains(permission);
    if (NamespaceId.SYSTEM.getNamespace().equals(parentNs)) {
      return readOnly && isSystemReadableByScopedCaller(childType);
    }
    if (!boundNs.equals(parentNs)) {
      return false;
    }
    if (childType == EntityType.DATASET) {
      return RUNTIME_DATASET_PERMISSIONS.contains(permission);
    }
    return readOnly && isNamespaceReadableByRuntime(childType);
  }

  /**
   * Evaluates the {@link CallerTrustTier#TASK_DELEGATION} tier policy: read-only ({@code GET}/
   * {@code LIST}) access within {@code boundNamespace} or {@code NamespaceId.SYSTEM} artifacts,
   * {@code GET} on the exact named {@code key:<name>} secure key when explicitly scoped, and
   * {@link NamespacePermission#PROVISION_CREDENTIAL} strictly on {@code boundNamespace} for
   * sidecar GCP workload identity metadata provisioning.
   */
  private boolean isTaskDelegationAllowed(EntityId entity, Set<? extends Permission> permissions,
      VerifiedCaller caller) {
    Optional<String> boundNsOpt = caller.getBoundNamespace();
    if (!caller.isReadOnlyDelegation() || !boundNsOpt.isPresent() || permissions.isEmpty()) {
      return false;
    }
    String boundNs = boundNsOpt.get();
    String targetNs = extractNamespace(entity);
    if (targetNs == null) {
      return false;
    }

    if (entity.getEntityType() == EntityType.NAMESPACE
        && permissions.equals(Collections.singleton(NamespacePermission.PROVISION_CREDENTIAL))) {
      return boundNs.equals(targetNs);
    }

    if (!READ_ONLY_PERMISSIONS.containsAll(permissions)) {
      return false;
    }

    if (entity.getEntityType() == EntityType.SECUREKEY) {
      // Only exact GET on the explicitly delegated PAT key name in boundNamespace.
      return boundNs.equals(targetNs)
          && permissions.equals(Collections.singleton(StandardPermission.GET))
          && caller.getAllowedSecureKey().isPresent()
          && caller.getAllowedSecureKey().get().equals(entity.getEntityName());
    }

    if (NamespaceId.SYSTEM.getNamespace().equals(targetNs)) {
      return isSystemReadableByScopedCaller(entity.getEntityType());
    }
    return boundNs.equals(targetNs);
  }

  /**
   * Evaluates parent-level permissions for {@link CallerTrustTier#TASK_DELEGATION} callers.
   */
  private boolean isTaskDelegationAllowedOnParent(EntityType childType, EntityId parentId,
      Permission permission, VerifiedCaller caller) {
    Optional<String> boundNsOpt = caller.getBoundNamespace();
    if (!caller.isReadOnlyDelegation() || !boundNsOpt.isPresent()
        || !READ_ONLY_PERMISSIONS.contains(permission)) {
      return false;
    }
    // Never allow listing/enumerating all secure keys via a TASK_DELEGATION token.
    if (childType == EntityType.SECUREKEY) {
      return false;
    }
    String parentNs = extractNamespace(parentId);
    if (parentNs == null) {
      return false;
    }
    if (NamespaceId.SYSTEM.getNamespace().equals(parentNs)) {
      return isSystemReadableByScopedCaller(childType);
    }
    return boundNsOpt.get().equals(parentNs);
  }

  /**
   * Returns the namespace name for namespace-scoped entities, or {@code null} for instance-level
   * or non-namespaced entities.
   */
  private String extractNamespace(EntityId entity) {
    if (entity instanceof NamespaceId) {
      return ((NamespaceId) entity).getNamespace();
    }
    if (entity instanceof NamespacedEntityId) {
      return ((NamespacedEntityId) entity).getNamespace();
    }
    return null;
  }

  /**
   * Returns {@code true} for entity types in {@code NamespaceId.SYSTEM} that scoped
   * {@code RUNTIME} and {@code TASK_DELEGATION} callers may read (artifacts, system apps/services,
   * dataset types/modules, namespace metadata).
   */
  private boolean isSystemReadableByScopedCaller(EntityType type) {
    return type == EntityType.ARTIFACT
        || type == EntityType.NAMESPACE
        || type == EntityType.APPLICATION
        || type == EntityType.PROGRAM
        || type == EntityType.DATASET_TYPE
        || type == EntityType.DATASET_MODULE;
  }

  /**
   * Returns {@code true} for same-namespace entity types readable by a {@code RUNTIME} caller.
   */
  private boolean isNamespaceReadableByRuntime(EntityType type) {
    return type == EntityType.ARTIFACT
        || type == EntityType.NAMESPACE
        || type == EntityType.APPLICATION
        || type == EntityType.PROGRAM
        || type == EntityType.PROGRAM_RUN
        || type == EntityType.SECUREKEY
        || type == EntityType.DATASET_TYPE
        || type == EntityType.DATASET_MODULE
        || type == EntityType.SCHEDULE
        || type == EntityType.PROFILE;
  }

  /**
   * Permits a cryptographically verified principal to query its own Kerberos principal entity.
   */
  private boolean isEnforcingOnSamePrincipalId(EntityId entityId, Principal verifiedPrincipal) {
    return entityId.getEntityType().equals(EntityType.KERBEROSPRINCIPAL)
        && verifiedPrincipal.getName().equals(entityId.getEntityName());
  }

  /**
   * Returns {@code true} when {@code secureKeyName} matches the OAuth refresh-token secure key
   * ({@code oauthrefreshtoken-<provider>-<credential>}, lowercased with {@link Locale#ROOT})
   * authorized by the caller's {@code oauth:<provider>/<credential>} claim.
   */
  private boolean matchesAllowedOAuthRefreshKey(@Nullable String secureKeyName,
      VerifiedCaller caller) {
    Optional<String> allowedOAuthOpt = caller.getAllowedOAuthCredential();
    if (secureKeyName == null || !allowedOAuthOpt.isPresent()) {
      return false;
    }
    String oauthPair = allowedOAuthOpt.get();
    int slash = oauthPair.indexOf('/');
    if (slash <= 0 || slash == oauthPair.length() - 1
        || oauthPair.indexOf('/', slash + 1) >= 0) {
      return false;
    }
    String provider = oauthPair.substring(0, slash).toLowerCase(Locale.ROOT);
    String credential = oauthPair.substring(slash + 1).toLowerCase(Locale.ROOT);
    String expectedKey = OAUTH_REFRESH_TOKEN_KEY_PREFIX + provider + "-" + credential;
    return expectedKey.equals(secureKeyName);
  }

  /**
   * Returns {@code true} when {@code datasetName} is a workflow-local temporary dataset suffixed
   * with {@code "." + boundRun.getRun()} and not starting with a leading dot.
   */
  private boolean isWorkflowLocalDataset(String datasetName, ProgramRunId boundRun) {
    if (datasetName == null || datasetName.startsWith(".")) {
      return false;
    }
    String suffix = "." + boundRun.getRun();
    return datasetName.length() > suffix.length() && datasetName.endsWith(suffix);
  }
}
