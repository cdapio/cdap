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

package io.cdap.cdap.security.authorization;

import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.proto.element.EntityType;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.EntityId;
import io.cdap.cdap.proto.id.InstanceId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.NamespacedEntityId;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.proto.id.SystemAppEntityId;
import io.cdap.cdap.proto.security.NamespacePermission;
import io.cdap.cdap.proto.security.Permission;
import io.cdap.cdap.proto.security.StandardPermission;
import java.util.Collections;
import java.util.EnumSet;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

/**
 * Shared pure-Java trust-tier authorization policy evaluated identically by both
 * {@link DefaultAccessEnforcer} (master-side) and {@link RemoteAccessEnforcer} (distributed
 * service-side).
 *
 * <p>Enforces namespace, application, dataset, OAuth, and secure-key scoping for
 * {@link CallerTrustTier#RUNTIME}, {@link CallerTrustTier#TASK_DELEGATION}, and worker-delegated
 * {@link CallerTrustTier#EXTERNAL_USER} callers, and unconditionally rejects
 * {@link CallerTrustTier#TASK_WORKER}, {@link CallerTrustTier#PREVIEW_RUNNER}, and
 * {@link CallerTrustTier#ANONYMOUS}.
 */
final class TrustTierAccessPolicy {

  private static final String OAUTH_REFRESH_TOKEN_KEY_PREFIX = "oauthrefreshtoken-";
  private static final String DATAPREP_APP_NAME = "dataprep";
  private static final String DATAPREP_CONFIG_ENTITY_TYPE = "config";
  private static final String DATAPREP_DIRECTIVES_ENTITY_NAME = "directives";
  private static final Set<Permission> READ_ONLY_PERMISSIONS = Collections.unmodifiableSet(
      EnumSet.of(StandardPermission.GET, StandardPermission.LIST));
  private static final Set<Permission> RUNTIME_CONNECTION_PERMISSIONS = Collections.unmodifiableSet(
      EnumSet.of(StandardPermission.GET, StandardPermission.USE));
  private static final Set<Permission> RUNTIME_DATASET_PERMISSIONS = Collections.unmodifiableSet(
      EnumSet.of(
          StandardPermission.GET,
          StandardPermission.LIST,
          StandardPermission.CREATE,
          StandardPermission.UPDATE,
          StandardPermission.USE));

  /**
   * Returns {@code true} when a worker-delegated {@code EXTERNAL_USER} bound to {@code boundNs}
   * is permitted to request {@code permissions} on {@code entity}.
   *
   * @param entity target entity
   * @param permissions requested permissions
   * @param boundNs non-empty bound namespace from the verified worker envelope
   * @return {@code true} if allowed
   */
  boolean isWorkerDelegatedEntityAllowed(EntityId entity, Set<? extends Permission> permissions,
      String boundNs) {
    if (boundNs.isEmpty() || permissions.isEmpty()) {
      return false;
    }
    String targetNs = extractNamespace(entity);
    if (targetNs == null) {
      return InstanceId.SELF.equals(entity) && READ_ONLY_PERMISSIONS.containsAll(permissions);
    }
    if (boundNs.equals(targetNs)) {
      return true;
    }
    if (NamespaceId.SYSTEM.getNamespace().equals(targetNs)) {
      if (isSystemDataprepDirectivesConfig(entity) || isSystemOAuthRefreshTokenKey(entity)) {
        return permissions.equals(Collections.singleton(StandardPermission.GET));
      }
      return READ_ONLY_PERMISSIONS.containsAll(permissions)
          && isSystemReadableByScopedCaller(entity.getEntityType());
    }
    return false;
  }

  /**
   * Returns {@code true} when a worker-delegated {@code EXTERNAL_USER} bound to {@code boundNs}
   * is permitted to request parent-level {@code permission} on {@code entityType} under
   * {@code parentId}.
   *
   * @param entityType child entity type
   * @param parentId parent entity
   * @param permission requested permission
   * @param boundNs non-empty bound namespace from the verified worker envelope
   * @return {@code true} if allowed
   */
  boolean isWorkerDelegatedParentAllowed(EntityType entityType, EntityId parentId,
      @Nullable Permission permission, String boundNs) {
    if (boundNs.isEmpty() || permission == null) {
      return false;
    }
    String parentNs = extractNamespace(parentId);
    if (parentNs == null) {
      return InstanceId.SELF.equals(parentId) && READ_ONLY_PERMISSIONS.contains(permission);
    }
    if (boundNs.equals(parentNs)) {
      return true;
    }
    return NamespaceId.SYSTEM.getNamespace().equals(parentNs)
        && READ_ONLY_PERMISSIONS.contains(permission)
        && isSystemReadableByScopedCaller(entityType);
  }

  /**
   * Filters {@code entityIds} to those visible to a worker-delegated {@code EXTERNAL_USER} bound
   * to {@code boundNs}.
   *
   * @param entityIds candidate entities
   * @param boundNs bound namespace (empty string fails closed to empty set)
   * @return subset of allowed entities
   */
  Set<? extends EntityId> filterWorkerDelegatedVisibleEntities(
      Set<? extends EntityId> entityIds, String boundNs) {
    if (boundNs.isEmpty()) {
      return Collections.emptySet();
    }
    return entityIds.stream()
        .filter(id -> isWorkerDelegatedEntityAllowed(
            id, Collections.singleton(StandardPermission.GET), boundNs))
        .collect(Collectors.toSet());
  }

  /**
   * Evaluates whether a non-{@code SYSTEM}, non-{@code EXTERNAL_USER} caller is allowed to perform
   * {@code permissions} on {@code entity}.
   *
   * @param entity target entity
   * @param permissions requested permissions
   * @param caller verified caller
   * @return {@code true} if permitted by the caller's trust tier
   */
  boolean isNonExternalTierAllowed(EntityId entity, Set<? extends Permission> permissions,
      VerifiedCaller caller) {
    switch (caller.getTrustTier()) {
      case RUNTIME:
        return isRuntimeAllowed(entity, permissions, caller);
      case TASK_DELEGATION:
        return isTaskDelegationAllowed(entity, permissions, caller);
      default:
        return false;
    }
  }

  /**
   * Evaluates whether a non-{@code SYSTEM}, non-{@code EXTERNAL_USER} caller is allowed to perform
   * parent-level {@code permission} on {@code entityType} under {@code parentId}.
   *
   * @param entityType child entity type
   * @param parentId parent entity
   * @param permission requested permission
   * @param caller verified caller
   * @return {@code true} if permitted by the caller's trust tier
   */
  boolean isNonExternalTierAllowedOnParent(EntityType entityType, EntityId parentId,
      @Nullable Permission permission, VerifiedCaller caller) {
    switch (caller.getTrustTier()) {
      case RUNTIME:
        return isRuntimeAllowedOnParent(entityType, parentId, permission, caller);
      case TASK_DELEGATION:
        return isTaskDelegationAllowedOnParent(entityType, parentId, permission, caller);
      default:
        return false;
    }
  }

  /**
   * Filters {@code entityIds} for visibility by a non-{@code SYSTEM}, non-{@code EXTERNAL_USER}
   * caller.
   *
   * @param entityIds candidate entities
   * @param caller verified caller
   * @return subset of visible entities (empty for {@code TASK_WORKER}, {@code PREVIEW_RUNNER}, and
   *     {@code ANONYMOUS})
   */
  Set<? extends EntityId> filterNonExternalTierVisibleEntities(Set<? extends EntityId> entityIds,
      VerifiedCaller caller) {
    CallerTrustTier tier = caller.getTrustTier();
    if (tier != CallerTrustTier.RUNTIME && tier != CallerTrustTier.TASK_DELEGATION) {
      return Collections.emptySet();
    }
    Set<Permission> readPerm = Collections.singleton(StandardPermission.GET);
    return entityIds.stream()
        .filter(id -> isNonExternalTierAllowed(id, readPerm, caller))
        .collect(Collectors.toSet());
  }

  /**
   * Evaluates the {@link CallerTrustTier#RUNTIME} tier policy: strictly run-scoped resources in the
   * bound run's namespace (including {@code GET} and {@code USE} on named
   * {@link EntityType#SYSTEM_APP_ENTITY} connections), read-only access to {@code NamespaceId.SYSTEM}
   * artifacts and system services, and exact {@code GET} on the {@code NamespaceId.SYSTEM} OAuth
   * refresh-token secure key matched by an exchanged token's {@code oauth:<provider>/<credential>}
   * claim. Cross-namespace entities, {@code system} writes, and admin operations are rejected.
   */
  boolean isRuntimeAllowed(EntityId entity, Set<? extends Permission> permissions,
      VerifiedCaller caller) {
    ProgramRunId boundRun = caller.getBoundRunId().orElse(null);
    if (boundRun == null || permissions.isEmpty()) {
      return false;
    }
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
      if (isSystemDataprepDirectivesConfig(entity)) {
        // Allow GET strictly on non-secret dataprep directive configuration.
        return permissions.equals(Collections.singleton(StandardPermission.GET));
      }
      // Read-only access to system artifacts, system namespace metadata, and system services.
      return readOnly && isSystemReadableByScopedCaller(entity.getEntityType());
    }

    if (!boundNs.equals(targetNs)) {
      return false;
    }

    EntityType type = entity.getEntityType();
    if (type == EntityType.SYSTEM_APP_ENTITY) {
      // Allow GET and USE on named system-app entities (such as connections resolved with
      // ?requireUse=true) in the bound namespace; LIST and mutations remain denied.
      return RUNTIME_CONNECTION_PERMISSIONS.containsAll(permissions);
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
  boolean isRuntimeAllowedOnParent(EntityType childType, EntityId parentId,
      @Nullable Permission permission, VerifiedCaller caller) {
    ProgramRunId boundRun = caller.getBoundRunId().orElse(null);
    if (boundRun == null || permission == null) {
      return false;
    }
    String boundNs = boundRun.getNamespace();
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
  boolean isTaskDelegationAllowed(EntityId entity, Set<? extends Permission> permissions,
      VerifiedCaller caller) {
    String boundNs = caller.getBoundNamespace().orElse(null);
    if (!caller.isReadOnlyDelegation() || boundNs == null || permissions.isEmpty()) {
      return false;
    }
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
      String allowedKey = caller.getAllowedSecureKey().orElse(null);
      return boundNs.equals(targetNs)
          && permissions.equals(Collections.singleton(StandardPermission.GET))
          && Objects.equals(allowedKey, entity.getEntityName());
    }

    if (NamespaceId.SYSTEM.getNamespace().equals(targetNs)) {
      if (isSystemDataprepDirectivesConfig(entity)) {
        return permissions.equals(Collections.singleton(StandardPermission.GET));
      }
      return isSystemReadableByScopedCaller(entity.getEntityType());
    }
    return boundNs.equals(targetNs);
  }

  /**
   * Evaluates parent-level permissions for {@link CallerTrustTier#TASK_DELEGATION} callers.
   */
  boolean isTaskDelegationAllowedOnParent(EntityType childType, EntityId parentId,
      @Nullable Permission permission, VerifiedCaller caller) {
    String boundNs = caller.getBoundNamespace().orElse(null);
    if (!caller.isReadOnlyDelegation() || boundNs == null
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
    return boundNs.equals(parentNs);
  }

  /**
   * Returns the namespace name for namespace-scoped entities, or {@code null} for instance-level
   * or non-namespaced entities.
   */
  @Nullable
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
   * {@code RUNTIME}, {@code TASK_DELEGATION}, and worker-delegated callers may read (artifacts,
   * system apps/services, dataset types/modules, namespace metadata).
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
   * Returns {@code true} when {@code entity} is the read-only, non-secret dataprep directive
   * configuration entity ({@code system_app_entity:system.dataprep.config.directives}) in
   * {@code NamespaceId.SYSTEM}.
   */
  private boolean isSystemDataprepDirectivesConfig(EntityId entity) {
    if (entity.getEntityType() != EntityType.SYSTEM_APP_ENTITY
        || !(entity instanceof SystemAppEntityId)) {
      return false;
    }
    SystemAppEntityId systemAppEntity = (SystemAppEntityId) entity;
    return NamespaceId.SYSTEM.getNamespace().equals(systemAppEntity.getNamespace())
        && DATAPREP_APP_NAME.equals(systemAppEntity.getAppName())
        && DATAPREP_CONFIG_ENTITY_TYPE.equals(systemAppEntity.getType())
        && DATAPREP_DIRECTIVES_ENTITY_NAME.equals(systemAppEntity.getName());
  }

  /**
   * Returns {@code true} when {@code entity} is a {@code SECUREKEY} whose name matches the OAuth
   * refresh-token key layout ({@code oauthrefreshtoken-<provider>-<credential>}).
   *
   * <p>Used strictly in {@link #isWorkerDelegatedEntityAllowed} so OAuth macro reads checked
   * against {@code NamespaceId.SYSTEM} are still evaluated by external RBAC for the underlying
   * user; direct worker reads against {@code SecureStoreHandler} remain blocked independently.
   */
  private boolean isSystemOAuthRefreshTokenKey(EntityId entity) {
    if (entity.getEntityType() != EntityType.SECUREKEY) {
      return false;
    }
    String name = entity.getEntityName();
    if (name == null || !name.startsWith(OAUTH_REFRESH_TOKEN_KEY_PREFIX)) {
      return false;
    }
    String suffix = name.substring(OAUTH_REFRESH_TOKEN_KEY_PREFIX.length());
    int dash = suffix.indexOf('-');
    return dash > 0 && dash < suffix.length() - 1;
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
   * Returns {@code true} when {@code secureKeyName} matches the OAuth refresh-token secure key
   * ({@code oauthrefreshtoken-<provider>-<credential>}, lowercased with {@link Locale#ROOT})
   * authorized by the caller's {@code oauth:<provider>/<credential>} claim.
   */
  private boolean matchesAllowedOAuthRefreshKey(@Nullable String secureKeyName,
      VerifiedCaller caller) {
    String oauthPair = caller.getAllowedOAuthCredential().orElse(null);
    if (secureKeyName == null || oauthPair == null) {
      return false;
    }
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
  private boolean isWorkflowLocalDataset(@Nullable String datasetName, ProgramRunId boundRun) {
    if (datasetName == null || datasetName.startsWith(".")) {
      return false;
    }
    String suffix = "." + boundRun.getRun();
    return datasetName.length() > suffix.length() && datasetName.endsWith(suffix);
  }
}
