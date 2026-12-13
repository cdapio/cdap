/*
 * Copyright © 2016-2021 Cask Data, Inc.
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

package io.cdap.cdap.gateway.handlers.meta;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonSyntaxException;
import com.google.inject.TypeLiteral;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.internal.remote.MethodArgument;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.EndpointAuth;
import io.cdap.cdap.common.security.auth.InternalCallAuthorizer;
import io.cdap.cdap.proto.codec.EntityIdTypeAdapter;
import io.cdap.cdap.proto.id.EntityId;
import io.cdap.cdap.proto.security.Authorizable;
import io.cdap.cdap.proto.security.AuthorizationPrivilege;
import io.cdap.cdap.proto.security.GrantedPermission;
import io.cdap.cdap.proto.security.Permission;
import io.cdap.cdap.proto.security.PermissionAdapterFactory;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.proto.security.VisibilityRequest;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.AuditLogContext;
import io.cdap.cdap.security.spi.authorization.AuthorizationResponse;
import io.cdap.cdap.security.spi.authorization.PermissionManager;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.http.HttpResponder;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.Set;
import javax.inject.Inject;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * An HTTP Handler that runs inside the master and communicates directly with an authorization
 * backend to list and manage privileges.
 */
@Path(AbstractRemoteSystemOpsHandler.VERSION + "/execute")
public class RemotePrivilegesHandler extends AbstractRemoteSystemOpsHandler {

  private static final Logger LOG = LoggerFactory.getLogger(RemotePrivilegesHandler.class);
  private static final Type SET_OF_PERMISSIONS = new TypeLiteral<Set<? extends Permission>>() {
  }.getType();
  private static final Gson GSON = new GsonBuilder()
      .registerTypeAdapter(EntityId.class, new EntityIdTypeAdapter())
      .registerTypeAdapterFactory(new PermissionAdapterFactory())
      .enableComplexMapKeySerialization()
      .create();

  private final PermissionManager permissionManager;
  private final AccessEnforcer accessEnforcer;
  private final InternalCallAuthorizer internalCallAuthorizer;

  /**
   * Creates a {@link RemotePrivilegesHandler} enforcing {@code SYSTEM}-only access on privilege
   * administration ({@code grant}/{@code revoke}/{@code revokeAll}/{@code listPrivileges}) and
   * {@code SYSTEM}/{@code RUNTIME} access on {@code enforce}/{@code isVisible}.
   */
  @Inject
  RemotePrivilegesHandler(PermissionManager permissionManager, AccessEnforcer accessEnforcer,
      InternalCallAuthorizer internalCallAuthorizer) {
    this.permissionManager = Objects.requireNonNull(permissionManager, "permissionManager");
    this.accessEnforcer = Objects.requireNonNull(accessEnforcer, "accessEnforcer");
    this.internalCallAuthorizer = Objects.requireNonNull(internalCallAuthorizer,
        "internalCallAuthorizer");
  }

  /**
   * Evaluates RBAC enforcement for the subject {@link Principal} supplied in the request body;
   * restricted to {@link CallerTrustTier#SYSTEM} and {@link CallerTrustTier#RUNTIME} callers.
   */
  @POST
  @Path("/enforce")
  @EndpointAuth(tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.RUNTIME})
  public void enforce(FullHttpRequest request, HttpResponder responder) throws Exception {
    internalCallAuthorizer.requireTier(CallerTrustTier.SYSTEM, CallerTrustTier.RUNTIME);
    AuthorizationPrivilege authorizationPrivilege;
    try {
      authorizationPrivilege = GSON.fromJson(
          request.content().toString(StandardCharsets.UTF_8),
          AuthorizationPrivilege.class);
    } catch (JsonSyntaxException e) {
      throw new BadRequestException("Malformed authorization privilege payload", e);
    }
    if (authorizationPrivilege == null
        || authorizationPrivilege.getEntity() == null
        || authorizationPrivilege.getPrincipal() == null
        || authorizationPrivilege.getPermissions() == null) {
      throw new BadRequestException(
          "Authorization privilege request must specify entity, principal, and permissions");
    }
    LOG.trace("Enforcing for {}", authorizationPrivilege);
    Set<Permission> permissions = authorizationPrivilege.getPermissions();
    HttpResponseStatus responseStatus = HttpResponseStatus.OK;
    Queue<AuditLogContext> auditLogContextQueue;
    try {
      try {
        if (authorizationPrivilege.getChildEntityType() != null) {
          // It's expected that we'll always have one, but let's handle generic case
          for (Permission permission : permissions) {
            accessEnforcer.enforceOnParent(authorizationPrivilege.getChildEntityType(),
                authorizationPrivilege.getEntity(),
                authorizationPrivilege.getPrincipal(), permission);
          }
        } else {
          accessEnforcer.enforce(authorizationPrivilege.getEntity(),
              authorizationPrivilege.getPrincipal(),
              permissions);
        }
      } catch (UnauthorizedException e) {
        // In case of UnauthorizedException, we have the audit logs. So, propagating them with
        // proper response instead of throwing it here as we will lose the audit logs. The caller
        // should handle the logs and throw as needed.
        responseStatus = HttpResponseStatus.valueOf(e.getStatusCode());
      }
      auditLogContextQueue = SecurityRequestContext.getAuditLogQueue();
    } finally {
      // Clearing this so it doesn't get double-written to the messaging queue; it should be
      // written by the client calling this service.
      SecurityRequestContext.clearAuditLogQueue();
    }
    responder.sendJson(responseStatus, GSON.toJson(auditLogContextQueue));
  }

  @POST
  @Path("/isVisible")
  @SuppressWarnings("unchecked")
  @EndpointAuth(tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.RUNTIME})
  public void isVisible(FullHttpRequest request, HttpResponder responder) throws Exception {
    internalCallAuthorizer.requireTier(CallerTrustTier.SYSTEM, CallerTrustTier.RUNTIME);
    VisibilityRequest visibilityRequest;
    try {
      visibilityRequest = GSON.fromJson(
          request.content().toString(StandardCharsets.UTF_8),
          VisibilityRequest.class);
    } catch (JsonSyntaxException e) {
      throw new BadRequestException("Malformed visibility request payload", e);
    }
    if (visibilityRequest == null
        || visibilityRequest.getPrincipal() == null
        || visibilityRequest.getEntityIds() == null) {
      throw new BadRequestException("Visibility request must specify principal and entityIds");
    }
    Principal principal = visibilityRequest.getPrincipal();
    Set<EntityId> entityIds = visibilityRequest.getEntityIds();
    LOG.trace("Checking visibility for principal {} on entities {}", principal, entityIds);
    Set<? extends EntityId> visibleEntities;
    Map<? extends EntityId, AuthorizationResponse> entityToAuthResponseMap;
    try {
      visibleEntities = accessEnforcer.isVisible(entityIds, principal);
      entityToAuthResponseMap = SecurityRequestContext.getEntityToAuthResponseMap();
    } finally {
      SecurityRequestContext.clearEntityToAuthResponseMap();
    }

    // Populate every requested EntityId so callers receive explicit UNAUTHORIZED entries for
    // entities filtered out by accessEnforcer.isVisible without populating the context map.
    Map<EntityId, AuthorizationResponse> entityToAuthResponseMapFull =
        new HashMap<>(entityIds.size());
    for (EntityId entityId : entityIds) {
      AuthorizationResponse existing = entityToAuthResponseMap.get(entityId);
      if (existing != null) {
        entityToAuthResponseMapFull.put(entityId, existing);
      } else if (visibleEntities.contains(entityId)) {
        entityToAuthResponseMapFull.put(entityId, AuthorizationResponse.Builder.defaultNotRequired());
      } else {
        entityToAuthResponseMapFull.put(entityId, new AuthorizationResponse.Builder()
            .setAuthorized(AuthorizationResponse.AuthorizationStatus.UNAUTHORIZED)
            .build());
      }
    }

    LOG.trace("Returning a Map of entities to AuthorizationResponse for the principal {} as {}",
        principal, entityToAuthResponseMapFull);
    responder.sendJson(HttpResponseStatus.OK, GSON.toJson(entityToAuthResponseMapFull));
  }

  /**
   * Lists privileges for a target principal; restricted strictly to {@link CallerTrustTier#SYSTEM}.
   */
  @POST
  @Path("/listPrivileges")
  public void listPrivileges(FullHttpRequest request, HttpResponder responder) throws Exception {
    internalCallAuthorizer.requireTier(CallerTrustTier.SYSTEM);
    Iterator<MethodArgument> arguments = parseArguments(request);
    Principal principal = deserializeNext(arguments);
    LOG.trace("Listing grantedPermissions for principal {}", principal);
    Set<GrantedPermission> grantedPermissions = permissionManager.listGrants(principal);
    LOG.debug("Returning grantedPermissions for principal {} as {}", principal, grantedPermissions);
    responder.sendJson(HttpResponseStatus.OK, GSON.toJson(grantedPermissions));
  }

  /**
   * Grants privileges; restricted strictly to {@link CallerTrustTier#SYSTEM}.
   */
  @POST
  @Path("/grant")
  public void grant(FullHttpRequest request, HttpResponder responder) throws Exception {
    internalCallAuthorizer.requireTier(CallerTrustTier.SYSTEM);
    Iterator<MethodArgument> arguments = parseArguments(request);
    EntityId entityId = deserializeNext(arguments);
    Principal principal = deserializeNext(arguments);
    Set<? extends Permission> permissions = deserializeNext(arguments, SET_OF_PERMISSIONS);
    LOG.trace("Granting {} on {} to {}", permissions, entityId, principal);
    permissionManager.grant(Authorizable.fromEntityId(entityId), principal, permissions);
    LOG.info("Granted {} on {} to {} successfully", permissions, entityId, principal);
    responder.sendStatus(HttpResponseStatus.OK);
  }

  /**
   * Revokes privileges; restricted strictly to {@link CallerTrustTier#SYSTEM}.
   */
  @POST
  @Path("/revoke")
  public void revoke(FullHttpRequest request, HttpResponder responder) throws Exception {
    internalCallAuthorizer.requireTier(CallerTrustTier.SYSTEM);
    Iterator<MethodArgument> arguments = parseArguments(request);
    EntityId entityId = deserializeNext(arguments);
    Principal principal = deserializeNext(arguments);
    Set<? extends Permission> permissions = deserializeNext(arguments, SET_OF_PERMISSIONS);
    LOG.trace("Revoking {} on {} from {}", permissions, entityId, principal);
    permissionManager.revoke(Authorizable.fromEntityId(entityId), principal, permissions);
    LOG.info("Revoked {} on {} from {} successfully", permissions, entityId, principal);
    responder.sendStatus(HttpResponseStatus.OK);
  }

  /**
   * Revokes all privileges on an entity; restricted strictly to {@link CallerTrustTier#SYSTEM}.
   */
  @POST
  @Path("/revokeAll")
  public void revokeAll(FullHttpRequest request, HttpResponder responder) throws Exception {
    internalCallAuthorizer.requireTier(CallerTrustTier.SYSTEM);
    Iterator<MethodArgument> arguments = parseArguments(request);
    EntityId entityId = deserializeNext(arguments);
    LOG.trace("Revoking all actions on {}", entityId);
    permissionManager.revoke(Authorizable.fromEntityId(entityId));
    LOG.info("Revoked all actions on {} successfully", entityId);
    responder.sendStatus(HttpResponseStatus.OK);
  }
}
