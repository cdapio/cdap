/*
 * Copyright © 2022 Cask Data, Inc.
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

package io.cdap.cdap.gateway.handlers;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.namespace.NamespaceQueryAdmin;
import io.cdap.cdap.common.security.auth.CallerIdentityAccessor;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.EndpointAuth;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.internal.app.services.ApplicationLifecycleService;
import io.cdap.cdap.internal.app.store.state.AppStateKey;
import io.cdap.cdap.internal.app.store.state.AppStateKeyValue;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpHandler;
import io.cdap.http.HttpResponder;
import io.netty.handler.codec.http.EmptyHttpHeaders;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.util.Objects;
import javax.ws.rs.DELETE;
import javax.ws.rs.GET;
import javax.ws.rs.PUT;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;

/**
 * Internal {@link HttpHandler} for Application State Management.
 */
@Singleton
@Path(Constants.Gateway.INTERNAL_API_VERSION_3)
public class AppStateHandler extends AbstractHttpHandler {

  private final ApplicationLifecycleService applicationLifecycleService;
  private final NamespaceQueryAdmin namespaceQueryAdmin;
  private final AccessEnforcer accessEnforcer;
  private final AuthenticationContext authenticationContext;
  private final CallerIdentityAccessor callerIdentityAccessor;

  /**
   * Constructs an {@link AppStateHandler}.
   *
   * @param applicationLifecycleService application lifecycle service managing app state
   * @param namespaceQueryAdmin namespace query admin
   * @param accessEnforcer RBAC enforcer authorizing application state reads and mutations
   * @param authenticationContext caller authentication context
   * @param callerIdentityAccessor verified caller accessor enforcing bound-app scoping for
   *     {@link CallerTrustTier#RUNTIME} callers
   */
  @Inject
  public AppStateHandler(ApplicationLifecycleService applicationLifecycleService,
      NamespaceQueryAdmin namespaceQueryAdmin,
      AccessEnforcer accessEnforcer,
      AuthenticationContext authenticationContext,
      CallerIdentityAccessor callerIdentityAccessor) {
    this.applicationLifecycleService = applicationLifecycleService;
    this.namespaceQueryAdmin = namespaceQueryAdmin;
    this.accessEnforcer = Objects.requireNonNull(accessEnforcer, "accessEnforcer");
    this.authenticationContext = Objects.requireNonNull(authenticationContext,
        "authenticationContext");
    this.callerIdentityAccessor = Objects.requireNonNull(callerIdentityAccessor,
        "callerIdentityAccessor");
  }

  /**
   * Get state for a given app-name and state-key. Returns null as response if the app is valid, but
   * there is no entry for the key Returns {@link HttpResponseStatus.NOT_FOUND} if namespace or app
   * is not valid
   */
  @GET
  @Path("/namespaces/{namespace}/apps/{app-name}/states/{state-key}")
  @EndpointAuth(
      tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER, CallerTrustTier.RUNTIME})
  public void getState(HttpRequest request, HttpResponder responder,
      @PathParam("namespace") String namespace,
      @PathParam("app-name") String appName,
      @PathParam("state-key") String stateKey) throws Exception {
    NamespaceId namespaceId = enforceAppStateAccess(namespace, appName, StandardPermission.GET);
    validateNamespaceExists(namespaceId);
    validateStateKey(stateKey);
    AppStateKey appStateKeyRequest = new AppStateKey(namespaceId, appName, stateKey);
    byte[] appStateBytes = applicationLifecycleService.getState(appStateKeyRequest).orElse(null);
    if (appStateBytes != null) {
      responder.sendByteArray(HttpResponseStatus.OK, appStateBytes, EmptyHttpHeaders.INSTANCE);
    } else {
      responder.sendStatus(HttpResponseStatus.OK, EmptyHttpHeaders.INSTANCE);
    }
  }

  /**
   * Save state for a given app-name and state-key. All params and state value should be present
   */
  @PUT
  @Path("/namespaces/{namespace}/apps/{app-name}/states/{state-key}")
  @EndpointAuth(
      tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER, CallerTrustTier.RUNTIME})
  public void saveState(FullHttpRequest request, HttpResponder responder,
      @PathParam("namespace") String namespace,
      @PathParam("app-name") String appName,
      @PathParam("state-key") String stateKey) throws Exception {
    NamespaceId namespaceId = enforceAppStateAccess(namespace, appName, StandardPermission.UPDATE);
    byte[] stateValue = new byte[request.content().readableBytes()];
    request.content().readBytes(stateValue);

    validateNamespaceExists(namespaceId);
    validateStateKey(stateKey);
    validateStateValue(stateValue);
    AppStateKeyValue appStateKeyRequest = new AppStateKeyValue(namespaceId, appName, stateKey,
        stateValue);
    applicationLifecycleService.saveState(appStateKeyRequest);
    responder.sendStatus(HttpResponseStatus.OK);
  }

  /**
   * Delete a state for a given app-name and state-key.
   */
  @DELETE
  @Path("/namespaces/{namespace}/apps/{app-name}/states/{state-key}")
  @EndpointAuth(
      tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER, CallerTrustTier.RUNTIME})
  public void deleteState(HttpRequest request, HttpResponder responder,
      @PathParam("namespace") String namespace,
      @PathParam("app-name") String appName,
      @PathParam("state-key") String stateKey)
      throws Exception {
    NamespaceId namespaceId = enforceAppStateAccess(namespace, appName, StandardPermission.UPDATE);
    validateNamespaceExists(namespaceId);
    validateStateKey(stateKey);
    AppStateKey appStateKeyRequest = new AppStateKey(namespaceId, appName, stateKey);
    applicationLifecycleService.deleteState(appStateKeyRequest);
    responder.sendStatus(HttpResponseStatus.OK);
  }

  /**
   * Delete all states for a given app-name.
   */
  @DELETE
  @Path("/namespaces/{namespace}/apps/{app-name}/states")
  @EndpointAuth(
      tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER, CallerTrustTier.RUNTIME})
  public void deleteAllStates(HttpRequest request, HttpResponder responder,
      @PathParam("namespace") String namespace,
      @PathParam("app-name") String appName)
      throws Exception {
    NamespaceId namespaceId = enforceAppStateAccess(namespace, appName, StandardPermission.UPDATE);
    validateNamespaceExists(namespaceId);
    applicationLifecycleService.deleteAllStates(namespaceId, appName);
    responder.sendStatus(HttpResponseStatus.OK);
  }

  /**
   * Enforces authorization and bound-application scoping before querying namespace existence so
   * unauthorized callers cannot probe namespace existence and {@link CallerTrustTier#RUNTIME}
   * callers can only access state belonging to their own bound {@code (namespace, appName)}.
   */
  private NamespaceId enforceAppStateAccess(String namespace, String appName,
      StandardPermission permission) throws Exception {
    NamespaceId namespaceId;
    ApplicationId appId;
    try {
      namespaceId = new NamespaceId(namespace);
      appId = namespaceId.app(appName);
    } catch (IllegalArgumentException e) {
      throw new BadRequestException("Invalid namespace or application identifier: "
          + e.getMessage(), e);
    }
    VerifiedCaller caller = callerIdentityAccessor.getVerifiedCaller().orElse(null);
    if (caller != null && caller.getTrustTier() == CallerTrustTier.RUNTIME) {
      ProgramRunId boundRun = caller.getBoundRunId().orElse(null);
      if (boundRun == null
          || !namespace.equals(boundRun.getNamespace())
          || !appName.equals(boundRun.getApplication())) {
        throw new UnauthorizedException(String.format(
            "Runtime caller bound to %s is not authorized to access state for %s",
            boundRun, appId));
      }
    }
    accessEnforcer.enforce(appId, authenticationContext.getPrincipal(), permission);
    return namespaceId;
  }

  private void validateStateKey(String stateKey) throws NullPointerException {
    if (stateKey == null) {
      throw new NullPointerException("Path parameter state-key cannot be empty");
    }
  }

  private void validateStateValue(byte[] stateValue) throws NullPointerException {
    if (stateValue == null) {
      throw new NullPointerException("Parameter state-value cannot be empty");
    }
  }

  /**
   * Verifies that a non-system namespace exists after authorization has already succeeded.
   */
  private void validateNamespaceExists(NamespaceId namespaceId) throws Exception {
    if (!namespaceId.equals(NamespaceId.SYSTEM)) {
      namespaceQueryAdmin.get(namespaceId);
    }
  }
}
