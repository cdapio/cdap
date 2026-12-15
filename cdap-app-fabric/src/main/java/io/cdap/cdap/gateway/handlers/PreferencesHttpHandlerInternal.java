/*
 * Copyright © 2020 Cask Data, Inc.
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

import com.google.gson.Gson;
import com.google.inject.Inject;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.namespace.NamespaceQueryAdmin;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.EndpointAuth;
import io.cdap.cdap.common.security.auth.InternalCallAuthorizer;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.config.PreferencesService;
import io.cdap.cdap.gateway.handlers.util.AbstractAppFabricHttpHandler;
import io.cdap.cdap.internal.app.services.ApplicationLifecycleService;
import io.cdap.cdap.proto.PreferencesDetail;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.EntityId;
import io.cdap.cdap.proto.id.InstanceId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramId;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.http.HttpResponder;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.util.EnumSet;
import java.util.Objects;
import java.util.Set;
import javax.annotation.Nullable;
import javax.ws.rs.GET;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import javax.ws.rs.QueryParam;

/**
 * Program Preferences HTTP Handler for internal usage.
 */
@Path(Constants.Gateway.INTERNAL_API_VERSION_3)
public class PreferencesHttpHandlerInternal extends AbstractAppFabricHttpHandler {

  private static final Gson GSON = new Gson();
  private static final Set<CallerTrustTier> ALLOWED_TIERS = EnumSet.of(
      CallerTrustTier.SYSTEM,
      CallerTrustTier.EXTERNAL_USER,
      CallerTrustTier.TASK_DELEGATION,
      CallerTrustTier.RUNTIME);

  private final PreferencesService preferencesService;
  private final ApplicationLifecycleService applicationLifecycleService;
  private final NamespaceQueryAdmin namespaceQueryAdmin;
  private final InternalCallAuthorizer internalCallAuthorizer;
  private final AccessEnforcer accessEnforcer;
  private final AuthenticationContext authenticationContext;

  /**
   * Constructs a {@link PreferencesHttpHandlerInternal}.
   *
   * @param preferencesService preferences store service
   * @param applicationLifecycleService application lifecycle service
   * @param namespaceQueryAdmin namespace query admin
   * @param internalCallAuthorizer authorizer validating caller trust tier and claims
   * @param accessEnforcer RBAC enforcer for external-user callers
   * @param authenticationContext caller authentication context
   */
  @Inject
  PreferencesHttpHandlerInternal(PreferencesService preferencesService,
      ApplicationLifecycleService applicationLifecycleService,
      NamespaceQueryAdmin namespaceQueryAdmin,
      InternalCallAuthorizer internalCallAuthorizer,
      AccessEnforcer accessEnforcer,
      AuthenticationContext authenticationContext) {
    this.preferencesService = preferencesService;
    this.applicationLifecycleService = applicationLifecycleService;
    this.namespaceQueryAdmin = namespaceQueryAdmin;
    this.internalCallAuthorizer = Objects.requireNonNull(internalCallAuthorizer,
        "internalCallAuthorizer");
    this.accessEnforcer = Objects.requireNonNull(accessEnforcer, "accessEnforcer");
    this.authenticationContext = Objects.requireNonNull(authenticationContext,
        "authenticationContext");
  }

  /**
   * Get instance level preferences
   *
   * @param request {@link HttpRequest}
   * @param responder the responder used for sending response back to client
   */
  @Path("/preferences")
  @GET
  @EndpointAuth(
      tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER},
      workerExternal = {WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER})
  public void getInstancePreferences(HttpRequest request, HttpResponder responder)
      throws Exception {
    authorizeRead(InstanceId.SELF, null, null, null);
    PreferencesDetail detail = preferencesService.getPreferences();
    responder.sendJson(HttpResponseStatus.OK, GSON.toJson(detail, PreferencesDetail.class));
  }

  /**
   * Get namespace level preferences.
   *
   * Note that if the given namespace doesn't exist, the return {@link PreferencesDetail} will be
   * empty (i.e. {@link PreferencesDetail#properties} will be an empty map). In the case of
   * requesting resolved preferences, the returned {@link PreferencesDetail} will include
   * preferences from ancestor (i.e. preferences at instance level)
   *
   * @param request {@link HttpRequest}
   * @param responder the responder used for sending response back to client
   * @param namespace the namespace to get preferences for
   * @param resolved whether to return resolved preferences or not
   */
  @Path("/namespaces/{namespace-id}/preferences")
  @GET
  @EndpointAuth(
      tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER, CallerTrustTier.RUNTIME},
      workerExternal = {WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER},
      workerDelegation = {WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER})
  public void getNamespacePreferences(HttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespace,
      @QueryParam("resolved") boolean resolved) throws Exception {
    NamespaceId namespaceId = parseNamespaceId(namespace);
    authorizeRead(namespaceId, namespace, null, null);
    // No need to check if namespace exists. PreferencesService returns an empty PreferencesDetail when that happens.
    PreferencesDetail detail;
    if (resolved) {
      detail = preferencesService.getResolvedPreferences(namespaceId);
    } else {
      detail = preferencesService.getPreferences(namespaceId);
    }
    responder.sendJson(HttpResponseStatus.OK, GSON.toJson(detail, PreferencesDetail.class));
  }

  /**
   * Get application level preferences
   *
   * Note that if the given application doesn't exist, the return {@link PreferencesDetail} will be
   * empty (i.e. {@link PreferencesDetail#properties} will be an empty map). In the case of
   * requesting resolved preferences, the returned {@link PreferencesDetail} will include
   * preferences from ancestor (i.e. preferences at namespace and instance level)
   *
   * @param request {@link HttpRequest}
   * @param responder the responder used for sending response back to client
   * @param namespace the namespace of the application
   * @param appId the application to get preferences for
   * @param resolved whether to return resolved preferences or not
   */
  @Path("/namespaces/{namespace-id}/apps/{application-id}/preferences")
  @GET
  @EndpointAuth(
      tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER, CallerTrustTier.RUNTIME},
      workerExternal = {WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER},
      workerDelegation = {WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER})
  public void getApplicationPreferences(HttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespace,
      @PathParam("application-id") String appId,
      @QueryParam("resolved") boolean resolved) throws Exception {
    ApplicationId applicationId = parseApplicationId(namespace, appId);
    authorizeRead(applicationId, namespace, appId, null);
    // No need to check if application exists. PreferencesService returns an empty PreferencesDetail when that happens.
    PreferencesDetail detail;
    if (resolved) {
      detail = preferencesService.getResolvedPreferences(applicationId);
    } else {
      detail = preferencesService.getPreferences(applicationId);
    }
    responder.sendJson(HttpResponseStatus.OK, GSON.toJson(detail, PreferencesDetail.class));
  }

  /**
   * Get program level preferences
   *
   * Note that if the given program doesn't exist, the return {@link PreferencesDetail} will be
   * empty (i.e. {@link PreferencesDetail#properties} will be an empty map). In the case of
   * requesting resolved preferences, the returned {@link PreferencesDetail} will include
   * preferences from ancestor (i.e. preferences at application, namespace and instance level)
   *
   * @param request {@link HttpRequest}
   * @param responder the responder used for sending response back to client
   * @param namespace the namespace of the application
   * @param appId the application to get preferences for
   * @param programType the type of the program
   * @param programId id of the program to get preferences for
   * @param resolved whether to return resolved preferences or not
   */
  @Path("/namespaces/{namespace-id}/apps/{application-id}/{program-type}/{program-id}/preferences")
  @GET
  @EndpointAuth(
      tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER, CallerTrustTier.RUNTIME},
      workerExternal = {WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER},
      workerDelegation = {WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER})
  public void getProgramPreferences(HttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespace,
      @PathParam("application-id") String appId,
      @PathParam("program-type") String programType,
      @PathParam("program-id") String programId,
      @QueryParam("resolved") boolean resolved) throws Exception {
    ProgramId program = parseProgramId(namespace, appId, getProgramType(programType), programId);
    authorizeRead(program, namespace, appId, program);
    // No need to check if program exists. PreferencesService returns an empty PreferencesDetail when that happens.
    PreferencesDetail detail;
    if (resolved) {
      detail = preferencesService.getResolvedPreferences(program);
    } else {
      detail = preferencesService.getPreferences(program);
    }
    responder.sendJson(HttpResponseStatus.OK, GSON.toJson(detail, PreferencesDetail.class));
  }

  /**
   * Authorizes a read of preferences according to the caller's verified trust tier and scope.
   */
  private void authorizeRead(EntityId targetEntity, @Nullable String targetNamespace,
      @Nullable String targetApp, @Nullable ProgramId targetProgram) throws Exception {
    VerifiedCaller caller = internalCallAuthorizer.requireTier(ALLOWED_TIERS);
    switch (caller.getTrustTier()) {
      case SYSTEM:
        return;
      case EXTERNAL_USER:
        accessEnforcer.enforce(targetEntity, authenticationContext.getPrincipal(),
            StandardPermission.GET);
        return;
      case TASK_DELEGATION:
        String boundNamespace = caller.getBoundNamespace().orElse(null);
        if (targetNamespace == null
            || boundNamespace == null
            || NamespaceId.SYSTEM.getNamespace().equals(targetNamespace)
            || !targetNamespace.equals(boundNamespace)) {
          throw new UnauthorizedException(String.format(
              "Task delegation caller bound to namespace '%s' is not authorized to read "
                  + "preferences for %s",
              boundNamespace, targetEntity));
        }
        accessEnforcer.enforce(targetEntity, authenticationContext.getPrincipal(),
            StandardPermission.GET);
        return;
      case RUNTIME:
        ProgramRunId boundRun = caller.getBoundRunId()
            .orElseThrow(() -> new UnauthorizedException(
                "Runtime caller is missing bound program run identity"));
        if (targetNamespace == null || !targetNamespace.equals(boundRun.getNamespace())) {
          throw new UnauthorizedException(String.format(
              "Runtime caller bound to %s is not authorized to read preferences for %s",
              boundRun, targetEntity));
        }
        if (targetApp != null && !targetApp.equals(boundRun.getApplication())) {
          throw new UnauthorizedException(String.format(
              "Runtime caller bound to %s is not authorized to read preferences for %s",
              boundRun, targetEntity));
        }
        if (targetProgram != null && boundRun.getType() != ProgramType.WORKFLOW
            && (!targetProgram.getProgram().equals(boundRun.getProgram())
                || targetProgram.getType() != boundRun.getType())) {
          throw new UnauthorizedException(String.format(
              "Runtime caller bound to %s is not authorized to read preferences for %s",
              boundRun, targetEntity));
        }
        accessEnforcer.enforce(targetEntity, authenticationContext.getPrincipal(),
            StandardPermission.GET);
        return;
      default:
        throw new UnauthorizedException(String.format(
            "Caller tier %s is not authorized to read preferences for %s",
            caller.getTrustTier(), targetEntity));
    }
  }

  /**
   * Parses {@code namespace} into a {@link NamespaceId}, translating malformed identifiers into
   * HTTP 400.
   */
  private NamespaceId parseNamespaceId(String namespace) throws BadRequestException {
    try {
      return new NamespaceId(namespace);
    } catch (IllegalArgumentException e) {
      throw new BadRequestException("Invalid namespace: " + namespace, e);
    }
  }

  /**
   * Parses {@code namespace} and {@code appId} into an {@link ApplicationId}, translating
   * malformed identifiers into HTTP 400.
   */
  private ApplicationId parseApplicationId(String namespace, String appId)
      throws BadRequestException {
    try {
      return new ApplicationId(namespace, appId);
    } catch (IllegalArgumentException e) {
      throw new BadRequestException("Invalid application identifier: " + e.getMessage(), e);
    }
  }

  /**
   * Parses a {@link ProgramId}, translating malformed identifiers into HTTP 400.
   */
  private ProgramId parseProgramId(String namespace, String appId, ProgramType type,
      String programId) throws BadRequestException {
    try {
      return new ProgramId(namespace, appId, type, programId);
    } catch (IllegalArgumentException e) {
      throw new BadRequestException("Invalid program identifier: " + e.getMessage(), e);
    }
  }

  /**
   * Parses the give program type into {@link ProgramType} object.
   *
   * @param programType the program type to parse.
   * @throws BadRequestException if the given program type is not a valid {@link ProgramType}.
   */
  private ProgramType getProgramType(String programType) throws BadRequestException {
    try {
      return ProgramType.valueOfCategoryName(programType);
    } catch (Exception e) {
      throw new BadRequestException(String.format("Invalid program type '%s'", programType), e);
    }
  }
}
