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

package io.cdap.cdap.internal.app.runtime.monitor;

import com.google.inject.Inject;
import io.cdap.cdap.api.security.AccessException;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.security.auth.CallerIdentityAccessor;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.EndpointAuth;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.security.spi.authentication.UnauthenticatedException;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.http.BodyConsumer;
import io.cdap.http.HttpResponder;
import io.netty.handler.codec.http.HttpRequest;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import javax.ws.rs.DELETE;
import javax.ws.rs.GET;
import javax.ws.rs.POST;
import javax.ws.rs.PUT;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import org.apache.twill.discovery.DiscoveryServiceClient;

/**
 * The HTTP handler for routing CDAP service requests from workers running in the same cluster,
 * enforcing role-scoped target service allowlists before discovery lookup and preserving verified
 * worker-wrapped credentials intact for downstream verification.
 */
@Path(Constants.Gateway.INTERNAL_API_VERSION_3 + "/router")
public class InternalServiceRoutingHandler extends
    AbstractServiceRoutingHandler {

  private static final Set<String> TASK_WORKER_ROLE_SERVICES = Collections.unmodifiableSet(
      new HashSet<>(Arrays.asList(
          Constants.Service.MESSAGING_SERVICE,
          Constants.Service.LOGSAVER,
          Constants.Service.APP_FABRIC_HTTP
      )));

  private static final Set<String> PREVIEW_RUNNER_ROLE_SERVICES = Collections.unmodifiableSet(
      new HashSet<>(Arrays.asList(
          Constants.Service.PREVIEW_HTTP,
          Constants.Service.MESSAGING_SERVICE,
          Constants.Service.LOGSAVER,
          Constants.Service.APP_FABRIC_HTTP
      )));

  private static final Set<String> TASK_WORKER_WRAPPED_SERVICES = Collections.unmodifiableSet(
      new HashSet<>(Arrays.asList(
          Constants.Service.APP_FABRIC_HTTP,
          Constants.Service.SECURE_STORE_SERVICE
      )));

  private static final Set<String> PREVIEW_RUNNER_WRAPPED_SERVICES = Collections.unmodifiableSet(
      new HashSet<>(Arrays.asList(
          Constants.Service.APP_FABRIC_HTTP,
          Constants.Service.SECURE_STORE_SERVICE,
          Constants.Service.DATASET_MANAGER
      )));

  private static final Set<String> SYSTEM_ALLOWED_SERVICES = Collections.unmodifiableSet(
      new HashSet<>(Arrays.asList(
          Constants.Service.APP_FABRIC_HTTP,
          Constants.Service.APP_FABRIC_PROCESSOR,
          Constants.Service.SECURE_STORE_SERVICE,
          Constants.Service.DATASET_MANAGER,
          Constants.Service.METADATA_SERVICE,
          Constants.Service.MESSAGING_SERVICE,
          Constants.Service.LOGSAVER,
          Constants.Service.PREVIEW_HTTP,
          Constants.Service.METRICS,
          Constants.Service.METRICS_PROCESSOR,
          Constants.Service.TRANSACTION,
          Constants.Service.SUPPORT_BUNDLE_SERVICE,
          Constants.Service.ARTIFACT_CACHE_SERVICE,
          Constants.Service.SYSTEM_WORKER
      )));

  private final boolean internalAuthEnabled;
  private final CallerIdentityAccessor callerIdentityAccessor;

  /**
   * Constructs an {@link InternalServiceRoutingHandler}.
   *
   * @param cConf cluster configuration
   * @param discoveryServiceClient discovery client for backend services
   * @param callerIdentityAccessor verified caller accessor
   */
  @Inject
  InternalServiceRoutingHandler(CConfiguration cConf,
      DiscoveryServiceClient discoveryServiceClient,
      CallerIdentityAccessor callerIdentityAccessor) {
    super(Objects.requireNonNull(discoveryServiceClient, "discoveryServiceClient"));
    this.internalAuthEnabled = Objects.requireNonNull(cConf, "cConf")
        .getBoolean(Constants.Security.INTERNAL_AUTH_ENABLED);
    this.callerIdentityAccessor = Objects.requireNonNull(callerIdentityAccessor,
        "callerIdentityAccessor");
  }

  /**
   * Handles HTTP calls without a request body to allowlisted internal CDAP services.
   */
  @Path("/services/{service}/**")
  @GET
  @DELETE
  @EndpointAuth(
      tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.TASK_WORKER, CallerTrustTier.PREVIEW_RUNNER},
      workerExternal = {WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER},
      workerDelegation = {WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER},
      allowSystemNamespace = true)
  public void routeService(HttpRequest request, HttpResponder responder,
      @PathParam("service") String service) throws Exception {
    routeService(request, responder, service, getServicePath(request, service));
  }

  /**
   * Handles HTTP calls with request body to allowlisted internal CDAP services.
   */
  @Path("/services/{service}/**")
  @PUT
  @POST
  @EndpointAuth(
      tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.TASK_WORKER, CallerTrustTier.PREVIEW_RUNNER},
      workerExternal = {WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER},
      workerDelegation = {WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER},
      allowSystemNamespace = true)
  public BodyConsumer routeServiceWithBody(HttpRequest request,
      HttpResponder responder,
      @PathParam("service") String service) throws Exception {
    return routeServiceWithBody(request, responder, service,
        getServicePath(request, service));
  }

  @Override
  protected void validateTargetService(HttpRequest request, String service)
      throws AccessException, BadRequestException {
    if (service == null || service.isEmpty()) {
      throw new BadRequestException("Target service must not be empty");
    }
    if (!isSafeServiceName(service)) {
      throw new UnauthorizedException(String.format(
          "Internal router request with unsafe service name '%s' is not permitted", service));
    }
    if (Constants.Service.INTERNAL_ROUTER.equals(service)
        || Constants.Service.RUNTIME.equals(service)
        || Constants.Service.DATASET_EXECUTOR.equals(service)) {
      throw new UnauthorizedException(String.format(
          "Internal router request to forbidden service '%s' is not permitted", service));
    }

    if (!internalAuthEnabled) {
      if (SYSTEM_ALLOWED_SERVICES.contains(service) || isSystemAppService(service)) {
        return;
      }
      throw new UnauthorizedException(String.format(
          "Internal router request to non-allowlisted service '%s' is not permitted", service));
    }

    VerifiedCaller caller = callerIdentityAccessor.getVerifiedCaller().orElse(null);
    if (caller == null) {
      throw new UnauthenticatedException("No verified caller bound to current request thread");
    }
    if (!isServiceAllowedForCaller(caller, service)) {
      throw new UnauthorizedException(String.format(
          "Internal router request for tier %s (scope=%s) to service '%s' is not permitted",
          caller.getTrustTier(), caller.getDelegatedViaWorker().orElse(null), service));
    }
  }

  @Override
  protected Map<String, String> buildOutboundIdentityHeaders(HttpRequest request, String service)
      throws BadRequestException {
    Map<String, String> headers = new LinkedHashMap<>(3);
    String userId = request.headers().get(Constants.Security.Headers.USER_ID);
    String runtimeToken = request.headers().get(Constants.Security.Headers.RUNTIME_TOKEN);
    if (userId != null && !userId.isEmpty()) {
      headers.put(Constants.Security.Headers.USER_ID, userId);
    }
    if (runtimeToken != null && !runtimeToken.isEmpty()) {
      headers.put(Constants.Security.Headers.RUNTIME_TOKEN, runtimeToken);
    }
    // Forward X-CDAP-Impersonation-User strictly for verified SYSTEM callers (such as
    // SYSTEM_WORKER routing DatasetServiceClient impersonation hops) so downstream DatasetService
    // enforces RBAC as the impersonated user instead of executing as raw SYSTEM.
    VerifiedCaller caller = callerIdentityAccessor.getVerifiedCaller().orElse(null);
    if (caller != null && caller.getTrustTier() == CallerTrustTier.SYSTEM) {
      List<String> impersonationValues =
          request.headers().getAll(Constants.Security.Headers.IMPERSONATION_USER);
      if (impersonationValues.size() > 1) {
        throw new BadRequestException(
            "Duplicate identity header: " + Constants.Security.Headers.IMPERSONATION_USER);
      }
      if (impersonationValues.size() == 1) {
        String impersonationUser = impersonationValues.get(0);
        if (impersonationUser != null && !impersonationUser.trim().isEmpty()) {
          headers.put(Constants.Security.Headers.IMPERSONATION_USER, impersonationUser.trim());
        }
      }
    }
    return headers;
  }

  /**
   * Checks whether {@code service} is in the allowlist for {@code caller}'s verified trust tier
   * and worker delegation scope.
   */
  private boolean isServiceAllowedForCaller(VerifiedCaller caller, String service) {
    switch (caller.getTrustTier()) {
      case SYSTEM:
        return SYSTEM_ALLOWED_SERVICES.contains(service) || isSystemAppService(service);
      case TASK_WORKER:
        return TASK_WORKER_ROLE_SERVICES.contains(service);
      case PREVIEW_RUNNER:
        return PREVIEW_RUNNER_ROLE_SERVICES.contains(service);
      case EXTERNAL_USER:
      case TASK_DELEGATION:
        WorkerScope scope = caller.getDelegatedViaWorker().orElse(null);
        if (scope == WorkerScope.TASK_WORKER) {
          return TASK_WORKER_WRAPPED_SERVICES.contains(service) || isSystemAppService(service);
        }
        if (scope == WorkerScope.PREVIEW_RUNNER) {
          return PREVIEW_RUNNER_WRAPPED_SERVICES.contains(service) || isSystemAppService(service);
        }
        return false;
      default:
        return false;
    }
  }

  /**
   * Extracts and canonicalizes the target service path suffix after the internal router prefix.
   */
  private String getServicePath(HttpRequest request, String service) throws BadRequestException {
    String prefix = String.format(
        "%s/router/services/%s",
        Constants.Gateway.INTERNAL_API_VERSION_3, service);
    return extractCanonicalServicePath(request.uri(), prefix);
  }
}
