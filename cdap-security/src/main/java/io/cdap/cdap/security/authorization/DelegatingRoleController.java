/*
 * Copyright © 2023-2026 Cask Data, Inc.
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

import com.google.inject.Inject;
import io.cdap.cdap.api.metrics.MetricsContext;
import io.cdap.cdap.api.security.AccessException;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.proto.id.InstanceId;
import io.cdap.cdap.proto.security.GrantedPermission;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.proto.security.Role;
import io.cdap.cdap.security.auth.verifier.ResolvedPrincipal;
import io.cdap.cdap.security.auth.verifier.VerifiedPrincipalResolver;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authorization.AccessControllerSpi;
import io.cdap.cdap.security.spi.authorization.AuthorizationResponse;
import io.cdap.cdap.security.spi.authorization.AuthorizedResult;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import java.util.Objects;
import java.util.Set;

/**
 * {@link RoleController} delegating role management operations to the configured
 * {@link AccessControllerSpi} after cryptographically verifying and unwrapping the caller's
 * {@link Principal} via {@link VerifiedPrincipalResolver}.
 */
public class DelegatingRoleController implements RoleController {

  private final AccessControllerSpi delegateAccessController;
  private final AuthenticationContext authenticationContext;
  private final VerifiedPrincipalResolver verifiedPrincipalResolver;
  private final MetricsContext metricsContext;

  /**
   * Package-private Guice constructor.
   *
   * @param accessControllerInstantiator access controller instantiator
   * @param authenticationContext caller authentication context
   * @param verifiedPrincipalResolver cryptographic caller principal resolver
   * @param securityMetricsService security metrics service
   */
  @Inject
  DelegatingRoleController(AccessControllerInstantiator accessControllerInstantiator,
      AuthenticationContext authenticationContext,
      VerifiedPrincipalResolver verifiedPrincipalResolver,
      SecurityMetricsService securityMetricsService) {
    this.delegateAccessController = accessControllerInstantiator.get();
    this.authenticationContext = Objects.requireNonNull(authenticationContext,
        "authenticationContext");
    this.verifiedPrincipalResolver = Objects.requireNonNull(verifiedPrincipalResolver,
        "verifiedPrincipalResolver");
    this.metricsContext = securityMetricsService.createEntityIdMetricsContext(InstanceId.SELF);
  }

  @Override
  public void createRole(Role role) throws AccessException {
    Principal caller = resolveVerifiedCallerPrincipal();
    AuthorizationResponse authorizationResponse = delegateAccessController.createRole(caller, role);
    AuthorizationUtil.setAuthorizationDataInContext(authorizationResponse);
    AuthorizationUtil.throwIfUnauthorized(authorizationResponse);
    AuthorizationUtil.incrementCheckMetricExtension(metricsContext, authorizationResponse);
  }

  @Override
  public void dropRole(Role role) throws AccessException {
    Principal caller = resolveVerifiedCallerPrincipal();
    AuthorizationResponse authorizationResponse = delegateAccessController.dropRole(caller, role);
    AuthorizationUtil.setAuthorizationDataInContext(authorizationResponse);
    AuthorizationUtil.throwIfUnauthorized(authorizationResponse);
    AuthorizationUtil.incrementCheckMetricExtension(metricsContext, authorizationResponse);
  }

  @Override
  public void addRoleToPrincipal(Role role, Principal targetPrincipal) throws AccessException {
    Principal caller = resolveVerifiedCallerPrincipal();
    AuthorizationResponse authorizationResponse = delegateAccessController
        .addRoleToPrincipal(caller, role, targetPrincipal);
    AuthorizationUtil.setAuthorizationDataInContext(authorizationResponse);
    AuthorizationUtil.throwIfUnauthorized(authorizationResponse);
    AuthorizationUtil.incrementCheckMetricExtension(metricsContext, authorizationResponse);
  }

  @Override
  public void removeRoleFromPrincipal(Role role, Principal targetPrincipal) throws AccessException {
    Principal caller = resolveVerifiedCallerPrincipal();
    AuthorizationResponse authorizationResponse = delegateAccessController
        .removeRoleFromPrincipal(caller, role, targetPrincipal);
    AuthorizationUtil.setAuthorizationDataInContext(authorizationResponse);
    AuthorizationUtil.throwIfUnauthorized(authorizationResponse);
    AuthorizationUtil.incrementCheckMetricExtension(metricsContext, authorizationResponse);
  }

  @Override
  public Set<Role> listRoles(Principal targetPrincipal) throws AccessException {
    Principal caller = resolveVerifiedCallerPrincipal();
    AuthorizedResult<Set<Role>> roleAuthResult = delegateAccessController
        .listRoles(caller, targetPrincipal);
    AuthorizationUtil.setAuthorizationDataInContext(roleAuthResult.getAuthorizationResponse());
    AuthorizationUtil.throwIfUnauthorized(roleAuthResult.getAuthorizationResponse());
    AuthorizationUtil.incrementCheckMetricExtension(metricsContext,
        roleAuthResult.getAuthorizationResponse());
    return roleAuthResult.getResult();
  }

  @Override
  public Set<Role> listAllRoles() throws AccessException {
    Principal caller = resolveVerifiedCallerPrincipal();
    AuthorizedResult<Set<Role>> roleAuthResult = delegateAccessController.listAllRoles(caller);
    AuthorizationUtil.setAuthorizationDataInContext(roleAuthResult.getAuthorizationResponse());
    AuthorizationUtil.throwIfUnauthorized(roleAuthResult.getAuthorizationResponse());
    AuthorizationUtil.incrementCheckMetricExtension(metricsContext,
        roleAuthResult.getAuthorizationResponse());
    return roleAuthResult.getResult();
  }

  @Override
  public Set<GrantedPermission> listGrants(Principal targetPrincipal) throws AccessException {
    Principal caller = resolveVerifiedCallerPrincipal();
    AuthorizedResult<Set<GrantedPermission>> grantedPermissionResult = delegateAccessController
        .listGrants(caller, targetPrincipal);
    AuthorizationUtil.setAuthorizationDataInContext(
        grantedPermissionResult.getAuthorizationResponse());
    AuthorizationUtil.throwIfUnauthorized(grantedPermissionResult.getAuthorizationResponse());
    AuthorizationUtil.incrementCheckMetricExtension(metricsContext,
        grantedPermissionResult.getAuthorizationResponse());
    return grantedPermissionResult.getResult();
  }

  /**
   * Resolves and verifies strictly the active caller principal (never the target principal
   * argument), permitting only {@link CallerTrustTier#SYSTEM} or
   * {@link CallerTrustTier#EXTERNAL_USER} callers to invoke role administration operations.
   */
  private Principal resolveVerifiedCallerPrincipal() throws AccessException {
    ResolvedPrincipal resolved =
        verifiedPrincipalResolver.resolve(authenticationContext.getPrincipal());
    CallerTrustTier tier = resolved.getVerifiedCaller().getTrustTier();
    if (tier != CallerTrustTier.SYSTEM && tier != CallerTrustTier.EXTERNAL_USER) {
      throw new UnauthorizedException("Caller tier " + tier + " cannot perform role operations");
    }
    return resolved.getExtensionPrincipal();
  }
}
