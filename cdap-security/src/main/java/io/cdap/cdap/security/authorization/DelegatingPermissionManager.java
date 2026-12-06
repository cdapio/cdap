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

import com.google.inject.Inject;
import io.cdap.cdap.api.metrics.MetricsContext;
import io.cdap.cdap.api.security.AccessException;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.proto.id.InstanceId;
import io.cdap.cdap.proto.security.Authorizable;
import io.cdap.cdap.proto.security.GrantedPermission;
import io.cdap.cdap.proto.security.Permission;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.security.auth.verifier.ResolvedPrincipal;
import io.cdap.cdap.security.auth.verifier.VerifiedPrincipalResolver;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authorization.AccessControllerSpi;
import io.cdap.cdap.security.spi.authorization.AuthorizationResponse;
import io.cdap.cdap.security.spi.authorization.AuthorizedResult;
import io.cdap.cdap.security.spi.authorization.PermissionManager;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import java.util.Objects;
import java.util.Set;

/**
 * {@link PermissionManager} delegating privilege grant/revoke/list operations to the configured
 * {@link AccessControllerSpi} after cryptographically verifying and unwrapping the caller's
 * {@link Principal} via {@link VerifiedPrincipalResolver}.
 */
public class DelegatingPermissionManager implements PermissionManager {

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
  DelegatingPermissionManager(AccessControllerInstantiator accessControllerInstantiator,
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
  public void grant(Authorizable authorizable, Principal targetPrincipal,
      Set<? extends Permission> permissions) throws AccessException {
    Principal caller = resolveVerifiedCallerPrincipal();
    AuthorizationResponse authorizationResponse = delegateAccessController
        .grant(caller, authorizable, targetPrincipal, permissions);
    AuthorizationUtil.setAuthorizationDataInContext(authorizationResponse);
    AuthorizationUtil.throwIfUnauthorized(authorizationResponse);
    AuthorizationUtil.incrementCheckMetricExtension(metricsContext, authorizationResponse);
  }

  @Override
  public void revoke(Authorizable authorizable, Principal targetPrincipal,
      Set<? extends Permission> permissions) throws AccessException {
    Principal caller = resolveVerifiedCallerPrincipal();
    AuthorizationResponse authorizationResponse = delegateAccessController
        .revoke(caller, authorizable, targetPrincipal, permissions);
    AuthorizationUtil.setAuthorizationDataInContext(authorizationResponse);
    AuthorizationUtil.throwIfUnauthorized(authorizationResponse);
    AuthorizationUtil.incrementCheckMetricExtension(metricsContext, authorizationResponse);
  }

  @Override
  public void revoke(Authorizable authorizable) throws AccessException {
    Principal caller = resolveVerifiedCallerPrincipal();
    AuthorizationResponse authorizationResponse = delegateAccessController
        .revoke(caller, authorizable);
    AuthorizationUtil.setAuthorizationDataInContext(authorizationResponse);
    AuthorizationUtil.throwIfUnauthorized(authorizationResponse);
    AuthorizationUtil.incrementCheckMetricExtension(metricsContext, authorizationResponse);
  }

  @Override
  public Set<GrantedPermission> listGrants(Principal targetPrincipal) throws AccessException {
    Principal caller = resolveVerifiedCallerPrincipal();
    AuthorizedResult<Set<GrantedPermission>> grantedPermissionAuthResult = delegateAccessController
        .listGrants(caller, targetPrincipal);
    AuthorizationUtil.setAuthorizationDataInContext(
        grantedPermissionAuthResult.getAuthorizationResponse());
    AuthorizationUtil.throwIfUnauthorized(grantedPermissionAuthResult.getAuthorizationResponse());
    AuthorizationUtil.incrementCheckMetricExtension(metricsContext,
        grantedPermissionAuthResult.getAuthorizationResponse());
    return grantedPermissionAuthResult.getResult();
  }

  /**
   * Resolves and verifies strictly the active caller principal (never the target principal
   * argument), permitting only {@link CallerTrustTier#SYSTEM} or
   * {@link CallerTrustTier#EXTERNAL_USER} callers to invoke permission management operations.
   */
  private Principal resolveVerifiedCallerPrincipal() throws AccessException {
    ResolvedPrincipal resolved =
        verifiedPrincipalResolver.resolve(authenticationContext.getPrincipal());
    CallerTrustTier tier = resolved.getVerifiedCaller().getTrustTier();
    if (tier != CallerTrustTier.SYSTEM && tier != CallerTrustTier.EXTERNAL_USER) {
      throw new UnauthorizedException(
          "Caller tier " + tier + " cannot perform permission operations");
    }
    return resolved.getExtensionPrincipal();
  }
}
