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

package io.cdap.cdap.common.security.auth;

import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.security.spi.authentication.UnauthenticatedException;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import java.util.Collections;
import java.util.Objects;
import javax.annotation.Nullable;

/**
 * Coordinates endpoint policy resolution ({@link ServiceEndpointAuthPolicy}) and credential
 * verification ({@link CredentialVerifier}) for a single HTTP server, recording rejections via
 * metrics while propagating the detailed authentication or authorization exception.
 */
public final class RequestAuthenticator {

  private final CredentialVerifier verifier;
  private final ServiceEndpointAuthPolicy policy;
  @Nullable
  private final MetricsCollectionService metricsCollectionService;

  /**
   * Creates a {@link RequestAuthenticator} bound to a specific server's verifier and policy.
   *
   * @param verifier server credential verifier
   * @param policy server endpoint authorization policy
   * @param metricsCollectionService optional metrics service for rejection counters
   */
  public RequestAuthenticator(CredentialVerifier verifier, ServiceEndpointAuthPolicy policy,
      @Nullable MetricsCollectionService metricsCollectionService) {
    this.verifier = Objects.requireNonNull(verifier, "verifier");
    this.policy = Objects.requireNonNull(policy, "policy");
    this.metricsCollectionService = metricsCollectionService;
  }

  /**
   * Authenticates and authorizes an inbound request against the resolved handler rule.
   *
   * @param request immutable inbound request view
   * @param handlerKey resolved {@code (handlerClass, methodName, httpMethod)} from netty-http
   * @return verified caller
   * @throws UnauthenticatedException on authentication failure (HTTP 401)
   * @throws UnauthorizedException on endpoint policy denial (HTTP 403)
   */
  public VerifiedCaller authenticate(AuthenticationRequest request, HandlerKey handlerKey)
      throws UnauthenticatedException, UnauthorizedException {
    EndpointAuthRule rule = policy.resolve(handlerKey, request.getNormalizedPath());
    try {
      return verifier.verify(request, rule);
    } catch (UnauthenticatedException e) {
      recordRejection("unauthenticated");
      throw e;
    } catch (UnauthorizedException e) {
      recordRejection("policy_denied");
      throw e;
    }
  }

  /**
   * Returns the endpoint policy used by this authenticator.
   *
   * @return service endpoint auth policy
   */
  public ServiceEndpointAuthPolicy getPolicy() {
    return policy;
  }

  /**
   * Returns the credential verifier used by this authenticator.
   *
   * @return credential verifier
   */
  public CredentialVerifier getVerifier() {
    return verifier;
  }

  /**
   * Emits a rejection metric tagged with {@code reason}.
   */
  private void recordRejection(String reason) {
    if (metricsCollectionService != null) {
      metricsCollectionService.getContext(Collections.singletonMap(
              Constants.Metrics.Authorization.AUTH_REJECT_REASON_TAG, reason))
          .increment(Constants.Metrics.Authorization.AUTH_REJECTED, 1L);
    }
  }
}
