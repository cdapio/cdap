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

import io.cdap.cdap.security.spi.authentication.UnauthenticatedException;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import javax.annotation.Nullable;

/**
 * Verifies inbound HTTP caller credentials and enforces the resolved {@link EndpointAuthRule}.
 */
public interface CredentialVerifier {

  /**
   * Cryptographically verifies the caller represented by {@code request} and evaluates access
   * against {@code rule}. Implementations enforce {@link EndpointAuthRule#isAllowed(VerifiedCaller)}
   * except {@link UserProgramServiceVerifier}, which intentionally exempts user-deployed service
   * handlers from control-plane tier rules.
   *
   * @param request immutable inbound request view
   * @param rule effective authorization rule for the resolved handler
   * @return immutable {@link VerifiedCaller} when authentication and policy checks succeed
   * @throws UnauthenticatedException if credentials are missing, malformed, tampered, or expired
   * @throws UnauthorizedException if the authenticated caller's trust tier or scope is not
   *     permitted by {@code rule}
   */
  VerifiedCaller verify(AuthenticationRequest request, EndpointAuthRule rule)
      throws UnauthenticatedException, UnauthorizedException;

  /**
   * Validates that the HTTP server's configured bind host satisfies this verifier's transport
   * requirements (for example, {@link LoopbackLocalVerifier} requires a loopback address).
   *
   * @param bindHost configured bind hostname or IP address (may be {@code null})
   * @throws IllegalStateException if the bind host violates this verifier's requirements
   */
  default void validateBindAddress(@Nullable String bindHost) {
    // Default verifiers impose no bind-address restriction.
  }
}
