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

package io.cdap.cdap.security.auth.verifier;

import com.google.inject.Inject;
import com.google.inject.name.Named;
import io.cdap.cdap.common.security.auth.AuthenticationRequest;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.ChannelAuthenticationMode;
import io.cdap.cdap.common.security.auth.CredentialVerifier;
import io.cdap.cdap.common.security.auth.EndpointAuthRule;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.spi.authentication.UnauthenticatedException;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import java.util.Objects;

/**
 * {@link CredentialVerifier} for {@link ChannelAuthenticationMode#PROXY_PASSTHROUGH}
 * ({@code InternalRouterService}).
 *
 * <p>Depends strictly on the {@link CredentialVerifier} interface (never a concrete verifier
 * class). Delegates cryptographic verification and per-endpoint rule evaluation to the injected
 * strict verifier while preserving the intact wire {@code w1:} worker envelope on the returned
 * {@link VerifiedCaller} so downstream CDAP services can independently unwrap and enforce their
 * own per-endpoint policies.
 */
public final class PassthroughCredentialVerifier implements CredentialVerifier {

  private final CredentialVerifier delegate;

  /**
   * Creates a {@link PassthroughCredentialVerifier} delegating cryptographic checks to
   * {@code delegate}.
   *
   * @param delegate strict credential verifier interface
   */
  @Inject
  PassthroughCredentialVerifier(
      @Named(StrictCredentialVerifier.BINDING_NAME) CredentialVerifier delegate) {
    this.delegate = Objects.requireNonNull(delegate, "delegate");
  }

  @Override
  public VerifiedCaller verify(AuthenticationRequest request, EndpointAuthRule rule)
      throws UnauthenticatedException, UnauthorizedException {
    if (rule.isAllowAnonymous()
        && (request.getRuntimeTokenHeader() == null
            || request.getRuntimeTokenHeader().trim().isEmpty())) {
      return new VerifiedCaller.Builder(CallerTrustTier.ANONYMOUS, "")
          .setUserIp(request.getUserIp())
          .build();
    }

    VerifiedCaller verified = delegate.verify(request, rule);

    // Keep the exact original wire credential (including w1: wrapper) so InternalRouter forwards
    // it intact to the downstream service for endpoint-specific re-verification.
    Credential intactWireCredential = request.parseRuntimeTokenCredential();
    return VerifiedCaller.copy(verified)
        .setCredential(intactWireCredential)
        .build();
  }
}
