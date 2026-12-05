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
import io.cdap.cdap.common.security.auth.CredentialVerifier;
import io.cdap.cdap.common.security.auth.EndpointAuthRule;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.spi.authentication.UnauthenticatedException;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import java.util.Objects;

/**
 * {@link CredentialVerifier} for {@link io.cdap.cdap.common.security.auth.ChannelAuthenticationMode#PROXY_PASSTHROUGH}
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
    Credential intactWireCredential = parseWireCredential(request.getRuntimeTokenHeader());
    return new VerifiedCaller.Builder(verified.getTrustTier(), verified.getPrincipalName())
        .setCredential(intactWireCredential)
        .setDelegatedViaWorker(verified.getDelegatedViaWorker().orElse(null))
        .setBoundRunId(verified.getBoundRunId().orElse(null))
        .setBoundNamespace(verified.getBoundNamespace().orElse(null))
        .setPodId(verified.getPodId().orElse(null))
        .setTaskId(verified.getTaskId().orElse(null))
        .setOnBehalfOfUser(verified.getOnBehalfOfUser().orElse(null))
        .setAllowedSecureKey(verified.getAllowedSecureKey().orElse(null))
        .setReadOnlyDelegation(verified.isReadOnlyDelegation())
        .setUserIp(verified.getUserIp().orElse(null))
        .setLegacyRuntimeToken(verified.isLegacyRuntimeToken())
        .build();
  }

  /**
   * Parses the verified wire credential header back into a {@link Credential} preserving the intact
   * {@code w1:} value when present.
   */
  private Credential parseWireCredential(String rawHeader) throws UnauthenticatedException {
    String trimmed = rawHeader.trim();
    int spaceIdx = trimmed.indexOf(' ');
    if (spaceIdx <= 0 || spaceIdx >= trimmed.length() - 1) {
      throw new UnauthenticatedException("Unauthorized");
    }
    String typeName = trimmed.substring(0, spaceIdx);
    String value = trimmed.substring(spaceIdx + 1).trim();
    try {
      return new Credential(value, Credential.CredentialType.fromQualifiedName(typeName));
    } catch (IllegalArgumentException e) {
      throw new UnauthenticatedException("Unauthorized");
    }
  }
}
