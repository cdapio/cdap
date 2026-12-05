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

import com.google.inject.Inject;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.spi.authentication.UnauthenticatedException;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import java.util.Objects;
import javax.annotation.Nullable;

/**
 * {@link CredentialVerifier} for {@link ChannelAuthenticationMode#UNTRUSTED_WORKER_DISPATCH}
 * ({@code TaskWorkerService}).
 *
 * <p>Validates inbound task dispatch requests via {@link DispatchSignatureVerifier}, preserves the
 * caller's worker-wrapped credential header without attempting to unwrap it (the worker does not
 * hold the master AEAD key), and rejects anonymous access on non-anonymous routes.
 */
public final class UntrustedWorkerDispatchVerifier implements CredentialVerifier {

  private final DispatchSignatureVerifier signatureVerifier;

  /**
   * Creates an {@link UntrustedWorkerDispatchVerifier} delegating signature checks to
   * {@code signatureVerifier}.
   *
   * @param signatureVerifier dispatch signature verifier
   */
  @Inject
  UntrustedWorkerDispatchVerifier(DispatchSignatureVerifier signatureVerifier) {
    this.signatureVerifier = Objects.requireNonNull(signatureVerifier, "signatureVerifier");
  }

  @Override
  public VerifiedCaller verify(AuthenticationRequest request, EndpointAuthRule rule)
      throws UnauthenticatedException, UnauthorizedException {
    if (rule.isAllowAnonymous() && request.getRuntimeTokenHeader() == null) {
      return new VerifiedCaller.Builder(CallerTrustTier.ANONYMOUS, "")
          .setUserIp(request.getUserIp())
          .build();
    }

    signatureVerifier.verifyDispatchSignature(request);

    String userId = request.getUserId();
    Credential credential = parseCredentialHeader(request.getRuntimeTokenHeader());
    if (userId == null || userId.trim().isEmpty() || credential == null) {
      throw new UnauthenticatedException("Unauthorized");
    }

    return new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, userId)
        .setCredential(credential)
        .setDelegatedViaWorker(WorkerScope.TASK_WORKER)
        .setUserIp(request.getUserIp())
        .build();
  }

  /**
   * Parses {@code <CredentialType> <value>} from the inbound {@code X-CDAP-Runtime-Token} header.
   */
  @Nullable
  private Credential parseCredentialHeader(@Nullable String rawHeader)
      throws UnauthenticatedException {
    if (rawHeader == null) {
      return null;
    }
    String trimmed = rawHeader.trim();
    int spaceIdx = trimmed.indexOf(' ');
    if (spaceIdx <= 0 || spaceIdx >= trimmed.length() - 1) {
      throw new UnauthenticatedException("Unauthorized");
    }
    String typeName = trimmed.substring(0, spaceIdx);
    String value = trimmed.substring(spaceIdx + 1).trim();
    if (value.isEmpty()) {
      throw new UnauthenticatedException("Unauthorized");
    }
    try {
      return new Credential(value, Credential.CredentialType.fromQualifiedName(typeName));
    } catch (IllegalArgumentException e) {
      throw new UnauthenticatedException("Unauthorized");
    }
  }
}
