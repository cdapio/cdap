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
import io.cdap.cdap.common.conf.Constants;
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

    String taskId = extractSingleHeader(request, Constants.Security.Headers.TASK_ID);
    VerifiedCaller caller = buildCaller(userId, credential, taskId, request.getUserIp());
    if (!rule.isAllowed(caller)) {
      throw new UnauthorizedException("Forbidden");
    }
    return caller;
  }

  /**
   * Builds a {@link VerifiedCaller} preserving the wire credential and classifying the dispatch
   * tier without attempting AEAD decryption (the worker pod never holds master keys). Rejects
   * unwrapped {@code CDAP-Internal} credentials so untrusted worker dispatch never grants
   * {@link CallerTrustTier#SYSTEM}.
   */
  private VerifiedCaller buildCaller(String userId, Credential credential, @Nullable String taskId,
      @Nullable String userIp) throws UnauthenticatedException {
    String rawValue = credential.getValue();
    VerifiedCaller.Builder builder;
    if (credential.getType() == Credential.CredentialType.INTERNAL) {
      if (rawValue != null && rawValue.startsWith("w1:TW:")) {
        builder = new VerifiedCaller.Builder(CallerTrustTier.TASK_DELEGATION, userId)
            .setDelegatedViaWorker(WorkerScope.TASK_WORKER);
      } else if (rawValue != null && rawValue.startsWith("w1:PR:")) {
        builder = new VerifiedCaller.Builder(CallerTrustTier.TASK_DELEGATION, userId)
            .setDelegatedViaWorker(WorkerScope.PREVIEW_RUNNER);
      } else {
        throw new UnauthenticatedException("Unauthorized");
      }
    } else if (rawValue != null && rawValue.startsWith("w1:PR:")) {
      builder = new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, userId)
          .setDelegatedViaWorker(WorkerScope.PREVIEW_RUNNER);
    } else {
      builder = new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, userId)
          .setDelegatedViaWorker(WorkerScope.TASK_WORKER);
    }
    return builder
        .setCredential(credential)
        .setTaskId(taskId)
        .setUserIp(userIp)
        .build();
  }

  /**
   * Returns the single non-blank value for {@code headerName}, or {@code null} if absent.
   */
  @Nullable
  private String extractSingleHeader(AuthenticationRequest request, String headerName) {
    String value = request.getFirstHeader(headerName);
    return (value == null || value.trim().isEmpty()) ? null : value.trim();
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
