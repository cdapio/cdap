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
    String rawHeader = request.getRuntimeTokenHeader();
    if (rule.isAllowAnonymous()
        && (rawHeader == null || rawHeader.trim().isEmpty())) {
      return new VerifiedCaller.Builder(CallerTrustTier.ANONYMOUS, "")
          .setUserIp(request.getUserIp())
          .build();
    }

    signatureVerifier.verifyDispatchSignature(request);

    String userId = request.getUserId();
    if (userId == null || userId.trim().isEmpty()) {
      throw new UnauthenticatedException("Unauthorized");
    }
    Credential credential = request.parseRuntimeTokenCredential();

    String taskId = extractSingleHeader(request, Constants.Security.Headers.TASK_ID);
    VerifiedCaller caller = buildCaller(userId, credential, taskId, request.getUserIp());
    if (!rule.isAllowed(caller)) {
      throw new UnauthorizedException("Forbidden");
    }
    return caller;
  }

  /**
   * Builds a {@link VerifiedCaller} preserving the wire credential and classifying the dispatch
   * tier and worker scope without attempting AEAD decryption (untrusted worker pods never hold
   * master keys). Requires an explicit worker envelope prefix ({@code w1:TW:} or {@code w1:PR:})
   * for both {@code INTERNAL} and external credentials so unwrapped tokens can never bypass worker
   * scoping.
   */
  private VerifiedCaller buildCaller(String userId, Credential credential, @Nullable String taskId,
      @Nullable String userIp) throws UnauthenticatedException {
    String rawValue = credential.getValue();
    WorkerScope scope = resolveEnvelopeScope(rawValue);
    if (scope == null) {
      throw new UnauthenticatedException("Unauthorized");
    }
    CallerTrustTier tier = credential.getType() == Credential.CredentialType.INTERNAL
        ? CallerTrustTier.TASK_DELEGATION
        : CallerTrustTier.EXTERNAL_USER;
    return new VerifiedCaller.Builder(tier, userId)
        .setDelegatedViaWorker(scope)
        .setCredential(credential)
        .setTaskId(taskId)
        .setUserIp(userIp)
        .build();
  }

  /**
   * Resolves the {@link WorkerScope} encoded by the wire envelope prefix ({@code w1:TW:} or
   * {@code w1:PR:}), or returns {@code null} when the credential lacks a valid worker envelope
   * prefix.
   */
  @Nullable
  private WorkerScope resolveEnvelopeScope(@Nullable String rawValue) {
    if (rawValue == null) {
      return null;
    }
    if (rawValue.startsWith(WorkerScope.TASK_WORKER.getWireEnvelopePrefix())) {
      return WorkerScope.TASK_WORKER;
    }
    if (rawValue.startsWith(WorkerScope.PREVIEW_RUNNER.getWireEnvelopePrefix())) {
      return WorkerScope.PREVIEW_RUNNER;
    }
    return null;
  }

  /**
   * Returns the trimmed non-blank value for {@code headerName}, or {@code null} if absent.
   */
  @Nullable
  private String extractSingleHeader(AuthenticationRequest request, String headerName) {
    String value = request.getFirstHeader(headerName);
    return (value == null || value.trim().isEmpty()) ? null : value.trim();
  }
}
