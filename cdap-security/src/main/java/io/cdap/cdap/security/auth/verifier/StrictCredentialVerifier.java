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
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.UnwrappedWorkerCredential;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.security.auth.AuthenticationRequest;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.CredentialVerifier;
import io.cdap.cdap.common.security.auth.EndpointAuthRule;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.AuthenticationMode;
import io.cdap.cdap.security.auth.InvalidTokenException;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.spi.authentication.UnauthenticatedException;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.cdap.security.spi.encryption.CipherException;
import java.io.IOException;
import java.util.Base64;
import java.util.Objects;
import javax.annotation.Nullable;

/**
 * Cryptographic {@link CredentialVerifier} for {@link io.cdap.cdap.common.security.auth.ChannelAuthenticationMode#STRICT}
 * master control-plane servers.
 *
 * <p>Enforces:
 * <ul>
 *   <li>1-to-1 binding between wire {@link Credential.CredentialType} and signed
 *       {@link UserIdentity.IdentifierType}.</li>
 *   <li>Central legacy v2 {@code (INTERNAL, "runtime")} guard: never granted
 *       {@link CallerTrustTier#SYSTEM} anywhere; accepted only on endpoints that explicitly opt in
 *       during upgrade cutover.</li>
 *   <li>Layer-2 {@code w1:} worker envelope unwrapping and Layer-1 verbatim UTF-8 user-bound AEAD
 *       verification, keeping the Layer-1 ciphertext on {@link VerifiedCaller#getCredential()}.</li>
 *   <li>Strict evaluation against the resolved {@link EndpointAuthRule} (returning 401 on missing
 *       or invalid credentials, 403 on disallowed tier/scope).</li>
 * </ul>
 */
public final class StrictCredentialVerifier implements CredentialVerifier {

  public static final String BINDING_NAME = "strict-credential-verifier";

  private final TokenManager tokenManager;
  private final Codec<AccessToken> accessTokenCodec;
  private final CredentialCipherService cipherService;
  private final TokenClaimsCodec claimsCodec;
  private final boolean proxyMode;
  private final boolean proxyRequireCredential;

  /**
   * Package-private Guice constructor injecting exposed interfaces only (no concrete codec).
   *
   * @param cConf cluster configuration
   * @param tokenManager token manager for HMAC verification
   * @param accessTokenCodec exposed {@code Codec<AccessToken>}
   * @param cipherService unified credential AEAD service
   * @param claimsCodec token claims decoder
   */
  @Inject
  StrictCredentialVerifier(CConfiguration cConf, TokenManager tokenManager,
      Codec<AccessToken> accessTokenCodec, CredentialCipherService cipherService,
      TokenClaimsCodec claimsCodec) {
    this.tokenManager = Objects.requireNonNull(tokenManager, "tokenManager");
    this.accessTokenCodec = Objects.requireNonNull(accessTokenCodec, "accessTokenCodec");
    this.cipherService = Objects.requireNonNull(cipherService, "cipherService");
    this.claimsCodec = Objects.requireNonNull(claimsCodec, "claimsCodec");
    AuthenticationMode mode = cConf.getEnum(Constants.Security.Authentication.MODE,
        AuthenticationMode.MANAGED);
    this.proxyMode = mode == AuthenticationMode.PROXY;
    this.proxyRequireCredential = cConf.getBoolean(
        Constants.Security.Authentication.PROXY_REQUIRE_CREDENTIAL, false);
  }

  @Override
  public VerifiedCaller verify(AuthenticationRequest request, EndpointAuthRule rule)
      throws UnauthenticatedException, UnauthorizedException {
    Objects.requireNonNull(request, "request");
    Objects.requireNonNull(rule, "rule");

    String rawHeader = request.getRuntimeTokenHeader();
    if (rawHeader == null || rawHeader.trim().isEmpty()) {
      if (rule.isAllowAnonymous()) {
        return new VerifiedCaller.Builder(CallerTrustTier.ANONYMOUS, "")
            .setUserIp(request.getUserIp())
            .build();
      }
      throw new UnauthenticatedException(
          "Missing " + Constants.Security.Headers.RUNTIME_TOKEN + " header");
    }

    Credential rawCredential = parseWireCredential(rawHeader);
    VerifiedCaller caller = verifyCredential(request.getUserId(), rawCredential,
        request.getUserIp(), rule);

    if (!rule.isAllowed(caller)) {
      throw new UnauthorizedException(String.format(
          "Caller %s denied by endpoint rule %s", caller, rule));
    }
    return caller;
  }

  /**
   * Verifies a parsed wire credential against {@code userId} and builds the resulting
   * {@link VerifiedCaller}.
   */
  private VerifiedCaller verifyCredential(@Nullable String userId, Credential rawCredential,
      @Nullable String userIp, EndpointAuthRule rule) throws UnauthenticatedException {
    switch (rawCredential.getType()) {
      case INTERNAL:
        return verifyInternalWireCredential(userId, rawCredential, userIp, rule);
      case EXTERNAL_ENCRYPTED:
        return verifyEncryptedExternalCredential(userId, rawCredential, userIp);
      case EXTERNAL:
        return verifyExternalWireCredential(userId, rawCredential, userIp);
      default:
        throw new UnauthenticatedException(
            "Unsupported credential type: " + rawCredential.getType());
    }
  }

  /**
   * Verifies a {@code CDAP-Internal} credential (either a direct HMAC token or a {@code w1:}
   * worker-wrapped {@code TASK_DELEGATION} token).
   */
  private VerifiedCaller verifyInternalWireCredential(@Nullable String userId,
      Credential rawCredential, @Nullable String userIp, EndpointAuthRule rule)
      throws UnauthenticatedException {
    String rawValue = rawCredential.getValue();
    if (cipherService.isWorkerWrappedValue(rawValue)) {
      return verifyWrappedTaskDelegation(userId, rawValue, userIp);
    }

    AccessToken token = decodeAndValidateToken(rawValue);
    UserIdentity identity = token.getIdentifier();
    UserIdentity.IdentifierType identifierType = identity.getIdentifierType();
    if (identifierType == null || identifierType == UserIdentity.IdentifierType.INVALID
        || identifierType == UserIdentity.IdentifierType.EXTERNAL) {
      throw new UnauthenticatedException(
          "Invalid IdentifierType " + identifierType + " on CDAP-Internal wire credential");
    }

    TokenClaimsCodec.ParsedClaims claims;
    try {
      claims = claimsCodec.parseClaims(identity.getGroups());
    } catch (IllegalArgumentException e) {
      throw new UnauthenticatedException("Malformed token claims: " + e.getMessage(), e);
    }

    switch (identifierType) {
      case INTERNAL:
        // Central legacy v2 "runtime" guard (B6): (INTERNAL, "runtime") is NEVER SYSTEM anywhere.
        if (Constants.Security.Authentication.RUNTIME_IDENTITY.equals(identity.getUsername())) {
          if (!rule.isLegacyRuntimeTokenAllowed()) {
            throw new UnauthenticatedException(
                "Legacy v2 (INTERNAL, runtime) token rejected on non-legacy endpoint");
          }
          return new VerifiedCaller.Builder(CallerTrustTier.RUNTIME,
              Constants.Security.Authentication.RUNTIME_IDENTITY)
              .setCredential(rawCredential)
              .setUserIp(userIp)
              .setLegacyRuntimeToken(true)
              .build();
        }
        requireExactUserIdMatch(userId, identity.getUsername());
        return new VerifiedCaller.Builder(CallerTrustTier.SYSTEM, identity.getUsername())
            .setCredential(rawCredential)
            .setUserIp(userIp)
            .build();

      case RUNTIME:
        if (!Constants.Security.Authentication.RUNTIME_IDENTITY.equals(identity.getUsername())) {
          throw new UnauthenticatedException("RUNTIME token has unexpected username");
        }
        if (!rule.isRuntimeTokenIdentityDerivation()) {
          requireExactUserIdMatch(userId, Constants.Security.Authentication.RUNTIME_IDENTITY);
        }
        ProgramRunId boundRunId = claims.getBoundRunId().orElse(null);
        if (boundRunId == null) {
          throw new UnauthenticatedException("RUNTIME token is missing bound ProgramRunId claim");
        }
        return new VerifiedCaller.Builder(CallerTrustTier.RUNTIME,
            Constants.Security.Authentication.RUNTIME_IDENTITY)
            .setCredential(rawCredential)
            .setBoundRunId(boundRunId)
            .setUserIp(userIp)
            .build();

      case TASK_WORKER:
        if (!Constants.Security.Authentication.TASK_WORKER_IDENTITY.equals(identity.getUsername())) {
          throw new UnauthenticatedException("TASK_WORKER token has unexpected username");
        }
        requireExactUserIdMatch(userId, Constants.Security.Authentication.TASK_WORKER_IDENTITY);
        String twPodId = claims.getPodId().orElse(null);
        if (twPodId == null) {
          throw new UnauthenticatedException("TASK_WORKER token is missing pod claim");
        }
        return new VerifiedCaller.Builder(CallerTrustTier.TASK_WORKER,
            Constants.Security.Authentication.TASK_WORKER_IDENTITY)
            .setCredential(rawCredential)
            .setPodId(twPodId)
            .setBoundNamespace(claims.getNamespace().orElse(null))
            .setUserIp(userIp)
            .build();

      case PREVIEW_RUNNER:
        if (!Constants.Security.Authentication.PREVIEW_RUNNER_IDENTITY.equals(
            identity.getUsername())) {
          throw new UnauthenticatedException("PREVIEW_RUNNER token has unexpected username");
        }
        requireExactUserIdMatch(userId, Constants.Security.Authentication.PREVIEW_RUNNER_IDENTITY);
        String prPodId = claims.getPodId().orElse(null);
        if (prPodId == null) {
          throw new UnauthenticatedException("PREVIEW_RUNNER token is missing pod claim");
        }
        return new VerifiedCaller.Builder(CallerTrustTier.PREVIEW_RUNNER,
            Constants.Security.Authentication.PREVIEW_RUNNER_IDENTITY)
            .setCredential(rawCredential)
            .setPodId(prPodId)
            .setUserIp(userIp)
            .build();

      case TASK_DELEGATION:
        // Direct unwrapped TASK_DELEGATION tokens are rejected; must arrive inside w1:TW envelope.
        throw new UnauthenticatedException("Unwrapped TASK_DELEGATION token is not permitted");

      case TASK_DISPATCH:
        // TASK_DISPATCH tokens authenticate only X-CDAP-Worker-Client-Token on TaskWorker and
        // are never valid caller credentials on control-plane endpoints.
        throw new UnauthenticatedException(
            "TASK_DISPATCH token cannot be presented as a caller credential");

      default:
        throw new UnauthenticatedException("Unsupported token identifier type: " + identifierType);
    }
  }

  /**
   * Unwraps a {@code w1:} worker envelope on {@code CDAP-Internal} and verifies that the inner
   * token is a valid read-only {@link UserIdentity.IdentifierType#TASK_DELEGATION} token bound to
   * the same task and namespace.
   */
  private VerifiedCaller verifyWrappedTaskDelegation(@Nullable String userId, String wrappedValue,
      @Nullable String userIp) throws UnauthenticatedException {
    requireExactUserIdMatch(userId, Constants.Security.Authentication.TASK_DELEGATION_IDENTITY);
    UnwrappedWorkerCredential unwrapped = unwrapWorkerEnvelope(userId, wrappedValue);
    if (unwrapped.getWorkerScope() != WorkerScope.TASK_WORKER) {
      throw new UnauthenticatedException(
          "TASK_DELEGATION wrapped for non-TASK_WORKER scope: " + unwrapped.getWorkerScope());
    }

    Credential inner = unwrapped.getInnerCredential();
    if (inner.getType() != Credential.CredentialType.INTERNAL) {
      throw new UnauthenticatedException(
          "TASK_DELEGATION envelope carries non-INTERNAL inner type: " + inner.getType());
    }

    AccessToken token = decodeAndValidateToken(inner.getValue());
    UserIdentity identity = token.getIdentifier();
    if (identity.getIdentifierType() != UserIdentity.IdentifierType.TASK_DELEGATION
        || !Constants.Security.Authentication.TASK_DELEGATION_IDENTITY.equals(
            identity.getUsername())) {
      throw new UnauthenticatedException(
          "Wrapped internal credential does not carry TASK_DELEGATION identity");
    }

    TokenClaimsCodec.ParsedClaims claims;
    try {
      claims = claimsCodec.parseClaims(identity.getGroups());
    } catch (IllegalArgumentException e) {
      throw new UnauthenticatedException(
          "TASK_DELEGATION token has malformed claims: " + e.getMessage(), e);
    }
    String boundNamespace = claims.getNamespace().orElse(null);
    String boundTaskId = claims.getTaskId().orElse(null);
    if (!claims.isReadOnlyScope()
        || boundNamespace == null
        || boundTaskId == null
        || !boundNamespace.equals(unwrapped.getNamespace())
        || !boundTaskId.equals(unwrapped.getTaskId())) {
      throw new UnauthenticatedException(
          "TASK_DELEGATION token has mismatched scope, namespace, or task claims");
    }

    return new VerifiedCaller.Builder(CallerTrustTier.TASK_DELEGATION,
        Constants.Security.Authentication.TASK_DELEGATION_IDENTITY)
        .setCredential(inner)
        .setDelegatedViaWorker(unwrapped.getWorkerScope())
        .setBoundNamespace(boundNamespace)
        .setTaskId(boundTaskId)
        .setOnBehalfOfUser(claims.getOnBehalfOfUser().orElse(null))
        .setAllowedSecureKey(claims.getAllowedSecureKey().orElse(null))
        .setReadOnlyDelegation(true)
        .setUserIp(userIp)
        .build();
  }

  /**
   * Verifies a {@code CDAP-External-Encrypted} credential (direct Layer-1 or Layer-2 {@code w1:}
   * worker-wrapped), preserving the Layer-1 ciphertext on {@link VerifiedCaller#getCredential()}.
   */
  private VerifiedCaller verifyEncryptedExternalCredential(@Nullable String userId,
      Credential rawCredential, @Nullable String userIp) throws UnauthenticatedException {
    validateUserIdPresent(userId);
    String rawValue = rawCredential.getValue();

    if (cipherService.isWorkerWrappedValue(rawValue)) {
      UnwrappedWorkerCredential unwrapped = unwrapWorkerEnvelope(userId, rawValue);
      Credential inner = unwrapped.getInnerCredential();
      verifyInnerExternalLayer1(userId, inner);
      return new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, userId)
          .setCredential(inner)
          .setDelegatedViaWorker(unwrapped.getWorkerScope())
          .setBoundNamespace(unwrapped.getNamespace())
          .setTaskId(unwrapped.getTaskId())
          .setUserIp(userIp)
          .build();
    }

    // Direct Layer-1 encrypted credential: prove verbatim UTF-8 userId matches AEAD AD,
    // while keeping the encrypted Layer-1 credential on VerifiedCaller.
    verifyLayer1ExternalEncrypted(userId, rawCredential);
    return new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, userId)
        .setCredential(rawCredential)
        .setUserIp(userIp)
        .build();
  }

  /**
   * Verifies a {@code CDAP-External} credential. In MANAGED mode, must verify as an HMAC-signed
   * {@link UserIdentity.IdentifierType#EXTERNAL} token only. In PROXY mode, accepted ONLY when
   * {@code security.authentication.proxy.require.credential=false} (OSS bearer-less proxy mode)
   * AND the value verifies as a valid Router-minted HMAC {@code EXTERNAL} token matching
   * {@code userId}. Plaintext external credentials are always rejected.
   */
  private VerifiedCaller verifyExternalWireCredential(@Nullable String userId,
      Credential rawCredential, @Nullable String userIp) throws UnauthenticatedException {
    validateUserIdPresent(userId);
    if (proxyMode && proxyRequireCredential) {
      throw new UnauthenticatedException(
          "CDAP-External wire credential rejected in PROXY mode when credential is required");
    }

    String rawValue = rawCredential.getValue();
    if (cipherService.isWorkerWrappedValue(rawValue)) {
      UnwrappedWorkerCredential unwrapped = unwrapWorkerEnvelope(userId, rawValue);
      Credential inner = unwrapped.getInnerCredential();
      if (inner.getType() != Credential.CredentialType.EXTERNAL) {
        throw new UnauthenticatedException("Unauthorized");
      }
      verifyHmacExternalToken(userId, inner.getValue());
      return new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, userId)
          .setCredential(inner)
          .setDelegatedViaWorker(unwrapped.getWorkerScope())
          .setBoundNamespace(unwrapped.getNamespace())
          .setTaskId(unwrapped.getTaskId())
          .setUserIp(userIp)
          .build();
    }

    verifyHmacExternalToken(userId, rawValue);
    return new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, userId)
        .setCredential(rawCredential)
        .setUserIp(userIp)
        .build();
  }

  /**
   * Verifies the inner Layer-1 credential extracted from a worker-wrapped external envelope
   * (either Layer-1 {@code EXTERNAL_ENCRYPTED} or HMAC-signed {@code EXTERNAL}).
   */
  private void verifyInnerExternalLayer1(String userId, Credential inner)
      throws UnauthenticatedException {
    if (inner.getType() == Credential.CredentialType.EXTERNAL_ENCRYPTED) {
      verifyLayer1ExternalEncrypted(userId, inner);
      return;
    }
    if (inner.getType() == Credential.CredentialType.EXTERNAL
        && (!proxyMode || !proxyRequireCredential)) {
      verifyHmacExternalToken(userId, inner.getValue());
      return;
    }
    throw new UnauthenticatedException("Unauthorized");
  }

  /**
   * Verifies Layer-1 AEAD integrity and verbatim {@code userId} AD binding without leaking the
   * decrypted plaintext.
   */
  private void verifyLayer1ExternalEncrypted(String userId, Credential encrypted)
      throws UnauthenticatedException {
    try {
      cipherService.unwrapExternalCredential(userId, encrypted);
    } catch (CipherException e) {
      throw new UnauthenticatedException(
          "Layer-1 AEAD credential verification failed: " + e.getMessage(), e);
    }
  }

  /**
   * Unwraps a Layer-2 {@code w1:} worker envelope via {@link CredentialCipherService}.
   */
  private UnwrappedWorkerCredential unwrapWorkerEnvelope(String userId, String wrappedValue)
      throws UnauthenticatedException {
    try {
      return cipherService.unwrapForWorker(userId, wrappedValue);
    } catch (CipherException e) {
      throw new UnauthenticatedException(
          "Layer-2 worker envelope verification failed: " + e.getMessage(), e);
    }
  }

  /**
   * Decodes and validates an HMAC-signed {@link UserIdentity.IdentifierType#EXTERNAL} token
   * matching {@code userId}.
   */
  private void verifyHmacExternalToken(String userId, String encodedToken)
      throws UnauthenticatedException {
    AccessToken token = decodeAndValidateToken(encodedToken);
    UserIdentity identity = token.getIdentifier();
    if (identity.getIdentifierType() != UserIdentity.IdentifierType.EXTERNAL) {
      throw new UnauthenticatedException(
          "Non-EXTERNAL IdentifierType " + identity.getIdentifierType()
              + " on CDAP-External credential");
    }
    requireExactUserIdMatch(userId, identity.getUsername());
  }

  /**
   * Base64-decodes, deserializes, and HMAC/expiry-validates a signed {@link AccessToken}.
   */
  private AccessToken decodeAndValidateToken(String encodedToken) throws UnauthenticatedException {
    try {
      byte[] tokenBytes = Base64.getDecoder().decode(encodedToken);
      AccessToken token = accessTokenCodec.decode(tokenBytes);
      tokenManager.validateSecret(token);
      return token;
    } catch (IllegalArgumentException | IOException | InvalidTokenException e) {
      throw new UnauthenticatedException(
          "Access token decode or HMAC verification failed: " + e.getMessage(), e);
    }
  }

  /**
   * Parses {@code "<CredentialType> <value>"} from the wire header strictly.
   */
  private Credential parseWireCredential(String rawHeader) throws UnauthenticatedException {
    String trimmed = rawHeader.trim();
    int spaceIdx = trimmed.indexOf(' ');
    if (spaceIdx <= 0 || spaceIdx >= trimmed.length() - 1) {
      throw new UnauthenticatedException("Unauthorized");
    }
    String typeName = trimmed.substring(0, spaceIdx);
    String value = trimmed.substring(spaceIdx + 1).trim();
    if (value.isEmpty() || value.indexOf(' ') >= 0) {
      throw new UnauthenticatedException("Unauthorized");
    }
    try {
      Credential.CredentialType type = Credential.CredentialType.fromQualifiedName(typeName);
      return new Credential(value, type);
    } catch (IllegalArgumentException e) {
      throw new UnauthenticatedException("Unauthorized");
    }
  }

  /**
   * Validates that {@code CDAP-UserId} is non-empty and free of control characters.
   */
  private void validateUserIdPresent(@Nullable String userId) throws UnauthenticatedException {
    if (userId == null || userId.isEmpty()) {
      throw new UnauthenticatedException("Unauthorized");
    }
    for (int i = 0; i < userId.length(); i++) {
      char c = userId.charAt(i);
      if (c <= 0x1F || c == 0x7F) {
        throw new UnauthenticatedException("Unauthorized");
      }
    }
  }

  /**
   * Requires exact byte-for-byte equality between {@code CDAP-UserId} and the signed token
   * username.
   */
  private void requireExactUserIdMatch(@Nullable String userId, String tokenUsername)
      throws UnauthenticatedException {
    validateUserIdPresent(userId);
    if (!Objects.equals(userId, tokenUsername)) {
      throw new UnauthenticatedException(
          "Credential token username does not match CDAP-UserId");
    }
  }
}
