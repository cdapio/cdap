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
import io.cdap.cdap.common.security.auth.ChannelAuthenticationMode;
import io.cdap.cdap.common.security.auth.CredentialVerifier;
import io.cdap.cdap.common.security.auth.EndpointAuthRule;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.common.utils.Networks;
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
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Cryptographic {@link CredentialVerifier} for {@link ChannelAuthenticationMode#STRICT}
 * CDAP master and system service servers.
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

  private static final Logger LOG = LoggerFactory.getLogger(StrictCredentialVerifier.class);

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

    String effectiveUserIp = rule.isRuntimeTokenIdentityDerivation()
        ? Networks.getIP(request.getRemoteAddress())
        : request.getUserIp();

    String rawHeader = request.getRuntimeTokenHeader();
    if (rawHeader == null || rawHeader.trim().isEmpty()) {
      if (rule.isAllowAnonymous()) {
        return new VerifiedCaller.Builder(CallerTrustTier.ANONYMOUS, "")
            .setUserIp(effectiveUserIp)
            .build();
      }
      LOG.debug("Rejected request with missing {} header", Constants.Security.Headers.RUNTIME_TOKEN);
      throw new UnauthenticatedException("Unauthorized");
    }

    Credential rawCredential = parseWireCredential(rawHeader);
    VerifiedCaller caller = verifyCredential(request.getUserId(), rawCredential,
        effectiveUserIp, rule);

    if (!rule.isAllowed(caller)) {
      LOG.debug("Caller {} denied by endpoint rule {}", caller, rule);
      throw new UnauthorizedException("Forbidden");
    }
    enforceBoundNamespaceOnPath(caller, request.getNormalizedPath());
    return caller;
  }

  /**
   * Enforces that any non-{@code SYSTEM} caller carrying a {@code boundNamespace} (including
   * worker-wrapped ({@code w1:}), {@code RUNTIME}, and namespace-scoped {@code TASK_WORKER} or
   * {@code PREVIEW_RUNNER} tokens) cannot target any namespace other than its bound namespace (or
   * exact {@code "system"} for shared system artifacts and system services), inspecting every
   * occurrence of {@code "/namespaces/"} and {@code "/contexts/"} in {@code normalizedPath}.
   */
  private void enforceBoundNamespaceOnPath(VerifiedCaller caller, String normalizedPath)
      throws UnauthorizedException {
    if (caller.getTrustTier() == CallerTrustTier.SYSTEM) {
      return;
    }
    String boundNamespace = caller.getBoundNamespace().orElse(null);
    if (boundNamespace == null || boundNamespace.isEmpty()) {
      return;
    }
    enforceAllSegmentsAfter(normalizedPath, "/namespaces/", boundNamespace);
    enforceAllSegmentsAfter(normalizedPath, "/contexts/", boundNamespace);
  }

  /**
   * Checks every occurrence of {@code marker} in {@code path} and rejects any empty segment or
   * segment that is neither exact {@code "system"} nor {@code boundNamespace}.
   */
  private void enforceAllSegmentsAfter(String path, String marker, String boundNamespace)
      throws UnauthorizedException {
    int fromIndex = 0;
    while (fromIndex < path.length()) {
      int idx = path.indexOf(marker, fromIndex);
      if (idx < 0) {
        return;
      }
      int start = idx + marker.length();
      int end = path.indexOf('/', start);
      String segment = end < 0 ? path.substring(start) : path.substring(start, end);
      if (segment.isEmpty() || (!"system".equals(segment) && !boundNamespace.equals(segment))) {
        LOG.debug("Denied cross-namespace segment '{}' after '{}' for caller bound to '{}'",
            segment, marker, boundNamespace);
        throw new UnauthorizedException("Forbidden");
      }
      if (end < 0) {
        return;
      }
      fromIndex = end;
    }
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
        LOG.debug("Rejected unsupported credential type {}", rawCredential.getType());
        throw new UnauthenticatedException("Unauthorized");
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
      LOG.debug("Rejected invalid IdentifierType {} on CDAP-Internal wire credential",
          identifierType);
      throw new UnauthenticatedException("Unauthorized");
    }

    TokenClaimsCodec.ParsedClaims claims;
    try {
      claims = claimsCodec.parseClaims(identity.getGroups());
    } catch (IllegalArgumentException e) {
      LOG.debug("Rejected token with malformed claims: {}", e.getMessage());
      throw new UnauthenticatedException("Unauthorized");
    }

    switch (identifierType) {
      case INTERNAL:
        // Central legacy v2 "runtime" guard (B6): (INTERNAL, "runtime") is NEVER SYSTEM anywhere.
        if (Constants.Security.Authentication.RUNTIME_IDENTITY.equals(identity.getUsername())) {
          if (!rule.isLegacyRuntimeTokenAllowed()) {
            LOG.debug("Rejected legacy v2 (INTERNAL, runtime) token on non-legacy endpoint");
            throw new UnauthenticatedException("Unauthorized");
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
        Optional<ProgramRunId> boundRunId = claimsCodec.parseRuntimeRunId(identity.getUsername());
        if (!boundRunId.isPresent()) {
          LOG.debug("Rejected RUNTIME token with malformed or missing ProgramRunId username");
          throw new UnauthenticatedException("Unauthorized");
        }
        if (!rule.isRuntimeTokenIdentityDerivation()) {
          requireExactUserIdMatch(userId, Constants.Security.Authentication.RUNTIME_IDENTITY);
        }
        return new VerifiedCaller.Builder(CallerTrustTier.RUNTIME,
            Constants.Security.Authentication.RUNTIME_IDENTITY)
            .setCredential(rawCredential)
            .setBoundRunId(boundRunId.get())
            .setAllowedOAuthCredential(claims.getAllowedOAuthCredential().orElse(null))
            .setUserIp(userIp)
            .build();

      case TASK_WORKER:
        if (!Constants.Security.Authentication.TASK_WORKER_IDENTITY.equals(identity.getUsername())) {
          LOG.debug("Rejected TASK_WORKER token with unexpected username");
          throw new UnauthenticatedException("Unauthorized");
        }
        requireExactUserIdMatch(userId, Constants.Security.Authentication.TASK_WORKER_IDENTITY);
        if (!claims.getPodId().isPresent()) {
          LOG.debug("Rejected TASK_WORKER token missing pod claim");
          throw new UnauthenticatedException("Unauthorized");
        }
        return new VerifiedCaller.Builder(CallerTrustTier.TASK_WORKER,
            Constants.Security.Authentication.TASK_WORKER_IDENTITY)
            .setCredential(rawCredential)
            .setPodId(claims.getPodId().get())
            .setBoundNamespace(claims.getNamespace().orElse(null))
            .setUserIp(userIp)
            .build();

      case PREVIEW_RUNNER:
        if (!Constants.Security.Authentication.PREVIEW_RUNNER_IDENTITY.equals(
            identity.getUsername())) {
          LOG.debug("Rejected PREVIEW_RUNNER token with unexpected username");
          throw new UnauthenticatedException("Unauthorized");
        }
        requireExactUserIdMatch(userId, Constants.Security.Authentication.PREVIEW_RUNNER_IDENTITY);
        if (!claims.getPodId().isPresent()) {
          LOG.debug("Rejected PREVIEW_RUNNER token missing pod claim");
          throw new UnauthenticatedException("Unauthorized");
        }
        return new VerifiedCaller.Builder(CallerTrustTier.PREVIEW_RUNNER,
            Constants.Security.Authentication.PREVIEW_RUNNER_IDENTITY)
            .setCredential(rawCredential)
            .setPodId(claims.getPodId().get())
            .setUserIp(userIp)
            .build();

      case TASK_DELEGATION:
        // Direct unwrapped TASK_DELEGATION tokens are rejected; must arrive inside w1:TW envelope.
        LOG.debug("Rejected unwrapped TASK_DELEGATION token");
        throw new UnauthenticatedException("Unauthorized");

      default:
        throw new UnauthenticatedException("Unauthorized");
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
    if (unwrapped.getWorkerScope() != WorkerScope.TASK_WORKER
        && unwrapped.getWorkerScope() != WorkerScope.PREVIEW_RUNNER) {
      LOG.debug("Rejected TASK_DELEGATION wrapped for unsupported worker scope {}",
          unwrapped.getWorkerScope());
      throw new UnauthenticatedException("Unauthorized");
    }

    Credential inner = unwrapped.getInnerCredential();
    if (inner.getType() != Credential.CredentialType.INTERNAL) {
      LOG.debug("Rejected TASK_DELEGATION envelope carrying non-INTERNAL inner type {}",
          inner.getType());
      throw new UnauthenticatedException("Unauthorized");
    }

    AccessToken token = decodeAndValidateToken(inner.getValue());
    UserIdentity identity = token.getIdentifier();
    if (identity.getIdentifierType() != UserIdentity.IdentifierType.TASK_DELEGATION
        || !Constants.Security.Authentication.TASK_DELEGATION_IDENTITY.equals(
            identity.getUsername())) {
      LOG.debug("Rejected wrapped internal credential with non-TASK_DELEGATION identity");
      throw new UnauthenticatedException("Unauthorized");
    }

    TokenClaimsCodec.ParsedClaims claims;
    try {
      claims = claimsCodec.parseClaims(identity.getGroups());
    } catch (IllegalArgumentException e) {
      LOG.debug("Rejected TASK_DELEGATION token with malformed claims");
      throw new UnauthenticatedException("Unauthorized");
    }
    if (!claims.isReadOnlyScope()
        || !claims.getNamespace().isPresent()
        || !claims.getTaskId().isPresent()
        || !claims.getNamespace().get().equals(unwrapped.getNamespace())
        || !claims.getTaskId().get().equals(unwrapped.getTaskId())) {
      LOG.debug("Rejected TASK_DELEGATION token with mismatched scope/namespace/task claims");
      throw new UnauthenticatedException("Unauthorized");
    }

    return new VerifiedCaller.Builder(CallerTrustTier.TASK_DELEGATION,
        Constants.Security.Authentication.TASK_DELEGATION_IDENTITY)
        .setCredential(inner)
        .setDelegatedViaWorker(unwrapped.getWorkerScope())
        .setBoundNamespace(claims.getNamespace().get())
        .setTaskId(claims.getTaskId().get())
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
      String digest = verifyInnerExternalLayer1(userId, inner);
      return new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, userId)
          .setCredential(inner)
          .setCredentialDigest(digest)
          .setDelegatedViaWorker(unwrapped.getWorkerScope())
          .setBoundNamespace(unwrapped.getNamespace())
          .setTaskId(unwrapped.getTaskId())
          .setUserIp(userIp)
          .build();
    }

    // Direct Layer-1 encrypted credential: prove verbatim UTF-8 userId matches AEAD AD,
    // while keeping the encrypted Layer-1 credential on VerifiedCaller.
    String digest = verifyLayer1ExternalEncrypted(userId, rawCredential);
    return new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, userId)
        .setCredential(rawCredential)
        .setCredentialDigest(digest)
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
      LOG.debug("Rejected CDAP-External wire credential in PROXY mode with require.credential=true");
      throw new UnauthenticatedException("Unauthorized");
    }

    String rawValue = rawCredential.getValue();
    if (cipherService.isWorkerWrappedValue(rawValue)) {
      UnwrappedWorkerCredential unwrapped = unwrapWorkerEnvelope(userId, rawValue);
      Credential inner = unwrapped.getInnerCredential();
      if (inner.getType() != Credential.CredentialType.EXTERNAL) {
        throw new UnauthenticatedException("Unauthorized");
      }
      String digest = verifyHmacExternalToken(userId, inner.getValue());
      return new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, userId)
          .setCredential(inner)
          .setCredentialDigest(digest)
          .setDelegatedViaWorker(unwrapped.getWorkerScope())
          .setBoundNamespace(unwrapped.getNamespace())
          .setTaskId(unwrapped.getTaskId())
          .setUserIp(userIp)
          .build();
    }

    String digest = verifyHmacExternalToken(userId, rawValue);
    return new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, userId)
        .setCredential(rawCredential)
        .setCredentialDigest(digest)
        .setUserIp(userIp)
        .build();
  }

  /**
   * Verifies the inner Layer-1 credential extracted from a worker-wrapped external envelope
   * (either Layer-1 {@code EXTERNAL_ENCRYPTED} or HMAC-signed {@code EXTERNAL}) and returns a
   * non-reversible SHA-256 digest of the verified underlying credential secret.
   */
  private String verifyInnerExternalLayer1(String userId, Credential inner)
      throws UnauthenticatedException {
    if (inner.getType() == Credential.CredentialType.EXTERNAL_ENCRYPTED) {
      return verifyLayer1ExternalEncrypted(userId, inner);
    }
    if (inner.getType() == Credential.CredentialType.EXTERNAL
        && (!proxyMode || !proxyRequireCredential)) {
      return verifyHmacExternalToken(userId, inner.getValue());
    }
    throw new UnauthenticatedException("Unauthorized");
  }

  /**
   * Verifies Layer-1 AEAD integrity and verbatim {@code userId} AD binding without leaking the
   * decrypted plaintext, returning a non-reversible SHA-256 digest of the decrypted bearer secret
   * so downstream authorization caches stay stable across randomized AEAD ciphertexts.
   */
  private String verifyLayer1ExternalEncrypted(String userId, Credential encrypted)
      throws UnauthenticatedException {
    try {
      Credential unwrapped = cipherService.unwrapExternalCredential(userId, encrypted);
      return computeExternalEncryptedDigest(unwrapped.getValue());
    } catch (CipherException e) {
      LOG.debug("Layer-1 AEAD credential verification failed: {}", e.getMessage());
      throw new UnauthenticatedException("Unauthorized");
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
      LOG.debug("Layer-2 worker envelope verification failed: {}", e.getMessage());
      throw new UnauthenticatedException("Unauthorized");
    }
  }

  /**
   * Decodes and validates an HMAC-signed {@link UserIdentity.IdentifierType#EXTERNAL} token
   * matching {@code userId}, returning a non-reversible SHA-256 digest of the verified identity
   * (username and sorted groups) so bearer-less proxy tokens remain cache-stable across requests.
   */
  private String verifyHmacExternalToken(String userId, String encodedToken)
      throws UnauthenticatedException {
    AccessToken token = decodeAndValidateToken(encodedToken);
    UserIdentity identity = token.getIdentifier();
    if (identity.getIdentifierType() != UserIdentity.IdentifierType.EXTERNAL) {
      LOG.debug("Rejected non-EXTERNAL IdentifierType {} on CDAP-External credential",
          identity.getIdentifierType());
      throw new UnauthenticatedException("Unauthorized");
    }
    requireExactUserIdMatch(userId, identity.getUsername());
    return computeHmacExternalDigest(identity);
  }

  /**
   * Computes a domain-separated SHA-256 Base64 digest over a decrypted external bearer credential.
   */
  private String computeExternalEncryptedDigest(@Nullable String plaintextValue) {
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      digest.update("external-encrypted\0".getBytes(StandardCharsets.UTF_8));
      if (plaintextValue != null) {
        digest.update(plaintextValue.getBytes(StandardCharsets.UTF_8));
      }
      return Base64.getEncoder().encodeToString(digest.digest());
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 unavailable", e);
    }
  }

  /**
   * Computes a domain-separated SHA-256 Base64 digest over a verified HMAC {@code EXTERNAL}
   * {@link UserIdentity}'s username and sorted groups.
   */
  private String computeHmacExternalDigest(UserIdentity identity) {
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      digest.update("hmac-external\0".getBytes(StandardCharsets.UTF_8));
      digest.update(identity.getUsername().getBytes(StandardCharsets.UTF_8));
      List<String> sortedGroups = new ArrayList<>(identity.getGroups());
      Collections.sort(sortedGroups);
      for (String group : sortedGroups) {
        digest.update((byte) 0);
        digest.update(group.getBytes(StandardCharsets.UTF_8));
      }
      return Base64.getEncoder().encodeToString(digest.digest());
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 unavailable", e);
    }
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
      LOG.debug("Access token decode or HMAC verification failed: {}", e.getMessage());
      throw new UnauthenticatedException("Unauthorized");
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
    if (!tokenUsername.equals(userId)) {
      LOG.debug("Rejected credential whose token username does not match CDAP-UserId");
      throw new UnauthenticatedException("Unauthorized");
    }
  }
}
