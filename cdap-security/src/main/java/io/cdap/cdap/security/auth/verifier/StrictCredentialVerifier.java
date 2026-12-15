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
import io.cdap.cdap.common.security.auth.CredentialDigestUtil;
import io.cdap.cdap.common.security.auth.CredentialVerifier;
import io.cdap.cdap.common.security.auth.EndpointAuthRule;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.common.utils.Networks;
import io.cdap.cdap.proto.id.NamespaceId;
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
 * Cryptographic {@link CredentialVerifier} for {@link ChannelAuthenticationMode#STRICT}
 * CDAP master and system service servers.
 *
 * <p>Enforces:
 * <ul>
 *   <li>1-to-1 binding between wire {@link Credential.CredentialType} and signed
 *       {@link UserIdentity.IdentifierType}.</li>
 *   <li>Unconditionally rejects legacy {@code (INTERNAL, "runtime")} tokens everywhere; remote
 *       runtimes must authenticate with run-bound {@link UserIdentity.IdentifierType#RUNTIME}
 *       tokens.</li>
 *   <li>{@code w1:} worker envelope unwrapping and verbatim UTF-8 user-bound AEAD credential
 *       verification, keeping the encrypted user credential on
 *       {@link VerifiedCaller#getCredential()}.</li>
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
      throw new UnauthenticatedException(
          "Missing " + Constants.Security.Headers.RUNTIME_TOKEN + " header");
    }

    Credential rawCredential = request.parseRuntimeTokenCredential();
    VerifiedCaller caller = verifyCredential(request.getUserId(), rawCredential,
        effectiveUserIp, rule);

    if (!rule.isAllowed(caller)) {
      throw new UnauthorizedException(String.format(
          "Caller %s denied by endpoint rule %s", caller, rule));
    }
    enforceBoundNamespaceOnPath(caller, request, rule);
    if (rule.isRequireBoundApplication() && caller.getTrustTier() == CallerTrustTier.RUNTIME) {
      enforceBoundApplicationOnPath(caller, request, rule.isAllowSystemNamespace());
    }
    return caller;
  }

  /**
   * Enforces that any non-{@code SYSTEM} caller carrying a {@code boundNamespace} (including
   * worker-wrapped ({@code w1:}), {@code RUNTIME}, and namespace-scoped {@code TASK_WORKER} or
   * {@code PREVIEW_RUNNER} tokens) cannot target any namespace other than its bound namespace (or
   * exact {@code "system"} on {@code "/namespaces/"} strictly when
   * {@link EndpointAuthRule#isAllowSystemNamespace()} is enabled). Never exempts {@code "system"}
   * on {@code "/contexts/"}. Checks both the undecoded raw path and normalized path so encoded
   * slashes ({@code %2F}) cannot split or spoof namespace segments.
   */
  private void enforceBoundNamespaceOnPath(VerifiedCaller caller, AuthenticationRequest request,
      EndpointAuthRule rule) throws UnauthorizedException {
    if (caller.getTrustTier() == CallerTrustTier.SYSTEM) {
      return;
    }
    String boundNamespace = caller.getBoundNamespace().orElse(null);
    if (boundNamespace == null || boundNamespace.isEmpty()) {
      return;
    }
    boolean allowSystemNamespace = rule.isAllowSystemNamespace();
    String rawPath = request.getRawPath();
    enforceAllSegmentsAfter(rawPath, "/namespaces/", boundNamespace, allowSystemNamespace);
    enforceAllSegmentsAfter(rawPath, "/contexts/", boundNamespace, false);

    String normalizedPath = request.getNormalizedPath();
    if (!normalizedPath.equals(rawPath)) {
      enforceAllSegmentsAfter(normalizedPath, "/namespaces/", boundNamespace, allowSystemNamespace);
      enforceAllSegmentsAfter(normalizedPath, "/contexts/", boundNamespace, false);
    }
  }

  /**
   * Checks every occurrence of {@code marker} in {@code path} and rejects any empty segment or
   * segment that does not equal {@code boundNamespace} (or exact {@code "system"} when
   * {@code allowSystem} is {@code true}).
   */
  private void enforceAllSegmentsAfter(String path, String marker, String boundNamespace,
      boolean allowSystem) throws UnauthorizedException {
    String systemNs = NamespaceId.SYSTEM.getNamespace();
    int fromIndex = 0;
    while (fromIndex < path.length()) {
      int idx = path.indexOf(marker, fromIndex);
      if (idx < 0) {
        return;
      }
      int start = idx + marker.length();
      int end = path.indexOf('/', start);
      String segment = end < 0 ? path.substring(start) : path.substring(start, end);
      boolean matchesBound = boundNamespace.equals(segment);
      boolean matchesAllowedSystem = allowSystem && systemNs.equals(segment);
      if (segment.isEmpty() || (!matchesBound && !matchesAllowedSystem)) {
        throw new UnauthorizedException(String.format(
            "Cross-namespace segment '%s' after '%s' denied for caller bound to '%s'",
            segment, marker, boundNamespace));
      }
      if (end < 0) {
        return;
      }
      fromIndex = end;
    }
  }

  /**
   * Enforces that a {@link CallerTrustTier#RUNTIME} caller matches its bound
   * {@link ProgramRunId#getApplication()} against every target {@code /apps/<app>} segment in both
   * the undecoded raw path and the normalized path. When {@code allowSystemNamespace} is enabled
   * for a system-service route prefix ({@code /namespaces/system/apps/<sysApp>/.../methods/...}),
   * only that hosting system-service {@code /apps/} segment before {@code /methods/} is exempted.
   */
  private void enforceBoundApplicationOnPath(VerifiedCaller caller, AuthenticationRequest request,
      boolean allowSystemNamespace) throws UnauthorizedException {
    ProgramRunId boundRun = caller.getBoundRunId().orElse(null);
    if (boundRun == null || boundRun.getApplication().isEmpty()) {
      throw new UnauthorizedException("Runtime caller is missing bound application identity");
    }
    String boundApp = boundRun.getApplication();
    String rawPath = request.getRawPath();
    enforceBoundApplicationSegments(rawPath, boundApp, allowSystemNamespace);

    String normalizedPath = request.getNormalizedPath();
    if (!normalizedPath.equals(rawPath)) {
      enforceBoundApplicationSegments(normalizedPath, boundApp, allowSystemNamespace);
    }
  }

  /**
   * Validates every target {@code /apps/<app>} segment in {@code path} against {@code boundApp},
   * failing closed if no target {@code /apps/} segment is present.
   */
  private void enforceBoundApplicationSegments(String path, String boundApp,
      boolean allowSystemNamespace) throws UnauthorizedException {
    String marker = "/apps/";
    String systemNsPrefix = "/namespaces/" + NamespaceId.SYSTEM.getNamespace();
    int methodsIdx = path.indexOf("/methods/");
    int matchedAppSegments = 0;
    int fromIndex = 0;
    while (fromIndex < path.length()) {
      int idx = path.indexOf(marker, fromIndex);
      if (idx < 0) {
        break;
      }
      int start = idx + marker.length();
      int end = path.indexOf('/', start);
      String segment = end < 0 ? path.substring(start) : path.substring(start, end);
      boolean isHostSystemServiceApp = allowSystemNamespace
          && methodsIdx > idx
          && idx >= systemNsPrefix.length()
          && path.regionMatches(idx - systemNsPrefix.length(), systemNsPrefix, 0,
              systemNsPrefix.length());
      if (!isHostSystemServiceApp) {
        if (segment.isEmpty() || !boundApp.equals(segment)) {
          throw new UnauthorizedException(String.format(
              "Cross-application segment '%s' after '/apps/' denied for runtime bound to '%s'",
              segment, boundApp));
        }
        matchedAppSegments++;
      }
      if (end < 0) {
        break;
      }
      fromIndex = end;
    }
    if (matchedAppSegments == 0) {
      throw new UnauthorizedException(
          "Missing target '/apps/<app>' segment for runtime bound to '" + boundApp + "'");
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

    switch (identifierType) {
      case INTERNAL:
        return verifyInternalCaller(userId, rawCredential, userIp, identity);

      case RUNTIME:
        return verifyRuntimeCaller(userId, rawCredential, userIp, rule, identity,
            parseClaims(identity));

      case TASK_WORKER:
        return verifyWorkerRoleCaller(userId, rawCredential, userIp, identity,
            parseClaims(identity), CallerTrustTier.TASK_WORKER);

      case PREVIEW_RUNNER:
        return verifyWorkerRoleCaller(userId, rawCredential, userIp, identity,
            parseClaims(identity), CallerTrustTier.PREVIEW_RUNNER);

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
   * Parses structured claims encoded in {@code identity}'s group list.
   */
  private TokenClaimsCodec.ParsedClaims parseClaims(UserIdentity identity)
      throws UnauthenticatedException {
    try {
      return claimsCodec.parseClaims(identity.getGroups());
    } catch (IllegalArgumentException e) {
      throw new UnauthenticatedException("Malformed token claims: " + e.getMessage(), e);
    }
  }

  /**
   * Verifies an {@link UserIdentity.IdentifierType#INTERNAL} token, unconditionally rejecting
   * legacy {@code (INTERNAL, "runtime")} tokens everywhere.
   */
  private VerifiedCaller verifyInternalCaller(@Nullable String userId, Credential rawCredential,
      @Nullable String userIp, UserIdentity identity)
      throws UnauthenticatedException {
    // Legacy (INTERNAL, "runtime") tokens are never accepted anywhere; remote runtimes must
    // authenticate with run-bound IdentifierType.RUNTIME tokens.
    if (Constants.Security.Authentication.RUNTIME_IDENTITY.equals(identity.getUsername())) {
      throw new UnauthenticatedException(
          "Legacy (INTERNAL, runtime) token is not permitted; use a run-bound RUNTIME token");
    }
    requireExactUserIdMatch(userId, identity.getUsername());
    return new VerifiedCaller.Builder(CallerTrustTier.SYSTEM, identity.getUsername())
        .setCredential(rawCredential)
        .setUserIp(userIp)
        .build();
  }

  /**
   * Verifies a {@link UserIdentity.IdentifierType#RUNTIME} token and binds its {@link ProgramRunId}
   * username and optional OAuth credential claim onto the resulting {@link VerifiedCaller}.
   */
  private VerifiedCaller verifyRuntimeCaller(@Nullable String userId, Credential rawCredential,
      @Nullable String userIp, EndpointAuthRule rule, UserIdentity identity,
      TokenClaimsCodec.ParsedClaims claims) throws UnauthenticatedException {
    ProgramRunId boundRunId = claimsCodec.parseRuntimeRunId(identity.getUsername())
        .orElse(null);
    if (boundRunId == null) {
      throw new UnauthenticatedException(
          "RUNTIME token has malformed or missing ProgramRunId username");
    }
    if (!rule.isRuntimeTokenIdentityDerivation()) {
      requireExactUserIdMatch(userId, Constants.Security.Authentication.RUNTIME_IDENTITY);
    }
    return new VerifiedCaller.Builder(CallerTrustTier.RUNTIME,
        Constants.Security.Authentication.RUNTIME_IDENTITY)
        .setCredential(rawCredential)
        .setBoundRunId(boundRunId)
        .setAllowedOAuthCredential(claims.getAllowedOAuthCredential().orElse(null))
        .setUserIp(userIp)
        .build();
  }

  /**
   * Verifies a sidecar-issued worker role token ({@code TASK_WORKER} or {@code PREVIEW_RUNNER}),
   * checking exact identity match and required pod claim.
   */
  private VerifiedCaller verifyWorkerRoleCaller(@Nullable String userId, Credential rawCredential,
      @Nullable String userIp, UserIdentity identity, TokenClaimsCodec.ParsedClaims claims,
      CallerTrustTier tier) throws UnauthenticatedException {
    boolean isTaskWorker = tier == CallerTrustTier.TASK_WORKER;
    String expectedIdentity = isTaskWorker
        ? Constants.Security.Authentication.TASK_WORKER_IDENTITY
        : Constants.Security.Authentication.PREVIEW_RUNNER_IDENTITY;
    if (!expectedIdentity.equals(identity.getUsername())) {
      throw new UnauthenticatedException(tier + " token has unexpected username");
    }
    requireExactUserIdMatch(userId, expectedIdentity);
    String podId = claims.getPodId().orElse(null);
    if (podId == null) {
      throw new UnauthenticatedException(tier + " token is missing pod claim");
    }
    VerifiedCaller.Builder builder = new VerifiedCaller.Builder(tier, expectedIdentity)
        .setCredential(rawCredential)
        .setPodId(podId)
        .setUserIp(userIp)
        .setBoundNamespace(claims.getNamespace().orElse(null));
    return builder.build();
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
      throw new UnauthenticatedException(
          "TASK_DELEGATION wrapped for unsupported worker scope: " + unwrapped.getWorkerScope());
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
   * Verifies a {@code CDAP-External-Encrypted} credential (direct or {@code w1:} worker-wrapped),
   * preserving the encrypted user credential on {@link VerifiedCaller#getCredential()}.
   */
  private VerifiedCaller verifyEncryptedExternalCredential(@Nullable String userId,
      Credential rawCredential, @Nullable String userIp) throws UnauthenticatedException {
    validateUserIdPresent(userId);
    String rawValue = rawCredential.getValue();

    if (cipherService.isWorkerWrappedValue(rawValue)) {
      UnwrappedWorkerCredential unwrapped = unwrapWorkerEnvelope(userId, rawValue);
      Credential inner = unwrapped.getInnerCredential();
      String digest = verifyInnerExternalCredential(userId, inner);
      return new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, userId)
          .setCredential(inner)
          .setCredentialDigest(digest)
          .setDelegatedViaWorker(unwrapped.getWorkerScope())
          .setBoundNamespace(unwrapped.getNamespace())
          .setTaskId(unwrapped.getTaskId())
          .setUserIp(userIp)
          .build();
    }

    // Direct encrypted user credential: prove verbatim UTF-8 userId matches AEAD associated data,
    // while keeping the encrypted credential on VerifiedCaller.
    String digest = verifyEncryptedUserCredential(userId, rawCredential);
    return new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, userId)
        .setCredential(rawCredential)
        .setCredentialDigest(digest)
        .setUserIp(userIp)
        .build();
  }

  /**
   * Verifies a {@code CDAP-External} credential. In MANAGED mode, must verify as an HMAC-signed
   * {@link UserIdentity.IdentifierType#EXTERNAL} token only. In PROXY mode, accepted ONLY when
   * {@code security.authentication.proxy.require.credential=false} (bearer-less proxy mode) AND
   * the value verifies as a valid Router-minted HMAC {@code EXTERNAL} token matching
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
   * Verifies the inner user credential extracted from a worker-wrapped external envelope (either
   * {@code EXTERNAL_ENCRYPTED} or HMAC-signed {@code EXTERNAL}) and returns a non-reversible
   * SHA-256 digest of the verified underlying credential secret.
   */
  private String verifyInnerExternalCredential(String userId, Credential inner)
      throws UnauthenticatedException {
    if (inner.getType() == Credential.CredentialType.EXTERNAL_ENCRYPTED) {
      return verifyEncryptedUserCredential(userId, inner);
    }
    if (inner.getType() == Credential.CredentialType.EXTERNAL
        && (!proxyMode || !proxyRequireCredential)) {
      return verifyHmacExternalToken(userId, inner.getValue());
    }
    throw new UnauthenticatedException("Unauthorized");
  }

  /**
   * Verifies user-bound AEAD integrity and verbatim {@code userId} associated-data binding without
   * exposing the decrypted plaintext, returning a non-reversible SHA-256 digest of the decrypted
   * bearer secret so downstream authorization caches stay stable across randomized AEAD
   * ciphertexts.
   */
  private String verifyEncryptedUserCredential(String userId, Credential encrypted)
      throws UnauthenticatedException {
    try {
      Credential unwrapped = cipherService.unwrapExternalCredential(userId, encrypted);
      return CredentialDigestUtil.sha256ExternalEncrypted(unwrapped.getValue());
    } catch (CipherException e) {
      throw new UnauthenticatedException(
          "Encrypted user credential verification failed: " + e.getMessage(), e);
    }
  }

  /**
   * Unwraps a {@code w1:} worker envelope via {@link CredentialCipherService}.
   */
  private UnwrappedWorkerCredential unwrapWorkerEnvelope(String userId, String wrappedValue)
      throws UnauthenticatedException {
    try {
      return cipherService.unwrapForWorker(userId, wrappedValue);
    } catch (CipherException e) {
      throw new UnauthenticatedException(
          "Worker envelope verification failed: " + e.getMessage(), e);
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
      throw new UnauthenticatedException(
          "Non-EXTERNAL IdentifierType " + identity.getIdentifierType()
              + " on CDAP-External credential");
    }
    requireExactUserIdMatch(userId, identity.getUsername());
    return CredentialDigestUtil.sha256HmacExternal(identity.getUsername(), identity.getGroups());
  }

  /**
   * Base64-decodes, deserializes, and HMAC/expiry-validates a signed {@link AccessToken}.
   */
  private AccessToken decodeAndValidateToken(String encodedToken) throws UnauthenticatedException {
    try {
      byte[] tokenBytes = Base64.getDecoder().decode(encodedToken);
      AccessToken token = accessTokenCodec.decode(tokenBytes);
      if (token == null || token.getIdentifier() == null) {
        throw new UnauthenticatedException("Decoded access token is missing identifier");
      }
      tokenManager.validateSecret(token);
      return token;
    } catch (IllegalArgumentException | IOException | InvalidTokenException e) {
      throw new UnauthenticatedException(
          "Access token decode or HMAC verification failed: " + e.getMessage(), e);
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
