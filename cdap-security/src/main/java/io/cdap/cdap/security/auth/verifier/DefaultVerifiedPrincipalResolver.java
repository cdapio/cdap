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
import io.cdap.cdap.api.security.AccessException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.AuthenticationMode;
import io.cdap.cdap.security.auth.InvalidTokenException;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.impersonation.SecurityUtil;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.cdap.security.spi.encryption.CipherException;
import java.io.IOException;
import java.util.Base64;
import java.util.Objects;
import java.util.Optional;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Default {@link VerifiedPrincipalResolver} that cryptographically verifies every
 * {@link Principal}'s credential independently of thread-local channel state.
 */
public final class DefaultVerifiedPrincipalResolver implements VerifiedPrincipalResolver {

  private static final Logger LOG = LoggerFactory.getLogger(DefaultVerifiedPrincipalResolver.class);

  @Nullable
  private final TokenManager tokenManager;
  @Nullable
  private final Codec<AccessToken> accessTokenCodec;
  private final CredentialCipherService cipherService;
  private final TokenClaimsCodec claimsCodec;
  private final boolean internalAuthEnabled;
  private final boolean proxyMode;
  private final boolean proxyRequireCredential;

  /**
   * Package-private constructor injecting exposed interfaces only. Fails fast if internal
   * authentication is enabled without a {@link TokenManager} and {@code Codec<AccessToken>}.
   *
   * @param cConf cluster configuration
   * @param tokenManager token manager for HMAC verification (mandatory when internal auth enabled)
   * @param accessTokenCodec exposed {@code Codec<AccessToken>}
   * @param cipherService unified credential AEAD service
   * @param claimsCodec token claims codec
   */
  @Inject
  DefaultVerifiedPrincipalResolver(CConfiguration cConf, @Nullable TokenManager tokenManager,
      @Nullable Codec<AccessToken> accessTokenCodec, CredentialCipherService cipherService,
      TokenClaimsCodec claimsCodec) {
    this.internalAuthEnabled = SecurityUtil.isInternalAuthEnabled(cConf);
    if (this.internalAuthEnabled && (tokenManager == null || accessTokenCodec == null)) {
      throw new IllegalStateException(
          "TokenManager and Codec<AccessToken> are required when internal auth is enabled");
    }
    this.tokenManager = tokenManager;
    this.accessTokenCodec = accessTokenCodec;
    this.cipherService = Objects.requireNonNull(cipherService, "cipherService");
    this.claimsCodec = Objects.requireNonNull(claimsCodec, "claimsCodec");
    AuthenticationMode mode = cConf.getEnum(Constants.Security.Authentication.MODE,
        AuthenticationMode.MANAGED);
    this.proxyMode = mode == AuthenticationMode.PROXY;
    this.proxyRequireCredential = cConf.getBoolean(
        Constants.Security.Authentication.PROXY_REQUIRE_CREDENTIAL, false);
  }

  @Override
  public ResolvedPrincipal resolve(Principal subjectPrincipal) throws AccessException {
    if (subjectPrincipal == null || subjectPrincipal.getName() == null
        || subjectPrincipal.getName().isEmpty()) {
      throw new UnauthorizedException("Principal name is missing");
    }

    Credential credential = subjectPrincipal.getFullCredential();
    if (credential == null || credential.getValue() == null || credential.getValue().isEmpty()) {
      if (internalAuthEnabled || cipherService.isEncryptionEnabled()) {
        LOG.debug("Rejected principal '{}' with missing credential", subjectPrincipal.getName());
        throw new UnauthorizedException("Missing verified credential for principal");
      }
      VerifiedCaller fallback = new VerifiedCaller.Builder(
          CallerTrustTier.EXTERNAL_USER, subjectPrincipal.getName()).build();
      return new ResolvedPrincipal(fallback, subjectPrincipal);
    }

    if (cipherService.isWorkerWrappedValue(credential.getValue())) {
      LOG.debug("Rejected raw w1 worker-wrapped credential passed directly to AccessEnforcer");
      throw new UnauthorizedException("Worker-wrapped credentials must be unwrapped at edge");
    }

    switch (credential.getType()) {
      case INTERNAL:
        return resolveInternalPrincipal(subjectPrincipal, credential);
      case EXTERNAL_ENCRYPTED:
        return resolveEncryptedExternalPrincipal(subjectPrincipal, credential);
      case EXTERNAL:
        return resolveExternalPrincipal(subjectPrincipal, credential);
      default:
        throw new UnauthorizedException("Unsupported credential type");
    }
  }

  /**
   * Verifies a {@code CDAP-Internal} subject principal and maps its {@link UserIdentity.IdentifierType}
   * to the exact {@link CallerTrustTier}.
   */
  private ResolvedPrincipal resolveInternalPrincipal(Principal subjectPrincipal,
      Credential credential) throws AccessException {
    AccessToken token = decodeAndValidateToken(credential.getValue());
    UserIdentity identity = token.getIdentifier();
    UserIdentity.IdentifierType identifierType = identity.getIdentifierType();
    if (identifierType == null || identifierType == UserIdentity.IdentifierType.INVALID
        || identifierType == UserIdentity.IdentifierType.EXTERNAL) {
      throw new UnauthorizedException("Invalid internal credential token type");
    }

    TokenClaimsCodec.ParsedClaims claims;
    try {
      claims = claimsCodec.parseClaims(identity.getGroups());
    } catch (IllegalArgumentException e) {
      throw new UnauthorizedException("Malformed token claims");
    }

    switch (identifierType) {
      case INTERNAL:
        // Central legacy v2 "runtime" guard (B6): never SYSTEM.
        if (Constants.Security.Authentication.RUNTIME_IDENTITY.equals(identity.getUsername())) {
          throw new UnauthorizedException("Legacy runtime token cannot act as SYSTEM");
        }
        if (!identity.getUsername().equals(subjectPrincipal.getName())) {
          LOG.debug("Internal token username mismatch for principal '{}'",
              subjectPrincipal.getName());
          throw new UnauthorizedException("Principal name does not match signed token");
        }
        VerifiedCaller systemCaller = new VerifiedCaller.Builder(
            CallerTrustTier.SYSTEM, identity.getUsername())
            .setCredential(credential)
            .build();
        return new ResolvedPrincipal(systemCaller, subjectPrincipal);

      case RUNTIME:
        Optional<ProgramRunId> boundRunId = claimsCodec.parseRuntimeRunId(identity.getUsername());
        if (!Constants.Security.Authentication.RUNTIME_IDENTITY.equals(subjectPrincipal.getName())
            || !boundRunId.isPresent()) {
          throw new UnauthorizedException("Invalid run-bound RUNTIME credential");
        }
        VerifiedCaller runtimeCaller = new VerifiedCaller.Builder(
            CallerTrustTier.RUNTIME, Constants.Security.Authentication.RUNTIME_IDENTITY)
            .setCredential(credential)
            .setBoundRunId(boundRunId.get())
            .setAllowedOAuthCredential(claims.getAllowedOAuthCredential().orElse(null))
            .build();
        return new ResolvedPrincipal(runtimeCaller, subjectPrincipal);

      case TASK_DELEGATION:
        if (!Constants.Security.Authentication.TASK_DELEGATION_IDENTITY.equals(
            identity.getUsername())
            || !Constants.Security.Authentication.TASK_DELEGATION_IDENTITY.equals(
                subjectPrincipal.getName())
            || !claims.isReadOnlyScope()
            || !claims.getNamespace().isPresent()
            || !claims.getTaskId().isPresent()) {
          throw new UnauthorizedException("Invalid TASK_DELEGATION credential");
        }
        VerifiedCaller delegationCaller = new VerifiedCaller.Builder(
            CallerTrustTier.TASK_DELEGATION,
            Constants.Security.Authentication.TASK_DELEGATION_IDENTITY)
            .setCredential(credential)
            .setBoundNamespace(claims.getNamespace().get())
            .setTaskId(claims.getTaskId().get())
            .setOnBehalfOfUser(claims.getOnBehalfOfUser().orElse(null))
            .setAllowedSecureKey(claims.getAllowedSecureKey().orElse(null))
            .setReadOnlyDelegation(true)
            .build();
        return new ResolvedPrincipal(delegationCaller, subjectPrincipal);

      case TASK_WORKER:
        VerifiedCaller twCaller = new VerifiedCaller.Builder(
            CallerTrustTier.TASK_WORKER, identity.getUsername())
            .setCredential(credential)
            .setPodId(claims.getPodId().orElse(null))
            .setBoundNamespace(claims.getNamespace().orElse(null))
            .build();
        return new ResolvedPrincipal(twCaller, subjectPrincipal);

      case PREVIEW_RUNNER:
        VerifiedCaller prCaller = new VerifiedCaller.Builder(
            CallerTrustTier.PREVIEW_RUNNER, identity.getUsername())
            .setCredential(credential)
            .setPodId(claims.getPodId().orElse(null))
            .build();
        return new ResolvedPrincipal(prCaller, subjectPrincipal);

      default:
        throw new UnauthorizedException("Unsupported internal token type");
    }
  }

  /**
   * Unwraps a Layer-1 {@code EXTERNAL_ENCRYPTED} credential using verbatim UTF-8 user-bound AEAD
   * and returns the decrypted {@link Principal} for the authorization extension.
   */
  private ResolvedPrincipal resolveEncryptedExternalPrincipal(Principal subjectPrincipal,
      Credential encrypted) throws AccessException {
    Credential decrypted;
    try {
      decrypted = cipherService.unwrapExternalCredential(subjectPrincipal.getName(), encrypted);
    } catch (CipherException e) {
      LOG.debug("Failed to decrypt Layer-1 credential for principal '{}': {}",
          subjectPrincipal.getName(), e.getMessage());
      throw new UnauthorizedException("Invalid encrypted user credential");
    }
    VerifiedCaller caller = new VerifiedCaller.Builder(
        CallerTrustTier.EXTERNAL_USER, subjectPrincipal.getName())
        .setCredential(encrypted)
        .build();
    Principal unwrappedPrincipal = new Principal(
        subjectPrincipal.getName(),
        subjectPrincipal.getType(),
        subjectPrincipal.getKerberosPrincipal(),
        decrypted);
    return new ResolvedPrincipal(caller, unwrappedPrincipal);
  }

  /**
   * Verifies a {@code CDAP-External} subject principal. Rejects plaintext external tokens whenever
   * encryption or internal auth requires verified credentials; in MANAGED mode or OSS bearer-less
   * PROXY mode, requires a valid HMAC-signed {@link UserIdentity.IdentifierType#EXTERNAL} token
   * matching {@code subjectPrincipal.getName()}.
   */
  private ResolvedPrincipal resolveExternalPrincipal(Principal subjectPrincipal,
      Credential credential) throws AccessException {
    if (proxyMode && (proxyRequireCredential || cipherService.isEncryptionEnabled()
        || internalAuthEnabled)) {
      if (proxyRequireCredential) {
        LOG.debug("Rejected plaintext EXTERNAL credential in PROXY mode");
        throw new UnauthorizedException("Encrypted external credential is required");
      }
      // Bearer-less PROXY mode: must be a Router-minted HMAC EXTERNAL token.
      verifyHmacExternalToken(subjectPrincipal.getName(), credential.getValue());
    } else if (!proxyMode && internalAuthEnabled) {
      // MANAGED mode with internal auth enabled: must be a valid HMAC EXTERNAL token.
      verifyHmacExternalToken(subjectPrincipal.getName(), credential.getValue());
    } else if (cipherService.isEncryptionEnabled()) {
      LOG.debug("Rejected unencrypted EXTERNAL credential while credential encryption is enabled");
      throw new UnauthorizedException("Encrypted external credential is required");
    }

    VerifiedCaller caller = new VerifiedCaller.Builder(
        CallerTrustTier.EXTERNAL_USER, subjectPrincipal.getName())
        .setCredential(credential)
        .build();
    return new ResolvedPrincipal(caller, subjectPrincipal);
  }

  /**
   * Validates an HMAC-signed {@link UserIdentity.IdentifierType#EXTERNAL} token matching
   * {@code principalName}.
   */
  private void verifyHmacExternalToken(String principalName, String encodedToken)
      throws AccessException {
    AccessToken token = decodeAndValidateToken(encodedToken);
    UserIdentity identity = token.getIdentifier();
    if (identity.getIdentifierType() != UserIdentity.IdentifierType.EXTERNAL
        || !principalName.equals(identity.getUsername())) {
      throw new UnauthorizedException("External access token does not match principal");
    }
  }

  /**
   * Decodes and HMAC/expiry-validates a Base64-encoded {@link AccessToken}.
   */
  private AccessToken decodeAndValidateToken(String encodedToken) throws AccessException {
    if (tokenManager == null || accessTokenCodec == null) {
      throw new UnauthorizedException("Token verification is unavailable");
    }
    try {
      byte[] decoded = Base64.getDecoder().decode(encodedToken);
      AccessToken token = accessTokenCodec.decode(decoded);
      tokenManager.validateSecret(token);
      return token;
    } catch (IllegalArgumentException | IOException | InvalidTokenException e) {
      LOG.debug("Token decode or validation failed: {}", e.getMessage());
      throw new UnauthorizedException("Invalid access token");
    }
  }
}
