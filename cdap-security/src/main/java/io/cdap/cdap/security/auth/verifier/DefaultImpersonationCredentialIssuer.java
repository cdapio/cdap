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
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.security.auth.ImpersonationCredentialIssuer;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.AuthenticationMode;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.impersonation.SecurityUtil;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import java.io.IOException;
import java.util.Base64;
import java.util.Collections;
import java.util.Objects;
import javax.annotation.Nullable;

/**
 * Default {@link ImpersonationCredentialIssuer} for master services using {@link TokenManager} and
 * {@link CredentialCipherService}.
 *
 * <p>Under {@code PROXY} authentication with {@code security.authentication.proxy.require.credential}
 * enabled, cross-user impersonation fails closed with {@link UnauthorizedException} because an
 * externally validated bearer credential cannot be synthesized locally.
 */
public final class DefaultImpersonationCredentialIssuer implements ImpersonationCredentialIssuer {

  private static final long IMPERSONATION_TOKEN_TTL_MS = 60_000L;

  private final TokenManager tokenManager;
  private final Codec<AccessToken> accessTokenCodec;
  private final CredentialCipherService cipherService;
  private final boolean securityOrInternalAuthEnabled;
  private final boolean proxyRequireCredential;

  /**
   * Creates a {@link DefaultImpersonationCredentialIssuer}.
   *
   * @param cConf cluster configuration
   * @param tokenManager token manager for signing short-lived {@code EXTERNAL} tokens
   * @param accessTokenCodec exposed {@link AccessToken} codec
   * @param cipherService credential AEAD encryption service
   */
  @Inject
  public DefaultImpersonationCredentialIssuer(CConfiguration cConf,
      TokenManager tokenManager,
      Codec<AccessToken> accessTokenCodec,
      CredentialCipherService cipherService) {
    Objects.requireNonNull(cConf, "cConf");
    this.tokenManager = Objects.requireNonNull(tokenManager, "tokenManager");
    this.accessTokenCodec = Objects.requireNonNull(accessTokenCodec, "accessTokenCodec");
    this.cipherService = Objects.requireNonNull(cipherService, "cipherService");
    this.securityOrInternalAuthEnabled = cConf.getBoolean(Constants.Security.ENABLED)
        || SecurityUtil.isInternalAuthEnabled(cConf);
    AuthenticationMode mode = cConf.getEnum(Constants.Security.Authentication.MODE,
        AuthenticationMode.MANAGED);
    this.proxyRequireCredential = mode == AuthenticationMode.PROXY
        && cConf.getBoolean(Constants.Security.Authentication.PROXY_REQUIRE_CREDENTIAL, false);
  }

  @Override
  @Nullable
  public Credential issueImpersonationCredential(String impersonatedUser)
      throws UnauthorizedException, IOException {
    Objects.requireNonNull(impersonatedUser, "impersonatedUser");
    String trimmedUser = impersonatedUser.trim();
    if (trimmedUser.isEmpty()) {
      throw new UnauthorizedException("Impersonated user must not be blank");
    }
    if (securityOrInternalAuthEnabled && proxyRequireCredential) {
      throw new UnauthorizedException(
          "Cross-user impersonation is not supported when proxy authentication requires a "
              + "caller credential");
    }
    if (!securityOrInternalAuthEnabled) {
      return null;
    }
    if (!tokenManager.isRunning()) {
      throw new IllegalStateException(
          "TokenManager is not running; cannot mint impersonation credential");
    }

    long now = System.currentTimeMillis();
    UserIdentity identity = new UserIdentity(
        trimmedUser,
        UserIdentity.IdentifierType.EXTERNAL,
        Collections.emptyList(),
        now,
        now + IMPERSONATION_TOKEN_TTL_MS);
    String encoded;
    try {
      AccessToken token = tokenManager.signIdentifier(identity);
      encoded = Base64.getEncoder().encodeToString(accessTokenCodec.encode(token));
    } catch (IOException | RuntimeException e) {
      throw new IOException("Unable to mint impersonation authorization credential", e);
    }

    if (cipherService.isEncryptionEnabled()) {
      try {
        return cipherService.wrapExternalCredential(trimmedUser, encoded,
            IMPERSONATION_TOKEN_TTL_MS);
      } catch (RuntimeException e) {
        throw new IOException("Unable to encrypt impersonation authorization credential", e);
      }
    }
    return new Credential(encoded, Credential.CredentialType.EXTERNAL);
  }
}
