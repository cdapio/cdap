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

package io.cdap.cdap.security.auth.context;

import com.google.inject.Inject;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.impersonation.SecurityUtil;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.authentication.util.KerberosName;

/**
 * Shared injectable component resolving the local CDAP system service short identity (handling
 * Kerberos master principals and guarding against the reserved {@code "runtime"} identity) and
 * minting HMAC-signed internal {@link AccessToken} credentials via {@link TokenManager}.
 */
public final class SystemInternalTokenIssuer {

  private final CConfiguration cConf;
  private final Codec<AccessToken> accessTokenCodec;
  private final TokenManager tokenManager;

  /**
   * Creates a {@link SystemInternalTokenIssuer}.
   *
   * @param cConf cluster configuration
   * @param accessTokenCodec exposed access-token codec
   * @param tokenManager token manager for signing access tokens
   */
  @Inject
  public SystemInternalTokenIssuer(CConfiguration cConf, Codec<AccessToken> accessTokenCodec,
      TokenManager tokenManager) {
    this.cConf = Objects.requireNonNull(cConf, "cConf");
    this.accessTokenCodec = Objects.requireNonNull(accessTokenCodec, "accessTokenCodec");
    this.tokenManager = Objects.requireNonNull(tokenManager, "tokenManager");
  }

  /**
   * Resolves the local CDAP system service short username, translating the configured Kerberos
   * master principal when Kerberos security is active and falling back to the current OS user.
   * Rejects the reserved {@link Constants.Security.Authentication#RUNTIME_IDENTITY} username.
   *
   * @return resolved system short username
   * @throws UncheckedIOException if the current user or Kerberos short name cannot be resolved
   * @throws IllegalStateException if the resolved identity is blank or equals {@code "runtime"}
   */
  public String resolveSystemUserId() {
    String systemUser;
    try {
      if (SecurityUtil.isKerberosEnabled(cConf) && UserGroupInformation.isSecurityEnabled()) {
        systemUser = new KerberosName(SecurityUtil.getMasterPrincipal(cConf)).getShortName();
      } else {
        systemUser = UserGroupInformation.getCurrentUser().getShortUserName();
      }
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to resolve CDAP system service identity", e);
    }
    if (systemUser == null || systemUser.trim().isEmpty()) {
      throw new IllegalStateException("Resolved CDAP system service identity is empty");
    }
    if (Constants.Security.Authentication.RUNTIME_IDENTITY.equals(systemUser)) {
      throw new IllegalStateException(
          "Master OS user cannot be named '"
              + Constants.Security.Authentication.RUNTIME_IDENTITY + "'");
    }
    return systemUser;
  }

  /**
   * Mints a signed {@link UserIdentity.IdentifierType#INTERNAL} {@link Principal} for the resolved
   * local system service identity with the specified lifetime.
   *
   * @param ttlMs positive token lifetime in milliseconds
   * @return system {@link Principal} carrying a signed {@code INTERNAL} credential
   */
  public Principal mintSystemPrincipal(long ttlMs) {
    String systemUser = resolveSystemUserId();
    String encodedToken = encodeSignedToken(
        systemUser, UserIdentity.IdentifierType.INTERNAL, Collections.emptyList(), ttlMs);
    Credential credential = new Credential(encodedToken, Credential.CredentialType.INTERNAL);
    return new Principal(systemUser, Principal.PrincipalType.USER, credential);
  }

  /**
   * Signs and Base64-encodes an {@link AccessToken} for {@code username}, {@code identifierType},
   * and {@code groups} with the specified positive lifetime.
   *
   * @param username token subject username
   * @param identifierType token identifier type
   * @param groups structured claims / groups list
   * @param ttlMs positive token lifetime in milliseconds
   * @return Base64-encoded signed {@link AccessToken}
   */
  public String encodeSignedToken(String username, UserIdentity.IdentifierType identifierType,
      List<String> groups, long ttlMs) {
    Objects.requireNonNull(username, "username");
    Objects.requireNonNull(identifierType, "identifierType");
    Objects.requireNonNull(groups, "groups");
    if (ttlMs <= 0L) {
      throw new IllegalArgumentException("Token TTL must be positive: " + ttlMs);
    }
    long now = System.currentTimeMillis();
    if (now > Long.MAX_VALUE - ttlMs) {
      throw new IllegalArgumentException("Token TTL overflows expiration timestamp: " + ttlMs);
    }
    UserIdentity identity = new UserIdentity(username, identifierType, groups, now, now + ttlMs);
    AccessToken signed = tokenManager.signIdentifier(identity);
    try {
      return Base64.getEncoder().encodeToString(accessTokenCodec.encode(signed));
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to encode signed internal access token", e);
    }
  }
}
