/*
 * Copyright © 2021-2026 Cask Data, Inc.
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

import com.google.common.base.Throwables;
import com.google.inject.Inject;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.http.DefaultCallerIdentityAccessor;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.security.auth.CallerIdentityAccessor;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import java.io.IOException;
import java.util.Base64;
import java.util.Collections;
import java.util.Objects;
import java.util.Optional;
import org.apache.hadoop.security.UserGroupInformation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Authentication context for CDAP master services utilizing internal authentication.
 *
 * <p>On HTTP request threads (detected via {@link CallerIdentityAccessor#isRequestThread()}), this
 * context fails closed instead of silently minting a {@code SYSTEM} token whenever the caller is
 * {@link CallerTrustTier#ANONYMOUS} or lacks verified credentials. Background and startup threads
 * outside an HTTP request mint a fresh signed {@link UserIdentity.IdentifierType#INTERNAL} token
 * for the OS master process user.
 */
public class SystemAuthenticationContext implements AuthenticationContext {

  private static final Logger LOG = LoggerFactory.getLogger(SystemAuthenticationContext.class);

  public static final String SYSTEM_IDENTITY = "system";
  // Default expiration time of 5 minutes.
  private static final long DEFAULT_EXPIRATION = 300000;

  private final Codec<AccessToken> accessTokenCodec;
  private final TokenManager tokenManager;
  private volatile CallerIdentityAccessor callerIdentityAccessor =
      new DefaultCallerIdentityAccessor();

  /**
   * Package-private Guice constructor injecting the exposed {@code Codec<AccessToken>} and
   * {@link TokenManager}.
   *
   * @param accessTokenCodec exposed access-token codec
   * @param tokenManager token manager for signing {@code INTERNAL} tokens
   */
  @Inject
  SystemAuthenticationContext(Codec<AccessToken> accessTokenCodec, TokenManager tokenManager) {
    this.accessTokenCodec = Objects.requireNonNull(accessTokenCodec, "accessTokenCodec");
    this.tokenManager = Objects.requireNonNull(tokenManager, "tokenManager");
  }

  /**
   * Optionally injects {@link CallerIdentityAccessor} when bound by {@code HttpServerSecurityModule}.
   *
   * @param callerIdentityAccessor request-thread verified caller accessor
   */
  @Inject(optional = true)
  void setCallerIdentityAccessor(CallerIdentityAccessor callerIdentityAccessor) {
    if (callerIdentityAccessor != null) {
      this.callerIdentityAccessor = callerIdentityAccessor;
    }
  }

  @Override
  public Principal getPrincipal() {
    if (callerIdentityAccessor.isRequestThread()) {
      Optional<VerifiedCaller> verifiedCaller = callerIdentityAccessor.getVerifiedCaller();
      if (verifiedCaller.isPresent()
          && verifiedCaller.get().getTrustTier() == CallerTrustTier.ANONYMOUS) {
        throw new IllegalStateException(
            "Cannot derive SYSTEM identity on an ANONYMOUS HTTP request thread");
      }
      String requestUserId = SecurityRequestContext.getUserId();
      Credential requestCredential = SecurityRequestContext.getUserCredential();
      if (requestUserId == null || requestCredential == null) {
        throw new IllegalStateException(
            "Missing verified caller identity or credential on HTTP request thread");
      }
      return new Principal(requestUserId, Principal.PrincipalType.USER, requestCredential);
    }

    String userId = SecurityRequestContext.getUserId();
    Credential userCredential = SecurityRequestContext.getUserCredential();
    if (userId != null && userCredential != null) {
      return new Principal(userId, Principal.PrincipalType.USER, userCredential);
    } else if (userId != null && userCredential == null) {
      LOG.warn("Unexpected SecurityRequestContext state, userId = {} while userCredential = NULL",
          userId);
    } else if (userId == null && userCredential != null) {
      LOG.warn("Unexpected SecurityRequestContext state, userId = NULL while userCredential = {}",
          userCredential);
    }

    try {
      userId = UserGroupInformation.getCurrentUser().getShortUserName();
    } catch (IOException e) {
      throw Throwables.propagate(e);
    }
    if (Constants.Security.Authentication.RUNTIME_IDENTITY.equals(userId)) {
      throw new IllegalStateException(
          "Master OS user cannot be named '" + Constants.Security.Authentication.RUNTIME_IDENTITY
              + "'");
    }
    long currentTimestamp = System.currentTimeMillis();
    UserIdentity identity = new UserIdentity(userId, UserIdentity.IdentifierType.INTERNAL,
        Collections.emptyList(), currentTimestamp,
        currentTimestamp + DEFAULT_EXPIRATION);
    AccessToken accessToken = tokenManager.signIdentifier(identity);
    try {
      String encodedAccessToken = Base64.getEncoder()
          .encodeToString(accessTokenCodec.encode(accessToken));
      Credential credential = new Credential(encodedAccessToken,
          Credential.CredentialType.INTERNAL);
      return new Principal(userId, Principal.PrincipalType.USER, credential);
    } catch (IOException e) {
      throw new RuntimeException("Unexpected failure while creating internal system identity", e);
    }
  }
}
