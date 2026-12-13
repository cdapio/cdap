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

import com.google.inject.Inject;
import io.cdap.cdap.common.http.DefaultCallerIdentityAccessor;
import io.cdap.cdap.common.security.auth.CallerIdentityAccessor;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.authorization.AuthorizationUtil;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Authentication context for CDAP master services utilizing internal authentication.
 *
 * <p>On HTTP request threads (detected via {@link CallerIdentityAccessor#isRequestThread()}), this
 * context fails closed instead of silently minting a {@code SYSTEM} token whenever the caller is
 * {@link CallerTrustTier#ANONYMOUS} or lacks verified credentials. Background and startup threads
 * outside an HTTP request mint a fresh signed {@link UserIdentity.IdentifierType#INTERNAL} token
 * for the resolved master service user.
 */
public class SystemAuthenticationContext implements AuthenticationContext {

  private static final Logger LOG = LoggerFactory.getLogger(SystemAuthenticationContext.class);

  public static final String SYSTEM_IDENTITY = "system";
  // Default expiration time of 5 minutes.
  private static final long DEFAULT_EXPIRATION = 300000;

  private final SystemInternalTokenIssuer tokenIssuer;
  private volatile CallerIdentityAccessor callerIdentityAccessor =
      new DefaultCallerIdentityAccessor();

  /**
   * Package-private Guice constructor injecting {@link SystemInternalTokenIssuer}.
   *
   * @param tokenIssuer shared system token issuer
   */
  @Inject
  SystemAuthenticationContext(SystemInternalTokenIssuer tokenIssuer) {
    this.tokenIssuer = Objects.requireNonNull(tokenIssuer, "tokenIssuer");
  }

  /**
   * Optionally injects {@link CallerIdentityAccessor} when bound by
   * {@code HttpServerSecurityModule}.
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
      VerifiedCaller verifiedCaller = callerIdentityAccessor.getVerifiedCaller().orElse(null);
      if (verifiedCaller != null
          && verifiedCaller.getTrustTier() == CallerTrustTier.ANONYMOUS) {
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
    } else if (userId != null) {
      if (AuthorizationUtil.isAuthorizingAs(userId)) {
        throw new IllegalStateException(
            "Cannot derive SYSTEM identity while impersonating user '" + userId
                + "' via AuthorizationUtil.authorizeAs");
      }
      LOG.debug("SecurityRequestContext has userId '{}' without credential; using system identity",
          userId);
    } else if (userCredential != null) {
      LOG.debug("SecurityRequestContext has credential without userId; using system identity");
    }

    return tokenIssuer.mintSystemPrincipal(DEFAULT_EXPIRATION);
  }
}
