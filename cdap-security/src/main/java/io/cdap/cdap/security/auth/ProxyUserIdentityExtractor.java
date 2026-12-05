/*
 * Copyright © 2021 Cask Data, Inc.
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

package io.cdap.cdap.security.auth;

import com.google.inject.Inject;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.auth.UserIdentity.IdentifierType;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpRequest;
import java.io.IOException;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Extracts a {@link UserIdentity} in {@code PROXY} authentication mode.
 *
 * <p>Supports two hardened authentication paths:
 * <ul>
 *   <li><b>Path A ({@code Authorization: CDAP-Internal <token>}):</b> cryptographically validates
 *       the signed token via {@link TokenValidator}, requiring
 *       {@code security.internal.auth.enabled=true}, {@link IdentifierType#INTERNAL}, and a
 *       non-blank username other than {@code "runtime"}.</li>
 *   <li><b>Path B (Trusted Proxy External):</b> validates a single non-blank configured proxy
 *       identity header (non-colliding with internal CDAP headers), rejects malformed
 *       {@code Authorization} headers, and enforces
 *       {@code security.authentication.proxy.require.credential} when enabled.</li>
 * </ul>
 */
public class ProxyUserIdentityExtractor implements UserIdentityExtractor {

  private static final Logger LOG = LoggerFactory.getLogger(ProxyUserIdentityExtractor.class);
  public static final String NAME = "ProxyUserIdentityExtractor";

  private static final long EXPIRATION_MILLIS = 1000L * 1000L;

  private final CConfiguration cConf;
  @Nullable
  private final TokenValidator tokenValidator;
  @Nullable
  private final Codec<AccessToken> accessTokenCodec;

  /**
   * Constructs a {@link ProxyUserIdentityExtractor} with full cryptographic validation support for
   * Path A {@code CDAP-Internal} requests.
   *
   * @param cConf cluster configuration
   * @param tokenValidator validator verifying signed {@code CDAP-Internal} tokens
   * @param accessTokenCodec exposed codec decoding validated {@link AccessToken} instances
   */
  @Inject
  public ProxyUserIdentityExtractor(CConfiguration cConf,
      TokenValidator tokenValidator,
      Codec<AccessToken> accessTokenCodec) {
    this.cConf = cConf;
    this.tokenValidator = tokenValidator;
    this.accessTokenCodec = accessTokenCodec;
  }

  /**
   * Extracts the user identity from the HTTP request via Path A ({@code CDAP-Internal}) or Path B
   * (proxy user identity header).
   *
   * @param request the HTTP request to extract the user identity from
   * @return the extraction response
   */
  @Override
  public UserIdentityExtractionResponse extract(HttpRequest request)
      throws UserIdentityExtractionException {
    List<String> authHeaders = request.headers().getAll(HttpHeaderNames.AUTHORIZATION);
    if (authHeaders.size() > 1) {
      return new UserIdentityExtractionResponse(UserIdentityExtractionState.ERROR_INVALID_TOKEN,
          "Duplicate authorization header");
    }

    String rawAuth = authHeaders.isEmpty() ? null : authHeaders.get(0);
    String authScheme = null;
    String authCredential = null;
    if (rawAuth != null) {
      String trimmedAuth = rawAuth.trim();
      int idx = trimmedAuth.indexOf(' ');
      if (idx <= 0) {
        return new UserIdentityExtractionResponse(UserIdentityExtractionState.ERROR_INVALID_TOKEN,
            "Malformed authorization header");
      }
      authScheme = trimmedAuth.substring(0, idx).trim();
      authCredential = trimmedAuth.substring(idx + 1).trim();
      if (authScheme.isEmpty() || authCredential.isEmpty()) {
        return new UserIdentityExtractionResponse(UserIdentityExtractionState.ERROR_INVALID_TOKEN,
            "Malformed authorization header");
      }
    }

    String configuredProxyHeader = cConf.get(Constants.Security.Authentication.PROXY_USER_ID_HEADER);
    String proxyHeader = configuredProxyHeader == null ? null : configuredProxyHeader.trim();

    if (Credential.CREDENTIAL_TYPE_INTERNAL.equalsIgnoreCase(authScheme)) {
      return extractInternalPath(request, authCredential, proxyHeader);
    }

    return extractExternalProxyPath(request, authCredential, proxyHeader);
  }

  /**
   * Path A: cryptographically verifies {@code Authorization: CDAP-Internal <token>}, requiring
   * {@code security.internal.auth.enabled=true}, valid HMAC signature and expiry,
   * {@link IdentifierType#INTERNAL}, non-{@code "runtime"} username, and exact match if the proxy
   * identity header is also present.
   */
  private UserIdentityExtractionResponse extractInternalPath(HttpRequest request,
      String encodedToken, @Nullable String proxyHeader) {
    boolean internalAuthEnabled =
        cConf.getBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, false);
    if (!internalAuthEnabled || tokenValidator == null || accessTokenCodec == null) {
      LOG.debug("Rejected CDAP-Internal request at Router: internal auth disabled or unconfigured");
      return new UserIdentityExtractionResponse(UserIdentityExtractionState.ERROR_INVALID_TOKEN,
          "Internal authentication is not enabled");
    }

    TokenState state = tokenValidator.validate(encodedToken);
    if (!state.isValid()) {
      LOG.debug("Rejected CDAP-Internal token at Router: state={}", state);
      return new UserIdentityExtractionResponse(UserIdentityExtractionState.ERROR_INVALID_TOKEN,
          "Invalid internal token");
    }

    AccessToken accessToken;
    try {
      accessToken = accessTokenCodec.decode(Base64.getDecoder().decode(encodedToken));
    } catch (IOException | IllegalArgumentException e) {
      LOG.debug("Failed to decode validated CDAP-Internal token at Router: {}", e.getMessage());
      return new UserIdentityExtractionResponse(UserIdentityExtractionState.ERROR_INVALID_TOKEN,
          "Invalid internal token");
    }

    UserIdentity tokenIdentity = accessToken.getIdentifier();
    if (tokenIdentity == null || tokenIdentity.getIdentifierType() != IdentifierType.INTERNAL) {
      LOG.debug("Rejected non-INTERNAL token type {} on CDAP-Internal path at Router",
          tokenIdentity == null ? null : tokenIdentity.getIdentifierType());
      return new UserIdentityExtractionResponse(UserIdentityExtractionState.ERROR_INVALID_TOKEN,
          "Invalid internal token type");
    }

    String tokenUsername = tokenIdentity.getUsername();
    if (tokenUsername == null || tokenUsername.trim().isEmpty()
        || Constants.Security.Authentication.RUNTIME_IDENTITY.equals(tokenUsername)) {
      LOG.debug("Rejected reserved or empty username '{}' on CDAP-Internal path at Router",
          tokenUsername);
      return new UserIdentityExtractionResponse(UserIdentityExtractionState.ERROR_INVALID_TOKEN,
          "Invalid internal token identity");
    }

    if (proxyHeader != null && !proxyHeader.isEmpty()
        && !Constants.Security.Headers.RESERVED_INTERNAL_HEADERS.contains(
            proxyHeader.toLowerCase(Locale.ROOT))) {
      List<String> proxyValues = request.headers().getAll(proxyHeader);
      if (proxyValues.size() > 1) {
        return new UserIdentityExtractionResponse(UserIdentityExtractionState.ERROR_INVALID_TOKEN,
            "Duplicate proxy identity header");
      }
      if (proxyValues.size() == 1) {
        String headerUser = proxyValues.get(0).trim();
        if (!tokenUsername.equals(headerUser)) {
          LOG.debug("Rejected CDAP-Internal request: proxy header user '{}' != token user '{}'",
              headerUser, tokenUsername);
          return new UserIdentityExtractionResponse(UserIdentityExtractionState.ERROR_INVALID_TOKEN,
              "Identity header does not match token subject");
        }
      }
    }

    return new UserIdentityExtractionResponse(new UserIdentityPair(encodedToken, tokenIdentity));
  }

  /**
   * Path B: extracts a single non-blank end-user identity from the configured proxy header and
   * enforces {@code security.authentication.proxy.require.credential} when enabled.
   */
  private UserIdentityExtractionResponse extractExternalProxyPath(HttpRequest request,
      @Nullable String userCredential, @Nullable String proxyHeader) {
    if (proxyHeader == null || proxyHeader.isEmpty()) {
      return new UserIdentityExtractionResponse(UserIdentityExtractionState.ERROR_MISSING_IDENTITY,
          "User identity header config missing");
    }
    if (Constants.Security.Headers.RESERVED_INTERNAL_HEADERS
        .contains(proxyHeader.toLowerCase(Locale.ROOT))) {
      return new UserIdentityExtractionResponse(UserIdentityExtractionState.ERROR_MISSING_IDENTITY,
          "User identity header collides with reserved internal header");
    }

    List<String> identityValues = request.headers().getAll(proxyHeader);
    if (identityValues.isEmpty()) {
      return new UserIdentityExtractionResponse(UserIdentityExtractionState.ERROR_MISSING_IDENTITY,
          "No user identity found");
    }
    if (identityValues.size() > 1) {
      return new UserIdentityExtractionResponse(UserIdentityExtractionState.ERROR_INVALID_TOKEN,
          "Duplicate user identity header");
    }

    String userIdentity = identityValues.get(0).trim();
    if (userIdentity.isEmpty()) {
      return new UserIdentityExtractionResponse(UserIdentityExtractionState.ERROR_MISSING_IDENTITY,
          "User identity is blank");
    }

    boolean requireCredential =
        cConf.getBoolean(Constants.Security.Authentication.PROXY_REQUIRE_CREDENTIAL, false);
    if (requireCredential && (userCredential == null || userCredential.isEmpty())) {
      return new UserIdentityExtractionResponse(
          UserIdentityExtractionState.ERROR_MISSING_CREDENTIAL,
          "Authorization credential is required");
    }

    long now = System.currentTimeMillis();
    UserIdentity identity = new UserIdentity(userIdentity, IdentifierType.EXTERNAL,
        new LinkedHashSet<>(), now, now + EXPIRATION_MILLIS);
    LOG.trace("Extracted proxy user identity '{}' and authorization credential length '{}'",
        userIdentity, userCredential == null ? "NULL" : String.valueOf(userCredential.length()));
    return new UserIdentityExtractionResponse(new UserIdentityPair(userCredential, identity));
  }
}
