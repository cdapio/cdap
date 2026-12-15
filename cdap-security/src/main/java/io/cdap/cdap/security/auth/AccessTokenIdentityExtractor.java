/*
 * Copyright © 2014-2021 Cask Data, Inc.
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
import io.cdap.cdap.common.io.Codec;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpRequest;
import java.io.IOException;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The AccessTokenIdentityExtractor attempts to extract an {@link AccessToken} included in the
 * Authorization header, validate it, then transform it into a {@link UserIdentityPair}.
 */
public class AccessTokenIdentityExtractor implements UserIdentityExtractor {

  public static final String NAME = "AccessTokenIdentityExtractor";

  private static final Logger LOG = LoggerFactory.getLogger(AccessTokenIdentityExtractor.class);

  private final TokenValidator tokenValidator;
  private final Codec<AccessToken> accessTokenCodec;

  @Inject
  public AccessTokenIdentityExtractor(TokenValidator tokenValidator,
      Codec<AccessToken> accessTokenCodec) {
    this.tokenValidator = Objects.requireNonNull(tokenValidator, "tokenValidator");
    this.accessTokenCodec = Objects.requireNonNull(accessTokenCodec, "accessTokenCodec");
  }

  /**
   * Extracts a {@link UserIdentityPair} from an HTTP request by validating its {@link AccessToken}
   * in the Authorization header. The access token is an instance of {@link AccessToken} which is
   * base64-serialized.
   *
   * @param request The HTTP Request to extract the user identity from
   * @return the user identity backed by an access token
   * @throws UserIdentityExtractionException on identity extraction failure
   */
  @Override
  public UserIdentityExtractionResponse extract(HttpRequest request)
      throws UserIdentityExtractionException {
    List<String> authHeaders = request.headers().getAll(HttpHeaderNames.AUTHORIZATION);
    if (authHeaders.size() > 1) {
      return new UserIdentityExtractionResponse(UserIdentityExtractionState.ERROR_INVALID_TOKEN,
          "Duplicate authorization header");
    }
    String auth = authHeaders.isEmpty() ? null : authHeaders.get(0);
    String accessToken = null;
    if (auth != null) {
      String trimmed = auth.trim();
      int idx = trimmed.indexOf(' ');
      if (idx < 0) {
        return new UserIdentityExtractionResponse(
            UserIdentityExtractionState.ERROR_MISSING_CREDENTIAL,
            "No access token found");
      }

      accessToken = trimmed.substring(idx + 1).trim();
    }
    if (accessToken == null || accessToken.isEmpty()) {
      return new UserIdentityExtractionResponse(
          UserIdentityExtractionState.ERROR_MISSING_CREDENTIAL,
          "No access token found");
    }

    AccessToken accessTokenObj;
    if (tokenValidator instanceof AccessTokenValidator) {
      AccessTokenValidator.ValidatedToken validated =
          ((AccessTokenValidator) tokenValidator).validateAndDecode(accessToken);
      if (!validated.getState().isValid() || validated.getAccessToken() == null) {
        return new UserIdentityExtractionResponse(UserIdentityExtractionState.ERROR_INVALID_TOKEN,
            "Invalid access token");
      }
      accessTokenObj = validated.getAccessToken();
    } else {
      TokenState state = tokenValidator.validate(accessToken);
      if (!state.isValid()) {
        return new UserIdentityExtractionResponse(UserIdentityExtractionState.ERROR_INVALID_TOKEN,
            "Invalid access token");
      }
      try {
        byte[] decodedAccessToken = Base64.getDecoder().decode(accessToken);
        accessTokenObj = accessTokenCodec.decode(decodedAccessToken);
      } catch (IOException | IllegalArgumentException e) {
        LOG.debug("Failed to decode validated access token: {}", e.getMessage());
        return new UserIdentityExtractionResponse(UserIdentityExtractionState.ERROR_INVALID_TOKEN,
            "Invalid access token");
      }
    }

    UserIdentity userIdentityObj = accessTokenObj.getIdentifier();
    if (userIdentityObj == null
        || userIdentityObj.getIdentifierType() != UserIdentity.IdentifierType.EXTERNAL) {
      LOG.debug("Rejected non-EXTERNAL token type {} at MANAGED edge",
          userIdentityObj == null ? null : userIdentityObj.getIdentifierType());
      return new UserIdentityExtractionResponse(UserIdentityExtractionState.ERROR_INVALID_TOKEN,
          "Invalid access token type");
    }
    String username = userIdentityObj.getUsername();
    if (username == null || username.trim().isEmpty()) {
      LOG.debug("Rejected EXTERNAL access token with blank username at MANAGED edge");
      return new UserIdentityExtractionResponse(UserIdentityExtractionState.ERROR_INVALID_TOKEN,
          "Invalid access token username");
    }
    UserIdentityPair pair = new UserIdentityPair(accessToken, userIdentityObj);
    return new UserIdentityExtractionResponse(pair);
  }
}
