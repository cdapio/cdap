/*
 * Copyright © 2014 Cask Data, Inc.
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

import com.google.common.util.concurrent.AbstractIdleService;
import com.google.inject.Inject;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.service.Services;
import java.io.IOException;
import java.util.Base64;
import java.util.Objects;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * This class validates the accessToken and returns the different states of accessToken validation.
 */
public class AccessTokenValidator extends AbstractIdleService implements TokenValidator {

  private static final Logger LOG = LoggerFactory.getLogger(AccessTokenValidator.class);
  private final TokenManager tokenManager;
  private final Codec<AccessToken> accessTokenCodec;

  @Inject
  public AccessTokenValidator(TokenManager tokenManager, Codec<AccessToken> accessTokenCodec) {
    this.tokenManager = Objects.requireNonNull(tokenManager, "tokenManager");
    this.accessTokenCodec = Objects.requireNonNull(accessTokenCodec, "accessTokenCodec");
  }

  @Override
  protected void startUp() throws Exception {
    LOG.info("Starting up AccessTokenValidator service");
    // Unconditionally start or await the shared TokenManager so concurrent startups never observe
    // an uninitialized key manager before this validator enters RUNNING.
    Services.startAndWait(tokenManager);
  }

  @Override
  protected void shutDown() throws Exception {
    LOG.info("Shutting down AccessTokenValidator service");
    // Do not stop the shared singleton TokenManager here; its service owner controls shutdown.
  }

  @Override
  public TokenState validate(String token) {
    return validateAndDecode(token).getState();
  }

  /**
   * Decodes and cryptographically validates {@code token} in a single pass so extractors do not
   * Base64- and Avro-decode the same access token twice.
   *
   * @param token Base64-encoded {@link AccessToken}
   * @return validation state together with the decoded {@link AccessToken} when valid
   */
  ValidatedToken validateAndDecode(@Nullable String token) {
    if (token == null || token.isEmpty()) {
      LOG.debug("Token is missing");
      return new ValidatedToken(TokenState.MISSING, null);
    }

    try {
      byte[] decodedToken = Base64.getDecoder().decode(token);
      AccessToken accessToken = accessTokenCodec.decode(decodedToken);
      if (accessToken == null || accessToken.getIdentifier() == null) {
        LOG.debug("Decoded access token or identifier is null");
        return new ValidatedToken(TokenState.INVALID, null);
      }
      tokenManager.validateSecret(accessToken);
      return new ValidatedToken(TokenState.VALID, accessToken);
    } catch (IllegalArgumentException e) {
      LOG.debug("Malformed Base64 access token: {}", e.getMessage());
      return new ValidatedToken(TokenState.INVALID, null);
    } catch (IOException ioe) {
      LOG.debug("Unknown Schema version for Access Token: {}", ioe.getMessage());
      return new ValidatedToken(TokenState.INVALID, null);
    } catch (InvalidTokenException ite) {
      LOG.debug("Access token validation failed with state {}: {}",
          ite.getReason(), ite.getMessage());
      return new ValidatedToken(ite.getReason(), null);
    } catch (RuntimeException e) {
      LOG.debug("Unexpected error validating access token: {}", e.getMessage());
      return new ValidatedToken(TokenState.INVALID, null);
    }
  }

  /**
   * Result of a single-pass access token validation and decode operation.
   */
  static final class ValidatedToken {

    private final TokenState state;
    @Nullable
    private final AccessToken accessToken;

    ValidatedToken(TokenState state, @Nullable AccessToken accessToken) {
      this.state = Objects.requireNonNull(state, "state");
      this.accessToken = accessToken;
    }

    TokenState getState() {
      return state;
    }

    @Nullable
    AccessToken getAccessToken() {
      return accessToken;
    }
  }
}
