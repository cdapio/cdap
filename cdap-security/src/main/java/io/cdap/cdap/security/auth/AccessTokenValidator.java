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
import com.google.common.util.concurrent.Service;
import com.google.inject.Inject;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.service.Services;
import java.io.IOException;
import java.util.Base64;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * This class validates the accessToken and returns the different states of accessToken validation.
 */
public class AccessTokenValidator extends AbstractIdleService implements TokenValidator {

  private static final Logger LOG = LoggerFactory.getLogger(AccessTokenValidator.class);
  private final TokenManager tokenManager;
  private final Codec<AccessToken> accessTokenCodec;
  private volatile boolean startedTokenManager;

  @Inject
  public AccessTokenValidator(TokenManager tokenManager, Codec<AccessToken> accessTokenCodec) {
    this.tokenManager = tokenManager;
    this.accessTokenCodec = accessTokenCodec;
  }

  @Override
  protected void startUp() throws Exception {
    LOG.info("Starting up AccessTokenValidator service");
    if (tokenManager.state() == Service.State.NEW) {
      Services.startAndWait(tokenManager);
      startedTokenManager = true;
    }
  }

  @Override
  protected void shutDown() throws Exception {
    LOG.info("Shutting down AccessTokenValidator service");
    if (startedTokenManager) {
      Services.stopAndWait(tokenManager);
      startedTokenManager = false;
    }
  }

  @Override
  public TokenState validate(String token) {
    if (token == null || token.isEmpty()) {
      LOG.debug("Token is missing");
      return TokenState.MISSING;
    }

    try {
      byte[] decodedToken = Base64.getDecoder().decode(token);
      AccessToken accessToken = accessTokenCodec.decode(decodedToken);
      tokenManager.validateSecret(accessToken);
      return TokenState.VALID;
    } catch (IllegalArgumentException e) {
      LOG.debug("Malformed Base64 access token: {}", e.getMessage());
      return TokenState.INVALID;
    } catch (IOException ioe) {
      LOG.debug("Unknown Schema version for Access Token: {}", ioe.getMessage());
      return TokenState.INVALID;
    } catch (InvalidTokenException ite) {
      LOG.debug("Access token validation failed with state {}: {}",
          ite.getReason(), ite.getMessage());
      return ite.getReason();
    }
  }
}
