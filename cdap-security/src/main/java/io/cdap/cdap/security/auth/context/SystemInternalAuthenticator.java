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

import com.google.common.base.Throwables;
import com.google.inject.Inject;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.internal.remote.InternalAuthenticator;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import java.io.IOException;
import java.util.Base64;
import java.util.Collections;
import java.util.Objects;
import java.util.function.BiConsumer;
import org.apache.hadoop.security.UserGroupInformation;

/**
 * Master-service {@link InternalAuthenticator} that always signs a fresh
 * {@link UserIdentity.IdentifierType#INTERNAL} token for the current master process user without
 * ever reading or propagating end-user {@code SecurityRequestContext} state.
 */
final class SystemInternalAuthenticator implements InternalAuthenticator {

  private static final long TOKEN_TTL_MS = 5L * 60L * 1000L;

  private final Codec<AccessToken> accessTokenCodec;
  private final TokenManager tokenManager;

  /**
   * Package-private Guice constructor injecting the exposed {@code Codec<AccessToken>} interface.
   *
   * @param accessTokenCodec exposed access token codec
   * @param tokenManager token manager signing internal tokens
   */
  @Inject
  SystemInternalAuthenticator(Codec<AccessToken> accessTokenCodec, TokenManager tokenManager) {
    this.accessTokenCodec = Objects.requireNonNull(accessTokenCodec, "accessTokenCodec");
    this.tokenManager = Objects.requireNonNull(tokenManager, "tokenManager");
  }

  @Override
  public void applyInternalAuthenticationHeaders(BiConsumer<String, String> setHeader) {
    String systemUser;
    try {
      systemUser = UserGroupInformation.getCurrentUser().getShortUserName();
    } catch (IOException e) {
      throw Throwables.propagate(e);
    }

    long now = System.currentTimeMillis();
    UserIdentity identity = new UserIdentity(systemUser, UserIdentity.IdentifierType.INTERNAL,
        Collections.emptyList(), now, now + TOKEN_TTL_MS);
    AccessToken signed = tokenManager.signIdentifier(identity);
    String encodedToken;
    try {
      encodedToken = Base64.getEncoder().encodeToString(accessTokenCodec.encode(signed));
    } catch (IOException e) {
      throw new RuntimeException("Failed to encode internal system authentication token", e);
    }

    setHeader.accept(Constants.Security.Headers.USER_ID, systemUser);
    setHeader.accept(Constants.Security.Headers.RUNTIME_TOKEN,
        Credential.CredentialType.INTERNAL.getQualifiedName() + " " + encodedToken);
  }
}
