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

package io.cdap.cdap.security.authorization;

import com.google.inject.Inject;
import io.cdap.cdap.api.security.AccessException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.proto.element.EntityType;
import io.cdap.cdap.proto.id.EntityId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Permission;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.InvalidTokenException;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import java.io.IOException;
import java.util.Base64;
import java.util.Collections;
import java.util.Set;

/**
 * {@link io.cdap.cdap.security.spi.authorization.AccessEnforcer} validating master-service
 * {@code SYSTEM} callers carrying signed {@link UserIdentity.IdentifierType#INTERNAL} tokens whose
 * username matches {@link Principal#getName()} strictly.
 */
public class InternalAccessEnforcer extends AbstractAccessEnforcer {

  private final TokenManager tokenManager;
  private final Codec<AccessToken> accessTokenCodec;

  /**
   * Package-private Guice constructor injecting {@link TokenManager} and exposed
   * {@code Codec<AccessToken>}.
   *
   * @param cConf cluster configuration
   * @param tokenManager token manager for HMAC/expiry verification
   * @param accessTokenCodec exposed access-token codec
   */
  @Inject
  InternalAccessEnforcer(CConfiguration cConf, TokenManager tokenManager,
      Codec<AccessToken> accessTokenCodec) {
    super(cConf);
    this.tokenManager = tokenManager;
    this.accessTokenCodec = accessTokenCodec;
  }

  @Override
  public void enforce(EntityId entity, Principal principal,
      Set<? extends Permission> permissions) throws AccessException {
    validateAccessTokenAndIdentity(principal.getName(), principal.getFullCredential());
  }

  @Override
  public void enforceOnParent(EntityType entityType, EntityId parentId, Principal principal,
      Permission permission) throws AccessException {
    validateAccessTokenAndIdentity(principal.getName(), principal.getFullCredential());
  }

  @Override
  public Set<? extends EntityId> isVisible(Set<? extends EntityId> entityIds,
      Principal principal) throws AccessException {
    try {
      validateAccessTokenAndIdentity(principal.getName(), principal.getFullCredential());
      return entityIds;
    } catch (AccessException e) {
      return Collections.emptySet();
    }
  }

  /**
   * Cryptographically verifies that {@code credential} is a non-expired, HMAC-valid
   * {@link UserIdentity.IdentifierType#INTERNAL} token (never legacy {@code "runtime"},
   * {@code RUNTIME}, {@code TASK_WORKER}, {@code PREVIEW_RUNNER}, {@code TASK_DELEGATION}, or
   * {@code EXTERNAL}) whose signed username exactly equals {@code principalName}.
   */
  private void validateAccessTokenAndIdentity(String principalName, Credential credential)
      throws AccessException {
    if (principalName == null || principalName.isEmpty()) {
      throw new UnauthorizedException("Principal name is missing");
    }
    if (credential == null || credential.getValue() == null || credential.getValue().isEmpty()) {
      throw new UnauthorizedException("Internal credential is missing");
    }
    if (credential.getType() != Credential.CredentialType.INTERNAL) {
      throw new UnauthorizedException("Non-internal credential type rejected");
    }

    AccessToken accessToken;
    try {
      byte[] decoded = Base64.getDecoder().decode(credential.getValue());
      accessToken = accessTokenCodec.decode(decoded);
      tokenManager.validateSecret(accessToken);
    } catch (IllegalArgumentException | IOException | InvalidTokenException e) {
      throw new UnauthorizedException(String.format(
          "Internal access token validation failed for principal '%s': %s",
          principalName, e.getMessage()), e);
    }

    UserIdentity userIdentity = accessToken.getIdentifier();
    if (userIdentity == null
        || userIdentity.getIdentifierType() != UserIdentity.IdentifierType.INTERNAL) {
      throw new UnauthorizedException(String.format(
          "Invalid internal access token type for principal '%s'; got '%s', want '%s'",
          principalName,
          userIdentity == null ? null : userIdentity.getIdentifierType(),
          UserIdentity.IdentifierType.INTERNAL));
    }
    if (Constants.Security.Authentication.RUNTIME_IDENTITY.equals(userIdentity.getUsername())) {
      throw new UnauthorizedException("Runtime identity cannot act as SYSTEM");
    }
    if (!principalName.equals(userIdentity.getUsername())) {
      throw new UnauthorizedException(String.format(
          "Internal access token username does not match principal '%s'", principalName));
    }
  }
}
