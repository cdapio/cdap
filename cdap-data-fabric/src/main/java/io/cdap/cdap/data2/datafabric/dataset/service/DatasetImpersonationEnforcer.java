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

package io.cdap.cdap.data2.datafabric.dataset.service;

import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.InternalCallAuthorizer;
import io.cdap.cdap.proto.element.EntityType;
import io.cdap.cdap.proto.id.EntityId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Permission;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.cdap.security.spi.encryption.CipherException;
import io.netty.handler.codec.http.HttpRequest;
import java.io.IOException;
import java.util.Base64;
import java.util.Collections;
import java.util.Objects;
import javax.annotation.Nullable;

/**
 * Enforces {@code SYSTEM}-only admission AND target-user RBAC whenever an internal DatasetService
 * call carries {@link Constants.Security.Headers#IMPERSONATION_USER} (used by
 * {@code AuthorizationUtil.authorizeAs}).
 */
final class DatasetImpersonationEnforcer {

  private static final long IMPERSONATION_TOKEN_TTL_MS = 60_000L;

  private final InternalCallAuthorizer internalCallAuthorizer;
  private final AccessEnforcer accessEnforcer;
  @Nullable
  private volatile TokenManager tokenManager;
  @Nullable
  private volatile Codec<AccessToken> accessTokenCodec;
  @Nullable
  private volatile CredentialCipherService cipherService;

  /**
   * Creates a {@link DatasetImpersonationEnforcer}.
   *
   * @param internalCallAuthorizer authorizer verifying the hop originated from {@code SYSTEM}
   * @param accessEnforcer enforcer authorizing the impersonated user principal
   */
  DatasetImpersonationEnforcer(InternalCallAuthorizer internalCallAuthorizer,
      AccessEnforcer accessEnforcer) {
    this.internalCallAuthorizer = Objects.requireNonNull(internalCallAuthorizer,
        "internalCallAuthorizer");
    this.accessEnforcer = Objects.requireNonNull(accessEnforcer, "accessEnforcer");
  }

  /**
   * Configures optional token signing components used in master services to present the
   * impersonated user as an HMAC-verified {@code EXTERNAL} principal to {@link AccessEnforcer}.
   *
   * @param tokenManager optional token manager
   * @param accessTokenCodec optional exposed access token codec
   */
  void setTokenSigner(@Nullable TokenManager tokenManager,
      @Nullable Codec<AccessToken> accessTokenCodec) {
    this.tokenManager = tokenManager;
    this.accessTokenCodec = accessTokenCodec;
  }

  /**
   * Configures an optional {@link CredentialCipherService} used to wrap short-lived impersonation
   * {@code EXTERNAL} tokens in Layer-1 user-bound AEAD encryption when encryption is enabled
   * (e.g., {@code PROXY} mode with {@code proxy.require.credential=true}).
   *
   * @param cipherService optional credential cipher service
   */
  void setCipherService(@Nullable CredentialCipherService cipherService) {
    this.cipherService = cipherService;
  }

  /**
   * If {@code request} carries {@link Constants.Security.Headers#IMPERSONATION_USER}, verifies the
   * caller is {@link CallerTrustTier#SYSTEM} and enforces {@code permission} on {@code entityId}
   * for the impersonated user principal.
   *
   * @param request inbound HTTP request
   * @param entityId target entity
   * @param permission required permission
   * @throws Exception if the caller is not {@code SYSTEM} or the impersonated user lacks access
   */
  void enforceIfImpersonating(HttpRequest request, EntityId entityId, Permission permission)
      throws Exception {
    Principal impersonated = resolveImpersonatedPrincipal(request);
    if (impersonated == null) {
      return;
    }
    accessEnforcer.enforce(entityId, impersonated, permission);
  }

  /**
   * If {@code request} carries {@link Constants.Security.Headers#IMPERSONATION_USER}, verifies the
   * caller is {@link CallerTrustTier#SYSTEM} and enforces {@code permission} on {@code parentId}
   * for {@code childType} on behalf of the impersonated user principal.
   *
   * @param request inbound HTTP request
   * @param childType target child entity type
   * @param parentId target parent entity
   * @param permission required permission
   * @throws Exception if the caller is not {@code SYSTEM} or the impersonated user lacks access
   */
  void enforceOnParentIfImpersonating(HttpRequest request, EntityType childType, EntityId parentId,
      Permission permission) throws Exception {
    Principal impersonated = resolveImpersonatedPrincipal(request);
    if (impersonated == null) {
      return;
    }
    accessEnforcer.enforceOnParent(childType, parentId, impersonated, permission);
  }

  /**
   * Validates the {@code X-CDAP-Impersonation-User} header and constructs the subject
   * {@link Principal} to authorize, or returns {@code null} when the header is absent.
   */
  @Nullable
  private Principal resolveImpersonatedPrincipal(HttpRequest request) throws Exception {
    if (!request.headers().contains(Constants.Security.Headers.IMPERSONATION_USER)) {
      return null;
    }
    internalCallAuthorizer.requireTier(CallerTrustTier.SYSTEM);
    String rawUser = request.headers().get(Constants.Security.Headers.IMPERSONATION_USER);
    String impersonatedUser = rawUser == null ? "" : rawUser.trim();
    if (impersonatedUser.isEmpty()) {
      throw new UnauthorizedException("Forbidden");
    }

    TokenManager manager = this.tokenManager;
    Codec<AccessToken> codec = this.accessTokenCodec;
    if (manager != null && codec != null && manager.isRunning()) {
      long now = System.currentTimeMillis();
      UserIdentity identity = new UserIdentity(
          impersonatedUser,
          UserIdentity.IdentifierType.EXTERNAL,
          Collections.emptyList(),
          now,
          now + IMPERSONATION_TOKEN_TTL_MS);
      String encoded;
      try {
        AccessToken token = manager.signIdentifier(identity);
        encoded = Base64.getEncoder().encodeToString(codec.encode(token));
      } catch (IOException e) {
        throw new UnauthorizedException("Unable to mint impersonation authorization credential");
      }
      CredentialCipherService cipher = this.cipherService;
      if (cipher != null && cipher.isEncryptionEnabled()) {
        try {
          Credential encrypted = cipher.wrapExternalCredential(impersonatedUser, encoded);
          return new Principal(impersonatedUser, Principal.PrincipalType.USER, encrypted);
        } catch (CipherException e) {
          throw new UnauthorizedException(
              "Unable to encrypt impersonation authorization credential");
        }
      }
      return new Principal(impersonatedUser, Principal.PrincipalType.USER,
          new Credential(encoded, Credential.CredentialType.EXTERNAL));
    }
    return new Principal(impersonatedUser, Principal.PrincipalType.USER);
  }
}
