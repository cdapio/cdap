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

package io.cdap.cdap.gateway.handlers;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.security.AuditDetail;
import io.cdap.cdap.common.security.AuditPolicy;
import io.cdap.cdap.internal.app.runtime.monitor.RuntimeCallbackAllowlistStore;
import io.cdap.cdap.proto.id.InstanceId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.AccessTokenCodec;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.util.Base64;
import javax.annotation.Nullable;
import javax.ws.rs.GET;
import javax.ws.rs.PUT;
import javax.ws.rs.Path;

/**
 * HTTP handler for reading and replacing extra runtime callback allowlist rules.
 */
@Singleton
@Path(Constants.Gateway.API_VERSION_3)
public class RuntimeCallbackAllowlistHttpHandler extends AbstractHttpHandler {

  static final String ALLOWLIST_EXTRA_PATH = "/runtime/allowlist/extra";

  private final RuntimeCallbackAllowlistStore allowlistStore;
  private final AccessEnforcer accessEnforcer;
  private final AuthenticationContext authenticationContext;
  private final AccessTokenCodec accessTokenCodec;

  @Inject
  RuntimeCallbackAllowlistHttpHandler(RuntimeCallbackAllowlistStore allowlistStore,
      AccessEnforcer accessEnforcer,
      AuthenticationContext authenticationContext,
      AccessTokenCodec accessTokenCodec) {
    this.allowlistStore = allowlistStore;
    this.accessEnforcer = accessEnforcer;
    this.authenticationContext = authenticationContext;
    this.accessTokenCodec = accessTokenCodec;
  }

  /**
   * Returns the configured extra runtime callback allowlist rules as a JSON array.
   *
   * <p>Enforces {@link StandardPermission#GET} on {@link InstanceId#SELF} and always rejects a
   * missing principal or the {@code runtime} identity with HTTP 403
   * ({@link UnauthorizedException}).
   */
  @GET
  @Path(ALLOWLIST_EXTRA_PATH)
  public void getExtraRules(HttpRequest request, HttpResponder responder) {
    Principal principal = authenticationContext.getPrincipal();
    rejectRuntimeIdentity(principal);
    accessEnforcer.enforce(InstanceId.SELF, principal, StandardPermission.GET);
    responder.sendJson(HttpResponseStatus.OK, allowlistStore.getRulesJson());
  }

  /**
   * Validates and replaces the extra runtime callback allowlist rules.
   *
   * <p>Enforces {@link StandardPermission#UPDATE} on {@link InstanceId#SELF} and always rejects a
   * missing principal or the {@code runtime} identity with HTTP 403
   * ({@link UnauthorizedException}). Rejects request bodies larger than
   * {@value RuntimeCallbackAllowlistStore#MAX_EXTRA_RULES_BODY_BYTES} bytes or containing more
   * than the maximum permitted number of rules.
   *
   * @throws BadRequestException if the request body exceeds the size limit, is not a valid JSON
   *     array of allowlist rules, or exceeds the maximum number of rules
   */
  @PUT
  @Path(ALLOWLIST_EXTRA_PATH)
  @AuditPolicy(AuditDetail.REQUEST_BODY)
  public void putExtraRules(FullHttpRequest request, HttpResponder responder)
      throws BadRequestException {
    Principal principal = authenticationContext.getPrincipal();
    rejectRuntimeIdentity(principal);
    accessEnforcer.enforce(InstanceId.SELF, principal, StandardPermission.UPDATE);
    try {
      allowlistStore.replaceRules(request.content());
    } catch (IllegalArgumentException e) {
      throw new BadRequestException(e.getMessage(), e);
    }
    responder.sendStatus(HttpResponseStatus.OK);
  }

  /**
   * Defense-in-depth guard running before {@code accessEnforcer.enforce(...)} to reject missing
   * principals, callers named {@code runtime}, legacy {@code INTERNAL} tokens with username
   * {@code runtime}, and run-bound {@link UserIdentity.IdentifierType#RUNTIME} tokens even if the
   * principal name differs or enforcement is invoked outside the HTTP authorization channel
   * handler.
   */
  private void rejectRuntimeIdentity(@Nullable Principal principal) {
    if (principal == null) {
      throw new UnauthorizedException("Missing caller principal");
    }
    rejectIfRuntimeIdentity(principal.getName());
    Credential credential = principal.getFullCredential();
    if (credential == null || credential.getType() != Credential.CredentialType.INTERNAL) {
      return;
    }
    UserIdentity identifier = decodeInternalTokenIdentity(credential);
    if (identifier.getIdentifierType() == UserIdentity.IdentifierType.RUNTIME) {
      throw new UnauthorizedException("Runtime identity is not allowed to access this endpoint");
    }
    rejectIfRuntimeIdentity(identifier.getUsername());
  }

  /**
   * Decodes an internal {@link Credential} into its {@link UserIdentity}, failing closed on
   * malformed Base64, unreadable token bytes, or missing identifiers.
   */
  private UserIdentity decodeInternalTokenIdentity(Credential credential) {
    AccessToken token;
    try {
      token = accessTokenCodec.decode(Base64.getDecoder().decode(credential.getValue()));
    } catch (IOException | RuntimeException e) {
      throw new UnauthorizedException("Invalid internal credential", e);
    }
    if (token.getIdentifier() == null) {
      throw new UnauthorizedException("Invalid internal credential: missing token identifier");
    }
    return token.getIdentifier();
  }

  private static void rejectIfRuntimeIdentity(@Nullable String identity) {
    if (Constants.Security.Authentication.RUNTIME_IDENTITY.equals(identity)) {
      throw new UnauthorizedException("Runtime identity is not allowed to access this endpoint");
    }
  }
}
