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

package io.cdap.cdap.security.store;

import com.google.gson.Gson;
import com.google.inject.Inject;
import io.cdap.cdap.api.security.store.SecureStore;
import io.cdap.cdap.api.security.store.SecureStoreManager;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.EndpointAuth;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.SecureKeyId;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.util.Objects;
import javax.ws.rs.GET;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import javax.ws.rs.QueryParam;

/**
 * Exposes Internal REST APIs for {@link SecureStore} and {@link SecureStoreManager}.
 */
@Path(Constants.Gateway.INTERNAL_API_VERSION_3 + "/namespaces/{namespace-id}/securekeys")
public class SecureStoreInternalHandler extends AbstractHttpHandler {

  private static final Gson GSON = new Gson();

  private final SecureStore secureStore;
  private final SecureStoreManager secureStoreManager;
  private final AccessEnforcer accessEnforcer;
  private final AuthenticationContext authenticationContext;

  /**
   * Constructs a {@link SecureStoreInternalHandler}.
   *
   * @param secureStore secure store reader
   * @param secureStoreManager secure store lease manager
   * @param accessEnforcer RBAC enforcer authorizing secure store info and lease operations
   * @param authenticationContext caller authentication context
   */
  @Inject
  public SecureStoreInternalHandler(SecureStore secureStore, SecureStoreManager secureStoreManager,
      AccessEnforcer accessEnforcer, AuthenticationContext authenticationContext) {
    this.secureStore = Objects.requireNonNull(secureStore, "secureStore");
    this.secureStoreManager = Objects.requireNonNull(secureStoreManager, "secureStoreManager");
    this.accessEnforcer = Objects.requireNonNull(accessEnforcer, "accessEnforcer");
    this.authenticationContext = Objects.requireNonNull(authenticationContext,
        "authenticationContext");
  }

  /**
   * Returns secure store capability information after enforcing {@link StandardPermission#GET} on
   * the requested namespace.
   */
  @Path("/storeInfo")
  @GET
  @EndpointAuth(
      tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER})
  public void getStoreInfo(HttpRequest httpRequest, HttpResponder httpResponder,
      @PathParam("namespace-id") String namespace) throws Exception {
    NamespaceId namespaceId;
    try {
      namespaceId = new NamespaceId(namespace);
    } catch (IllegalArgumentException e) {
      throw new BadRequestException("Invalid namespace: " + namespace, e);
    }
    accessEnforcer.enforce(namespaceId, authenticationContext.getPrincipal(),
        StandardPermission.GET);
    httpResponder.sendJson(HttpResponseStatus.OK, GSON.toJson(secureStore.getStoreInfo()));
  }

  /**
   * Acquires a lease on a secure key after enforcing {@link StandardPermission#UPDATE} on the key.
   */
  @Path("/{key-name}/acquireLease")
  @POST
  @EndpointAuth(
      tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER})
  public void acquireLease(HttpRequest httpRequest, HttpResponder httpResponder,
      @PathParam("namespace-id") String namespace,
      @PathParam("key-name") String name,
      @QueryParam("timeoutMs") long timeoutMs,
      @QueryParam("leaseHolder") String leaseHolder) throws Exception {
    SecureKeyId secureKeyId = parseSecureKeyId(namespace, name);
    accessEnforcer.enforce(secureKeyId, authenticationContext.getPrincipal(),
        StandardPermission.UPDATE);
    boolean acquired = secureStoreManager.acquireLease(namespace, name, timeoutMs, leaseHolder);
    httpResponder.sendJson(HttpResponseStatus.OK, GSON.toJson(acquired));
  }

  /**
   * Releases a lease on a secure key after enforcing {@link StandardPermission#UPDATE} on the key.
   */
  @Path("/{key-name}/releaseLease")
  @POST
  @EndpointAuth(
      tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER})
  public void releaseLease(HttpRequest httpRequest, HttpResponder httpResponder,
      @PathParam("namespace-id") String namespace,
      @PathParam("key-name") String name,
      @QueryParam("leaseHolder") String leaseHolder) throws Exception {
    SecureKeyId secureKeyId = parseSecureKeyId(namespace, name);
    accessEnforcer.enforce(secureKeyId, authenticationContext.getPrincipal(),
        StandardPermission.UPDATE);
    boolean released = secureStoreManager.releaseLease(namespace, name, leaseHolder);
    httpResponder.sendJson(HttpResponseStatus.OK, GSON.toJson(released));
  }

  /**
   * Builds a {@link SecureKeyId} while translating malformed identifier inputs into HTTP 400.
   */
  private SecureKeyId parseSecureKeyId(String namespace, String name) throws BadRequestException {
    try {
      return new SecureKeyId(namespace, name);
    } catch (IllegalArgumentException e) {
      throw new BadRequestException("Invalid secure key identifier: " + e.getMessage(), e);
    }
  }
}
