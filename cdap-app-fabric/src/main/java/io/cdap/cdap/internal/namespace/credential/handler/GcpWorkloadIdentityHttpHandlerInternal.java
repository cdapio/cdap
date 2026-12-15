/*
 * Copyright © 2023 Cask Data, Inc.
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

package io.cdap.cdap.internal.namespace.credential.handler;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.inject.Singleton;
import io.cdap.cdap.common.NotFoundException;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.security.auth.CallerIdentityAccessor;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.EndpointAuth;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.proto.BasicThrowable;
import io.cdap.cdap.proto.codec.BasicThrowableCodec;
import io.cdap.cdap.proto.credential.CredentialProvisioningException;
import io.cdap.cdap.proto.credential.NamespaceCredentialProvider;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpHandler;
import io.cdap.http.HttpResponder;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.util.Objects;
import javax.inject.Inject;
import javax.ws.rs.GET;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import javax.ws.rs.QueryParam;

/**
 * Internal {@link HttpHandler} for credential providers.
 */
@Singleton
@Path(Constants.Gateway.INTERNAL_API_VERSION_3)
public class GcpWorkloadIdentityHttpHandlerInternal extends AbstractHttpHandler {

  private static final Gson GSON = new GsonBuilder().registerTypeAdapter(
      BasicThrowable.class, new BasicThrowableCodec()).create();

  private final NamespaceCredentialProvider credentialProvider;
  private final CallerIdentityAccessor callerIdentityAccessor;

  /**
   * Constructs a {@link GcpWorkloadIdentityHttpHandlerInternal}.
   *
   * @param credentialProvider namespace credential provider service
   * @param callerIdentityAccessor verified caller accessor
   */
  @Inject
  GcpWorkloadIdentityHttpHandlerInternal(NamespaceCredentialProvider credentialProvider,
      CallerIdentityAccessor callerIdentityAccessor) {
    this.credentialProvider = Objects.requireNonNull(credentialProvider, "credentialProvider");
    this.callerIdentityAccessor = Objects.requireNonNull(callerIdentityAccessor,
        "callerIdentityAccessor");
  }

  /**
   * Provisions a credential for a given identity.
   *
   * @param request      The HTTP request.
   * @param responder    The HTTP responder.
   * @param namespace    The namespace of the identity for which to provision a credential.
   * @param scopes       A comma separated list of OAuth scopes requested.
   * @throws CredentialProvisioningException If provisioning fails.
   * @throws IOException                     If transport errors occur.
   * @throws NotFoundException               If the identity or associated profile are not found.
   * @throws UnauthorizedException           If a worker or delegated caller targets the system
   *     namespace.
   */
  @GET
  @Path("/namespaces/{namespace-id}/credentials/workloadIdentity/provision")
  @EndpointAuth(
      tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER},
      workerExternal = {WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER},
      workerDelegation = {WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER})
  public void provisionCredential(HttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespace, @QueryParam("scopes") String scopes)
      throws CredentialProvisioningException, IOException, NotFoundException, UnauthorizedException {
    if (NamespaceId.SYSTEM.getNamespace().equals(namespace)
        && callerIdentityAccessor.getVerifiedCaller()
            .map(caller -> caller.getTrustTier() == CallerTrustTier.TASK_DELEGATION
                || caller.isDelegatedViaWorker())
            .orElse(false)) {
      throw new UnauthorizedException(
          "Worker and delegated callers cannot provision credentials in the system namespace");
    }
    try {
      responder.sendJson(HttpResponseStatus.OK,
          GSON.toJson(credentialProvider.provision(namespace, scopes)));
    } catch (io.cdap.cdap.proto.credential.NotFoundException e) {
      throw new NotFoundException(e.getMessage());
    }
  }
}
