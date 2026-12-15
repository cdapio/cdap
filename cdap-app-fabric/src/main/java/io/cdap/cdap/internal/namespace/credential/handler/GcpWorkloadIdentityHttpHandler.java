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
import com.google.gson.JsonSyntaxException;
import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.api.security.AccessException;
import io.cdap.cdap.common.AlreadyExistsException;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.NamespaceNotFoundException;
import io.cdap.cdap.common.NotFoundException;
import io.cdap.cdap.common.conf.Constants.Gateway;
import io.cdap.cdap.common.conf.Constants.Metrics.WorkloadIdentity;
import io.cdap.cdap.common.namespace.NamespaceQueryAdmin;
import io.cdap.cdap.common.security.auth.InternalSystemContextRunner;
import io.cdap.cdap.internal.credential.CredentialIdentityManager;
import io.cdap.cdap.internal.namespace.credential.GcpWorkloadIdentityUtil;
import io.cdap.cdap.proto.NamespaceMeta;
import io.cdap.cdap.proto.credential.CredentialIdentity;
import io.cdap.cdap.proto.credential.IdentityValidationException;
import io.cdap.cdap.proto.credential.NamespaceCredentialProvider;
import io.cdap.cdap.proto.credential.NamespaceWorkloadIdentity;
import io.cdap.cdap.proto.id.CredentialIdentityId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.security.NamespacePermission;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.cdap.security.spi.authorization.ContextAccessEnforcer;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpHandler;
import io.cdap.http.HttpResponder;
import io.netty.buffer.ByteBufInputStream;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Objects;
import javax.ws.rs.DELETE;
import javax.ws.rs.GET;
import javax.ws.rs.POST;
import javax.ws.rs.PUT;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;

/**
 * {@link HttpHandler} for namespace identity providers.
 */
@Singleton
@Path(Gateway.API_VERSION_3)
public class GcpWorkloadIdentityHttpHandler extends AbstractHttpHandler {

  private static final Gson GSON = new Gson();

  private final ContextAccessEnforcer accessEnforcer;
  private final NamespaceQueryAdmin namespaceQueryAdmin;
  private final CredentialIdentityManager credentialIdentityManager;
  private final NamespaceCredentialProvider credentialProvider;
  private final MetricsCollectionService metricsCollectionService;
  private final InternalSystemContextRunner systemContextRunner;

  @Inject
  GcpWorkloadIdentityHttpHandler(ContextAccessEnforcer accessEnforcer,
      NamespaceQueryAdmin namespaceQueryAdmin,
      CredentialIdentityManager credentialIdentityManager,
      NamespaceCredentialProvider credentialProvider,
      MetricsCollectionService metricsCollectionService,
      InternalSystemContextRunner systemContextRunner) {
    this.accessEnforcer = accessEnforcer;
    this.namespaceQueryAdmin = namespaceQueryAdmin;
    this.credentialIdentityManager = credentialIdentityManager;
    this.credentialProvider = credentialProvider;
    this.metricsCollectionService = metricsCollectionService;
    this.systemContextRunner = Objects.requireNonNull(systemContextRunner, "systemContextRunner");
  }

  /**
   * Validates a credential identity.
   *
   * @param request   The HTTP request.
   * @param responder The HTTP responder.
   * @throws BadRequestException If identity validation fails.
   * @throws NotFoundException   If the associated profile is not found.
   * @throws IOException         If transport errors occur.
   */
  @POST
  @Path("/namespaces/{namespace-id}/credentials/workloadIdentity/validate")
  public void validateIdentity(FullHttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespace) throws Exception {
    NamespaceId namespaceId = parseNamespaceId(namespace);
    accessEnforcer.enforce(namespaceId, NamespacePermission.PROVISION_CREDENTIAL);
    NamespaceWorkloadIdentity namespaceWorkloadIdentity =
        deserializeRequestContent(request, NamespaceWorkloadIdentity.class);
    try {
      credentialProvider.validateIdentity(namespace, namespaceWorkloadIdentity.getServiceAccount());
    } catch (IdentityValidationException e) {
      throw new BadRequestException(String.format("Identity validation failed with error: %s",
          e.getCause() == null ? e.getMessage() : e.getCause().getMessage()), e);
    }
    responder.sendJson(HttpResponseStatus.OK, "Namespace identity validated successfully");
  }

  /**
   * Fetches a credential identity.
   *
   * @param request   The HTTP request.
   * @param responder The HTTP responder.
   * @param namespace The identity namespace.
   * @throws BadRequestException If the identity name is invalid.
   * @throws IOException         If transport errors occur.
   * @throws NotFoundException   If the namespace or identity are not found.
   */
  @GET
  @Path("/namespaces/{namespace-id}/credentials/workloadIdentity")
  public void getIdentity(HttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespace) throws Exception {
    NamespaceId namespaceId = parseNamespaceId(namespace);
    accessEnforcer.enforce(namespaceId, StandardPermission.GET);
    NamespaceMeta namespaceMeta = getNamespaceMeta(namespaceId);
    CredentialIdentityId credentialIdentityId = createIdentityIdOrPropagate(
        NamespaceId.SYSTEM.getNamespace(),
        GcpWorkloadIdentityUtil.getWorkloadIdentityName(namespaceMeta.getNamespaceId()));
    CredentialIdentity identity = systemContextRunner.runAsSystem(
        () -> credentialIdentityManager.get(credentialIdentityId))
        .orElseThrow(() -> new NotFoundException("Namespace identity not found."));
    NamespaceWorkloadIdentity workloadIdentity =
        new NamespaceWorkloadIdentity(identity.getSecureValue());
    responder.sendJson(HttpResponseStatus.OK, GSON.toJson(workloadIdentity));
  }

  /**
   * Creates a new identity.
   *
   * @param request   The HTTP request.
   * @param responder The HTTP responder.
   * @param namespace The identity namespace.
   * @throws AlreadyExistsException If the identity exists.
   * @throws BadRequestException    If the identity name or identity are invalid.
   * @throws IOException            If transport errors occur.
   * @throws NotFoundException      If the namespace is not found.
   */
  @PUT
  @Path("/namespaces/{namespace-id}/credentials/workloadIdentity")
  public void createIdentity(FullHttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespace) throws Exception {
    NamespaceId namespaceId = parseNamespaceId(namespace);
    accessEnforcer.enforce(namespaceId, NamespacePermission.SET_SERVICE_ACCOUNT);
    NamespaceWorkloadIdentity namespaceWorkloadIdentity =
        deserializeRequestContent(request, NamespaceWorkloadIdentity.class);
    NamespaceMeta namespaceMeta = getNamespaceMeta(namespaceId);
    CredentialIdentityId credentialIdentityId = createIdentityIdOrPropagate(
        NamespaceId.SYSTEM.getNamespace(),
        GcpWorkloadIdentityUtil.getWorkloadIdentityName(namespaceMeta.getNamespaceId()));
    CredentialIdentity credentialIdentity = new CredentialIdentity(
        NamespaceId.SYSTEM.getNamespace(), GcpWorkloadIdentityUtil.SYSTEM_PROFILE_NAME,
        namespaceMeta.getIdentity(), namespaceWorkloadIdentity.getServiceAccount());
    systemContextRunner.runAsSystem(() -> {
      CredentialIdentity existing = credentialIdentityManager.get(credentialIdentityId)
          .orElse(null);
      if (existing != null) {
        credentialIdentityManager.update(credentialIdentityId, credentialIdentity);
      } else {
        credentialIdentityManager.create(credentialIdentityId, credentialIdentity);
      }
      return null;
    });
    responder.sendStatus(HttpResponseStatus.OK);
    emitNamespaceWorkloadIdentityCountMetric();
  }

  /**
   * Deletes an identity.
   *
   * @param request   The HTTP request.
   * @param responder The HTTP responder.
   * @param namespace The identity namespace.
   * @throws BadRequestException If the identity name is invalid.
   * @throws IOException         If transport errors occur.
   * @throws NotFoundException   If the namespace or identity are not found.
   */
  @DELETE
  @Path("/namespaces/{namespace-id}/credentials/workloadIdentity")
  public void deleteIdentity(HttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespace) throws Exception {
    NamespaceId namespaceId = parseNamespaceId(namespace);
    accessEnforcer.enforce(namespaceId, NamespacePermission.UNSET_SERVICE_ACCOUNT);
    NamespaceMeta namespaceMeta = getNamespaceMeta(namespaceId);
    CredentialIdentityId credentialIdentityId = createIdentityIdOrPropagate(
        NamespaceId.SYSTEM.getNamespace(),
        GcpWorkloadIdentityUtil.getWorkloadIdentityName(namespaceMeta.getNamespaceId()));
    systemContextRunner.runAsSystem(() -> {
      credentialIdentityManager.delete(credentialIdentityId);
      return null;
    });
    responder.sendStatus(HttpResponseStatus.OK);
    emitNamespaceWorkloadIdentityCountMetric();
  }

  /**
   * Parses {@code namespace} into a {@link NamespaceId}, translating malformed identifiers into
   * HTTP 400.
   */
  private NamespaceId parseNamespaceId(String namespace) throws BadRequestException {
    try {
      return new NamespaceId(namespace);
    } catch (IllegalArgumentException e) {
      throw new BadRequestException("Invalid namespace: " + namespace, e);
    }
  }

  private NamespaceMeta getNamespaceMeta(NamespaceId namespaceId) throws Exception {
    if (NamespaceId.SYSTEM.equals(namespaceId)) {
      return NamespaceMeta.SYSTEM;
    }
    try {
      return namespaceQueryAdmin.get(namespaceId);
    } catch (NamespaceNotFoundException | AccessException e) {
      throw e;
    } catch (Exception e) {
      Throwable cause = e.getCause();
      if (cause instanceof NamespaceNotFoundException || cause instanceof AccessException) {
        throw (Exception) cause;
      }
      throw new IOException(String.format("Failed to get namespace '%s' metadata",
          namespaceId.getNamespace()), e);
    }
  }

  private CredentialIdentityId createIdentityIdOrPropagate(String namespace, String name)
      throws BadRequestException {
    try {
      return new CredentialIdentityId(namespace, name);
    } catch (IllegalArgumentException e) {
      throw new BadRequestException(e.getMessage(), e);
    }
  }

  private <T> T deserializeRequestContent(FullHttpRequest request, Class<T> clazz)
      throws BadRequestException {
    try (Reader reader = new InputStreamReader(new ByteBufInputStream(request.content()),
        StandardCharsets.UTF_8)) {
      T content = GSON.fromJson(reader, clazz);
      if (content == null) {
        throw new BadRequestException("No request object provided; expected class "
            + clazz.getName());
      }
      return content;
    } catch (JsonSyntaxException | IOException e) {
      throw new BadRequestException("Unable to parse request: " + e.getMessage(), e);
    }
  }

  private void emitNamespaceWorkloadIdentityCountMetric() throws IOException {
    long namespaceIdentitiesCount = credentialIdentityManager
        .list(NamespaceId.SYSTEM.getNamespace()).stream().filter(identityId -> identityId.getName()
            .startsWith(GcpWorkloadIdentityUtil.NAMESPACE_IDENTITY_NAME_PREFIX)).count();
    metricsCollectionService.getContext(Collections.emptyMap())
        .gauge(WorkloadIdentity.NAMESPACE_WORKLOAD_IDENTITY_COUNT, namespaceIdentitiesCount);
  }
}

