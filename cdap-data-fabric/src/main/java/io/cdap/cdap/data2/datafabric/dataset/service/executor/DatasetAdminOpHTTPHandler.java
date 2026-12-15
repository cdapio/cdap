/*
 * Copyright © 2014-2019 Cask Data, Inc.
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

package io.cdap.cdap.data2.datafabric.dataset.service.executor;

import com.google.common.base.Preconditions;
import com.google.gson.Gson;
import com.google.inject.Inject;
import io.cdap.cdap.api.dataset.DatasetAdmin;
import io.cdap.cdap.api.dataset.DatasetProperties;
import io.cdap.cdap.api.dataset.DatasetSpecification;
import io.cdap.cdap.api.dataset.IncompatibleUpdateException;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.ConflictException;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.EndpointAuth;
import io.cdap.cdap.common.security.auth.InternalCallAuthorizer;
import io.cdap.cdap.proto.DatasetTypeMeta;
import io.cdap.cdap.proto.id.DatasetId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Provides REST endpoints for {@link DatasetAdmin} operations. The corresponding client is {@link
 * RemoteDatasetOpExecutor}.
 */
@Path(Constants.Gateway.API_VERSION_3 + "/namespaces/{namespace-id}")
public class DatasetAdminOpHTTPHandler extends AbstractHttpHandler {

  private static final Logger LOG = LoggerFactory.getLogger(DatasetAdminOpHTTPHandler.class);
  private static final Gson GSON = new Gson();

  private final DatasetAdminService datasetAdminService;
  private final InternalCallAuthorizer internalCallAuthorizer;

  /**
   * Functional interface for a checked admin handler operation.
   */
  @FunctionalInterface
  private interface CheckedRunnable {
    void run() throws Exception;
  }

  /**
   * Constructs a {@link DatasetAdminOpHTTPHandler}.
   *
   * @param datasetAdminService delegate executing dataset admin operations
   * @param internalCallAuthorizer authorizer enforcing {@code SYSTEM}-only callers
   */
  @Inject
  public DatasetAdminOpHTTPHandler(DatasetAdminService datasetAdminService,
      InternalCallAuthorizer internalCallAuthorizer) {
    this.datasetAdminService = Objects.requireNonNull(datasetAdminService, "datasetAdminService");
    this.internalCallAuthorizer = Objects.requireNonNull(internalCallAuthorizer,
        "internalCallAuthorizer");
  }

  /**
   * Checks whether the specified dataset instance exists.
   */
  @POST
  @Path("/data/datasets/{name}/admin/exists")
  @EndpointAuth(tiers = {CallerTrustTier.SYSTEM})
  public void exists(HttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespaceId,
      @PathParam("name") String instanceName) throws Exception {
    executeAsSystem(request, () -> {
      NamespaceId namespace = new NamespaceId(namespaceId);
      DatasetId instanceId = namespace.dataset(instanceName);
      responder.sendJson(HttpResponseStatus.OK,
          GSON.toJson(new DatasetAdminOpResponse(datasetAdminService.exists(instanceId), null)));
    });
  }

  /**
   * Creates a new dataset instance.
   */
  @POST
  @Path("/data/datasets/{name}/admin/create")
  @EndpointAuth(tiers = {CallerTrustTier.SYSTEM})
  public void create(FullHttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespaceId,
      @PathParam("name") String name) throws Exception {
    executeAsSystem(request, () -> {
      InternalDatasetCreationParams params = GSON.fromJson(
          request.content().toString(StandardCharsets.UTF_8),
          InternalDatasetCreationParams.class);
      Preconditions.checkArgument(params.getProperties() != null,
          "Missing required 'instanceProps' parameter.");
      Preconditions.checkArgument(params.getTypeMeta() != null,
          "Missing required 'typeMeta' parameter.");

      DatasetProperties props = params.getProperties();
      DatasetTypeMeta typeMeta = params.getTypeMeta();

      try {
        DatasetId instanceId = new DatasetId(namespaceId, name);
        DatasetCreationResponse response = datasetAdminService.createOrUpdate(instanceId, typeMeta,
            props, null);
        responder.sendJson(HttpResponseStatus.OK, GSON.toJson(response));
      } catch (IllegalArgumentException e) {
        throw new BadRequestException(e.getMessage());
      }
    });
  }

  /**
   * Updates an existing dataset instance.
   */
  @POST
  @Path("/data/datasets/{name}/admin/update")
  @EndpointAuth(tiers = {CallerTrustTier.SYSTEM})
  public void update(FullHttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespaceId,
      @PathParam("name") String name) throws Exception {
    executeAsSystem(request, () -> {
      InternalDatasetUpdateParams params = GSON.fromJson(
          request.content().toString(StandardCharsets.UTF_8),
          InternalDatasetUpdateParams.class);
      Preconditions.checkArgument(params.getProperties() != null,
          "Missing required 'instanceProps' parameter.");
      Preconditions.checkArgument(params.getTypeMeta() != null,
          "Missing required 'typeMeta' parameter.");
      Preconditions.checkArgument(params.getExistingSpec() != null,
          "Missing required 'existingSpec' parameter.");

      DatasetProperties props = params.getProperties();
      DatasetSpecification existing = params.getExistingSpec();
      DatasetTypeMeta typeMeta = params.getTypeMeta();

      try {
        DatasetId instanceId = new DatasetId(namespaceId, name);
        DatasetCreationResponse response = datasetAdminService.createOrUpdate(instanceId, typeMeta,
            props, existing);
        responder.sendJson(HttpResponseStatus.OK, GSON.toJson(response));
      } catch (IncompatibleUpdateException e) {
        throw new ConflictException(e.getMessage());
      }
    });
  }

  /**
   * Drops a dataset instance.
   */
  @POST
  @Path("/data/datasets/{name}/admin/drop")
  @EndpointAuth(tiers = {CallerTrustTier.SYSTEM})
  public void drop(FullHttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespaceId,
      @PathParam("name") String instanceName) throws Exception {
    executeAsSystem(request, () -> {
      InternalDatasetDropParams params = GSON.fromJson(
          request.content().toString(StandardCharsets.UTF_8),
          InternalDatasetDropParams.class);
      Preconditions.checkArgument(params.getInstanceSpec() != null,
          "Missing required 'instanceSpec' parameter.");
      Preconditions.checkArgument(params.getTypeMeta() != null,
          "Missing required 'typeMeta' parameter.");

      DatasetSpecification spec = params.getInstanceSpec();
      DatasetTypeMeta typeMeta = params.getTypeMeta();

      datasetAdminService.drop(new DatasetId(namespaceId, instanceName), typeMeta, spec);
      responder.sendJson(HttpResponseStatus.OK, GSON.toJson(spec));
    });
  }

  /**
   * Truncates a dataset instance.
   */
  @POST
  @Path("/data/datasets/{name}/admin/truncate")
  @EndpointAuth(tiers = {CallerTrustTier.SYSTEM})
  public void truncate(HttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespaceId,
      @PathParam("name") String instanceName) throws Exception {
    executeAsSystem(request, () -> {
      DatasetId instanceId = new DatasetId(namespaceId, instanceName);
      datasetAdminService.truncate(instanceId);
      responder.sendJson(HttpResponseStatus.OK, GSON.toJson(new DatasetAdminOpResponse(null, null)));
    });
  }

  /**
   * Upgrades a dataset instance.
   */
  @POST
  @Path("/data/datasets/{name}/admin/upgrade")
  @EndpointAuth(tiers = {CallerTrustTier.SYSTEM})
  public void upgrade(HttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespaceId,
      @PathParam("name") String instanceName) throws Exception {
    executeAsSystem(request, () -> {
      DatasetId instanceId = new DatasetId(namespaceId, instanceName);
      datasetAdminService.upgrade(instanceId);
      responder.sendJson(HttpResponseStatus.OK, GSON.toJson(new DatasetAdminOpResponse(null, null)));
    });
  }

  /**
   * Verifies the caller is {@link CallerTrustTier#SYSTEM}, validates any
   * {@code X-CDAP-Impersonation-User} header (propagating it into {@link SecurityRequestContext}
   * only when no verified credential is already bound), executes {@code action}, and restores the
   * prior user context on exit.
   */
  private void executeAsSystem(HttpRequest request, CheckedRunnable action) throws Exception {
    internalCallAuthorizer.requireTier(CallerTrustTier.SYSTEM);
    String previousUserId = propagateImpersonationUser(request);
    try {
      action.run();
    } finally {
      SecurityRequestContext.setUserId(previousUserId);
    }
  }

  /**
   * Validates and propagates the impersonated user ID from {@code X-CDAP-Impersonation-User} into
   * {@link SecurityRequestContext} for an already-authorized {@code SYSTEM} request only when no
   * verified credential is already bound on the request thread (overwriting {@code userId} while a
   * verified {@code SYSTEM} credential is bound would create a principal/token mismatch on
   * downstream internal calls). Rejects multi-valued or blank header values.
   */
  private String propagateImpersonationUser(HttpRequest request) throws UnauthorizedException {
    String previousUserId = SecurityRequestContext.getUserId();
    if (!request.headers().contains(Constants.Security.Headers.IMPERSONATION_USER)) {
      return previousUserId;
    }
    List<String> values =
        request.headers().getAll(Constants.Security.Headers.IMPERSONATION_USER);
    if (values.size() != 1) {
      throw new UnauthorizedException("Multiple impersonation user headers are not permitted");
    }
    String rawUser = values.get(0);
    String impersonationUser = rawUser == null ? "" : rawUser.trim();
    if (impersonationUser.isEmpty()) {
      throw new UnauthorizedException("Impersonation user header must not be blank");
    }
    if (SecurityRequestContext.getUserCredential() == null) {
      LOG.debug("Propagating impersonation userId as {}", impersonationUser);
      SecurityRequestContext.setUserId(impersonationUser);
    }
    return previousUserId;
  }
}
