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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.gson.Gson;
import com.google.inject.Inject;
import com.google.inject.name.Named;
import io.cdap.cdap.api.dataset.DatasetAdmin;
import io.cdap.cdap.api.dataset.DatasetProperties;
import io.cdap.cdap.api.dataset.DatasetSpecification;
import io.cdap.cdap.api.dataset.IncompatibleUpdateException;
import io.cdap.cdap.api.security.AccessException;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.ConflictException;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.proto.DatasetTypeMeta;
import io.cdap.cdap.proto.id.DatasetId;
import io.cdap.cdap.proto.id.InstanceId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.AccessTokenCodec;
import io.cdap.cdap.security.authorization.DefaultAccessEnforcer;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.NoOpAccessController;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import javax.annotation.Nullable;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;

/**
 * Provides REST endpoints for {@link DatasetAdmin} operations. The corresponding client is {@link
 * RemoteDatasetOpExecutor}.
 */
@Path(Constants.Gateway.API_VERSION_3 + "/namespaces/{namespace-id}")
public class DatasetAdminOpHTTPHandler extends AbstractHttpHandler {

  private static final Gson GSON = new Gson();

  private final DatasetAdminService datasetAdminService;
  private final AuthenticationContext authenticationContext;
  private final AccessEnforcer internalAccessEnforcer;
  private final AccessTokenCodec accessTokenCodec;

  @Inject
  @VisibleForTesting
  public DatasetAdminOpHTTPHandler(DatasetAdminService datasetAdminService,
      AuthenticationContext authenticationContext,
      @Named(DefaultAccessEnforcer.INTERNAL_ACCESS_ENFORCER) AccessEnforcer internalAccessEnforcer,
      AccessTokenCodec accessTokenCodec) {
    this.datasetAdminService = datasetAdminService;
    this.authenticationContext = authenticationContext;
    this.internalAccessEnforcer = internalAccessEnforcer;
    this.accessTokenCodec = accessTokenCodec;
  }

  @POST
  @Path("/data/datasets/{name}/admin/exists")
  public void exists(HttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespaceId,
      @PathParam("name") String instanceName) throws Exception {
    ensureSystemService();
    NamespaceId namespace = new NamespaceId(namespaceId);
    DatasetId instanceId = namespace.dataset(instanceName);
    responder.sendJson(HttpResponseStatus.OK,
        GSON.toJson(new DatasetAdminOpResponse(datasetAdminService.exists(instanceId), null)));
  }

  @POST
  @Path("/data/datasets/{name}/admin/create")
  public void create(FullHttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespaceId,
      @PathParam("name") String name) throws Exception {
    ensureSystemService();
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
  }

  @POST
  @Path("/data/datasets/{name}/admin/update")
  public void update(FullHttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespaceId,
      @PathParam("name") String name) throws Exception {
    ensureSystemService();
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
  }

  @POST
  @Path("/data/datasets/{name}/admin/drop")
  public void drop(FullHttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespaceId,
      @PathParam("name") String instanceName) throws Exception {
    ensureSystemService();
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
  }

  @POST
  @Path("/data/datasets/{name}/admin/truncate")
  public void truncate(HttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespaceId,
      @PathParam("name") String instanceName) throws Exception {
    ensureSystemService();
    DatasetId instanceId = new DatasetId(namespaceId, instanceName);
    datasetAdminService.truncate(instanceId);
    responder.sendJson(HttpResponseStatus.OK, GSON.toJson(new DatasetAdminOpResponse(null, null)));
  }

  @POST
  @Path("/data/datasets/{name}/admin/upgrade")
  public void upgrade(HttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespaceId,
      @PathParam("name") String instanceName) throws Exception {
    ensureSystemService();
    DatasetId instanceId = new DatasetId(namespaceId, instanceName);
    datasetAdminService.upgrade(instanceId);
    responder.sendJson(HttpResponseStatus.OK, GSON.toJson(new DatasetAdminOpResponse(null, null)));
  }

  private void ensureSystemService() throws UnauthorizedException {
    if (internalAccessEnforcer instanceof NoOpAccessController) {
      return;
    }
    Principal caller = authenticationContext.getPrincipal();
    try {
      internalAccessEnforcer.enforce(InstanceId.SELF, caller, StandardPermission.GET);
      if (isProgramRunToken(caller.getFullCredential())) {
        throw new UnauthorizedException(
            "Only CDAP system services can invoke dataset admin operations");
      }
    } catch (AccessException | IllegalStateException | IllegalArgumentException | IOException e) {
      throw new UnauthorizedException(
          "Only CDAP system services can invoke dataset admin operations", e);
    }
  }

  private boolean isProgramRunToken(@Nullable Credential credential) throws IOException {
    if (credential == null || credential.getType() != Credential.CredentialType.INTERNAL) {
      return false;
    }
    AccessToken token = accessTokenCodec.decode(Base64.getDecoder().decode(credential.getValue()));
    return Constants.Security.Authentication.RUNTIME_IDENTITY.equals(
        token.getIdentifier().getUsername());
  }
}
