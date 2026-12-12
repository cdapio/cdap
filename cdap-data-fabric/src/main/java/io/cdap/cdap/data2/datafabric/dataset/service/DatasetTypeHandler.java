/*
 * Copyright © 2015-2019 Cask Data, Inc.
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

import com.google.gson.Gson;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.EndpointAuth;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.proto.element.EntityType;
import io.cdap.cdap.proto.id.DatasetModuleId;
import io.cdap.cdap.proto.id.DatasetTypeId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HandlerContext;
import io.cdap.http.HttpResponder;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import javax.ws.rs.DELETE;
import javax.ws.rs.GET;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Handles dataset type management calls.
 */
// todo: do we want to make it authenticated? or do we treat it always as "internal" piece?
@Path(Constants.Gateway.API_VERSION_3 + "/namespaces/{namespace-id}")
public class DatasetTypeHandler extends AbstractHttpHandler {

  private static final Logger LOG = LoggerFactory.getLogger(DatasetTypeHandler.class);
  private static final Gson GSON = new Gson();

  private final DatasetTypeService typeService;
  private final DatasetImpersonationEnforcer impersonationEnforcer;

  /**
   * Constructs a {@link DatasetTypeHandler}.
   *
   * @param typeService delegate managing dataset types and modules
   * @param impersonationEnforcer enforcer gating {@code SYSTEM}-only impersonation headers and
   *     authorizing the impersonated user
   */
  DatasetTypeHandler(DatasetTypeService typeService,
      DatasetImpersonationEnforcer impersonationEnforcer) {
    this.typeService = typeService;
    this.impersonationEnforcer = impersonationEnforcer;
  }

  @Override
  public void init(HandlerContext context) {
    LOG.info("Starting DatasetTypeHandler");
  }

  @Override
  public void destroy(HandlerContext context) {
    LOG.info("Stopping DatasetTypeHandler");
  }

  @GET
  @Path("/data/modules")
  public void listModules(HttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespaceId) throws Exception {
    NamespaceId ns = new NamespaceId(namespaceId);
    impersonationEnforcer.enforceOnParentIfImpersonating(request, EntityType.DATASET_MODULE, ns,
        StandardPermission.LIST);
    responder.sendJson(HttpResponseStatus.OK,
        GSON.toJson(typeService.listModules(ns)));
  }

  @DELETE
  @Path("/data/modules")
  public void deleteModules(HttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespaceId) throws Exception {
    NamespaceId ns = new NamespaceId(namespaceId);
    impersonationEnforcer.enforceOnParentIfImpersonating(request, EntityType.DATASET_MODULE, ns,
        StandardPermission.DELETE);
    typeService.deleteAll(ns);
    responder.sendStatus(HttpResponseStatus.OK);
  }

  @DELETE
  @Path("/data/modules/{name}")
  public void deleteModule(HttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespaceId,
      @PathParam("name") String name) throws Exception {
    DatasetModuleId moduleId = new NamespaceId(namespaceId).datasetModule(name);
    impersonationEnforcer.enforceIfImpersonating(request, moduleId, StandardPermission.DELETE);
    typeService.delete(moduleId);
    responder.sendStatus(HttpResponseStatus.OK);
  }

  @GET
  @Path("/data/modules/{name}")
  @EndpointAuth(
      tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER, CallerTrustTier.RUNTIME},
      workerExternal = {WorkerScope.PREVIEW_RUNNER},
      workerDelegation = {WorkerScope.PREVIEW_RUNNER})
  public void getModuleInfo(HttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespaceId,
      @PathParam("name") String name) throws Exception {
    DatasetModuleId moduleId = new NamespaceId(namespaceId).datasetModule(name);
    impersonationEnforcer.enforceIfImpersonating(request, moduleId, StandardPermission.GET);
    responder.sendJson(HttpResponseStatus.OK,
        GSON.toJson(typeService.getModule(moduleId)));
  }

  @GET
  @Path("/data/types")
  public void listTypes(HttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespaceId) throws Exception {
    NamespaceId ns = new NamespaceId(namespaceId);
    impersonationEnforcer.enforceOnParentIfImpersonating(request, EntityType.DATASET_TYPE, ns,
        StandardPermission.LIST);
    responder.sendJson(HttpResponseStatus.OK,
        GSON.toJson(typeService.listTypes(ns)));
  }

  @GET
  @Path("/data/types/{name}")
  @EndpointAuth(
      tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER, CallerTrustTier.RUNTIME},
      workerExternal = {WorkerScope.PREVIEW_RUNNER},
      workerDelegation = {WorkerScope.PREVIEW_RUNNER})
  public void getTypeInfo(HttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespaceId,
      @PathParam("name") String name) throws Exception {
    DatasetTypeId typeId = new NamespaceId(namespaceId).datasetType(name);
    impersonationEnforcer.enforceIfImpersonating(request, typeId, StandardPermission.GET);
    responder.sendJson(HttpResponseStatus.OK,
        GSON.toJson(typeService.getType(typeId)));
  }
}
