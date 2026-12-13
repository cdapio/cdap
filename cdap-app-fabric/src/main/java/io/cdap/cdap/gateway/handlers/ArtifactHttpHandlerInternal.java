/*
 * Copyright © 2020 Cask Data, Inc.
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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Strings;
import com.google.common.base.Throwables;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.reflect.TypeToken;
import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.cdap.cdap.api.artifact.ArtifactInfo;
import io.cdap.cdap.api.artifact.ArtifactRange;
import io.cdap.cdap.api.artifact.ArtifactScope;
import io.cdap.cdap.api.artifact.ArtifactVersion;
import io.cdap.cdap.api.artifact.ArtifactVersionRange;
import io.cdap.cdap.api.data.schema.Schema;
import io.cdap.cdap.api.plugin.PluginClass;
import io.cdap.cdap.api.plugin.Requirements;
import io.cdap.cdap.api.security.AccessException;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.NamespaceNotFoundException;
import io.cdap.cdap.common.NotFoundException;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.http.LocationBodyProducer;
import io.cdap.cdap.common.id.Id;
import io.cdap.cdap.common.namespace.NamespaceQueryAdmin;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.EndpointAuth;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactDescriptor;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactDetail;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactRepository;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactStore;
import io.cdap.cdap.internal.app.runtime.artifact.PluginEntry;
import io.cdap.cdap.internal.app.runtime.artifact.RequirementsCodec;
import io.cdap.cdap.internal.app.runtime.plugin.PluginNotExistsException;
import io.cdap.cdap.internal.io.SchemaTypeAdapter;
import io.cdap.cdap.proto.artifact.ArtifactSortOrder;
import io.cdap.cdap.proto.id.ArtifactId;
import io.cdap.cdap.proto.id.Ids;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaderValues;
import io.netty.handler.codec.http.HttpHeaders;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.lang.reflect.Type;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.SortedMap;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import javax.ws.rs.DefaultValue;
import javax.ws.rs.GET;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import javax.ws.rs.QueryParam;
import org.apache.twill.filesystem.Location;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Internal {@link io.cdap.http.HttpHandler} for managing artifacts.
 */
@Singleton
@Path(Constants.Gateway.INTERNAL_API_VERSION_3)
public class ArtifactHttpHandlerInternal extends AbstractHttpHandler {

  private static final Logger LOG = LoggerFactory.getLogger(ArtifactHttpHandlerInternal.class);
  private static final Gson GSON = new GsonBuilder()
      .registerTypeAdapter(Schema.class, new SchemaTypeAdapter())
      .registerTypeAdapter(Requirements.class, new RequirementsCodec())
      .create();
  private static final Type ARTIFACT_INFO_LIST_TYPE = new TypeToken<List<ArtifactInfo>>() {
  }.getType();
  private static final Type ARTIFACT_DETAIL_LIST_TYPE = new TypeToken<List<ArtifactDetail>>() {
  }.getType();
  private static final Type PLUGIN_ENTRY_LIST_TYPE = new TypeToken<List<PluginEntry>>() {
  }.getType();

  private final ArtifactRepository artifactRepository;
  private final NamespaceQueryAdmin namespaceQueryAdmin;
  @Nullable
  private final ArtifactStore artifactStore;

  /**
   * Creates an {@link ArtifactHttpHandlerInternal} without artifact staging support for tests.
   */
  @VisibleForTesting
  public ArtifactHttpHandlerInternal(ArtifactRepository artifactRepository,
      NamespaceQueryAdmin namespaceQueryAdmin) {
    this(artifactRepository, namespaceQueryAdmin, null);
  }

  /**
   * Creates an {@link ArtifactHttpHandlerInternal} with artifact repository and staging support.
   */
  @Inject
  public ArtifactHttpHandlerInternal(ArtifactRepository artifactRepository,
      NamespaceQueryAdmin namespaceQueryAdmin,
      ArtifactStore artifactStore) {
    this.artifactRepository = artifactRepository;
    this.namespaceQueryAdmin = namespaceQueryAdmin;
    this.artifactStore = artifactStore;
  }

  @GET
  @Path("/namespaces/{namespace-id}/artifacts")
  @EndpointAuth(
      tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER, CallerTrustTier.RUNTIME},
      workerExternal = {WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER},
      workerDelegation = {WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER},
      allowSystemNamespace = true)
  public void listArtifacts(HttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespace) throws Exception {
    NamespaceId namespaceId;
    try {
      namespaceId = new NamespaceId(namespace);
    } catch (IllegalArgumentException e) {
      throw new BadRequestException("Invalid namespace: " + namespace, e);
    }
    try {
      List<ArtifactInfo> result = new ArrayList<>(artifactRepository.getArtifactsInfo(namespaceId));
      if (!NamespaceId.SYSTEM.equals(namespaceId)) {
        result.addAll(artifactRepository.getArtifactsInfo(NamespaceId.SYSTEM));
      }
      responder.sendJson(HttpResponseStatus.OK, GSON.toJson(result, ARTIFACT_INFO_LIST_TYPE));
    } catch (AccessException | NotFoundException e) {
      throw e;
    } catch (Exception e) {
      LOG.warn("Exception reading artifact metadata for namespace {} from the store.", namespace,
          e);
      responder.sendString(HttpResponseStatus.INTERNAL_SERVER_ERROR,
          "Error reading artifact metadata from the store.");
    }
  }

  @GET
  @Path("/namespaces/{namespace-id}/artifacts/{artifact-name}/versions/{artifact-version}/download")
  @EndpointAuth(
      tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER, CallerTrustTier.RUNTIME},
      workerExternal = {WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER},
      workerDelegation = {WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER},
      allowSystemNamespace = true)
  public void getArtifactBytes(HttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespaceId,
      @PathParam("artifact-name") String artifactName,
      @PathParam("artifact-version") String artifactVersion,
      @QueryParam("scope") @DefaultValue("user") String scope) throws Exception {

    NamespaceId namespace = validateAndGetScopedNamespace(parseNamespaceId(namespaceId), scope);
    ArtifactId artifactId = parseArtifactId(namespace.getNamespace(), artifactName, artifactVersion);
    ArtifactDetail artifactDetail = artifactRepository.getArtifact(
        Id.Artifact.fromEntityId(artifactId));
    Location location = artifactDetail.getDescriptor().getLocation();

    ZonedDateTime newModifiedDate =
        ZonedDateTime.ofInstant(Instant.ofEpochMilli(location.lastModified()), ZoneId.of("GMT"));

    HttpHeaders headers = new DefaultHttpHeaders()
        .add(HttpHeaderNames.CONTENT_TYPE, HttpHeaderValues.APPLICATION_OCTET_STREAM)
        .add(HttpHeaderNames.LAST_MODIFIED,
            newModifiedDate.format(DateTimeFormatter.RFC_1123_DATE_TIME));

    String lastModified = request.headers().get(HttpHeaderNames.IF_MODIFIED_SINCE);
    if (areDatesEqual(lastModified, newModifiedDate)) {
      responder.sendStatus(HttpResponseStatus.NOT_MODIFIED, headers);
      return;
    }
    responder.sendContent(HttpResponseStatus.OK, new LocationBodyProducer(location), headers);
  }

  /**
   * Streams a staged artifact jar that has not yet been committed to the artifact store so a task
   * worker can inspect it in an isolated pod.
   */
  @GET
  @Path("/namespaces/{namespace-id}/artifact-staging/{staging-id}/download")
  @EndpointAuth(
      tiers = {CallerTrustTier.SYSTEM},
      workerExternal = {WorkerScope.TASK_WORKER},
      workerDelegation = {WorkerScope.TASK_WORKER})
  public void getStagedArtifactBytes(HttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespaceId,
      @PathParam("staging-id") String stagingId) throws Exception {
    if (artifactStore == null) {
      throw new NotFoundException("Artifact staging is not configured");
    }
    NamespaceId namespace = parseNamespaceId(namespaceId);
    if (NamespaceId.SYSTEM.equals(namespace)) {
      throw new BadRequestException("System namespace does not support artifact staging");
    }
    validateAndGetScopedNamespace(namespace, ArtifactScope.USER);
    Location location;
    try {
      location = artifactStore.getStagedArtifactLocation(namespace, stagingId);
    } catch (IllegalArgumentException e) {
      throw new BadRequestException("Invalid staging id " + stagingId, e);
    }
    if (!location.exists()) {
      throw new NotFoundException("Staged artifact " + stagingId + " not found");
    }
    HttpHeaders headers = new DefaultHttpHeaders()
        .add(HttpHeaderNames.CONTENT_TYPE, HttpHeaderValues.APPLICATION_OCTET_STREAM);
    responder.sendContent(HttpResponseStatus.OK, new LocationBodyProducer(location), headers);
  }

  private boolean areDatesEqual(String lastModifiedDate, ZonedDateTime newModifiedDate) {
    if (Strings.isNullOrEmpty(lastModifiedDate) || newModifiedDate == null) {
      return false;
    }
    //We truncate milliseconds from timestamps when comparing them.
    //Reason: newModifiedDate may contain millisecond while lastModifiedDate may not.
    Comparator<ZonedDateTime> comparator = Comparator.comparing(
        zdt -> zdt.truncatedTo(ChronoUnit.SECONDS));
    return comparator.compare(newModifiedDate, ZonedDateTime
        .of(LocalDateTime.parse(lastModifiedDate, DateTimeFormatter.RFC_1123_DATE_TIME),
            ZoneId.of("GMT"))) == 0;
  }

  @GET
  @Path("/namespaces/{namespace-id}/artifacts/{artifact-name}/versions")
  @EndpointAuth(
      tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER, CallerTrustTier.RUNTIME},
      workerExternal = {WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER},
      workerDelegation = {WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER},
      allowSystemNamespace = true)
  public void getArtifactDetailForVersions(HttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespace,
      @PathParam("artifact-name") String artifactName,
      @QueryParam("lower") String lower,
      @QueryParam("upper") String upper,
      @QueryParam("limit") @DefaultValue("1") int limit,
      @QueryParam("order") String order,
      @QueryParam("scope") @DefaultValue("user") String scope) throws Exception {
    NamespaceId requestedNamespace = parseNamespaceId(namespace);
    NamespaceId scopedNamespace = validateAndGetScopedNamespaceOrSystem(requestedNamespace, scope);
    if (limit <= 0) {
      throw new BadRequestException("Limit must be positive: " + limit);
    }
    ArtifactRange range;
    ArtifactSortOrder sortOrder;
    try {
      range = new ArtifactRange(scopedNamespace.getNamespace(), artifactName,
          new ArtifactVersionRange(new ArtifactVersion(lower), true,
              new ArtifactVersion(upper), true));
      sortOrder = ArtifactSortOrder.valueOf(order);
    } catch (IllegalArgumentException | NullPointerException e) {
      throw new BadRequestException("Invalid artifact range or sort order: " + e.getMessage(), e);
    }
    List<ArtifactDetail> artifactDetailList = artifactRepository.getArtifactDetails(range, limit,
        sortOrder);
    responder.sendJson(HttpResponseStatus.OK,
        GSON.toJson(artifactDetailList, ARTIFACT_DETAIL_LIST_TYPE));
  }

  @GET
  @Path("/namespaces/{namespace-id}/artifacts/{artifact-name}/versions/{artifact-version}")
  @EndpointAuth(
      tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER, CallerTrustTier.RUNTIME},
      workerExternal = {WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER},
      workerDelegation = {WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER},
      allowSystemNamespace = true)
  public void getArtifactDetail(HttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespace,
      @PathParam("artifact-name") String artifactName,
      @PathParam("artifact-version") String artifactVersion,
      @QueryParam("scope") @DefaultValue("user") String scope) throws Exception {
    NamespaceId requestedNamespace = parseNamespaceId(namespace);
    NamespaceId scopedNamespace = validateAndGetScopedNamespaceOrSystem(requestedNamespace, scope);
    ArtifactId artifactId = parseArtifactId(scopedNamespace.getNamespace(), artifactName,
        artifactVersion);
    ArtifactDetail artifactDetail = artifactRepository.getArtifact(
        Id.Artifact.fromEntityId(artifactId));
    responder.sendJson(HttpResponseStatus.OK, GSON.toJson(artifactDetail));
  }

  @GET
  @Path("/namespaces/{namespace-id}/artifacts/{artifact-name}/versions/{artifact-version}/location")
  @EndpointAuth(
      tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER, CallerTrustTier.RUNTIME},
      workerExternal = {WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER},
      workerDelegation = {WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER},
      allowSystemNamespace = true)
  public void getArtifactLocationPath(HttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespaceId,
      @PathParam("artifact-name") String artifactName,
      @PathParam("artifact-version") String artifactVersion) throws Exception {
    Id.Artifact artifactId;
    try {
      artifactId = Id.Artifact.from(Id.Namespace.from(namespaceId), artifactName, artifactVersion);
    } catch (IllegalArgumentException e) {
      throw new BadRequestException("Invalid artifact identifier: " + e.getMessage(), e);
    }
    try {
      ArtifactDetail artifactDetail = artifactRepository.getArtifact(artifactId);
      responder.sendString(HttpResponseStatus.OK,
          artifactDetail.getDescriptor().getLocation().toURI().getPath());
    } catch (AccessException | NotFoundException e) {
      throw e;
    } catch (Exception e) {
      LOG.warn("Exception reading artifact metadata for namespace {} from the store.", namespaceId,
          e);
      responder.sendString(HttpResponseStatus.INTERNAL_SERVER_ERROR,
          "Error reading artifact metadata from the store.");
    }
  }

  /**
   * Parses {@code namespace} into a {@link NamespaceId}, translating invalid syntax into HTTP 400.
   */
  private NamespaceId parseNamespaceId(String namespace) throws BadRequestException {
    try {
      return Ids.namespace(namespace);
    } catch (IllegalArgumentException e) {
      throw new BadRequestException("Invalid namespace: " + namespace, e);
    }
  }

  /**
   * Builds an {@link ArtifactId}, translating invalid identifier syntax into HTTP 400.
   */
  private ArtifactId parseArtifactId(String namespace, String artifactName, String artifactVersion)
      throws BadRequestException {
    try {
      return new ArtifactId(namespace, artifactName, artifactVersion);
    } catch (IllegalArgumentException e) {
      throw new BadRequestException("Invalid artifact identifier: " + e.getMessage(), e);
    }
  }

  /**
   * Resolves {@code scope} against {@code namespace}, allowing direct {@link NamespaceId#SYSTEM}
   * paths without probing {@link NamespaceQueryAdmin} while validating non-system namespaces.
   */
  private NamespaceId validateAndGetScopedNamespaceOrSystem(NamespaceId namespace,
      @Nullable String scope) throws NamespaceNotFoundException, BadRequestException {
    ArtifactScope artifactScope = scope != null ? validateScope(scope) : ArtifactScope.USER;
    if (NamespaceId.SYSTEM.equals(namespace) || ArtifactScope.SYSTEM.equals(artifactScope)) {
      return NamespaceId.SYSTEM;
    }
    return validateAndGetScopedNamespace(namespace, artifactScope);
  }

  private ArtifactScope validateScope(String scope) throws BadRequestException {
    try {
      return ArtifactScope.valueOf(scope.toUpperCase());
    } catch (IllegalArgumentException e) {
      throw new BadRequestException("Invalid scope " + scope);
    }
  }

  private NamespaceId validateAndGetScopedNamespace(NamespaceId namespace, @Nullable String scope)
      throws NamespaceNotFoundException, BadRequestException {
    if (scope != null) {
      return validateAndGetScopedNamespace(namespace, validateScope(scope));
    }
    return validateAndGetScopedNamespace(namespace, ArtifactScope.USER);
  }

  /**
   * Check that the namespace exists, and check if the request is only supposed to include system
   * artifacts, and returning the system namespace if so.
   *
   * @param namespace NamespaceId to validate
   * @param scope ArtifactScope for the given artifact
   * @return The scoped NamespaceId (SYSTEM if the artifact scope is SYSTEM otherwise the given
   *     namespace)
   * @throws NamespaceNotFoundException If the given namespace does not exist
   */
  private NamespaceId validateAndGetScopedNamespace(NamespaceId namespace, ArtifactScope scope)
      throws NamespaceNotFoundException {
    if (ArtifactScope.SYSTEM.equals(scope)) {
      return NamespaceId.SYSTEM;
    }

    try {
      namespaceQueryAdmin.get(namespace);
    } catch (NamespaceNotFoundException e) {
      throw e;
    } catch (Exception e) {
      // This can only happen when NamespaceAdmin uses HTTP to interact with namespaces.
      // Within AppFabric, NamespaceAdmin is bound to DefaultNamespaceAdmin which directly interacts with MDS.
      // Hence, this should never happen.
      throw Throwables.propagate(e);
    }
    return namespace;
  }

  /**
   * Returns all plugins of the given type and name available to the specified parent artifact, or
   * an empty list if no matching plugins exist.
   *
   * @throws NotFoundException if the namespace or parent artifact does not exist
   * @throws BadRequestException if the scope is invalid
   * @throws IOException if there was an error reading from the artifact store
   */
  @GET
  @Path("/namespaces/{namespace-id}/artifacts/{artifact-name}/versions/{artifact-version}"
      + "/extensions/{plugin-type}/plugins/{plugin-name}")
  @EndpointAuth(
      tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER, CallerTrustTier.RUNTIME},
      workerExternal = {WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER},
      workerDelegation = {WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER},
      allowSystemNamespace = true)
  public void getArtifactPlugin(HttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespaceId,
      @PathParam("artifact-name") String artifactName,
      @PathParam("artifact-version") String artifactVersion,
      @PathParam("plugin-type") String pluginType,
      @PathParam("plugin-name") String pluginName,
      @QueryParam("scope") @DefaultValue("user") String scope)
      throws NotFoundException, BadRequestException, IOException {

    NamespaceId namespace = parseNamespaceId(namespaceId);
    ArtifactScope artifactScope = validateScope(scope);
    if (!NamespaceId.SYSTEM.equals(namespace)) {
      validateAndGetScopedNamespace(namespace, ArtifactScope.USER);
    }
    NamespaceId artifactNamespace =
        ArtifactScope.SYSTEM.equals(artifactScope) ? NamespaceId.SYSTEM : namespace;
    ArtifactId parentArtifactId = parseArtifactId(
        artifactNamespace.getNamespace(), artifactName, artifactVersion);

    SortedMap<ArtifactDescriptor, PluginClass> plugins;
    try {
      plugins = artifactRepository.getPlugins(
          namespace, Id.Artifact.fromEntityId(parentArtifactId), pluginType, pluginName,
          id -> NamespaceId.SYSTEM.equals(id.getParent()) || namespace.equals(id.getParent()),
          Integer.MAX_VALUE, ArtifactSortOrder.UNORDERED);
    } catch (PluginNotExistsException e) {
      plugins = Collections.emptySortedMap();
    }

    List<PluginEntry> pluginEntries = plugins.entrySet().stream()
        .map(entry -> new PluginEntry(entry.getKey(), entry.getValue()))
        .collect(Collectors.toList());

    responder.sendJson(HttpResponseStatus.OK, GSON.toJson(pluginEntries, PLUGIN_ENTRY_LIST_TYPE));
  }

}
