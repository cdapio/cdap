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

package io.cdap.cdap.metrics.query;

import com.google.gson.Gson;
import com.google.gson.JsonParseException;
import com.google.gson.reflect.TypeToken;
import com.google.inject.Inject;
import io.cdap.cdap.api.security.AccessException;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.proto.id.InstanceId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.cdap.security.spi.authorization.ContextAccessEnforcer;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.QueryStringDecoder;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import javax.annotation.Nullable;
import javax.ws.rs.GET;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import javax.ws.rs.QueryParam;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Search metrics handler.
 */
@Path(Constants.Gateway.API_VERSION_3 + "/metrics")
public class MetricsHandler extends AbstractHttpHandler {

  private static final Logger LOG = LoggerFactory.getLogger(MetricsHandler.class);
  private static final Gson GSON = new Gson();
  private static final String WILDCARD_TAG_VALUE = "*";

  private final MetricsQueryHelper metricsQueryHelper;
  private final ContextAccessEnforcer contextAccessEnforcer;

  /**
   * Constructs a {@link MetricsHandler}.
   *
   * @param metricsQueryHelper helper executing metrics search and time-series queries
   * @param contextAccessEnforcer RBAC enforcer authorizing namespace and instance metric queries
   */
  @Inject
  public MetricsHandler(MetricsQueryHelper metricsQueryHelper,
      ContextAccessEnforcer contextAccessEnforcer) {
    this.metricsQueryHelper = Objects.requireNonNull(metricsQueryHelper, "metricsQueryHelper");
    this.contextAccessEnforcer = Objects.requireNonNull(contextAccessEnforcer,
        "contextAccessEnforcer");
  }

  @POST
  @Path("/search")
  public void search(HttpRequest request, HttpResponder responder,
      @QueryParam("target") String target,
      @QueryParam("tag") List<String> tags) throws Exception {
    if (target == null) {
      responder.sendJson(HttpResponseStatus.BAD_REQUEST, "Required target param is missing");
      return;
    }
    try {
      enforceMetricsTagsAccess(tags);
      switch (target) {
        case "tag":
          responder.sendJson(HttpResponseStatus.OK,
              GSON.toJson(metricsQueryHelper.searchTags(tags)));
          break;
        case "metric":
          responder.sendJson(HttpResponseStatus.OK,
              GSON.toJson(metricsQueryHelper.searchMetric(tags)));
          break;
        default:
          responder.sendJson(HttpResponseStatus.BAD_REQUEST,
              "Unknown target param value: " + target);
          break;
      }
    } catch (AccessException e) {
      throw e;
    } catch (IllegalArgumentException e) {
      responder.sendString(HttpResponseStatus.BAD_REQUEST, e.getMessage());
    } catch (Exception e) {
      LOG.error("Exception querying metrics ", e);
      responder.sendString(HttpResponseStatus.INTERNAL_SERVER_ERROR,
          "Internal error while querying for metrics");
    }
  }

  /**
   * REST endpoint for metrics query
   *
   * @param metrics the list metrics name
   * @param groupBy the list of tag names to group the results
   * @param tags the tags of the metric names
   */
  @POST
  @Path("/query")
  public void query(FullHttpRequest request, HttpResponder responder,
      @QueryParam("metric") List<String> metrics,
      @QueryParam("groupBy") List<String> groupBy,
      @QueryParam("tag") List<String> tags) {
    try {
      Map<String, List<String>> queryParams = new QueryStringDecoder(request.uri()).parameters();
      if (queryParams.isEmpty()) {
        if (HttpUtil.getContentLength(request) > 0) {
          Map<String, MetricsQueryHelper.QueryRequestFormat> queries =
              GSON.fromJson(request.content().toString(StandardCharsets.UTF_8),
                  new TypeToken<Map<String, MetricsQueryHelper.QueryRequestFormat>>() {
                  }.getType());
          if (queries == null || queries.isEmpty()) {
            responder.sendJson(HttpResponseStatus.BAD_REQUEST, "Batch request with empty content");
            return;
          }
          // Validate all batch entries and collect targeted namespaces before enforcing RBAC so
          // 400 vs 403 outcomes never depend on map iteration order.
          Set<NamespaceId> batchNamespaces = new LinkedHashSet<>();
          boolean batchRequiresInstanceAccess = false;
          for (MetricsQueryHelper.QueryRequestFormat queryFormat : queries.values()) {
            if (queryFormat == null) {
              throw new IllegalArgumentException("Batch query entry must not be null");
            }
            if (collectNamespacesFromTagMap(queryFormat.getTags(), batchNamespaces)) {
              batchRequiresInstanceAccess = true;
            }
          }
          enforceResolvedNamespaces(batchNamespaces, batchRequiresInstanceAccess);
          responder.sendJson(HttpResponseStatus.OK,
              GSON.toJson(metricsQueryHelper.executeBatchQueries(queries)));
          return;
        }
        responder.sendJson(HttpResponseStatus.BAD_REQUEST, "Batch request with empty content");
        return;
      }
      enforceMetricsTagsAccess(tags);
      responder.sendJson(HttpResponseStatus.OK,
          GSON.toJson(metricsQueryHelper.executeTagQuery(tags, metrics, groupBy, queryParams)));
    } catch (AccessException e) {
      throw e;
    } catch (IllegalArgumentException | JsonParseException e) {
      responder.sendString(HttpResponseStatus.BAD_REQUEST, e.getMessage());
    } catch (Exception e) {
      LOG.error("Exception querying metrics ", e);
      responder.sendString(HttpResponseStatus.INTERNAL_SERVER_ERROR,
          "Internal error while querying for metrics");
    }
  }

  @GET
  @Path("/processor/status")
  public void processorStatus(HttpRequest request, HttpResponder responder) throws Exception {
    contextAccessEnforcer.enforce(InstanceId.SELF, StandardPermission.GET);
    responder.sendJson(HttpResponseStatus.OK,
        GSON.toJson(metricsQueryHelper.getMetricStore().getMetricsProcessorStats()));
  }

  /**
   * Enforces {@link StandardPermission#GET} on every concrete non-system namespace targeted by
   * {@code tags}, and also enforces {@link InstanceId#SELF} when no namespace filter is present or
   * when any namespace filter targets {@code system}, wildcard {@code *}, or an empty value.
   */
  private void enforceMetricsTagsAccess(@Nullable List<String> tags) {
    Set<NamespaceId> namespaces = new LinkedHashSet<>();
    boolean requiresInstanceAccess = false;
    if (tags != null) {
      for (String tag : tags) {
        if (tag == null) {
          continue;
        }
        String[] parts = tag.split(":", 2);
        if (parts.length == 2 && isNamespaceTagKey(parts[0])) {
          if (isInstanceScopedNamespaceValue(parts[1])) {
            requiresInstanceAccess = true;
          } else {
            namespaces.add(new NamespaceId(parts[1]));
          }
        }
      }
    }
    enforceResolvedNamespaces(namespaces, requiresInstanceAccess);
  }

  /**
   * Parses and validates every concrete non-system namespace in {@code tagMap} into
   * {@code namespaces}, returning {@code true} if {@code tagMap} also requires instance-level
   * {@link InstanceId#SELF} access (no namespace filter, {@code system}, {@code *}, or empty).
   */
  private boolean collectNamespacesFromTagMap(@Nullable Map<String, String> tagMap,
      Set<NamespaceId> namespaces) {
    boolean hasConcreteNamespace = false;
    boolean requiresInstanceAccess = false;
    if (tagMap != null) {
      for (Map.Entry<String, String> entry : tagMap.entrySet()) {
        if (entry.getKey() != null && isNamespaceTagKey(entry.getKey())) {
          if (isInstanceScopedNamespaceValue(entry.getValue())) {
            requiresInstanceAccess = true;
          } else {
            namespaces.add(new NamespaceId(entry.getValue()));
            hasConcreteNamespace = true;
          }
        }
      }
    }
    return requiresInstanceAccess || !hasConcreteNamespace;
  }

  /**
   * Enforces {@link StandardPermission#GET} on {@link InstanceId#SELF} when required (or when no
   * concrete namespace was specified) AND on every validated concrete {@link NamespaceId}.
   */
  private void enforceResolvedNamespaces(Set<NamespaceId> namespaces,
      boolean requiresInstanceAccess) {
    if (requiresInstanceAccess || namespaces.isEmpty()) {
      contextAccessEnforcer.enforce(InstanceId.SELF, StandardPermission.GET);
    }
    for (NamespaceId namespaceId : namespaces) {
      contextAccessEnforcer.enforce(namespaceId, StandardPermission.GET);
    }
  }

  private boolean isNamespaceTagKey(String key) {
    return MetricsQueryHelper.NAMESPACE_STRING.equals(key)
        || Constants.Metrics.Tag.NAMESPACE.equals(key);
  }

  private boolean isInstanceScopedNamespaceValue(@Nullable String value) {
    return value == null || value.isEmpty() || WILDCARD_TAG_VALUE.equals(value)
        || NamespaceId.SYSTEM.getNamespace().equals(value);
  }
}
