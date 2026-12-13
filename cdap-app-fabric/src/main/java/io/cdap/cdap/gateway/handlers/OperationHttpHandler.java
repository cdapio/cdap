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

package io.cdap.cdap.gateway.handlers;

import com.google.common.collect.ImmutableMap;
import com.google.gson.Gson;
import com.google.inject.Inject;
import io.cdap.cdap.api.feature.FeatureFlagsProvider;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.ForbiddenException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.Constants.AppFabric;
import io.cdap.cdap.common.feature.DefaultFeatureFlagsProvider;
import io.cdap.cdap.features.Feature;
import io.cdap.cdap.gateway.handlers.util.AbstractAppFabricHttpHandler;
import io.cdap.cdap.internal.operation.OperationLifecycleManager;
import io.cdap.cdap.internal.operation.OperationRunFilter;
import io.cdap.cdap.internal.operation.OperationRunNotFoundException;
import io.cdap.cdap.internal.operation.OperationStatePublisher;
import io.cdap.cdap.internal.operation.ScanOperationRunsRequest;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.OperationRunId;
import io.cdap.cdap.proto.operation.OperationRun;
import io.cdap.cdap.proto.operation.OperationRunStatus;
import io.cdap.cdap.proto.operation.OperationType;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.cdap.security.spi.authorization.ContextAccessEnforcer;
import io.cdap.http.HttpHandler;
import io.cdap.http.HttpResponder;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.ws.rs.GET;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import javax.ws.rs.QueryParam;

/**
 * The {@link HttpHandler} for handling REST calls to operation endpoints.
 */
@Path(Constants.Gateway.API_VERSION_3 + "/namespaces/{namespace-id}/operations")
public class OperationHttpHandler extends AbstractAppFabricHttpHandler {

  private final OperationLifecycleManager operationLifecycleManager;
  private final ContextAccessEnforcer contextAccessEnforcer;
  private final int batchSize;
  private static final Pattern KEY_VALUE_PATTERN = Pattern.compile("(\"?)(\\w+)=(\\w+)(\"?)");
  private static final String FILTER_SPLITTER = "AND";
  private final FeatureFlagsProvider featureFlagsProvider;
  private static final Gson GSON = new Gson();
  public static final String OPERATIONS_LIST_PAGINATED_KEY = "operations";

  /**
   * Constructs an {@link OperationHttpHandler}.
   *
   * @param cConf cluster configuration
   * @param operationLifecycleManager lifecycle manager for operation runs
   * @param statePublisher operation state publisher
   * @param contextAccessEnforcer RBAC enforcer authorizing operation queries and stop requests
   */
  @Inject
  OperationHttpHandler(CConfiguration cConf, OperationLifecycleManager operationLifecycleManager,
      OperationStatePublisher statePublisher, ContextAccessEnforcer contextAccessEnforcer) {
    this.batchSize = cConf.getInt(AppFabric.STREAMING_BATCH_SIZE);
    this.operationLifecycleManager = operationLifecycleManager;
    this.contextAccessEnforcer = Objects.requireNonNull(contextAccessEnforcer,
        "contextAccessEnforcer");
    this.featureFlagsProvider = new DefaultFeatureFlagsProvider(cConf);
  }

  /**
   * API to fetch all running operations in a namespace.
   *
   * @param namespaceId Namespace to fetch runs from
   * @param pageToken the token identifier for the current page requested in a paginated
   *     request
   * @param pageSize the number of application details returned in a paginated request
   * @param filter optional filters in EBNF grammar. Currently Only one status and one type
   *     filter is supported with AND expression.
   */
  @GET
  @Path("/")
  public void scanOperations(
      HttpRequest request,
      HttpResponder responder,
      @PathParam("namespace-id") String namespaceId,
      @QueryParam("pageToken") String pageToken,
      @QueryParam("pageSize") Integer pageSize,
      @QueryParam("filter") String filter)
      throws BadRequestException, IOException, ForbiddenException {
    NamespaceId namespace = validateNamespaceId(namespaceId);
    contextAccessEnforcer.enforce(namespace, StandardPermission.GET);
    checkSourceControlMultiAppFeatureFlag();
    JsonPaginatedListResponder.respond(
        GSON,
        responder,
        OPERATIONS_LIST_PAGINATED_KEY,
        jsonListResponder -> {
          AtomicReference<OperationRun> lastRun = new AtomicReference<>();
          ScanOperationRunsRequest scanRequest = getScanRequest(namespaceId, pageToken, pageSize,
              filter);
          boolean pageLimitReached = false;
          try {
            pageLimitReached =
                operationLifecycleManager.scanOperations(
                    scanRequest,
                    batchSize,
                    runDetail -> {
                      OperationRun run = runDetail.getRun();
                      jsonListResponder.send(run);
                      lastRun.set(run);
                    });
          } catch (IOException e) {
            responder.sendString(HttpResponseStatus.INTERNAL_SERVER_ERROR, e.getMessage());
          } catch (OperationRunNotFoundException e) {
            responder.sendString(HttpResponseStatus.BAD_REQUEST, e.getMessage());
          }
          OperationRun run = lastRun.get();
          return !pageLimitReached || run == null ? null : run.getId();
        });
  }

  /**
   * API to fetch operation run by id.
   *
   * @param namespaceId Namespace to fetch runs from
   * @param runId id of the operation run
   */
  @GET
  @Path("/{id}")
  public void getOperationRun(
      HttpRequest request,
      HttpResponder responder,
      @PathParam("namespace-id") String namespaceId,
      @PathParam("id") String runId)
      throws BadRequestException, OperationRunNotFoundException, IOException, ForbiddenException {
    NamespaceId namespace = validateNamespaceId(namespaceId);
    if (runId == null || runId.isEmpty()) {
      throw new BadRequestException("runId cannot be empty");
    }
    contextAccessEnforcer.enforce(namespace, StandardPermission.GET);
    checkSourceControlMultiAppFeatureFlag();
    OperationRunId operationRunId = new OperationRunId(namespace.getNamespace(), runId);
    responder.sendJson(
        HttpResponseStatus.OK,
        GSON.toJson(operationLifecycleManager.getOperationRun(operationRunId).getRun()));
  }

  /**
   * API to stop operation run by id.
   *
   * @param namespaceId Namespace to fetch runs from
   * @param runId id of the operation run
   */
  @POST
  @Path("/{id}/stop")
  public void failOperation(FullHttpRequest request, HttpResponder responder,
      @PathParam("namespace-id") String namespaceId,
      @PathParam("id") String runId)
      throws OperationRunNotFoundException, IOException, BadRequestException, ForbiddenException {
    NamespaceId namespace = validateNamespaceId(namespaceId);
    if (runId == null || runId.isEmpty()) {
      throw new BadRequestException("runId cannot be empty");
    }
    contextAccessEnforcer.enforce(namespace, StandardPermission.UPDATE);
    checkSourceControlMultiAppFeatureFlag();
    OperationRunId operationRunId = new OperationRunId(namespace.getNamespace(), runId);
    operationLifecycleManager.sendStopNotification(operationRunId);
    responder.sendStatus(HttpResponseStatus.OK);
  }

  private ScanOperationRunsRequest getScanRequest(
      String namespaceId, String pageToken, Integer pageSize, String filterStr)
      throws IllegalArgumentException {
    ScanOperationRunsRequest.Builder builder = ScanOperationRunsRequest.builder();
    builder.setNamespace(namespaceId);
    if (pageSize != null) {
      builder.setLimit(pageSize);
    }
    if (pageToken != null) {
      builder.setScanAfter(pageToken);
    }
    if (filterStr != null && !filterStr.isEmpty()) {
      OperationRunFilter operationRunFilter = getFilter(filterStr);
      builder.setFilter(operationRunFilter);
    }
    return builder.build();
  }

  // TODO(CDAP-20895) : Add unit tests for extracting OperationRunFilter from filter string
  private OperationRunFilter getFilter(String filterStr) throws IllegalArgumentException {
    ImmutableMap<String, String> filterKeyValMap = parseKeyValStr(filterStr, FILTER_SPLITTER);
    OperationType operationType = null;
    OperationRunStatus operationStatus = null;

    for (Map.Entry<String, String> entry : filterKeyValMap.entrySet()) {
      String filterValue = entry.getValue();
      OperationFilterKey filterKey = OperationFilterKey.valueOf(entry.getKey());

      try {
        switch (filterKey) {
          case TYPE:
            operationType = OperationType.valueOf(filterValue);
            break;
          case STATUS:
            operationStatus = OperationRunStatus.valueOf(filterValue);
            break;
          default:
            throw new IllegalArgumentException("Unknown filter key: " + filterKey);
        }
      } catch (IllegalArgumentException e) {
        throw new IllegalArgumentException("Invalid " + filterKey.name() + ": " + filterValue, e);
      }
    }
    return new OperationRunFilter(operationType, operationStatus);
  }

  /**
   * Parses a string containing key-value pairs separated by a specified splitter. The string is
   * enclosed within quotes.
   *
   * @param input The input string containing key-value pairs.
   * @param splitter The string used to split key-value pairs.
   * @return A {@code Map<String, String>} containing the parsed key-value pairs.
   * @throws IllegalArgumentException If the input does not match the expected key=val pair
   *     pattern.
   */
  private static ImmutableMap<String, String> parseKeyValStr(String input, String splitter) {
    ImmutableMap.Builder<String, String> keyValMap = ImmutableMap.<String, String>builder();
    String[] keyValPairs = input.split(splitter);

    for (String keyValPair : keyValPairs) {
      Matcher matcher = KEY_VALUE_PATTERN.matcher(keyValPair.trim());

      if (matcher.matches()) {
        keyValMap.put(matcher.group(2).trim().toUpperCase(), matcher.group(3).trim().toUpperCase());
      } else {
        throw new IllegalArgumentException("Invalid filter key=val pair: " + keyValPair);
      }
    }
    return keyValMap.build();
  }

  private NamespaceId validateNamespaceId(String namespaceId) throws BadRequestException {
    try {
      return new NamespaceId(namespaceId);
    } catch (IllegalArgumentException e) {
      throw new BadRequestException(e.getMessage(), e);
    }
  }

  private void checkSourceControlMultiAppFeatureFlag() throws ForbiddenException {
    if (!Feature.SOURCE_CONTROL_MANAGEMENT_MULTI_APP.isEnabled(featureFlagsProvider)) {
      throw new ForbiddenException(
          "Source Control Management Multiple Apps feature is not enabled.");
    }
  }

  private enum OperationFilterKey {
    TYPE,
    STATUS
  }
}
