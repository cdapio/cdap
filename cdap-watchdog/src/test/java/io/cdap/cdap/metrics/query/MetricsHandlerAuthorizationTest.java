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

package io.cdap.cdap.metrics.query;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.cdap.cdap.api.metrics.MetricStore;
import io.cdap.cdap.common.HttpExceptionHandler;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.proto.MetricQueryResult;
import io.cdap.cdap.proto.element.EntityType;
import io.cdap.cdap.proto.id.EntityId;
import io.cdap.cdap.proto.id.InstanceId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.security.Authorizable;
import io.cdap.cdap.proto.security.Permission;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.cdap.security.spi.authorization.ContextAccessEnforcer;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Authorization unit tests for {@link MetricsHandler}.
 */
public class MetricsHandlerAuthorizationTest {

  private static final Principal TEST_PRINCIPAL =
      new Principal("metrics-user", Principal.PrincipalType.USER);

  private MetricsQueryHelper queryHelper;
  private MetricStore metricStore;
  private StubContextAccessEnforcer enforcer;
  private MetricsHandler handler;

  @Before
  public void setUp() throws Exception {
    queryHelper = mock(MetricsQueryHelper.class);
    metricStore = mock(MetricStore.class);
    when(queryHelper.getMetricStore()).thenReturn(metricStore);
    when(metricStore.getMetricsProcessorStats()).thenReturn(Collections.emptyMap());
    when(queryHelper.searchTags(anyList())).thenReturn(Collections.emptyList());
    when(queryHelper.searchMetric(anyList())).thenReturn(Collections.emptyList());
    when(queryHelper.executeTagQuery(anyList(), anyList(), anyList(), anyMap()))
        .thenReturn(new MetricQueryResult(0, 0, new MetricQueryResult.TimeSeries[0], 1));
    when(queryHelper.executeBatchQueries(anyMap())).thenReturn(Collections.emptyMap());

    enforcer = new StubContextAccessEnforcer();
    handler = new MetricsHandler(queryHelper, enforcer);
  }

  @Test
  public void testSearchEnforcesNamespaceAndInstanceAccess() throws Exception {
    enforcer.grant(new NamespaceId("ns1"), StandardPermission.GET);

    HttpResponder okResponder = mock(HttpResponder.class);
    handler.search(mock(HttpRequest.class), okResponder, "metric",
        Collections.singletonList("namespace:ns1"));
    verify(okResponder).sendJson(eq(HttpResponseStatus.OK), anyString());

    // Foreign namespace denied
    assertUnauthorized(() -> handler.search(mock(HttpRequest.class), mock(HttpResponder.class),
        "metric", Collections.singletonList("namespace:ns2")));
    // Raw "ns:" tag key cannot bypass namespace authorization
    assertUnauthorized(() -> handler.search(mock(HttpRequest.class), mock(HttpResponder.class),
        "metric", Collections.singletonList("ns:ns2")));
    // Conflicting human + raw namespace tags enforce BOTH
    assertUnauthorized(() -> handler.search(mock(HttpRequest.class), mock(HttpResponder.class),
        "metric", Arrays.asList("namespace:ns1", "ns:ns2")));
    // Omitted, wildcard, and system namespace tags require InstanceId.SELF GET
    assertUnauthorized(() -> handler.search(mock(HttpRequest.class), mock(HttpResponder.class),
        "tag", Collections.emptyList()));
    assertUnauthorized(() -> handler.search(mock(HttpRequest.class), mock(HttpResponder.class),
        "tag", Collections.singletonList("namespace:*")));
    assertUnauthorized(() -> handler.search(mock(HttpRequest.class), mock(HttpResponder.class),
        "tag", Collections.singletonList("namespace:system")));

    enforcer.grant(InstanceId.SELF, StandardPermission.GET);
    HttpResponder instanceResponder = mock(HttpResponder.class);
    handler.search(mock(HttpRequest.class), instanceResponder, "tag",
        Collections.singletonList("namespace:system"));
    verify(instanceResponder).sendJson(eq(HttpResponseStatus.OK), anyString());

    // Combined namespace:system + namespace:ns2 MUST enforce BOTH InstanceId.SELF AND ns2
    assertUnauthorized(() -> handler.search(mock(HttpRequest.class), mock(HttpResponder.class),
        "metric", Arrays.asList("namespace:system", "namespace:ns2")));
  }

  @Test
  public void testTagQueryEnforcesNamespaceAndInstanceAccess() throws Exception {
    enforcer.grant(new NamespaceId("ns1"), StandardPermission.GET);

    FullHttpRequest req = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST,
        "/v3/metrics/query?tag=namespace:ns1&metric=system.reads");
    HttpResponder okResponder = mock(HttpResponder.class);
    handler.query(req, okResponder, Collections.singletonList("system.reads"),
        Collections.emptyList(), Collections.singletonList("namespace:ns1"));
    verify(okResponder).sendJson(eq(HttpResponseStatus.OK), anyString());

    FullHttpRequest deniedReq = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST,
        "/v3/metrics/query?tag=namespace:ns2&metric=system.reads");
    assertUnauthorized(() -> handler.query(deniedReq, mock(HttpResponder.class),
        Collections.singletonList("system.reads"), Collections.emptyList(),
        Collections.singletonList("namespace:ns2")));
    verify(queryHelper, never()).executeTagQuery(eq(Collections.singletonList("namespace:ns2")),
        anyList(), anyList(), anyMap());
  }

  @Test
  public void testBatchQueryEnforcesEverySubQueryBeforeExecution() throws Exception {
    enforcer.grant(new NamespaceId("ns1"), StandardPermission.GET);

    String mixedBatch = "{"
        + "\"q1\":{\"tags\":{\"namespace\":\"ns1\"},\"metrics\":[\"m1\"]},"
        + "\"q2\":{\"tags\":{\"namespace\":\"ns2\"},\"metrics\":[\"m2\"]}"
        + "}";
    FullHttpRequest mixedReq = buildPostRequest("/v3/metrics/query", mixedBatch);
    assertUnauthorized(() -> handler.query(mixedReq, mock(HttpResponder.class),
        Collections.emptyList(), Collections.emptyList(), Collections.emptyList()));
    verify(queryHelper, never()).executeBatchQueries(any());

    String rawTagBatch = "{\"q1\":{\"tags\":{\"ns\":\"ns2\"},\"metrics\":[\"m1\"]}}";
    FullHttpRequest rawReq = buildPostRequest("/v3/metrics/query", rawTagBatch);
    assertUnauthorized(() -> handler.query(rawReq, mock(HttpResponder.class),
        Collections.emptyList(), Collections.emptyList(), Collections.emptyList()));
    verify(queryHelper, never()).executeBatchQueries(any());

    String okBatch = "{\"q1\":{\"tags\":{\"namespace\":\"ns1\"},\"metrics\":[\"m1\"]}}";
    FullHttpRequest okReq = buildPostRequest("/v3/metrics/query", okBatch);
    HttpResponder okResponder = mock(HttpResponder.class);
    handler.query(okReq, okResponder, Collections.emptyList(), Collections.emptyList(),
        Collections.emptyList());
    verify(okResponder).sendJson(eq(HttpResponseStatus.OK), anyString());
    verify(queryHelper).executeBatchQueries(anyMap());

    // Combined system + unauthorized concrete namespace in batch tags must STILL fail closed
    enforcer.grant(InstanceId.SELF, StandardPermission.GET);
    String combinedBatch =
        "{\"q1\":{\"tags\":{\"ns\":\"system\",\"namespace\":\"ns2\"},\"metrics\":[\"m1\"]}}";
    FullHttpRequest combinedReq = buildPostRequest("/v3/metrics/query", combinedBatch);
    assertUnauthorized(() -> handler.query(combinedReq, mock(HttpResponder.class),
        Collections.emptyList(), Collections.emptyList(), Collections.emptyList()));
  }

  /**
   * Exercises real {@link MetricsHandler} with real {@link MetricsQueryHelper} and
   * {@link HttpExceptionHandler} over live Netty HTTP sockets to verify {@code 403}, {@code 400},
   * and {@code 200} status mapping across search, tag query, and batch JSON queries.
   */
  @Test
  public void testNettyHttpIntegrationWithRealMetricsQueryHelper() throws Exception {
    MetricStore store = mock(MetricStore.class);
    when(store.findNextAvailableTags(any())).thenReturn(Collections.emptyList());
    when(store.findMetricNames(any())).thenReturn(Collections.emptyList());
    when(store.query(any())).thenReturn(Collections.emptyList());

    StubContextAccessEnforcer liveEnforcer = new StubContextAccessEnforcer();
    liveEnforcer.grant(new NamespaceId("ns1"), StandardPermission.GET);
    liveEnforcer.grant(InstanceId.SELF, StandardPermission.GET);

    MetricsQueryHelper realHelper = new MetricsQueryHelper(store, CConfiguration.create());
    MetricsHandler liveHandler = new MetricsHandler(realHelper, liveEnforcer);
    NettyHttpService httpService = NettyHttpService.builder("metrics-auth-http-test")
        .setHost("127.0.0.1")
        .setPort(0)
        .setHttpHandlers(liveHandler)
        .setExceptionHandler(new HttpExceptionHandler())
        .build();
    httpService.start();
    try {
      InetSocketAddress addr = httpService.getBindAddress();

      // Authorized namespace search & tag query -> 200
      Assert.assertEquals(200,
          httpCall(addr, "POST", "/v3/metrics/search?target=metric&tag=namespace:ns1", null));
      Assert.assertEquals(200, httpCall(addr, "POST",
          "/v3/metrics/query?tag=namespace:ns1&metric=system.reads&aggregate=true", null));

      // Unauthorized foreign namespace -> 403
      Assert.assertEquals(403,
          httpCall(addr, "POST", "/v3/metrics/search?target=metric&tag=namespace:ns2", null));
      // Combined system + unauthorized ns2 -> 403 even with InstanceId.SELF GET
      Assert.assertEquals(403, httpCall(addr, "POST",
          "/v3/metrics/query?tag=namespace:system&tag=namespace:ns2&metric=system.reads", null));
      Assert.assertEquals(403, httpCall(addr, "POST", "/v3/metrics/query",
          "{\"q1\":{\"tags\":{\"ns\":\"system\",\"namespace\":\"ns2\"},\"metrics\":[\"m1\"]}}"));

      // Invalid namespace syntax -> 400 Bad Request even when combined with unauthorized ns2
      Assert.assertEquals(400, httpCall(addr, "POST", "/v3/metrics/query",
          "{\"q1\":{\"tags\":{\"namespace\":\"ns2\"},\"metrics\":[\"m1\"]},"
              + "\"q2\":{\"tags\":{\"namespace\":\"bad/ns\"},\"metrics\":[\"m1\"]}}"));

      // Authorized batch JSON query -> 200
      Assert.assertEquals(200, httpCall(addr, "POST", "/v3/metrics/query",
          "{\"q1\":{\"tags\":{\"namespace\":\"ns1\"},\"metrics\":[\"m1\"],"
              + "\"timeRange\":{\"aggregate\":true}}}"));
    } finally {
      httpService.stop();
    }
  }

  private static int httpCall(InetSocketAddress addr, String method, String path,
      @Nullable String body) throws Exception {
    URL url = new URL("http", addr.getHostName(), addr.getPort(), path);
    HttpURLConnection conn = (HttpURLConnection) url.openConnection();
    conn.setRequestMethod(method);
    if (body != null) {
      conn.setDoOutput(true);
      conn.setRequestProperty("Content-Type", "application/json");
      byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
      try (OutputStream out = conn.getOutputStream()) {
        out.write(bytes);
      }
    }
    try {
      return conn.getResponseCode();
    } finally {
      conn.disconnect();
    }
  }

  @Test
  public void testEmptyBatchQueryReturnsBadRequestWithoutExecuting() throws Exception {
    FullHttpRequest emptyReq = new DefaultFullHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.POST, "/v3/metrics/query");
    emptyReq.headers().set(HttpHeaderNames.CONTENT_LENGTH, 0);
    HttpResponder responder = mock(HttpResponder.class);
    handler.query(emptyReq, responder, Collections.emptyList(), Collections.emptyList(),
        Collections.emptyList());
    verify(responder).sendJson(eq(HttpResponseStatus.BAD_REQUEST), anyString());
    verify(queryHelper, never()).executeTagQuery(any(), any(), any(), any());
    verify(queryHelper, never()).executeBatchQueries(any());
  }

  @Test
  public void testProcessorStatusEnforcesInstanceGet() throws Exception {
    assertUnauthorized(() -> handler.processorStatus(
        mock(HttpRequest.class), mock(HttpResponder.class)));
    verify(metricStore, never()).getMetricsProcessorStats();

    enforcer.grant(InstanceId.SELF, StandardPermission.GET);
    HttpResponder okResponder = mock(HttpResponder.class);
    handler.processorStatus(mock(HttpRequest.class), okResponder);
    verify(okResponder).sendJson(eq(HttpResponseStatus.OK), anyString());
  }

  private static FullHttpRequest buildPostRequest(String uri, String body) {
    byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
    FullHttpRequest req = new DefaultFullHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.POST, uri, Unpooled.wrappedBuffer(bytes));
    req.headers().set(HttpHeaderNames.CONTENT_LENGTH, bytes.length);
    return req;
  }

  private static void assertUnauthorized(ThrowingRunnable action) throws Exception {
    try {
      action.run();
      Assert.fail("Expected UnauthorizedException");
    } catch (UnauthorizedException expected) {
      // expected
    }
  }

  @FunctionalInterface
  private interface ThrowingRunnable {
    void run() throws Exception;
  }

  private static final class StubContextAccessEnforcer implements ContextAccessEnforcer {

    private final Map<EntityId, Set<Permission>> grants = new HashMap<>();

    void grant(EntityId entity, Permission permission) {
      grants.computeIfAbsent(entity, k -> new HashSet<>()).add(permission);
    }

    @Override
    public void enforce(EntityId entity, Permission permission) throws UnauthorizedException {
      enforce(entity, Collections.singleton(permission));
    }

    @Override
    public void enforce(EntityId entity, Set<? extends Permission> permissions)
        throws UnauthorizedException {
      Authorizable.fromEntityId(entity);
      Set<Permission> allowed = grants.getOrDefault(entity, Collections.emptySet());
      if (!allowed.containsAll(permissions)) {
        throw new UnauthorizedException(TEST_PRINCIPAL, permissions, entity);
      }
    }

    @Override
    public void enforceOnParent(EntityType entityType, EntityId parentId, Permission permission)
        throws UnauthorizedException {
      Authorizable.fromEntityId(parentId, entityType);
      throw new UnauthorizedException(TEST_PRINCIPAL, Collections.singleton(permission), parentId);
    }

    @Override
    public Set<? extends EntityId> isVisible(Set<? extends EntityId> entityIds) {
      return Collections.emptySet();
    }
  }
}
