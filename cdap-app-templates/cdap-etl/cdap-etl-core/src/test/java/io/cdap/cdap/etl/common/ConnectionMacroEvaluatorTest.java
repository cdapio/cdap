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

package io.cdap.cdap.etl.common;

import com.google.common.collect.ImmutableMap;
import com.google.gson.Gson;
import io.cdap.cdap.api.ServiceDiscoverer;
import io.cdap.cdap.api.exception.ProgramFailureException;
import io.cdap.cdap.api.macro.InvalidMacroException;
import io.cdap.cdap.api.macro.MacroEvaluator;
import io.cdap.cdap.app.services.AbstractServiceDiscoverer;
import io.cdap.cdap.common.internal.remote.DefaultInternalAuthenticator;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.service.ServiceDiscoverable;
import io.cdap.cdap.etl.proto.ArtifactSelectorConfig;
import io.cdap.cdap.etl.proto.connection.Connection;
import io.cdap.cdap.etl.proto.connection.PluginInfo;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.security.auth.context.AuthenticationTestContext;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.ws.rs.DefaultValue;
import javax.ws.rs.GET;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import javax.ws.rs.QueryParam;
import org.apache.twill.discovery.Discoverable;
import org.apache.twill.discovery.InMemoryDiscoveryService;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Unit tests for {@link ConnectionMacroEvaluator}.
 */
public class ConnectionMacroEvaluatorTest {

  private static final Gson GSON = new Gson();
  private static final String NAMESPACE = "default";
  private static final String FORBIDDEN_CONN = "forbidden-conn";

  private static NettyHttpService httpService;
  private static ServiceDiscoverer serviceDiscoverer;
  private static MockConnectionHandler handler;

  @BeforeClass
  public static void init() throws Exception {
    handler = new MockConnectionHandler();
    httpService = NettyHttpService.builder("ConnectionMacroEvaluatorTest")
        .setHttpHandlers(handler)
        .build();
    httpService.start();

    InMemoryDiscoveryService discoveryService = new InMemoryDiscoveryService();
    String discoveryName = ServiceDiscoverable.getName(NamespaceId.SYSTEM.getNamespace(),
                                                       Constants.PIPELINEID, ProgramType.SERVICE,
                                                       Constants.STUDIO_SERVICE_NAME);
    discoveryService.register(new Discoverable(discoveryName, httpService.getBindAddress()));
    RemoteClientFactory remoteClientFactory = new RemoteClientFactory(
        discoveryService, new DefaultInternalAuthenticator(new AuthenticationTestContext()));
    serviceDiscoverer = new AbstractServiceDiscoverer(NamespaceId.DEFAULT.app("testapp").spark("testspark")) {
      @Override
      protected RemoteClientFactory getRemoteClientFactory() {
        return remoteClientFactory;
      }
    };
  }

  @AfterClass
  public static void finish() throws Exception {
    httpService.stop();
  }

  @Before
  public void reset() {
    handler.reset();
  }

  @Test
  public void testEvaluateMapSendsRequireUseTrue() {
    MacroEvaluator evaluator = new ConnectionMacroEvaluator(NAMESPACE, serviceDiscoverer);
    Map<String, String> props = evaluator.evaluateMap(ConnectionMacroEvaluator.FUNCTION_NAME, "my-conn");
    Assert.assertEquals(ImmutableMap.of("host", "db.internal", "password", "secret-val"), props);
    Assert.assertEquals(1, handler.requestCount.get());
    Assert.assertEquals("my-conn", handler.lastConnection.get());
    Assert.assertEquals(Boolean.TRUE, handler.lastRequireUse.get());
    Assert.assertTrue("Expected ?requireUse=true in request URI: " + handler.lastUri.get(),
                      handler.lastUri.get().endsWith("/v1/contexts/default/connections/my-conn?requireUse=true"));
  }

  @Test
  public void testEvaluateMapUrlEncodesSpecialCharactersInConnectionName() {
    MacroEvaluator evaluator = new ConnectionMacroEvaluator(NAMESPACE, serviceDiscoverer);
    String specialName = "conn?requireUse=false&x=1#frag name";
    Map<String, String> props = evaluator.evaluateMap(ConnectionMacroEvaluator.FUNCTION_NAME, specialName);
    Assert.assertEquals(ImmutableMap.of("host", "db.internal", "password", "secret-val"), props);
    Assert.assertEquals(1, handler.requestCount.get());
    Assert.assertEquals(Boolean.TRUE, handler.lastRequireUse.get());
    Assert.assertTrue("Expected encoded connection name and ?requireUse=true in URI: " + handler.lastUri.get(),
                      handler.lastUri.get().endsWith(
                          "/v1/contexts/default/connections/"
                              + "conn%3FrequireUse%3Dfalse%26x%3D1%23frag+name?requireUse=true"));
  }

  @Test
  public void testEvaluateMapForbiddenIsNonRetryable() {
    MacroEvaluator evaluator = new ConnectionMacroEvaluator(NAMESPACE, serviceDiscoverer);
    try {
      evaluator.evaluateMap(ConnectionMacroEvaluator.FUNCTION_NAME, FORBIDDEN_CONN);
      Assert.fail("Expected ProgramFailureException on HTTP 403");
    } catch (ProgramFailureException e) {
      Assert.assertEquals("403", e.getErrorCode());
      Assert.assertEquals(Boolean.FALSE, e.isDependency());
    }
    Assert.assertEquals("HTTP 403 must not be retried", 1, handler.requestCount.get());
    Assert.assertEquals(Boolean.TRUE, handler.lastRequireUse.get());
  }

  @Test
  public void testEvaluateMapInvalidArityAndEvaluateUnsupported() {
    MacroEvaluator evaluator = new ConnectionMacroEvaluator(NAMESPACE, serviceDiscoverer);
    try {
      evaluator.evaluateMap(ConnectionMacroEvaluator.FUNCTION_NAME, "a", "b");
      Assert.fail("Expected InvalidMacroException for wrong argument count");
    } catch (InvalidMacroException expected) {
      Assert.assertTrue(expected.getMessage().contains("exactly 1"));
    }

    try {
      evaluator.evaluate(ConnectionMacroEvaluator.FUNCTION_NAME, "my-conn");
      Assert.fail("Expected UnsupportedOperationException for string evaluate");
    } catch (UnsupportedOperationException expected) {
      Assert.assertTrue(expected.getMessage().contains("evaluateMacroMap"));
    }

    for (String invalidName : new String[]{"", "   ", ".", ".."}) {
      try {
        evaluator.evaluateMap(ConnectionMacroEvaluator.FUNCTION_NAME, invalidName);
        Assert.fail("Expected InvalidMacroException for connection name: '" + invalidName + "'");
      } catch (InvalidMacroException expected) {
        Assert.assertTrue(expected.getMessage().contains("non-empty connection name"));
      }
    }
    Assert.assertEquals("Invalid connection names must not issue HTTP requests", 0, handler.requestCount.get());
  }

  /**
   * Minimal mock Studio connection endpoint for verifying request path, query parameters, and status handling.
   */
  public static final class MockConnectionHandler extends AbstractHttpHandler {

    private final AtomicInteger requestCount = new AtomicInteger();
    private final AtomicReference<String> lastUri = new AtomicReference<>();
    private final AtomicReference<String> lastConnection = new AtomicReference<>();
    private final AtomicReference<Boolean> lastRequireUse = new AtomicReference<>();

    private void reset() {
      requestCount.set(0);
      lastUri.set(null);
      lastConnection.set(null);
      lastRequireUse.set(null);
    }

    @Path("/v3/namespaces/system/apps/" + Constants.PIPELINEID + "/services/"
        + Constants.STUDIO_SERVICE_NAME
        + "/methods/v1/contexts/{context}/connections/{connection}")
    @GET
    public void getConnection(HttpRequest request, HttpResponder responder,
                              @PathParam("context") String namespace,
                              @PathParam("connection") String connection,
                              @QueryParam("requireUse") @DefaultValue("false") boolean requireUse) {
      requestCount.incrementAndGet();
      lastUri.set(request.uri());
      lastConnection.set(connection);
      lastRequireUse.set(requireUse);
      if (FORBIDDEN_CONN.equals(connection)) {
        responder.sendString(HttpResponseStatus.FORBIDDEN, "Unauthorized to use connection");
        return;
      }
      PluginInfo plugin = new PluginInfo(
          "MySQL", "connector", "Database",
          ImmutableMap.of("host", "db.internal", "password", "secret-val"),
          new ArtifactSelectorConfig("SYSTEM", "mysql", "1.0.0"));
      Connection conn = new Connection(connection, connection, "MySQL", "desc",
                                       false, false, 100L, 200L, plugin);
      responder.sendString(HttpResponseStatus.OK, GSON.toJson(conn));
    }
  }
}
