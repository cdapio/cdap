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

package io.cdap.cdap.common.internal.remote;

import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.discovery.URIScheme;
import io.cdap.cdap.common.http.CommonNettyHttpServiceBuilder;
import io.cdap.cdap.common.http.DefaultHttpRequestConfig;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.common.security.auth.ChannelAuthenticationMode;
import io.cdap.cdap.common.security.auth.ServiceEndpointAuthPolicy;
import io.cdap.cdap.common.service.ServiceDiscoverable;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.security.spi.authentication.UnauthenticatedException;
import io.cdap.common.http.HttpMethod;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpResponse;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import javax.ws.rs.GET;
import javax.ws.rs.Path;
import org.apache.twill.discovery.InMemoryDiscoveryService;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Security contract tests for {@link RemoteClient} header hygiene, user-service credential
 * stripping, and typed 401 handling.
 */
public class RemoteClientSecurityTest {

  private static final AtomicReference<List<String>> CAPTURED_USER_IDS = new AtomicReference<>();
  private static final AtomicReference<List<String>> CAPTURED_TOKENS = new AtomicReference<>();
  private static final AtomicReference<List<String>> CAPTURED_AUTH_HEADERS =
      new AtomicReference<>();

  private static NettyHttpService httpService;
  private static InMemoryDiscoveryService discoveryService;

  @BeforeClass
  public static void setUpClass() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    httpService = new CommonNettyHttpServiceBuilder(
        cConf, "remote-client-security-test", new NoOpMetricsCollectionService(),
        ChannelAuthenticationMode.LOOPBACK_LOCAL, new ServiceEndpointAuthPolicy(),
        null, auditLogContexts -> { })
        .setHttpHandlers(new InspectingHandler())
        .build();
    httpService.start();

    discoveryService = new InMemoryDiscoveryService();
    discoveryService.register(URIScheme.createDiscoverable(
        Constants.Service.APP_FABRIC_HTTP, httpService));
    discoveryService.register(URIScheme.createDiscoverable(
        ServiceDiscoverable.getName(
            "default", "userapp", ProgramType.SERVICE, "usersvc"),
        httpService));
    discoveryService.register(URIScheme.createDiscoverable(
        ServiceDiscoverable.getName(
            "system", "sysapp", ProgramType.SERVICE, "syssvc"),
        httpService));
    discoveryService.register(URIScheme.createDiscoverable(
        ServiceDiscoverable.getName(
            "default", "userapp", ProgramType.SPARK, "myspark"),
        httpService));
    discoveryService.register(URIScheme.createDiscoverable(
        ServiceDiscoverable.getName(
            "system", "sysapp", ProgramType.SPARK, "sysspark"),
        httpService));
    discoveryService.register(URIScheme.createDiscoverable(
        "spk.malformed", httpService));
  }

  @AfterClass
  public static void tearDownClass() throws Exception {
    if (httpService != null) {
      httpService.stop();
    }
  }

  @Before
  public void resetCaptures() {
    CAPTURED_USER_IDS.set(null);
    CAPTURED_TOKENS.set(null);
    CAPTURED_AUTH_HEADERS.set(null);
  }

  @Test
  public void testRejectsCallerSuppliedIdentityHeaders() {
    RemoteClientFactory factory = new RemoteClientFactory(discoveryService,
        headerSetter -> {
          headerSetter.accept(Constants.Security.Headers.USER_ID, "alice");
          headerSetter.accept(Constants.Security.Headers.RUNTIME_TOKEN, "CDAP-External tok");
        });
    RemoteClient client = factory.createRemoteClient(
        Constants.Service.APP_FABRIC_HTTP, new DefaultHttpRequestConfig(false), "/v3");

    HttpRequest forgedUserReq = client.requestBuilder(HttpMethod.GET, "echo")
        .addHeader("cdap-userid", "admin")
        .build();
    try {
      client.execute(forgedUserReq);
      Assert.fail("Expected IllegalArgumentException when caller adds CDAP-UserId");
    } catch (IllegalArgumentException expected) {
      // expected
    } catch (Exception e) {
      Assert.fail("Unexpected exception: " + e);
    }

    HttpRequest forgedTokenReq = client.requestBuilder(HttpMethod.GET, "echo")
        .addHeader("x-cdap-runtime-token", "CDAP-Internal forged")
        .build();
    try {
      client.execute(forgedTokenReq);
      Assert.fail("Expected IllegalArgumentException when caller adds X-CDAP-Runtime-Token");
    } catch (IllegalArgumentException expected) {
      // expected
    } catch (Exception e) {
      Assert.fail("Unexpected exception: " + e);
    }
  }

  @Test
  public void testSingleValuedIdentityHeaderReplacement() throws Exception {
    // Authenticator intentionally attempts to emit two values; RemoteClient must keep single value.
    InternalAuthenticator duplicateEmittingAuth = headerSetter -> {
      headerSetter.accept(Constants.Security.Headers.USER_ID, "first");
      headerSetter.accept(Constants.Security.Headers.USER_ID, "alice");
      headerSetter.accept(Constants.Security.Headers.RUNTIME_TOKEN, "CDAP-External tok1");
      headerSetter.accept(Constants.Security.Headers.RUNTIME_TOKEN, "CDAP-External tok2");
    };
    RemoteClientFactory factory = new RemoteClientFactory(discoveryService, duplicateEmittingAuth);
    RemoteClient client = factory.createRemoteClient(
        Constants.Service.APP_FABRIC_HTTP, new DefaultHttpRequestConfig(false), "/v3");

    HttpResponse response = client.execute(client.requestBuilder(HttpMethod.GET, "echo").build());
    Assert.assertEquals(200, response.getResponseCode());
    Assert.assertEquals(1, CAPTURED_USER_IDS.get().size());
    Assert.assertEquals("alice", CAPTURED_USER_IDS.get().get(0));
    Assert.assertEquals(1, CAPTURED_TOKENS.get().size());
    Assert.assertEquals("CDAP-External tok2", CAPTURED_TOKENS.get().get(0));
  }

  @Test
  public void testStripsRuntimeTokenForUserProgramServiceButPreservesForSystemService()
      throws Exception {
    InternalAuthenticator auth = headerSetter -> {
      headerSetter.accept(Constants.Security.Headers.USER_ID, "alice");
      headerSetter.accept(Constants.Security.Headers.RUNTIME_TOKEN, "CDAP-External-Encrypted ct");
    };
    RemoteClientFactory factory = new RemoteClientFactory(discoveryService, auth);

    // Non-system user service (svc.<ns>.<app>.<prog>): token MUST be stripped.
    String userSvcName = ServiceDiscoverable.getName(
        "default", "userapp", ProgramType.SERVICE, "usersvc");
    RemoteClient userSvcClient = factory.createRemoteClient(
        userSvcName, new DefaultHttpRequestConfig(false), "/v3");
    HttpResponse userResp = userSvcClient.execute(
        userSvcClient.requestBuilder(HttpMethod.GET, "echo").build());
    Assert.assertEquals(200, userResp.getResponseCode());
    Assert.assertEquals(1, CAPTURED_USER_IDS.get().size());
    Assert.assertEquals("alice", CAPTURED_USER_IDS.get().get(0));
    Assert.assertTrue("Expected X-CDAP-Runtime-Token to be stripped for user program service",
        CAPTURED_TOKENS.get().isEmpty());

    // System namespace service (svc.system.<app>.<prog>): token MUST be preserved.
    String sysSvcName = ServiceDiscoverable.getName(
        "system", "sysapp", ProgramType.SERVICE, "syssvc");
    RemoteClient sysSvcClient = factory.createRemoteClient(
        sysSvcName, new DefaultHttpRequestConfig(false), "/v3");
    HttpResponse sysResp = sysSvcClient.execute(
        sysSvcClient.requestBuilder(HttpMethod.GET, "echo").build());
    Assert.assertEquals(200, sysResp.getResponseCode());
    Assert.assertEquals(1, CAPTURED_TOKENS.get().size());
    Assert.assertEquals("CDAP-External-Encrypted ct", CAPTURED_TOKENS.get().get(0));

    // User-namespace Spark service (spk.<ns>.<app>.<prog>): BOTH headers MUST be stripped.
    InternalAuthenticator authWithBearer = headerSetter -> {
      headerSetter.accept(Constants.Security.Headers.USER_ID, "alice");
      headerSetter.accept(Constants.Security.Headers.RUNTIME_TOKEN, "CDAP-External-Encrypted ct");
      headerSetter.accept("Authorization", "Bearer secret-oauth");
    };
    RemoteClientFactory bearerFactory = new RemoteClientFactory(discoveryService, authWithBearer);
    String userSparkName = ServiceDiscoverable.getName(
        "default", "userapp", ProgramType.SPARK, "myspark");
    RemoteClient userSparkClient = bearerFactory.createRemoteClient(
        userSparkName, new DefaultHttpRequestConfig(false), "/v3");
    HttpResponse sparkResp = userSparkClient.execute(
        userSparkClient.requestBuilder(HttpMethod.GET, "echo").build());
    Assert.assertEquals(200, sparkResp.getResponseCode());
    Assert.assertTrue("Expected X-CDAP-Runtime-Token stripped for user Spark service",
        CAPTURED_TOKENS.get().isEmpty());
    Assert.assertTrue("Expected Authorization stripped for user Spark service",
        CAPTURED_AUTH_HEADERS.get().isEmpty());

    // System-namespace Spark service (spk.system.<app>.<prog>): credentials preserved.
    String sysSparkName = ServiceDiscoverable.getName(
        "system", "sysapp", ProgramType.SPARK, "sysspark");
    RemoteClient sysSparkClient = bearerFactory.createRemoteClient(
        sysSparkName, new DefaultHttpRequestConfig(false), "/v3");
    HttpResponse sysSparkResp = sysSparkClient.execute(
        sysSparkClient.requestBuilder(HttpMethod.GET, "echo").build());
    Assert.assertEquals(200, sysSparkResp.getResponseCode());
    Assert.assertEquals(1, CAPTURED_TOKENS.get().size());
    Assert.assertEquals(1, CAPTURED_AUTH_HEADERS.get().size());

    // Malformed Spark service name (spk.malformed): fails closed and strips credentials.
    RemoteClient malformedSparkClient = bearerFactory.createRemoteClient(
        "spk.malformed", new DefaultHttpRequestConfig(false), "/v3");
    HttpResponse malformedResp = malformedSparkClient.execute(
        malformedSparkClient.requestBuilder(HttpMethod.GET, "echo").build());
    Assert.assertEquals(200, malformedResp.getResponseCode());
    Assert.assertTrue("Malformed user-service discoverable must fail closed and strip token",
        CAPTURED_TOKENS.get().isEmpty());
    Assert.assertTrue("Malformed user-service discoverable must fail closed and strip Authorization",
        CAPTURED_AUTH_HEADERS.get().isEmpty());
  }

  @Test
  public void testThrowsTypedUnauthenticatedExceptionOn401() throws Exception {
    RemoteClientFactory factory = new RemoteClientFactory(discoveryService,
        new NoOpInternalAuthenticator());
    RemoteClient client = factory.createRemoteClient(
        Constants.Service.APP_FABRIC_HTTP, new DefaultHttpRequestConfig(false), "/v3");
    try {
      client.execute(client.requestBuilder(HttpMethod.GET, "unauth").build());
      Assert.fail("Expected UnauthenticatedException on HTTP 401");
    } catch (UnauthenticatedException expected) {
      // expected
    }
  }

  @Path("/v3")
  public static final class InspectingHandler extends AbstractHttpHandler {

    @GET
    @Path("/echo")
    public void echo(io.netty.handler.codec.http.HttpRequest request, HttpResponder responder) {
      CAPTURED_USER_IDS.set(request.headers().getAll(Constants.Security.Headers.USER_ID));
      CAPTURED_TOKENS.set(request.headers().getAll(Constants.Security.Headers.RUNTIME_TOKEN));
      CAPTURED_AUTH_HEADERS.set(request.headers().getAll("Authorization"));
      responder.sendString(HttpResponseStatus.OK, "ok");
    }

    @GET
    @Path("/unauth")
    public void unauth(io.netty.handler.codec.http.HttpRequest request, HttpResponder responder) {
      responder.sendString(HttpResponseStatus.UNAUTHORIZED, "Authentication required");
    }
  }
}
