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

package io.cdap.cdap.gateway.router;

import com.google.common.net.InetAddresses;
import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.TypeLiteral;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.discovery.URIScheme;
import io.cdap.cdap.common.encryption.DisabledCredentialCipherService;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.service.ServiceDiscoverable;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.AuthenticationMode;
import io.cdap.cdap.security.auth.ProxyUserIdentityExtractor;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.TokenValidator;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.auth.UserIdentity.IdentifierType;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import javax.ws.rs.GET;
import javax.ws.rs.Path;
import org.apache.twill.common.Cancellable;
import org.apache.twill.discovery.InMemoryDiscoveryService;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * End-to-end Router security regression tests in {@code PROXY} mode covering non-colliding proxy
 * header validation at startup, Path A verified {@code CDAP-Internal} authentication (rejecting
 * legacy runtime and worker tokens), Path B proxy header hygiene, OSS bearer-less signed
 * {@code EXTERNAL} token minting, bypassed-route header stripping, user-namespace service
 * credential stripping, and canonical request-target rejection of dot-segment/fragment attacks.
 */
public class RouterProxySecurityTest {

  private static final String HOST = "127.0.0.1";
  private static final String PROXY_HEADER = "X-Forwarded-User";

  private static TokenManager tokenManager;
  private static TokenValidator tokenValidator;
  private static Codec<AccessToken> accessTokenCodec;
  private static InMemoryDiscoveryService discoveryService;
  private static NettyHttpService appFabricBackend;
  private static NettyHttpService userServiceBackend;
  private static Cancellable appFabricReg;
  private static Cancellable userServiceReg;
  private static final AtomicReference<Map<String, String>> LAST_APPFABRIC_HEADERS =
      new AtomicReference<>();
  private static final AtomicReference<Map<String, String>> LAST_USERSVC_HEADERS =
      new AtomicReference<>();

  @BeforeClass
  public static void setupClass() throws Exception {
    CConfiguration tokenConf = CConfiguration.create();
    tokenConf.setBoolean(Constants.Security.ENABLED, true);
    tokenConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    Injector injector = Guice.createInjector(
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(CConfiguration.class).toInstance(tokenConf);
          }
        },
        new IOModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules()
    );
    tokenManager = injector.getInstance(TokenManager.class);
    tokenManager.startAsync().awaitRunning();
    tokenValidator = injector.getInstance(TokenValidator.class);
    tokenValidator.startAsync().awaitRunning();
    accessTokenCodec = injector.getInstance(Key.get(new TypeLiteral<Codec<AccessToken>>() {
    }));

    discoveryService = new InMemoryDiscoveryService();
    appFabricBackend = NettyHttpService.builder("appfabric-backend")
        .setHost(HOST)
        .setHttpHandlers(new HeaderEchoHandler(LAST_APPFABRIC_HEADERS))
        .build();
    appFabricBackend.start();
    appFabricReg = discoveryService.register(
        URIScheme.createDiscoverable(Constants.Service.APP_FABRIC_HTTP, appFabricBackend));

    userServiceBackend = NettyHttpService.builder("user-svc-backend")
        .setHost(HOST)
        .setHttpHandlers(new HeaderEchoHandler(LAST_USERSVC_HEADERS))
        .build();
    userServiceBackend.start();
    String userSvcName = ServiceDiscoverable.getName(
        new NamespaceId("userns").app("myApp").program(ProgramType.SERVICE, "mySvc"));
    userServiceReg = discoveryService.register(
        URIScheme.createDiscoverable(userSvcName, userServiceBackend));
  }

  @AfterClass
  public static void tearDownClass() throws Exception {
    if (userServiceReg != null) {
      userServiceReg.cancel();
    }
    if (appFabricReg != null) {
      appFabricReg.cancel();
    }
    if (userServiceBackend != null) {
      userServiceBackend.stop();
    }
    if (appFabricBackend != null) {
      appFabricBackend.stop();
    }
    if (tokenValidator != null) {
      tokenValidator.stopAsync().awaitTerminated();
    }
    if (tokenManager != null) {
      tokenManager.stopAsync().awaitTerminated();
    }
  }

  private static String signToken(String username, IdentifierType type, long ttlMillis)
      throws IOException {
    long now = System.currentTimeMillis();
    UserIdentity identity = new UserIdentity(username, type, Collections.emptyList(), now,
        now + ttlMillis);
    AccessToken token = tokenManager.signIdentifier(identity);
    return Base64.getEncoder().encodeToString(accessTokenCodec.encode(token));
  }

  private static NettyRouter startProxyRouter(boolean requireCredential, String proxyHeader,
      String bypassRegex) {
    return startProxyRouter(requireCredential, true, proxyHeader, bypassRegex);
  }

  private static NettyRouter startProxyRouter(boolean requireCredential,
      boolean propagateCredentials, String proxyHeader, String bypassRegex) {
    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.Router.ADDRESS, HOST);
    cConf.setInt(Constants.Router.ROUTER_PORT, 0);
    cConf.setInt(Constants.Router.ROUTER_SSL_PORT, 0);
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.setBoolean(Constants.Security.Authentication.PROPAGATE_USER_CREDENTIAL,
        propagateCredentials);
    cConf.set(Constants.Security.Authentication.MODE, AuthenticationMode.PROXY.name());
    cConf.set(Constants.Security.Authentication.PROXY_USER_ID_HEADER, proxyHeader);
    cConf.setBoolean(Constants.Security.Authentication.PROXY_REQUIRE_CREDENTIAL, requireCredential);
    cConf.setBoolean(Constants.Security.SSL.EXTERNAL_ENABLED, false);
    if (bypassRegex != null) {
      cConf.set(Constants.Security.Router.BYPASS_AUTHENTICATION_REGEX, bypassRegex);
    }
    ProxyUserIdentityExtractor extractor = new ProxyUserIdentityExtractor(
        cConf, tokenValidator, accessTokenCodec);
    NettyRouter router = new NettyRouter(
        cConf, SConfiguration.create(), InetAddresses.forString(HOST),
        new RouterServiceLookup(cConf, discoveryService, new RouterPathLookup()),
        tokenValidator, extractor, discoveryService, new DisabledCredentialCipherService());
    router.setTokenSigningComponents(tokenManager, accessTokenCodec);
    Services.startAndWait(router);
    return router;
  }

  /**
   * Verifies Router fails fast at startup in {@code PROXY} mode when the configured proxy user
   * header is empty or collides with a reserved internal CDAP security header.
   */
  @Test
  public void testProxyModeRequiresNonCollidingHeaderAtStartup() {
    try {
      NettyRouter emptyHeaderRouter = startProxyRouter(false, "", null);
      Services.stopAndWait(emptyHeaderRouter);
      Assert.fail("Router must refuse to start in PROXY mode when proxy header is empty");
    } catch (RuntimeException expected) {
      // expected startup failure
    }

    for (String reserved : new String[]{
        Constants.Security.Headers.USER_ID,
        HttpHeaderNames.AUTHORIZATION.toString(),
        Constants.Security.Headers.TASK_ID,
        Constants.Security.Headers.IMPERSONATION_USER}) {
      try {
        NettyRouter badRouter = startProxyRouter(false, reserved, null);
        Services.stopAndWait(badRouter);
        Assert.fail("Router must refuse to start when proxy user header collides with " + reserved);
      } catch (RuntimeException expected) {
        // expected startup failure
      }
    }
  }

  /**
   * Verifies end-to-end Path A verified {@code CDAP-Internal} authentication (accepting valid
   * {@code INTERNAL} tokens while rejecting legacy runtime and worker tokens fast with 401) and
   * Path B configured proxy header forwarding.
   */
  @Test
  public void testPathAVerifiedInternalAuthAndPathBProxyHeader() throws Exception {
    NettyRouter router = startProxyRouter(false, PROXY_HEADER, null);
    try {
      InetSocketAddress addr = router.getBoundAddress().orElseThrow(IllegalStateException::new);

      // /status health check succeeds
      Assert.assertEquals(200, sendHttpGet(addr, "/status", Collections.emptyMap()));

      // Path B with configured proxy header succeeds and reuses the cached Router-minted token
      LAST_APPFABRIC_HEADERS.set(null);
      Assert.assertEquals(200, sendHttpGet(addr, "/v3/namespaces/default/echo",
          Collections.singletonMap(PROXY_HEADER, "alice")));
      Assert.assertEquals("alice",
          LAST_APPFABRIC_HEADERS.get().get(Constants.Security.Headers.USER_ID));
      String firstMintedToken =
          LAST_APPFABRIC_HEADERS.get().get(Constants.Security.Headers.RUNTIME_TOKEN);
      Assert.assertNotNull(firstMintedToken);
      Assert.assertTrue(firstMintedToken.startsWith("CDAP-External "));

      LAST_APPFABRIC_HEADERS.set(null);
      Assert.assertEquals(200, sendHttpGet(addr, "/v3/namespaces/default/echo",
          Collections.singletonMap(PROXY_HEADER, "alice")));
      Assert.assertEquals("Repeated bearer-less PROXY requests should reuse cached signed token",
          firstMintedToken,
          LAST_APPFABRIC_HEADERS.get().get(Constants.Security.Headers.RUNTIME_TOKEN));

      // Missing proxy header fails fast with 401 without blocking the event loop
      LAST_APPFABRIC_HEADERS.set(null);
      long startNs = System.nanoTime();
      int code = sendHttpGet(addr, "/v3/namespaces/default/echo", Collections.emptyMap());
      long elapsedMs = (System.nanoTime() - startNs) / 1_000_000L;
      Assert.assertEquals(401, code);
      Assert.assertTrue("401 must not stall for 2s; took " + elapsedMs + "ms", elapsedMs < 1500L);
      Assert.assertNull(LAST_APPFABRIC_HEADERS.get());

      // Path A with validly signed INTERNAL token succeeds
      LAST_APPFABRIC_HEADERS.set(null);
      String sysToken = signToken("cdap-master", IdentifierType.INTERNAL, 60_000L);
      int internalCode = sendHttpGet(addr, "/v3/namespaces/default/echo",
          Collections.singletonMap(HttpHeaderNames.AUTHORIZATION.toString(),
              "CDAP-Internal " + sysToken));
      Assert.assertEquals(200, internalCode);
      Map<String, String> seen = LAST_APPFABRIC_HEADERS.get();
      Assert.assertNotNull(seen);
      Assert.assertEquals("cdap-master", seen.get(Constants.Security.Headers.USER_ID));

      // Path A rejects legacy (INTERNAL, "runtime") and non-INTERNAL tokens with 401
      String legacyRuntime = signToken(Constants.Security.Authentication.RUNTIME_IDENTITY,
          IdentifierType.INTERNAL, 60_000L);
      Assert.assertEquals(401, sendHttpGet(addr, "/v3/namespaces/default/echo",
          Collections.singletonMap(HttpHeaderNames.AUTHORIZATION.toString(),
              "CDAP-Internal " + legacyRuntime)));

      String workerTok = signToken("worker-1", IdentifierType.TASK_WORKER, 60_000L);
      Assert.assertEquals(401, sendHttpGet(addr, "/v3/namespaces/default/echo",
          Collections.singletonMap(HttpHeaderNames.AUTHORIZATION.toString(),
              "CDAP-Internal " + workerTok)));
    } finally {
      Services.stopAndWait(router);
    }
  }

  /**
   * Verifies bearer-less proxy requests mint signed {@code EXTERNAL} tokens, bypassed routes strip
   * inbound internal headers, and user-namespace services never receive credentials.
   */
  @Test
  public void testBearerlessMintingBypassStrippingAndUserServiceStripping() throws Exception {
    NettyRouter router = startProxyRouter(false, PROXY_HEADER, "/v3/namespaces/default/bypass");
    try {
      InetSocketAddress addr = router.getBoundAddress().orElseThrow(IllegalStateException::new);

      // 1. Path B bearer-less request mints a signed EXTERNAL token
      //    (never emits "CDAP-External null")
      LAST_APPFABRIC_HEADERS.set(null);
      int ok = sendHttpGet(addr, "/v3/namespaces/default/echo",
          Collections.singletonMap(PROXY_HEADER, "alice"));
      Assert.assertEquals(200, ok);
      Map<String, String> seen = LAST_APPFABRIC_HEADERS.get();
      Assert.assertEquals("alice", seen.get(Constants.Security.Headers.USER_ID));
      String runtimeTok = seen.get(Constants.Security.Headers.RUNTIME_TOKEN);
      Assert.assertNotNull(runtimeTok);
      Assert.assertFalse("Must never emit 'CDAP-External null'", runtimeTok.contains("null"));
      Assert.assertTrue(runtimeTok.startsWith(
          Credential.CredentialType.EXTERNAL.getQualifiedName() + " "));
      String encodedTok = runtimeTok.substring(runtimeTok.indexOf(' ') + 1);
      Assert.assertTrue("Minted bearer-less token must validate",
          tokenValidator.validate(encodedTok).isValid());

      // 2. Bypassed route strips inbound internal headers (including X-CDAP-Task-Id)
      LAST_APPFABRIC_HEADERS.set(null);
      Map<String, String> spoofHeaders = new HashMap<>();
      spoofHeaders.put(Constants.Security.Headers.USER_ID, "forged-admin");
      spoofHeaders.put(Constants.Security.Headers.RUNTIME_TOKEN, "CDAP-Internal forged");
      spoofHeaders.put(Constants.Security.Headers.IMPERSONATION_USER, "root");
      spoofHeaders.put(Constants.Security.Headers.TASK_ID, "forged-task");
      Assert.assertEquals(200, sendHttpGet(addr, "/v3/namespaces/default/bypass", spoofHeaders));
      Map<String, String> bypassSeen = LAST_APPFABRIC_HEADERS.get();
      Assert.assertNull(bypassSeen.get(Constants.Security.Headers.USER_ID));
      Assert.assertNull(bypassSeen.get(Constants.Security.Headers.RUNTIME_TOKEN));
      Assert.assertNull(bypassSeen.get(Constants.Security.Headers.IMPERSONATION_USER));
      Assert.assertNull(bypassSeen.get(Constants.Security.Headers.TASK_ID));

      // 3. User-namespace program service strips X-CDAP-Runtime-Token and Authorization
      LAST_USERSVC_HEADERS.set(null);
      Map<String, String> userSvcHeaders = new HashMap<>();
      userSvcHeaders.put(PROXY_HEADER, "alice");
      userSvcHeaders.put(HttpHeaderNames.AUTHORIZATION.toString(), "Bearer secret-oauth-token");
      int svcCode = sendHttpGet(addr,
          "/v3/namespaces/userns/apps/myApp/services/mySvc/methods/ping", userSvcHeaders);
      Assert.assertEquals(200, svcCode);
      Map<String, String> svcSeen = LAST_USERSVC_HEADERS.get();
      Assert.assertNotNull(svcSeen);
      Assert.assertNull("User service must not receive X-CDAP-Runtime-Token",
          svcSeen.get(Constants.Security.Headers.RUNTIME_TOKEN));
      Assert.assertNull("User service must not receive Authorization",
          svcSeen.get(HttpHeaderNames.AUTHORIZATION.toString()));
    } finally {
      Services.stopAndWait(router);
    }
  }

  /**
   * Verifies {@code security.authentication.proxy.require.credential=true} rejects bearer-less and
   * malformed {@code Authorization} requests with {@code 401}, accepts valid {@code Bearer}
   * credentials, and verifies {@code propagate.user.credentials=false} strips inbound
   * {@code X-CDAP-Runtime-Token} without forwarding any credential.
   */
  @Test
  public void testRequireCredentialAndDisablePropagationSanitization() throws Exception {
    NettyRouter strictRouter = startProxyRouter(true, PROXY_HEADER, null);
    try {
      InetSocketAddress addr = strictRouter.getBoundAddress()
          .orElseThrow(IllegalStateException::new);
      // Missing Authorization -> 401
      Assert.assertEquals(401, sendHttpGet(addr, "/v3/namespaces/default/echo",
          Collections.singletonMap(PROXY_HEADER, "alice")));

      // Malformed Authorization (no space/value) -> 401
      Map<String, String> malformed = new HashMap<>();
      malformed.put(PROXY_HEADER, "alice");
      malformed.put(HttpHeaderNames.AUTHORIZATION.toString(), "BearerOnlyNoToken");
      Assert.assertEquals(401, sendHttpGet(addr, "/v3/namespaces/default/echo", malformed));

      // Valid Bearer token -> 200 with verified CDAP-UserId and CDAP-External credential
      LAST_APPFABRIC_HEADERS.set(null);
      Map<String, String> valid = new HashMap<>();
      valid.put(PROXY_HEADER, "alice");
      valid.put(HttpHeaderNames.AUTHORIZATION.toString(), "Bearer oauth-access-token");
      Assert.assertEquals(200, sendHttpGet(addr, "/v3/namespaces/default/echo", valid));
      Map<String, String> seen = LAST_APPFABRIC_HEADERS.get();
      Assert.assertNotNull(seen);
      Assert.assertEquals("alice", seen.get(Constants.Security.Headers.USER_ID));
      Assert.assertEquals("CDAP-External oauth-access-token",
          seen.get(Constants.Security.Headers.RUNTIME_TOKEN));
    } finally {
      Services.stopAndWait(strictRouter);
    }

    // propagate.user.credentials=false must still strip caller-supplied internal headers
    NettyRouter noPropRouter = startProxyRouter(false, false, PROXY_HEADER, null);
    try {
      InetSocketAddress addr = noPropRouter.getBoundAddress()
          .orElseThrow(IllegalStateException::new);
      LAST_APPFABRIC_HEADERS.set(null);
      Map<String, String> spoofed = new HashMap<>();
      spoofed.put(PROXY_HEADER, "alice");
      spoofed.put(Constants.Security.Headers.RUNTIME_TOKEN, "CDAP-Internal smuggled");
      Assert.assertEquals(200, sendHttpGet(addr, "/v3/namespaces/default/echo", spoofed));
      Map<String, String> seen = LAST_APPFABRIC_HEADERS.get();
      Assert.assertEquals("alice", seen.get(Constants.Security.Headers.USER_ID));
      Assert.assertNull("Smuggled X-CDAP-Runtime-Token must be stripped when propagation is off",
          seen.get(Constants.Security.Headers.RUNTIME_TOKEN));
    } finally {
      Services.stopAndWait(noPropRouter);
    }
  }

  /**
   * Verifies Router rejects dot-segment, encoded-slash traversal, and {@code #} fragment request
   * targets with {@code 400 Bad Request} BEFORE bypass regex matching or backend forwarding.
   */
  @Test
  public void testRouterRejectsDotSegmentAndFragmentBypassAttacks() throws Exception {
    NettyRouter router = startProxyRouter(false, PROXY_HEADER, "/v3/namespaces/default/bypass.*");
    try {
      InetSocketAddress addr = router.getBoundAddress().orElseThrow(IllegalStateException::new);
      String[] attacks = new String[]{
          "/v3/namespaces/default/bypass/%2e%2e/echo",
          "/v3/namespaces/default/bypass/../echo",
          "/v3/namespaces/default/bypass/..#x",
          "/v3/namespaces/default/bypass/a%2F..%2F..%2Fecho",
          "/%2fv3/namespaces/default/bypass"
      };
      for (String attack : attacks) {
        LAST_APPFABRIC_HEADERS.set(null);
        String raw = String.join("\r\n",
            "GET " + attack + " HTTP/1.1",
            "Host: 127.0.0.1",
            "Connection: close",
            "",
            "");
        String resp = sendRawSocket(addr, raw);
        Assert.assertTrue("Expected 400 Bad Request for attack URI '" + attack + "', got: " + resp,
            resp.startsWith("HTTP/1.1 400"));
        Assert.assertNull("Attack URI '" + attack + "' must never reach backend",
            LAST_APPFABRIC_HEADERS.get());
      }
    } finally {
      Services.stopAndWait(router);
    }
  }

  /**
   * Executes an HTTP GET request against the Router.
   */
  private int sendHttpGet(InetSocketAddress addr, String path, Map<String, String> headers)
      throws IOException {
    URL url = new URL("http", addr.getHostName(), addr.getPort(), path);
    HttpURLConnection conn = (HttpURLConnection) url.openConnection();
    conn.setRequestMethod("GET");
    for (Map.Entry<String, String> e : headers.entrySet()) {
      conn.addRequestProperty(e.getKey(), e.getValue());
    }
    try {
      return conn.getResponseCode();
    } finally {
      conn.disconnect();
    }
  }

  /**
   * Sends a raw HTTP/1.1 payload over a TCP socket.
   */
  private String sendRawSocket(InetSocketAddress addr, String rawHttp) throws IOException {
    try (Socket socket = new Socket(addr.getHostString(), addr.getPort())) {
      socket.setSoTimeout(5000);
      socket.getOutputStream().write(rawHttp.getBytes(StandardCharsets.UTF_8));
      socket.getOutputStream().flush();
      StringBuilder sb = new StringBuilder();
      byte[] buf = new byte[4096];
      int n;
      try {
        while ((n = socket.getInputStream().read(buf)) != -1) {
          sb.append(new String(buf, 0, n, StandardCharsets.UTF_8));
        }
      } catch (IOException ignoredOnClose) {
        // connection closed by router
      }
      return sb.toString();
    }
  }

  /**
   * Backend HTTP handler recording received request headers for assertions.
   */
  public static final class HeaderEchoHandler extends AbstractHttpHandler {

    private final AtomicReference<Map<String, String>> captured;

    HeaderEchoHandler(AtomicReference<Map<String, String>> captured) {
      this.captured = captured;
    }

    @GET
    @Path("/v3/namespaces/default/echo")
    public void echo(HttpRequest request, HttpResponder responder) {
      capture(request);
      responder.sendString(HttpResponseStatus.OK, "ok");
    }

    @GET
    @Path("/v3/namespaces/default/bypass")
    public void bypass(HttpRequest request, HttpResponder responder) {
      capture(request);
      responder.sendString(HttpResponseStatus.OK, "bypassed");
    }

    @GET
    @Path("/v3/namespaces/userns/apps/myApp/services/mySvc/methods/ping")
    public void userServicePing(HttpRequest request, HttpResponder responder) {
      capture(request);
      responder.sendString(HttpResponseStatus.OK, "pong");
    }

    private void capture(HttpRequest request) {
      Map<String, String> copy = new HashMap<>();
      for (Map.Entry<String, String> entry : request.headers()) {
        copy.put(entry.getKey(), entry.getValue());
      }
      captured.set(copy);
    }
  }
}
