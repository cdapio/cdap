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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import com.google.common.base.Throwables;
import com.google.common.net.InetAddresses;
import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.TypeLiteral;
import com.google.inject.name.Names;
import com.google.inject.util.Modules;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.discovery.URIScheme;
import io.cdap.cdap.common.encryption.AeadCipher;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.DisabledCredentialCipherService;
import io.cdap.cdap.common.encryption.FakeAeadCipher;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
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
import io.cdap.cdap.security.spi.encryption.CipherException;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;
import javax.ws.rs.GET;
import javax.ws.rs.Path;
import org.apache.twill.common.Cancellable;
import org.apache.twill.discovery.InMemoryDiscoveryService;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.LoggerFactory;

/**
 * End-to-end Router security regression tests in {@code PROXY} mode covering non-colliding proxy
 * header validation at startup, verified {@code CDAP-Internal} authentication (rejecting legacy
 * runtime and worker tokens), user-bound AEAD credential wrapping and failure handling, bearer-less
 * signed {@code EXTERNAL} token minting, bypassed-route and error audit header stripping,
 * user-namespace versus system-namespace service credential handling, and canonical request-target
 * rejection of dot-segment/fragment attacks.
 */
public class RouterProxySecurityTest {

  private static final String HOST = "127.0.0.1";
  private static final String PROXY_HEADER = "X-Forwarded-User";

  private static TokenManager tokenManager;
  private static TokenValidator tokenValidator;
  private static Codec<AccessToken> accessTokenCodec;
  private static CredentialCipherService cipherService;
  private static InMemoryDiscoveryService discoveryService;
  private static NettyHttpService appFabricBackend;
  private static NettyHttpService userServiceBackend;
  private static NettyHttpService systemServiceBackend;
  private static Cancellable appFabricReg;
  private static Cancellable userServiceReg;
  private static Cancellable systemServiceReg;
  private static final AtomicReference<Map<String, String>> LAST_APPFABRIC_HEADERS =
      new AtomicReference<>();
  private static final AtomicReference<Map<String, String>> LAST_USERSVC_HEADERS =
      new AtomicReference<>();
  private static final AtomicReference<Map<String, String>> LAST_SYSSVC_HEADERS =
      new AtomicReference<>();

  @BeforeClass
  public static void setupClass() throws Exception {
    CConfiguration tokenConf = CConfiguration.create();
    tokenConf.setBoolean(Constants.Security.ENABLED, true);
    tokenConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    tokenConf.set(Constants.Security.Encryption.USER_CREDENTIAL_ENCRYPTION_CIPHER_NAME, "TEST");
    FakeAeadCipher fakeCipher = new FakeAeadCipher();
    fakeCipher.initialize();
    Injector injector = Guice.createInjector(
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(CConfiguration.class).toInstance(tokenConf);
            bind(SConfiguration.class).toInstance(SConfiguration.create());
          }
        },
        new IOModule(),
        Modules.override(new UserCredentialAeadEncryptionModule()).with(new AbstractModule() {
          @Override
          protected void configure() {
            bind(AeadCipher.class)
                .annotatedWith(
                    Names.named(UserCredentialAeadEncryptionModule.USER_CREDENTIAL_ENCRYPTION))
                .toInstance(fakeCipher);
          }
        }),
        new CoreSecurityRuntimeModule().getInMemoryModules()
    );
    tokenManager = injector.getInstance(TokenManager.class);
    tokenManager.startAsync().awaitRunning();
    tokenValidator = injector.getInstance(TokenValidator.class);
    tokenValidator.startAsync().awaitRunning();
    accessTokenCodec = injector.getInstance(Key.get(new TypeLiteral<Codec<AccessToken>>() {
    }));
    cipherService = injector.getInstance(CredentialCipherService.class);
    Assert.assertTrue(cipherService.isEncryptionEnabled());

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

    systemServiceBackend = NettyHttpService.builder("sys-svc-backend")
        .setHost(HOST)
        .setHttpHandlers(new HeaderEchoHandler(LAST_SYSSVC_HEADERS))
        .build();
    systemServiceBackend.start();
    String sysSvcName = ServiceDiscoverable.getName(
        NamespaceId.SYSTEM.app("sysApp").program(ProgramType.SERVICE, "sysSvc"));
    systemServiceReg = discoveryService.register(
        URIScheme.createDiscoverable(sysSvcName, systemServiceBackend));
  }

  @AfterClass
  public static void tearDownClass() throws Exception {
    if (systemServiceReg != null) {
      systemServiceReg.cancel();
    }
    if (userServiceReg != null) {
      userServiceReg.cancel();
    }
    if (appFabricReg != null) {
      appFabricReg.cancel();
    }
    if (systemServiceBackend != null) {
      systemServiceBackend.stop();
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
      @Nullable String bypassRegex) {
    return startProxyRouter(requireCredential, proxyHeader, bypassRegex, false, cipherService,
        tokenManager, accessTokenCodec);
  }

  private static NettyRouter startProxyRouter(boolean requireCredential, String proxyHeader,
      @Nullable String bypassRegex, boolean auditLogEnabled,
      CredentialCipherService routerCipherService, @Nullable TokenManager routerTokenManager,
      @Nullable Codec<AccessToken> routerAccessTokenCodec) {
    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.Router.ADDRESS, HOST);
    cConf.setInt(Constants.Router.ROUTER_PORT, 0);
    cConf.setInt(Constants.Router.ROUTER_SSL_PORT, 0);
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.setBoolean(Constants.Security.Authentication.PROPAGATE_USER_CREDENTIAL, true);
    cConf.set(Constants.Security.Authentication.MODE, AuthenticationMode.PROXY.name());
    cConf.set(Constants.Security.Authentication.PROXY_USER_ID_HEADER, proxyHeader);
    cConf.setBoolean(Constants.Security.Authentication.PROXY_REQUIRE_CREDENTIAL, requireCredential);
    cConf.setBoolean(Constants.Security.SSL.EXTERNAL_ENABLED, false);
    cConf.setBoolean(Constants.Router.ROUTER_AUDIT_LOG_ENABLED, auditLogEnabled);
    if (bypassRegex != null) {
      cConf.set(Constants.Security.Router.BYPASS_AUTHENTICATION_REGEX, bypassRegex);
    }
    ProxyUserIdentityExtractor extractor = new ProxyUserIdentityExtractor(
        cConf, tokenValidator, accessTokenCodec);
    NettyRouter router = new NettyRouter(
        cConf, SConfiguration.create(), InetAddresses.forString(HOST),
        new RouterServiceLookup(cConf, discoveryService, new RouterPathLookup()),
        tokenValidator, extractor, discoveryService, routerCipherService,
        routerTokenManager, routerAccessTokenCodec);
    Services.startAndWait(router);
    return router;
  }

  /**
   * Parses and unwraps an {@code X-CDAP-Runtime-Token} header containing a user-bound
   * {@code CDAP-External-Encrypted} credential.
   */
  private static Credential unwrapEncryptedHeader(String userId, String headerValue)
      throws CipherException {
    String prefix = Credential.CredentialType.EXTERNAL_ENCRYPTED.getQualifiedName() + " ";
    Assert.assertTrue("Expected encrypted credential prefix, got: " + headerValue,
        headerValue.startsWith(prefix));
    String ciphertext = headerValue.substring(prefix.length());
    return cipherService.unwrapExternalCredential(userId,
        new Credential(ciphertext, Credential.CredentialType.EXTERNAL_ENCRYPTED));
  }

  /**
   * Verifies Router fails fast at startup in {@code PROXY} mode with exact
   * {@link IllegalStateException} messages when the configured proxy user header is empty or
   * collides with any reserved internal CDAP security header.
   */
  @Test
  public void testProxyModeRequiresNonCollidingHeaderAtStartup() {
    try {
      NettyRouter emptyHeaderRouter = startProxyRouter(false, "", null);
      Services.stopAndWait(emptyHeaderRouter);
      Assert.fail("Router must refuse to start in PROXY mode when proxy header is empty");
    } catch (RuntimeException expected) {
      Throwable root = Throwables.getRootCause(expected);
      Assert.assertTrue("Expected IllegalStateException, got: " + root,
          root instanceof IllegalStateException);
      Assert.assertTrue("Unexpected message: " + root.getMessage(),
          root.getMessage().contains(Constants.Security.Authentication.PROXY_USER_ID_HEADER)
              && root.getMessage().contains("must be explicitly configured"));
    }

    for (String reserved : Constants.Security.Headers.RESERVED_INTERNAL_HEADERS) {
      try {
        NettyRouter badRouter = startProxyRouter(false, reserved, null);
        Services.stopAndWait(badRouter);
        Assert.fail("Router must refuse to start when proxy user header collides with " + reserved);
      } catch (RuntimeException expected) {
        Throwable root = Throwables.getRootCause(expected);
        Assert.assertTrue("Expected IllegalStateException for " + reserved + ", got: " + root,
            root instanceof IllegalStateException);
        Assert.assertTrue("Unexpected message for " + reserved + ": " + root.getMessage(),
            root.getMessage().contains("must not collide with internal CDAP security headers"));
      }
    }
  }

  /**
   * Verifies end-to-end signed {@code CDAP-Internal} authentication (accepting valid
   * {@code INTERNAL} tokens while rejecting legacy runtime and worker tokens with 401) and
   * AEAD-wrapped proxy header forwarding with cached bearer-less token reuse.
   */
  @Test
  public void testVerifiedInternalAuthAndAeadWrappedProxyHeader() throws Exception {
    NettyRouter router = startProxyRouter(false, PROXY_HEADER, null);
    try {
      InetSocketAddress addr = router.getBoundAddress().orElseThrow(IllegalStateException::new);

      // /status health check succeeds
      Assert.assertEquals(200, sendHttpGet(addr, "/status", Collections.emptyMap()));

      // Bearer-less proxy header succeeds, wraps minted token in user-bound AEAD, and reuses the
      // cached underlying signed token across repeated requests
      LAST_APPFABRIC_HEADERS.set(null);
      Assert.assertEquals(200, sendHttpGet(addr, "/v3/namespaces/default/echo",
          Collections.singletonMap(PROXY_HEADER, "alice")));
      Assert.assertEquals("alice",
          LAST_APPFABRIC_HEADERS.get().get(Constants.Security.Headers.USER_ID));
      String firstEncrypted =
          LAST_APPFABRIC_HEADERS.get().get(Constants.Security.Headers.RUNTIME_TOKEN);
      Assert.assertNotNull(firstEncrypted);
      Credential firstUnwrapped = unwrapEncryptedHeader("alice", firstEncrypted);
      Assert.assertTrue("Unwrapped minted token must validate",
          tokenValidator.validate(firstUnwrapped.getValue()).isValid());

      // Wrong user AAD must fail decryption
      try {
        unwrapEncryptedHeader("bob", firstEncrypted);
        Assert.fail("AEAD credential bound to alice must not decrypt for bob");
      } catch (CipherException expected) {
        // expected AAD mismatch
      }

      LAST_APPFABRIC_HEADERS.set(null);
      Assert.assertEquals(200, sendHttpGet(addr, "/v3/namespaces/default/echo",
          Collections.singletonMap(PROXY_HEADER, "alice")));
      String secondEncrypted =
          LAST_APPFABRIC_HEADERS.get().get(Constants.Security.Headers.RUNTIME_TOKEN);
      Assert.assertNotNull(secondEncrypted);
      Assert.assertNotEquals("Randomized AEAD ciphertexts should differ across requests",
          firstEncrypted, secondEncrypted);
      Credential secondUnwrapped = unwrapEncryptedHeader("alice", secondEncrypted);
      Assert.assertEquals("Repeated bearer-less PROXY requests should reuse cached signed token",
          firstUnwrapped.getValue(), secondUnwrapped.getValue());

      // Missing proxy header fails with 401 without reaching backend
      LAST_APPFABRIC_HEADERS.set(null);
      Assert.assertEquals(401,
          sendHttpGet(addr, "/v3/namespaces/default/echo", Collections.emptyMap()));
      Assert.assertNull(LAST_APPFABRIC_HEADERS.get());

      // Validly signed INTERNAL token succeeds
      LAST_APPFABRIC_HEADERS.set(null);
      String sysToken = signToken("cdap-master", IdentifierType.INTERNAL, 60_000L);
      int internalCode = sendHttpGet(addr, "/v3/namespaces/default/echo",
          Collections.singletonMap(HttpHeaderNames.AUTHORIZATION.toString(),
              "CDAP-Internal " + sysToken));
      Assert.assertEquals(200, internalCode);
      Map<String, String> seen = LAST_APPFABRIC_HEADERS.get();
      Assert.assertNotNull(seen);
      Assert.assertEquals("cdap-master", seen.get(Constants.Security.Headers.USER_ID));
      Assert.assertEquals("CDAP-Internal " + sysToken,
          seen.get(Constants.Security.Headers.RUNTIME_TOKEN));

      // Rejects legacy (INTERNAL, "runtime") and non-INTERNAL tokens with 401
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
   * Verifies bypassed routes strip all 7 reserved internal headers (including
   * {@code X-CDAP-Worker-Client-Token}) and the configured proxy header, and verifies user-namespace
   * services receive no credentials while system-namespace services retain their verified
   * AEAD-wrapped credential.
   */
  @Test
  public void testBypassHeaderStrippingAndUserVsSystemServiceCredentials() throws Exception {
    NettyRouter router = startProxyRouter(false, PROXY_HEADER, "/v3/namespaces/default/bypass");
    try {
      InetSocketAddress addr = router.getBoundAddress().orElseThrow(IllegalStateException::new);

      // 1. Bypassed route strips ALL reserved internal headers plus PROXY_HEADER
      LAST_APPFABRIC_HEADERS.set(null);
      Map<String, String> spoofHeaders = new HashMap<>();
      spoofHeaders.put(Constants.Security.Headers.USER_ID, "forged-admin");
      spoofHeaders.put(Constants.Security.Headers.USER_IP, "10.0.0.99");
      spoofHeaders.put(Constants.Security.Headers.RUNTIME_TOKEN, "CDAP-Internal forged");
      spoofHeaders.put(Constants.Security.Headers.IMPERSONATION_USER, "root");
      spoofHeaders.put(Constants.Security.Headers.TASK_ID, "forged-task");
      spoofHeaders.put(Constants.Security.Headers.WORKER_CLIENT_TOKEN, "forged-worker-token");
      spoofHeaders.put(HttpHeaderNames.AUTHORIZATION.toString(), "Bearer forged-bearer");
      spoofHeaders.put(io.cdap.cdap.common.http.HttpHeaderNames.CDAP_REQ_TIMESTAMP_HDR,
          "not-a-number");
      spoofHeaders.put(PROXY_HEADER, "spoofed-proxy-user");
      Assert.assertEquals(200, sendHttpGet(addr, "/v3/namespaces/default/bypass", spoofHeaders));
      Map<String, String> bypassSeen = LAST_APPFABRIC_HEADERS.get();
      Assert.assertNotNull(bypassSeen);
      for (String reserved : Constants.Security.Headers.RESERVED_INTERNAL_HEADERS) {
        Assert.assertNull("Bypassed route must strip reserved header " + reserved,
            bypassSeen.get(reserved));
      }
      Assert.assertNull("Bypassed route must strip internal request timestamp header",
          bypassSeen.get(io.cdap.cdap.common.http.HttpHeaderNames.CDAP_REQ_TIMESTAMP_HDR));
      Assert.assertNull("Bypassed route must strip configured proxy header",
          bypassSeen.get(PROXY_HEADER));

      // 1b. Authenticated route also strips inbound CDAP_REQ_TIMESTAMP_HDR (case-insensitively)
      LAST_APPFABRIC_HEADERS.set(null);
      Map<String, String> authHeaders = new HashMap<>();
      authHeaders.put(PROXY_HEADER, "alice");
      authHeaders.put("cdap_req_timestamp_hdr", "not-a-number");
      Assert.assertEquals(200, sendHttpGet(addr, "/v3/namespaces/default/echo", authHeaders));
      Map<String, String> authSeen = LAST_APPFABRIC_HEADERS.get();
      Assert.assertNotNull(authSeen);
      Assert.assertNull("Authenticated route must strip internal request timestamp header",
          authSeen.get(io.cdap.cdap.common.http.HttpHeaderNames.CDAP_REQ_TIMESTAMP_HDR));

      // 2. User-namespace program service strips X-CDAP-Runtime-Token and Authorization
      LAST_USERSVC_HEADERS.set(null);
      Map<String, String> svcHeaders = new HashMap<>();
      svcHeaders.put(PROXY_HEADER, "alice");
      svcHeaders.put(HttpHeaderNames.AUTHORIZATION.toString(), "Bearer secret-oauth-token");
      int userSvcCode = sendHttpGet(addr,
          "/v3/namespaces/userns/apps/myApp/services/mySvc/methods/ping", svcHeaders);
      Assert.assertEquals(200, userSvcCode);
      Map<String, String> userSvcSeen = LAST_USERSVC_HEADERS.get();
      Assert.assertNotNull(userSvcSeen);
      Assert.assertNull("User service must not receive X-CDAP-Runtime-Token",
          userSvcSeen.get(Constants.Security.Headers.RUNTIME_TOKEN));
      Assert.assertNull("User service must not receive Authorization",
          userSvcSeen.get(HttpHeaderNames.AUTHORIZATION.toString()));

      // 3. System-namespace program service positive control retains AEAD-wrapped credential
      LAST_SYSSVC_HEADERS.set(null);
      int sysSvcCode = sendHttpGet(addr,
          "/v3/namespaces/system/apps/sysApp/services/sysSvc/methods/ping", svcHeaders);
      Assert.assertEquals(200, sysSvcCode);
      Map<String, String> sysSvcSeen = LAST_SYSSVC_HEADERS.get();
      Assert.assertNotNull(sysSvcSeen);
      String sysCredHeader = sysSvcSeen.get(Constants.Security.Headers.RUNTIME_TOKEN);
      Assert.assertNotNull("System service must receive verified credential", sysCredHeader);
      Credential sysUnwrapped = unwrapEncryptedHeader("alice", sysCredHeader);
      Assert.assertEquals("secret-oauth-token", sysUnwrapped.getValue());
    } finally {
      Services.stopAndWait(router);
    }
  }

  /**
   * Verifies {@code security.authentication.proxy.require.credential=true} rejects bearer-less and
   * malformed {@code Authorization} requests with {@code 401}, AEAD-wraps valid {@code Bearer}
   * credentials, and fails closed with static {@code 503} responses (without echoing internal
   * exception details) when AEAD encryption is disabled or token signing fails.
   */
  @Test
  public void testRequireCredentialAndFailClosedOnCipherOrSigningFailure() throws Exception {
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

      // Valid Bearer token -> 200 with verified CDAP-UserId and AEAD-wrapped credential
      LAST_APPFABRIC_HEADERS.set(null);
      Map<String, String> valid = new HashMap<>();
      valid.put(PROXY_HEADER, "alice");
      valid.put(HttpHeaderNames.AUTHORIZATION.toString(), "Bearer oauth-access-token");
      Assert.assertEquals(200, sendHttpGet(addr, "/v3/namespaces/default/echo", valid));
      Map<String, String> seen = LAST_APPFABRIC_HEADERS.get();
      Assert.assertNotNull(seen);
      Assert.assertEquals("alice", seen.get(Constants.Security.Headers.USER_ID));
      Credential unwrapped = unwrapEncryptedHeader("alice",
          seen.get(Constants.Security.Headers.RUNTIME_TOKEN));
      Assert.assertEquals("oauth-access-token", unwrapped.getValue());
    } finally {
      Services.stopAndWait(strictRouter);
    }

    // Disabled AEAD cipher must fail closed with static 503 (never emit plaintext CDAP-External)
    NettyRouter disabledCipherRouter = startProxyRouter(true, PROXY_HEADER, null, false,
        new DisabledCredentialCipherService(), tokenManager, accessTokenCodec);
    try {
      InetSocketAddress addr = disabledCipherRouter.getBoundAddress()
          .orElseThrow(IllegalStateException::new);
      LAST_APPFABRIC_HEADERS.set(null);
      Map<String, String> valid = new HashMap<>();
      valid.put(PROXY_HEADER, "alice");
      valid.put(HttpHeaderNames.AUTHORIZATION.toString(), "Bearer oauth-access-token");
      HttpResponseDetails resp = sendHttpGetWithBody(addr, "/v3/namespaces/default/echo", valid);
      Assert.assertEquals(503, resp.statusCode);
      Assert.assertFalse("Error body must not echo internal cipher exception details",
          resp.body.contains("AEAD"));
      Assert.assertNull("Request must not reach backend when AEAD encryption is disabled",
          LAST_APPFABRIC_HEADERS.get());
    } finally {
      Services.stopAndWait(disabledCipherRouter);
    }

    // Missing token signing components on bearer-less PROXY must fail closed with static 503
    NettyRouter noSignerRouter = startProxyRouter(false, PROXY_HEADER, null, false,
        cipherService, null, null);
    try {
      InetSocketAddress addr = noSignerRouter.getBoundAddress()
          .orElseThrow(IllegalStateException::new);
      LAST_APPFABRIC_HEADERS.set(null);
      HttpResponseDetails resp = sendHttpGetWithBody(addr, "/v3/namespaces/default/echo",
          Collections.singletonMap(PROXY_HEADER, "alice"));
      Assert.assertEquals(503, resp.statusCode);
      Assert.assertFalse("Error body must not echo internal signing exception details",
          resp.body.contains("Token signing components"));
      Assert.assertNull(LAST_APPFABRIC_HEADERS.get());
    } finally {
      Services.stopAndWait(noSignerRouter);
    }
  }

  /**
   * Verifies Router strips spoofed {@code CDAP-UserId} headers before writing audit logs on
   * {@code 400} and {@code 401} rejection paths.
   */
  @Test
  public void testErrorAuditLogsDoNotRecordSpoofedUserId() throws Exception {
    LoggerContext loggerContext = (LoggerContext) LoggerFactory.getILoggerFactory();
    Logger auditLogger = loggerContext.getLogger(Constants.Router.AUDIT_LOGGER_NAME);
    Level previousLevel = auditLogger.getLevel();
    auditLogger.setLevel(Level.TRACE);
    List<String> events = new CopyOnWriteArrayList<>();
    AppenderBase<ILoggingEvent> appender = new AppenderBase<ILoggingEvent>() {
      @Override
      protected void append(ILoggingEvent eventObject) {
        events.add(eventObject.getFormattedMessage());
      }
    };
    appender.setContext(loggerContext);
    appender.start();
    auditLogger.addAppender(appender);
    NettyRouter router = startProxyRouter(false, PROXY_HEADER, null, true, cipherService,
        tokenManager, accessTokenCodec);
    try {
      InetSocketAddress addr = router.getBoundAddress().orElseThrow(IllegalStateException::new);

      // 401 rejection carrying spoofed CDAP-UserId
      Assert.assertEquals(401, sendHttpGet(addr, "/v3/namespaces/default/echo",
          Collections.singletonMap(Constants.Security.Headers.USER_ID, "spoofed-401-admin")));

      // 400 target-validation rejection carrying spoofed CDAP-UserId
      String raw400 = String.join("\r\n",
          "GET /v3/namespaces/default/../echo HTTP/1.1",
          "Host: 127.0.0.1",
          Constants.Security.Headers.USER_ID + ": spoofed-400-admin",
          "Connection: close",
          "",
          "");
      String resp400 = sendRawSocket(addr, raw400);
      Assert.assertTrue(resp400.startsWith("HTTP/1.1 400"));

      Assert.assertTrue("Expected at least 2 audit log events, got: " + events.size(),
          events.size() >= 2);
      for (String event : events) {
        Assert.assertFalse("401 audit log must not record spoofed CDAP-UserId: " + event,
            event.contains("spoofed-401-admin"));
        Assert.assertFalse("400 audit log must not record spoofed CDAP-UserId: " + event,
            event.contains("spoofed-400-admin"));
      }
    } finally {
      Services.stopAndWait(router);
      auditLogger.detachAppender(appender);
      appender.stop();
      auditLogger.setLevel(previousLevel);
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

      // Encoded non-canonical characters that would decode to a bypass match must NOT bypass auth.
      LAST_APPFABRIC_HEADERS.set(null);
      String encodedBypass = String.join("\r\n",
          "GET /v3/namespaces/default/%62ypass HTTP/1.1",
          "Host: 127.0.0.1",
          "Connection: close",
          "",
          "");
      String encodedResp = sendRawSocket(addr, encodedBypass);
      Assert.assertTrue("Encoded bypass URI must not bypass authentication, got: " + encodedResp,
          encodedResp.startsWith("HTTP/1.1 401"));
      Assert.assertNull("Encoded bypass URI must never reach backend",
          LAST_APPFABRIC_HEADERS.get());
    } finally {
      Services.stopAndWait(router);
    }
  }

  /**
   * Executes an HTTP GET request against the Router.
   */
  private int sendHttpGet(InetSocketAddress addr, String path, Map<String, String> headers)
      throws IOException {
    return sendHttpGetWithBody(addr, path, headers).statusCode;
  }

  /**
   * Executes an HTTP GET request against the Router and returns status code plus response body.
   */
  private HttpResponseDetails sendHttpGetWithBody(InetSocketAddress addr, String path,
      Map<String, String> headers) throws IOException {
    URL url = new URL("http", addr.getHostString(), addr.getPort(), path);
    HttpURLConnection conn = (HttpURLConnection) url.openConnection();
    conn.setRequestMethod("GET");
    for (Map.Entry<String, String> e : headers.entrySet()) {
      conn.addRequestProperty(e.getKey(), e.getValue());
    }
    try {
      int code = conn.getResponseCode();
      InputStream stream = code >= 400 ? conn.getErrorStream() : conn.getInputStream();
      String body = "";
      if (stream != null) {
        byte[] bytes = stream.readAllBytes();
        body = new String(bytes, StandardCharsets.UTF_8);
      }
      return new HttpResponseDetails(code, body);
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

  private static final class HttpResponseDetails {

    private final int statusCode;
    private final String body;

    HttpResponseDetails(int statusCode, String body) {
      this.statusCode = statusCode;
      this.body = body;
    }
  }

  /**
   * Backend HTTP handler recording received request headers (case-insensitively) for assertions.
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

    @GET
    @Path("/v3/namespaces/system/apps/sysApp/services/sysSvc/methods/ping")
    public void systemServicePing(HttpRequest request, HttpResponder responder) {
      capture(request);
      responder.sendString(HttpResponseStatus.OK, "sys-pong");
    }

    private void capture(HttpRequest request) {
      Map<String, String> copy = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
      for (Map.Entry<String, String> entry : request.headers()) {
        copy.put(entry.getKey(), entry.getValue());
      }
      captured.set(copy);
    }
  }
}
