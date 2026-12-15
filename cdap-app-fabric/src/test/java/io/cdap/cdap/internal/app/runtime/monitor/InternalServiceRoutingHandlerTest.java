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

package io.cdap.cdap.internal.app.runtime.monitor;

import com.google.common.base.Strings;
import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.ProvisionException;
import com.google.inject.TypeLiteral;
import com.google.inject.name.Names;
import com.google.inject.util.Modules;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.Constants.InternalRouter;
import io.cdap.cdap.common.conf.Constants.Service;
import io.cdap.cdap.common.discovery.URIScheme;
import io.cdap.cdap.common.encryption.AeadCipher;
import io.cdap.cdap.common.encryption.AesGcmTestAeadCipher;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.WorkerWrapContext;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.guice.InMemoryDiscoveryModule;
import io.cdap.cdap.common.guice.LocalLocationModule;
import io.cdap.cdap.common.guice.NoOpAuditLogModule;
import io.cdap.cdap.common.http.DefaultHttpRequestConfig;
import io.cdap.cdap.common.internal.remote.InternalAuthenticator;
import io.cdap.cdap.common.internal.remote.NoOpInternalAuthenticator;
import io.cdap.cdap.common.internal.remote.NoOpRemoteAuthenticator;
import io.cdap.cdap.common.internal.remote.RemoteClient;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.common.service.ServiceDiscoverable;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.gateway.handlers.PingHandler;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.guice.HttpServerSecurityModule;
import io.cdap.cdap.security.spi.authenticator.RemoteAuthenticator;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.common.http.HttpMethod;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpResponse;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import javax.ws.rs.GET;
import javax.ws.rs.Path;
import org.apache.twill.common.Cancellable;
import org.apache.twill.discovery.Discoverable;
import org.apache.twill.discovery.DiscoveryService;
import org.apache.twill.discovery.DiscoveryServiceClient;
import org.apache.twill.discovery.InMemoryDiscoveryService;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Unit tests for the {@link InternalServiceRoutingHandler}.
 */
public class InternalServiceRoutingHandlerTest {

  @ClassRule
  public static final TemporaryFolder TEMP_FOLDER = new TemporaryFolder();

  private static final String MOCK_SERVICE = Constants.Service.APP_FABRIC_HTTP;

  private Injector injector;
  private InternalRouterService internalRouterService;
  private NettyHttpService mockService;
  private Cancellable mockServiceCancellable;
  private CConfiguration cConf;

  @Before
  public void beforeTest() throws Exception {
    cConf = CConfiguration.create();
    cConf.set(Constants.CFG_LOCAL_DATA_DIR,
        TEMP_FOLDER.newFolder().getAbsolutePath());

    injector = Guice.createInjector(
        new ConfigModule(cConf),
        new IOModule(),
        new LocalLocationModule(),
        new InMemoryDiscoveryModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new HttpServerSecurityModule(HttpServerSecurityModule.Profile.STRICT),
        new NoOpAuditLogModule(),
        new UserCredentialAeadEncryptionModule(),
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(MetricsCollectionService.class).to(
                NoOpMetricsCollectionService.class);
            bind(InternalAuthenticator.class).to(
                NoOpInternalAuthenticator.class);
            bind(RemoteAuthenticator.class).to(NoOpRemoteAuthenticator.class);
          }
        }
    );

    internalRouterService = injector.getInstance(InternalRouterService.class);
    Services.startAndWait(internalRouterService);

    mockService = NettyHttpService.builder(MOCK_SERVICE)
        .setHost(InetAddress.getLocalHost().getCanonicalHostName())
        .setHttpHandlers(new PingHandler(), new MockServiceHandler())
        .build();

    mockService.start();
    mockServiceCancellable = injector.getInstance(DiscoveryService.class)
        .register(URIScheme.createDiscoverable(MOCK_SERVICE, mockService));
  }

  @After
  public void afterTest() throws Exception {
    mockServiceCancellable.cancel();
    mockService.stop();
    Services.stopAndWait(internalRouterService);
  }

  @Test
  public void testGetAndDelete() throws IOException, UnauthorizedException {
    RemoteClient remoteClient = injector.getInstance(RemoteClientFactory.class)
        .createRemoteClient(
            Constants.Service.INTERNAL_ROUTER,
            DefaultHttpRequestConfig.DEFAULT,
            Constants.Gateway.INTERNAL_API_VERSION_3 + "/router");

    for (HttpMethod method : EnumSet.of(HttpMethod.GET, HttpMethod.DELETE)) {
      for (int status : Arrays.asList(200, 400, 404, 501)) {
        HttpRequest request = remoteClient.requestBuilder(method,
                String.format("services/%s/mock/%s/%d",
                    MOCK_SERVICE, method.name().toLowerCase(), status))
            .build();

        HttpResponse response = remoteClient.execute(request);
        Assert.assertEquals(status, response.getResponseCode());
      }
    }
  }

  @Test
  public void testPutAndPost() throws IOException, UnauthorizedException {
    RemoteClient remoteClient = injector.getInstance(RemoteClientFactory.class)
        .createRemoteClient(
            Service.INTERNAL_ROUTER,
            DefaultHttpRequestConfig.DEFAULT,
            Constants.Gateway.INTERNAL_API_VERSION_3 + "/router");
    String largeContent = Strings.repeat("Testing", 32768);

    for (String content : Arrays.asList("", "Small content", largeContent)) {
      for (HttpMethod method : EnumSet.of(HttpMethod.PUT, HttpMethod.POST)) {
        for (int status : Arrays.asList(200, 400, 404, 501)) {
          HttpRequest request =
              remoteClient.requestBuilder(method,
                      String.format("services/%s/mock/%s/%d",
                          MOCK_SERVICE, method.name().toLowerCase(), status))
                  .withBody(content)
                  .build();

          HttpResponse response = remoteClient.execute(request);
          Assert.assertEquals(status, response.getResponseCode());
          Assert.assertEquals(content, response.getResponseBodyAsString(
              StandardCharsets.UTF_8));
        }
      }
    }
  }

  @Test
  public void testProxyClientCreation() throws IOException {
    // Enable routing through the internal router in cConf.
    cConf.setBoolean(InternalRouter.CLIENT_ENABLED, true);
    cConf.setBoolean(InternalRouter.SERVER_ENABLED, true);

    HttpMethod method = HttpMethod.GET;
    int status = 200;
    RemoteClient remoteClient = injector.getInstance(RemoteClientFactory.class)
        .createRemoteClient(MOCK_SERVICE,
            DefaultHttpRequestConfig.DEFAULT, "");
    HttpRequest request = remoteClient.requestBuilder(method,
            String.format("mock/%s/%d", method.name().toLowerCase(), status))
        .build();

    // Find the actual URL that will be used to send requests.
    URL url = remoteClient.resolve("mock");
    HttpResponse response = remoteClient.execute(request);

    Assert.assertEquals(url.getPath(), "/v3Internal/router/services/" + MOCK_SERVICE + "/mock");
    Assert.assertEquals(status, response.getResponseCode());
  }

  @Test(expected = ProvisionException.class)
  public void testServerDisabled() throws IOException, UnauthorizedException {
    // Enable routing through the internal router in cConf.
    cConf.setBoolean(InternalRouter.CLIENT_ENABLED, true);
    // Disable the server.
    cConf.setBoolean(InternalRouter.SERVER_ENABLED, false);

    injector.getInstance(RemoteClientFactory.class)
        .createRemoteClient(MOCK_SERVICE,
            DefaultHttpRequestConfig.DEFAULT, "");
  }


  @Test
  public void testUrlEncodedGetQueryParam()
      throws IOException, UnauthorizedException {
    RemoteClient remoteClient = injector.getInstance(RemoteClientFactory.class)
        .createRemoteClient(
            Constants.Service.INTERNAL_ROUTER,
            DefaultHttpRequestConfig.DEFAULT,
            Constants.Gateway.INTERNAL_API_VERSION_3 + "/router");
    // We add a %20d at the end of the URL to ensure it that the router
    // handles URL encoded string correctly.
    HttpMethod method = HttpMethod.GET;
    HttpRequest request = remoteClient.requestBuilder(method,
            String.format("services/%s/mock/%s/%d", MOCK_SERVICE,
                method.name().toLowerCase(), 200) + "?queryParam=abc%20d")
        .build();

    HttpResponse response = remoteClient.execute(request);
    Assert.assertTrue(response.getResponseBodyAsString().contains("abc d"));
  }

  @Test
  public void testDisallowedServiceRejectedWithForbidden() throws IOException, UnauthorizedException {
    RemoteClient remoteClient = injector.getInstance(RemoteClientFactory.class)
        .createRemoteClient(
            Constants.Service.INTERNAL_ROUTER,
            DefaultHttpRequestConfig.DEFAULT,
            Constants.Gateway.INTERNAL_API_VERSION_3 + "/router");

    for (String disallowedService : Arrays.asList(
        "mock",
        Constants.Service.DATASET_EXECUTOR,
        Constants.Service.INTERNAL_ROUTER,
        Constants.Service.RUNTIME,
        ServiceDiscoverable.getName(
            "default", "userApp", ProgramType.SERVICE, "userSvc"),
        ServiceDiscoverable.getName(
            "default", "userApp", ProgramType.SPARK, "userSpark"),
        "svc.SYSTEM.pipeline.studio",
        "svc.malformed")) {
      HttpRequest request = remoteClient.requestBuilder(
          HttpMethod.GET, String.format("services/%s/ping", disallowedService)).build();
      try {
        remoteClient.execute(request);
        Assert.fail("Expected UnauthorizedException (403) for disallowed service "
            + disallowedService);
      } catch (UnauthorizedException expected) {
        // expected
      }
    }

    // Real system-namespace ServiceDiscoverable names (svc.system.* & spk.system.*) MUST be allowed
    DiscoveryService discoveryService = injector.getInstance(DiscoveryService.class);
    String sysService = ServiceDiscoverable.getName(
        "system", "pipeline", ProgramType.SERVICE, "studio");
    String sysSpark = ServiceDiscoverable.getName(
        "system", "pipeline", ProgramType.SPARK, "sparksvc");
    Cancellable c1 = discoveryService.register(URIScheme.createDiscoverable(sysService, mockService));
    Cancellable c2 = discoveryService.register(URIScheme.createDiscoverable(sysSpark, mockService));
    try {
      Assert.assertEquals(200, remoteClient.execute(
          remoteClient.requestBuilder(HttpMethod.GET,
              String.format("services/%s/ping", sysService)).build()).getResponseCode());
      Assert.assertEquals(200, remoteClient.execute(
          remoteClient.requestBuilder(HttpMethod.GET,
              String.format("services/%s/ping", sysSpark)).build()).getResponseCode());
    } finally {
      c1.cancel();
      c2.cancel();
    }
  }

  /**
   * Verifies {@link InternalServiceRoutingHandler} with {@code security.internal.auth.enabled=true}
   * enforces role-scoped target service allowlists for {@code TASK_WORKER}, {@code PREVIEW_RUNNER},
   * {@code w1:TW:} wrapped, {@code w1:PR:} wrapped, and {@code SYSTEM} callers, strips spoofed
   * {@code CDAP-UserIP}, preserves {@code w1:} ciphertext intact downstream, and rejects duplicate
   * {@code X-CDAP-Task-Id} headers with {@code 400}.
   */
  @Test
  public void testInternalAuthRoleAllowlistsAndHeaderSanitization() throws Exception {
    CConfiguration secConf = CConfiguration.create();
    secConf.set(Constants.CFG_LOCAL_DATA_DIR, TEMP_FOLDER.newFolder().getAbsolutePath());
    secConf.setBoolean(Constants.Security.ENABLED, true);
    secConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    secConf.set(Constants.Security.Encryption.USER_CREDENTIAL_ENCRYPTION_CIPHER_NAME, "TEST");
    AeadCipher testCipher = new AesGcmTestAeadCipher();

    InMemoryDiscoveryService isolatedDiscovery = new InMemoryDiscoveryService();
    Injector secInjector = Guice.createInjector(
        new ConfigModule(secConf),
        new IOModule(),
        new LocalLocationModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new HttpServerSecurityModule(HttpServerSecurityModule.Profile.STRICT),
        new NoOpAuditLogModule(),
        Modules.override(new UserCredentialAeadEncryptionModule()).with(new AbstractModule() {
          @Override
          protected void configure() {
            bind(AeadCipher.class)
                .annotatedWith(
                    Names.named(UserCredentialAeadEncryptionModule.USER_CREDENTIAL_ENCRYPTION))
                .toInstance(testCipher);
          }
        }),
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(DiscoveryService.class).toInstance(isolatedDiscovery);
            bind(DiscoveryServiceClient.class).toInstance(isolatedDiscovery);
            bind(MetricsCollectionService.class).to(NoOpMetricsCollectionService.class);
            bind(InternalAuthenticator.class).to(NoOpInternalAuthenticator.class);
            bind(RemoteAuthenticator.class).to(NoOpRemoteAuthenticator.class);
          }
        });

    TokenManager tokenManager = secInjector.getInstance(TokenManager.class);
    Services.startAndWait(tokenManager);
    Codec<AccessToken> tokenCodec = secInjector.getInstance(
        Key.get(new TypeLiteral<Codec<AccessToken>>() { }));
    CredentialCipherService cipherService = secInjector.getInstance(CredentialCipherService.class);
    TokenClaimsCodec claimsCodec = secInjector.getInstance(TokenClaimsCodec.class);
    InternalRouterService secRouter = secInjector.getInstance(InternalRouterService.class);
    Services.startAndWait(secRouter);

    AtomicReference<Map<String, String>> capturedHeaders = new AtomicReference<>();
    NettyHttpService backend = NettyHttpService.builder("sec-backend")
        .setHost(InetAddress.getLocalHost().getCanonicalHostName())
        .setHttpHandlers(new HeaderCapturingHandler(capturedHeaders))
        .build();
    backend.start();
    DiscoveryService secDiscovery = secInjector.getInstance(DiscoveryService.class);
    String sysStudio = ServiceDiscoverable.getName(
        "system", "pipeline", ProgramType.SERVICE, "studio");
    String userSvc = ServiceDiscoverable.getName(
        "default", "userApp", ProgramType.SERVICE, "userSvc");
    List<Cancellable> regs = Arrays.asList(
        secDiscovery.register(URIScheme.createDiscoverable(Service.APP_FABRIC_HTTP, backend)),
        secDiscovery.register(URIScheme.createDiscoverable(Service.MESSAGING_SERVICE, backend)),
        secDiscovery.register(URIScheme.createDiscoverable(Service.PREVIEW_HTTP, backend)),
        secDiscovery.register(URIScheme.createDiscoverable(Service.SECURE_STORE_SERVICE, backend)),
        secDiscovery.register(URIScheme.createDiscoverable(Service.DATASET_MANAGER, backend)),
        secDiscovery.register(URIScheme.createDiscoverable(Service.METADATA_SERVICE, backend)),
        secDiscovery.register(URIScheme.createDiscoverable(sysStudio, backend)),
        secDiscovery.register(URIScheme.createDiscoverable(userSvc, backend)));

    try {
      Discoverable routerDisc = secInjector.getInstance(DiscoveryServiceClient.class)
          .discover(Service.INTERNAL_ROUTER).iterator().next();
      InetSocketAddress routerAddr = routerDisc.getSocketAddress();

      long now = System.currentTimeMillis();
      String twRoleToken = signEncoded(tokenManager, tokenCodec, new UserIdentity(
          Constants.Security.Authentication.TASK_WORKER_IDENTITY,
          UserIdentity.IdentifierType.TASK_WORKER,
          claimsCodec.encodeWorkerRoleClaims("tw-pod-0", null), now, now + 60_000L));
      String prRoleToken = signEncoded(tokenManager, tokenCodec, new UserIdentity(
          Constants.Security.Authentication.PREVIEW_RUNNER_IDENTITY,
          UserIdentity.IdentifierType.PREVIEW_RUNNER,
          claimsCodec.encodeWorkerRoleClaims("pr-pod-0", null), now, now + 60_000L));
      String systemToken = signEncoded(tokenManager, tokenCodec, new UserIdentity(
          "cdap-master", UserIdentity.IdentifierType.INTERNAL,
          Collections.emptyList(), now, now + 60_000L));

      Credential extEncrypted = cipherService.wrapExternalCredential("alice", "alice-oauth-tok");
      Credential twWrapped = cipherService.wrapForWorker(
          WorkerScope.TASK_WORKER, "alice", extEncrypted,
          new WorkerWrapContext("default", "task-1", now + TimeUnit.MINUTES.toMillis(5)))
          .toWireCredential();
      Credential prWrapped = cipherService.wrapForWorker(
          WorkerScope.PREVIEW_RUNNER, "alice", extEncrypted,
          new WorkerWrapContext("default", "preview-1", now + TimeUnit.MINUTES.toMillis(5)))
          .toWireCredential();

      // 1. TASK_WORKER role allowlist: messaging & appfabric allowed; preview & dataset forbidden
      Assert.assertEquals(200, sendRouterGet(routerAddr, Service.MESSAGING_SERVICE,
          Constants.Security.Authentication.TASK_WORKER_IDENTITY,
          Credential.CREDENTIAL_TYPE_INTERNAL + " " + twRoleToken, null, null));
      Assert.assertEquals(403, sendRouterGet(routerAddr, Service.PREVIEW_HTTP,
          Constants.Security.Authentication.TASK_WORKER_IDENTITY,
          Credential.CREDENTIAL_TYPE_INTERNAL + " " + twRoleToken, null, null));
      Assert.assertEquals(403, sendRouterGet(routerAddr, Service.DATASET_MANAGER,
          Constants.Security.Authentication.TASK_WORKER_IDENTITY,
          Credential.CREDENTIAL_TYPE_INTERNAL + " " + twRoleToken, null, null));

      // 2. PREVIEW_RUNNER role allowlist: preview allowed; dataset & securestore forbidden
      Assert.assertEquals(200, sendRouterGet(routerAddr, Service.PREVIEW_HTTP,
          Constants.Security.Authentication.PREVIEW_RUNNER_IDENTITY,
          Credential.CREDENTIAL_TYPE_INTERNAL + " " + prRoleToken, null, null));
      Assert.assertEquals(403, sendRouterGet(routerAddr, Service.DATASET_MANAGER,
          Constants.Security.Authentication.PREVIEW_RUNNER_IDENTITY,
          Credential.CREDENTIAL_TYPE_INTERNAL + " " + prRoleToken, null, null));
      Assert.assertEquals(403, sendRouterGet(routerAddr, Service.SECURE_STORE_SERVICE,
          Constants.Security.Authentication.PREVIEW_RUNNER_IDENTITY,
          Credential.CREDENTIAL_TYPE_INTERNAL + " " + prRoleToken, null, null));

      // 3. w1:TW: wrapped external: securestore & system studio allowed, w1: ciphertext preserved,
      //    spoofed CDAP-UserIP stripped; dataset & user service forbidden
      capturedHeaders.set(null);
      String twWrappedHeader = twWrapped.getType().getQualifiedName() + " " + twWrapped.getValue();
      Assert.assertEquals(200, sendRouterGet(routerAddr, Service.SECURE_STORE_SERVICE,
          "alice", twWrappedHeader, "10.99.99.99", null));
      Assert.assertEquals("w1:TW: credential must be preserved intact downstream",
          twWrappedHeader, capturedHeaders.get().get(Constants.Security.Headers.RUNTIME_TOKEN));
      Assert.assertNull("Spoofed CDAP-UserIP must never be forwarded downstream",
          capturedHeaders.get().get(Constants.Security.Headers.USER_IP));
      Assert.assertEquals(200, sendRouterGet(routerAddr, sysStudio,
          "alice", twWrappedHeader, null, null));
      // Worker-wrapped call targeting /v3/namespaces/system/apps/... succeeds (allowSystemNamespace)
      Assert.assertEquals(200, sendRouterGetPath(routerAddr, sysStudio,
          "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/echo",
          "alice", twWrappedHeader, null, null, null));
      Assert.assertEquals(403, sendRouterGet(routerAddr, Service.DATASET_MANAGER,
          "alice", twWrappedHeader, null, null));
      Assert.assertEquals(403, sendRouterGet(routerAddr, userSvc,
          "alice", twWrappedHeader, null, null));

      // 4. w1:PR: wrapped external: dataset allowed; metadata & dataset.executor forbidden;
      //    worker cannot smuggle X-CDAP-Impersonation-User downstream
      capturedHeaders.set(null);
      String prWrappedHeader = prWrapped.getType().getQualifiedName() + " " + prWrapped.getValue();
      Assert.assertEquals(200, sendRouterGetPath(routerAddr, Service.DATASET_MANAGER, "/echo",
          "alice", prWrappedHeader, null, null, "bob"));
      Assert.assertNull("Worker caller must not forward X-CDAP-Impersonation-User downstream",
          capturedHeaders.get().get(Constants.Security.Headers.IMPERSONATION_USER));
      Assert.assertEquals(403, sendRouterGet(routerAddr, Service.METADATA_SERVICE,
          "alice", prWrappedHeader, null, null));
      Assert.assertEquals(403, sendRouterGet(routerAddr, Service.DATASET_EXECUTOR,
          "alice", prWrappedHeader, null, null));

      // 5. SYSTEM caller can reach metadata, forwards X-CDAP-Impersonation-User to dataset.service,
      //    and is still blocked from forbidden internal.router/runtime
      Assert.assertEquals(200, sendRouterGet(routerAddr, Service.METADATA_SERVICE,
          "cdap-master", Credential.CREDENTIAL_TYPE_INTERNAL + " " + systemToken, null, null));
      capturedHeaders.set(null);
      Assert.assertEquals(200, sendRouterGetPath(routerAddr, Service.DATASET_MANAGER, "/echo",
          "cdap-master", Credential.CREDENTIAL_TYPE_INTERNAL + " " + systemToken,
          null, null, "bob"));
      Assert.assertEquals("SYSTEM caller must forward X-CDAP-Impersonation-User downstream",
          "bob", capturedHeaders.get().get(Constants.Security.Headers.IMPERSONATION_USER));
      Assert.assertEquals(403, sendRouterGet(routerAddr, Service.INTERNAL_ROUTER,
          "cdap-master", Credential.CREDENTIAL_TYPE_INTERNAL + " " + systemToken, null, null));

      // 6. Duplicate X-CDAP-Task-Id rejected with 400 Bad Request
      Assert.assertEquals(400, sendRouterGet(routerAddr, Service.APP_FABRIC_HTTP,
          "cdap-master", Credential.CREDENTIAL_TYPE_INTERNAL + " " + systemToken, null,
          Arrays.asList("task-1", "task-2")));
    } finally {
      for (Cancellable reg : regs) {
        reg.cancel();
      }
      backend.stop();
      Services.stopAndWait(secRouter);
      Services.stopAndWait(tokenManager);
    }
  }

  private static String signEncoded(TokenManager tokenManager, Codec<AccessToken> codec,
      UserIdentity identity) throws IOException {
    return Base64.getEncoder().encodeToString(codec.encode(tokenManager.signIdentifier(identity)));
  }

  private static int sendRouterGet(InetSocketAddress routerAddr, String service,
      String userId, String runtimeTokenHeader, String spoofedUserIp,
      List<String> taskIds) throws IOException {
    return sendRouterGetPath(routerAddr, service, "/echo", userId, runtimeTokenHeader,
        spoofedUserIp, taskIds, null);
  }

  private static int sendRouterGetPath(InetSocketAddress routerAddr, String service,
      String suffixPath, String userId, String runtimeTokenHeader, String spoofedUserIp,
      List<String> taskIds, String impersonationUser) throws IOException {
    URL url = new URL("http", routerAddr.getHostString(), routerAddr.getPort(),
        Constants.Gateway.INTERNAL_API_VERSION_3 + "/router/services/" + service + suffixPath);
    HttpURLConnection conn = (HttpURLConnection) url.openConnection();
    conn.setRequestMethod("GET");
    conn.setRequestProperty(Constants.Security.Headers.USER_ID, userId);
    conn.setRequestProperty(Constants.Security.Headers.RUNTIME_TOKEN, runtimeTokenHeader);
    if (spoofedUserIp != null) {
      conn.setRequestProperty(Constants.Security.Headers.USER_IP, spoofedUserIp);
    }
    if (impersonationUser != null) {
      conn.setRequestProperty(Constants.Security.Headers.IMPERSONATION_USER, impersonationUser);
    }
    if (taskIds != null) {
      for (String taskId : taskIds) {
        conn.addRequestProperty(Constants.Security.Headers.TASK_ID, taskId);
      }
    }
    try {
      return conn.getResponseCode();
    } finally {
      conn.disconnect();
    }
  }

  /**
   * Backend HTTP handler capturing forwarded headers case-insensitively.
   */
  public static final class HeaderCapturingHandler extends AbstractHttpHandler {

    private final AtomicReference<Map<String, String>> captured;

    HeaderCapturingHandler(AtomicReference<Map<String, String>> captured) {
      this.captured = captured;
    }

    @GET
    @Path("/echo")
    public void echo(io.netty.handler.codec.http.HttpRequest request, HttpResponder responder) {
      captureAndRespond(request, responder);
    }

    @GET
    @Path("/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/echo")
    public void systemEcho(io.netty.handler.codec.http.HttpRequest request,
        HttpResponder responder) {
      captureAndRespond(request, responder);
    }

    private void captureAndRespond(io.netty.handler.codec.http.HttpRequest request,
        HttpResponder responder) {
      Map<String, String> headers = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
      for (Map.Entry<String, String> entry : request.headers()) {
        headers.put(entry.getKey(), entry.getValue());
      }
      captured.set(headers);
      responder.sendString(HttpResponseStatus.OK, "ok");
    }
  }
}
