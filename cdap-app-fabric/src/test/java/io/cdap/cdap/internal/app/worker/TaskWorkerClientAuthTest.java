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

package io.cdap.cdap.internal.app.worker;

import com.google.gson.Gson;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.Provider;
import com.google.inject.TypeLiteral;
import com.sun.net.httpserver.HttpServer;
import io.cdap.cdap.api.artifact.ArtifactManager;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.api.service.worker.RunnableTask;
import io.cdap.cdap.api.service.worker.RunnableTaskContext;
import io.cdap.cdap.api.service.worker.RunnableTaskRequest;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.encryption.NoOpAeadCipher;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.http.CommonNettyHttpServiceFactory;
import io.cdap.cdap.common.http.DefaultHttpRequestConfig;
import io.cdap.cdap.common.internal.remote.NoOpInternalAuthenticator;
import io.cdap.cdap.common.internal.remote.NoOpRemoteAuthenticator;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.common.security.auth.ChannelAuthenticationMode;
import io.cdap.cdap.common.security.auth.CredentialVerifier;
import io.cdap.cdap.common.security.auth.TaskWorkerClientAuthHeaders;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.internal.app.worker.sidecar.ArtifactLocalizer;
import io.cdap.cdap.internal.app.worker.sidecar.ArtifactLocalizerService;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.auth.context.AuthenticationContextModules;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.guice.HttpServerSecurityModule;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpRequests;
import io.cdap.common.http.HttpResponse;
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
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.twill.discovery.InMemoryDiscoveryService;
import org.junit.After;
import org.junit.Assert;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Mockito;

/**
 * Tests that {@link TaskWorkerService} validates client tokens via {@link ArtifactLocalizerService}
 * and runs only tasks sent with an internal token of a CDAP system service.
 */
public class TaskWorkerClientAuthTest {

  @ClassRule
  public static final TemporaryFolder TEMP_FOLDER = new TemporaryFolder();

  private static final Gson GSON = new Gson();
  private static final MetricsCollectionService METRICS = new NoOpMetricsCollectionService();
  private static final long ONE_MINUTE = TimeUnit.MINUTES.toMillis(1);

  private TaskWorkerService taskWorkerService;
  private ArtifactLocalizerService artifactLocalizerService;
  private TokenManager tokenManager;
  private Codec<AccessToken> accessTokenCodec;
  private AuthenticationContext authenticationContext;
  private TaskWorkerClientAuthHeaders workerClientAuthHeaders;

  @After
  public void afterTest() {
    SecurityRequestContext.reset();
    if (taskWorkerService != null) {
      Services.stopAndWait(taskWorkerService);
    }
    if (artifactLocalizerService != null) {
      Services.stopAndWait(artifactLocalizerService);
    }
    if (tokenManager != null) {
      Services.stopAndWait(tokenManager);
    }
  }

  @Test
  public void testRunsTaskWithSystemToken() throws IOException {
    startWithSidecar(createConf(true), true);

    HttpResponse response = runTask(getSystemClientToken());

    Assert.assertEquals(HttpURLConnection.HTTP_OK, response.getResponseCode());
    Assert.assertEquals("0", response.getResponseBodyAsString());
  }

  @Test
  public void testRejectsTaskWithoutSystemToken() throws IOException {
    CConfiguration cConf = createConf(true);
    startWithSidecar(cConf, true);
    TokenManager otherTokenManager = createSecurityInjector(cConf).getInstance(TokenManager.class);
    Services.startAndWait(otherTokenManager);
    try {
      String expectedIdentity = UserGroupInformation.getCurrentUser().getShortUserName();
      String dispatchToken = getSystemClientToken();
      SecurityRequestContext.reset();
      Credential rawSysCred = authenticationContext.getPrincipal().getFullCredential();
      String rawSystemToken = rawSysCred.getType().getQualifiedName() + " " + rawSysCred.getValue();

      List<String> clientTokens = Arrays.asList(
          null,
          "CDAP-Internal not-a-token",
          "CDAP-Internal AAAA",
          "CDAP-Internal BP7///8P",
          "CDAP-Internal BAE=",
          dispatchToken.replace("CDAP-Internal", "CDAP-External"),
          // Raw SYSTEM INTERNAL tokens must be rejected (only TASK_DISPATCH is valid).
          rawSystemToken,
          internalToken(tokenManager, expectedIdentity, UserIdentity.IdentifierType.INTERNAL,
              ONE_MINUTE),
          internalToken(tokenManager, expectedIdentity, UserIdentity.IdentifierType.TASK_DISPATCH,
              -ONE_MINUTE),
          internalToken(otherTokenManager, expectedIdentity,
              UserIdentity.IdentifierType.TASK_DISPATCH, ONE_MINUTE),
          internalToken(tokenManager, "user", UserIdentity.IdentifierType.EXTERNAL, ONE_MINUTE),
          // A program run token.
          internalToken(tokenManager, Constants.Security.Authentication.RUNTIME_IDENTITY,
              UserIdentity.IdentifierType.TASK_DISPATCH, TimeUnit.DAYS.toMillis(365)),
          // Another internal identity not on the system service allowlist.
          internalToken(tokenManager, "other-internal-service",
              UserIdentity.IdentifierType.TASK_DISPATCH, ONE_MINUTE));
      for (String clientToken : clientTokens) {
        Assert.assertEquals(String.valueOf(clientToken), HttpURLConnection.HTTP_FORBIDDEN,
            runTask(clientToken).getResponseCode());
      }

      // Rejected tasks do not take the only task slot.
      Assert.assertEquals(HttpURLConnection.HTTP_OK, runTask(dispatchToken).getResponseCode());
    } finally {
      Services.stopAndWait(otherTokenManager);
    }
  }

  @Test
  public void testReturnsServiceUnavailableUntilTokenManagerStarts() throws IOException {
    CConfiguration cConf = createConf(true);
    startWithSidecar(cConf, false);

    Assert.assertEquals(HttpURLConnection.HTTP_UNAVAILABLE,
        runTask("CDAP-Internal dummy").getResponseCode());
    Assert.assertEquals(HttpURLConnection.HTTP_FORBIDDEN, runTask(null).getResponseCode());

    Services.startAndWait(tokenManager);
    // The 503 and 403 responses do not take the only task slot.
    Assert.assertEquals(HttpURLConnection.HTTP_OK,
        runTask(getSystemClientToken()).getResponseCode());
  }

  @Test
  public void testReturnsServiceUnavailableWhenSidecarIsStopped() throws IOException {
    CConfiguration cConf = createConf(true);
    startWithSidecar(cConf, true);
    String systemToken = getSystemClientToken();
    Services.stopAndWait(artifactLocalizerService);

    Assert.assertEquals(HttpURLConnection.HTTP_UNAVAILABLE,
        runTask(systemToken).getResponseCode());
    Assert.assertEquals(HttpURLConnection.HTTP_FORBIDDEN, runTask(null).getResponseCode());
  }

  @Test
  public void testReturnsServiceUnavailableWhenLocalizerPortUnset() throws IOException {
    CConfiguration cConf = createConf(true);
    startTaskWorkerOnly(cConf, new InMemoryDiscoveryService());

    Assert.assertEquals(HttpURLConnection.HTTP_UNAVAILABLE,
        runTask("CDAP-Internal dummy").getResponseCode());
    Assert.assertEquals(HttpURLConnection.HTTP_FORBIDDEN, runTask(null).getResponseCode());
  }

  @Test
  public void testClientCheckRunsBeforeSlotAdmission() throws Exception {
    CConfiguration cConf = createConf(true);
    startWithSidecar(cConf, true);
    String systemToken = getSystemClientToken();

    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    BlockingRunnableTask.started = started;
    BlockingRunnableTask.release = release;
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      final Future<HttpResponse> inFlight = executor.submit(
          () -> runTask(BlockingRunnableTask.class.getName(), systemToken));
      Assert.assertTrue("Task did not start within timeout",
          started.await(30, TimeUnit.SECONDS));

      // While the single task slot is held, valid clients get 429, while unauthenticated clients
      // still get 403.
      Assert.assertEquals(HttpResponseStatus.TOO_MANY_REQUESTS.code(),
          runTask(systemToken).getResponseCode());
      Assert.assertEquals(HttpURLConnection.HTTP_FORBIDDEN, runTask(null).getResponseCode());
      Assert.assertEquals(HttpURLConnection.HTTP_FORBIDDEN,
          runTask("CDAP-Internal dummy").getResponseCode());

      // When client validation becomes unavailable while the slot is held, valid clients get 503
      // rather than 429.
      Services.stopAndWait(artifactLocalizerService);
      Assert.assertEquals(HttpURLConnection.HTTP_UNAVAILABLE,
          runTask(systemToken).getResponseCode());

      release.countDown();
      HttpResponse response = inFlight.get(30, TimeUnit.SECONDS);
      Assert.assertEquals(HttpURLConnection.HTTP_OK, response.getResponseCode());
      Assert.assertEquals("done", response.getResponseBodyAsString());
    } finally {
      release.countDown();
      executor.shutdownNow();
      BlockingRunnableTask.started = null;
      BlockingRunnableTask.release = null;
    }
  }

  @Test
  public void testNoCheckWithoutInternalAuth() throws IOException {
    CConfiguration cConf = createConf(false);
    startTaskWorkerOnly(cConf, new InMemoryDiscoveryService());

    Assert.assertEquals(HttpURLConnection.HTTP_OK, runTask(null).getResponseCode());

    // ArtifactLocalizerService does not require TokenManager or expose /validateClient when
    // disabled.
    startSidecar(cConf, new InMemoryDiscoveryService(), Guice.createInjector());
    URL validateUrl = new URL("http", InetAddress.getLoopbackAddress().getHostName(),
        artifactLocalizerService.getPort(), "/v3Internal/worker/validateClient");
    HttpResponse response = HttpRequests.execute(HttpRequest.post(validateUrl).build(),
        new DefaultHttpRequestConfig(false));
    Assert.assertEquals(HttpURLConnection.HTTP_NOT_FOUND, response.getResponseCode());
  }

  @Test
  public void testTokenEndpointRequiresSystemClientToken() throws IOException {
    HttpServer metadataServer = startMockMetadataServer();
    try {
      CConfiguration cConf = createConf(true);
      cConf.set(Constants.TaskWorker.METADATA_SERVICE_END_POINT,
          String.format("http://127.0.0.1:%d/token", metadataServer.getAddress().getPort()));
      startWithSidecar(cConf, true);

      // Missing, invalid, raw SYSTEM, and runtime client tokens must be rejected with 403.
      String expectedIdentity = UserGroupInformation.getCurrentUser().getShortUserName();
      List<String> rejectedTokens = Arrays.asList(
          null,
          "CDAP-Internal not-a-token",
          internalToken(tokenManager, expectedIdentity, UserIdentity.IdentifierType.INTERNAL,
              ONE_MINUTE),
          internalToken(tokenManager, expectedIdentity, UserIdentity.IdentifierType.TASK_DISPATCH,
              -ONE_MINUTE),
          internalToken(tokenManager, Constants.Security.Authentication.RUNTIME_IDENTITY,
              UserIdentity.IdentifierType.TASK_DISPATCH, ONE_MINUTE),
          internalToken(tokenManager, "other-internal-service",
              UserIdentity.IdentifierType.TASK_DISPATCH, ONE_MINUTE));
      for (String clientToken : rejectedTokens) {
        Assert.assertEquals(String.valueOf(clientToken), HttpURLConnection.HTTP_FORBIDDEN,
            fetchWorkerToken(clientToken).getResponseCode());
      }

      // A valid TASK_DISPATCH token minted via TaskWorkerClientAuthHeaders succeeds with 200.
      Assert.assertTrue(workerClientAuthHeaders.isAvailable());
      String mintedHeader = workerClientAuthHeaders.get()
          .get(Constants.Security.Headers.WORKER_CLIENT_TOKEN);
      Assert.assertNotNull(mintedHeader);

      HttpResponse okResponse = fetchWorkerToken(mintedHeader);
      Assert.assertEquals(HttpURLConnection.HTTP_OK, okResponse.getResponseCode());
      Assert.assertEquals("{\"access_token\":\"mock-sa-token\",\"expires_in\":3600}",
          okResponse.getResponseBodyAsString());

      // When sidecar validation is unavailable, /token fails closed with 503.
      Services.stopAndWait(artifactLocalizerService);
      Assert.assertEquals(HttpURLConnection.HTTP_UNAVAILABLE,
          fetchWorkerToken(getSystemClientToken()).getResponseCode());
    } finally {
      metadataServer.stop(0);
    }
  }

  @Test
  public void testTokenEndpointAllowsUnauthenticatedWhenInternalAuthDisabled() throws IOException {
    HttpServer metadataServer = startMockMetadataServer();
    try {
      CConfiguration cConf = createConf(false);
      cConf.set(Constants.TaskWorker.METADATA_SERVICE_END_POINT,
          String.format("http://127.0.0.1:%d/token", metadataServer.getAddress().getPort()));
      startTaskWorkerOnly(cConf, new InMemoryDiscoveryService());

      HttpResponse response = fetchWorkerToken(null);
      Assert.assertEquals(HttpURLConnection.HTTP_OK, response.getResponseCode());
      Assert.assertEquals("{\"access_token\":\"mock-sa-token\",\"expires_in\":3600}",
          response.getResponseBodyAsString());
    } finally {
      metadataServer.stop(0);
    }
  }

  private HttpServer startMockMetadataServer() throws IOException {
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/token", exchange -> {
      byte[] body = "{\"access_token\":\"mock-sa-token\",\"expires_in\":3600}"
          .getBytes(StandardCharsets.UTF_8);
      exchange.sendResponseHeaders(HttpURLConnection.HTTP_OK, body.length);
      exchange.getResponseBody().write(body);
      exchange.close();
    });
    server.start();
    return server;
  }

  private HttpResponse fetchWorkerToken(@Nullable String clientToken) throws IOException {
    InetSocketAddress address = taskWorkerService.getBindAddress();
    URL url = new URL(String.format("http://%s:%d/v3Internal/worker/token",
        address.getHostName(), address.getPort()));
    HttpRequest.Builder builder = HttpRequest.get(url);
    if (clientToken != null) {
      builder.addHeader(Constants.Security.Headers.WORKER_CLIENT_TOKEN, clientToken);
    }
    return HttpRequests.execute(builder.build(), new DefaultHttpRequestConfig(false));
  }

  private CConfiguration createConf(boolean internalAuthEnabled) {
    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.TaskWorker.ADDRESS, "localhost");
    cConf.setInt(Constants.TaskWorker.PORT, 0);
    cConf.setBoolean(Constants.Security.SSL.INTERNAL_ENABLED, false);
    cConf.setInt(Constants.ArtifactLocalizer.PORT, -1);
    cConf.setBoolean(Constants.TaskWorker.USER_CODE_ISOLATION_ENABLED, false);
    cConf.setInt(Constants.TaskWorker.REQUEST_LIMIT, 1);
    cConf.setInt(Constants.TaskWorker.CONTAINER_KILL_AFTER_DURATION_SECOND, 0);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, internalAuthEnabled);
    return cConf;
  }

  private void startWithSidecar(CConfiguration cConf, boolean startTokenManager)
      throws IOException {
    Injector injector = createSecurityInjector(cConf);
    tokenManager = injector.getInstance(TokenManager.class);
    accessTokenCodec = injector.getInstance(Key.get(new TypeLiteral<Codec<AccessToken>>() {
    }));
    authenticationContext = injector.getInstance(AuthenticationContext.class);
    workerClientAuthHeaders = injector.getInstance(TaskWorkerClientAuthHeaders.class);
    if (startTokenManager) {
      Services.startAndWait(tokenManager);
    }

    InMemoryDiscoveryService discoveryService = new InMemoryDiscoveryService();
    startSidecar(cConf, discoveryService, injector);

    CConfiguration workerConf = CConfiguration.copy(cConf);
    workerConf.setInt(Constants.ArtifactLocalizer.PORT, artifactLocalizerService.getPort());
    startTaskWorkerOnly(workerConf, discoveryService);
  }

  private void startSidecar(CConfiguration cConf, InMemoryDiscoveryService discoveryService,
      Injector injector) throws IOException {
    cConf.setInt(Constants.ArtifactLocalizer.PORT, 0);
    cConf.setInt(Constants.ArtifactLocalizer.CACHE_CLEANUP_INTERVAL_MIN, 60);
    cConf.set(Constants.ArtifactLocalizer.PRELOAD_LIST, "");
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, TEMP_FOLDER.newFolder().getAbsolutePath());

    RemoteClientFactory remoteClientFactory = new RemoteClientFactory(discoveryService,
        new NoOpInternalAuthenticator());
    ArtifactLocalizer artifactLocalizer = new ArtifactLocalizer(cConf, remoteClientFactory,
        (namespaceId, retryStrategy) -> Mockito.mock(ArtifactManager.class));
    if (cConf.getBoolean(Constants.Security.INTERNAL_AUTH_ENABLED)) {
      artifactLocalizerService = new ArtifactLocalizerService(cConf, artifactLocalizer,
          new CommonNettyHttpServiceFactory(cConf, METRICS, auditLogContexts -> { },
              new NoOpAeadCipher(), Collections.emptyMap()),
          remoteClientFactory, new NoOpRemoteAuthenticator(),
          injector.getInstance(TokenManager.class),
          injector.getInstance(Key.get(new TypeLiteral<Codec<AccessToken>>() { })),
          new TokenClaimsCodec());
    } else {
      artifactLocalizerService = new ArtifactLocalizerService(cConf, artifactLocalizer,
          new CommonNettyHttpServiceFactory(cConf, METRICS, auditLogContexts -> { },
              new NoOpAeadCipher(), Collections.emptyMap()),
          remoteClientFactory, new NoOpRemoteAuthenticator());
    }
    Services.startAndWait(artifactLocalizerService);
  }

  private void startTaskWorkerOnly(CConfiguration cConf,
      InMemoryDiscoveryService discoveryService) {
    Map<ChannelAuthenticationMode, Provider<CredentialVerifier>> verifiers =
        Guice.createInjector(new ConfigModule(cConf),
                new HttpServerSecurityModule(HttpServerSecurityModule.Profile.WORKER))
            .getInstance(
                Key.get(new TypeLiteral<Map<ChannelAuthenticationMode,
                    Provider<CredentialVerifier>>>() { }));
    taskWorkerService = new TaskWorkerService(cConf, SConfiguration.create(), discoveryService,
        discoveryService, METRICS, new CommonNettyHttpServiceFactory(cConf, METRICS,
            auditLogContexts -> { }, new NoOpAeadCipher(), verifiers));
    Services.startAndWait(taskWorkerService);
  }

  private static Injector createSecurityInjector(CConfiguration cConf) {
    return Guice.createInjector(new ConfigModule(cConf), new IOModule(),
        new UserCredentialAeadEncryptionModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new AuthenticationContextModules().getMasterModule(),
        new HttpServerSecurityModule(HttpServerSecurityModule.Profile.STRICT));
  }

  private String getSystemClientToken() throws IOException {
    String expectedIdentity = UserGroupInformation.getCurrentUser().getShortUserName();
    return internalToken(tokenManager, expectedIdentity,
        UserIdentity.IdentifierType.TASK_DISPATCH, ONE_MINUTE);
  }

  private String internalToken(TokenManager signer, String username,
      UserIdentity.IdentifierType identifierType, long lifetimeMillis) throws IOException {
    long now = System.currentTimeMillis();
    UserIdentity identity = new UserIdentity(username, identifierType, Collections.emptyList(),
        now, now + lifetimeMillis);
    return "CDAP-Internal " + Base64.getEncoder().encodeToString(
        accessTokenCodec.encode(signer.signIdentifier(identity)));
  }

  private HttpResponse runTask(@Nullable String clientToken) throws IOException {
    return runTask(TaskWorkerServiceTest.TestRunnableClass.class.getName(), clientToken);
  }

  private HttpResponse runTask(String taskClassName, @Nullable String clientToken)
      throws IOException {
    InetSocketAddress address = taskWorkerService.getBindAddress();
    RunnableTaskRequest request = RunnableTaskRequest.getBuilder(taskClassName)
        .withParam("0").withNamespace("testNamespace").build();
    URL url = new URL(String.format("http://%s:%d/v3Internal/worker/run", address.getHostName(),
        address.getPort()));
    HttpRequest.Builder builder = HttpRequest.post(url)
        .withBody(GSON.toJson(request))
        .addHeader(Constants.Security.Headers.USER_ID, "testuser")
        .addHeader(Constants.Security.Headers.RUNTIME_TOKEN,
            "CDAP-External-Encrypted w1:TW:dummy");
    if (clientToken != null) {
      builder.addHeader(Constants.Security.Headers.WORKER_CLIENT_TOKEN, clientToken);
    }
    return HttpRequests.execute(builder.build(), new DefaultHttpRequestConfig(false));
  }

  /**
   * Task that signals when it holds a worker slot and waits until released.
   */
  public static class BlockingRunnableTask implements RunnableTask {

    private static volatile CountDownLatch started;
    private static volatile CountDownLatch release;

    @Override
    public void run(RunnableTaskContext context) throws Exception {
      started.countDown();
      if (!release.await(30, TimeUnit.SECONDS)) {
        throw new IllegalStateException("Timed out waiting for release latch");
      }
      context.writeResult("done".getBytes(StandardCharsets.UTF_8));
    }
  }
}
