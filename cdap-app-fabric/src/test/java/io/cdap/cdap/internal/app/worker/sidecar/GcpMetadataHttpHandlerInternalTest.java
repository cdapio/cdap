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

package io.cdap.cdap.internal.app.worker.sidecar;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import io.cdap.cdap.api.service.ServiceUnavailableException;
import io.cdap.cdap.common.ServiceException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.discovery.URIScheme;
import io.cdap.cdap.common.http.CommonNettyHttpServiceBuilder;
import io.cdap.cdap.common.internal.remote.InternalAuthenticator;
import io.cdap.cdap.common.internal.remote.NoOpInternalAuthenticator;
import io.cdap.cdap.common.internal.remote.NoOpRemoteAuthenticator;
import io.cdap.cdap.common.internal.remote.RemoteClient;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.common.security.auth.ChannelAuthenticationMode;
import io.cdap.cdap.common.security.auth.ServiceEndpointAuthPolicy;
import io.cdap.cdap.common.namespace.InMemoryNamespaceAdmin;
import io.cdap.cdap.common.namespace.NamespaceAdmin;
import io.cdap.cdap.common.utils.GcpMetadataTaskContextUtil;
import io.cdap.cdap.features.Feature;
import io.cdap.cdap.internal.app.ApplicationSpecificationAdapter;
import io.cdap.cdap.proto.NamespaceMeta;
import io.cdap.cdap.proto.credential.ProvisionedCredential;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.GcpMetadataTaskContext;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.authenticator.RemoteAuthenticator;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.common.http.HttpMethod;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpRequests;
import io.cdap.common.http.HttpResponse;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.ChannelPipelineModifier;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.channel.ChannelPipeline;
import io.netty.handler.codec.http.HttpContentDecompressor;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.net.InetAddress;
import java.net.URL;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import javax.annotation.Nullable;
import javax.ws.rs.GET;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import org.apache.twill.discovery.InMemoryDiscoveryService;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

/**
 * Tests for {@link GcpMetadataHttpHandlerInternal}.
 */
public class GcpMetadataHttpHandlerInternalTest {

  @ClassRule
  public static final TemporaryFolder TEMP_FOLDER = new TemporaryFolder();
  private static final Gson GSON =
      ApplicationSpecificationAdapter.addTypeAdapters(new GsonBuilder()).create();
  // The token endpoint returns this placeholder while no context is set.
  private static final String NO_CONTEXT_TOKEN = "invalidToken";
  // The fake provision endpoint returns this prefix followed by the namespace of the context.
  private static final String TOKEN_PREFIX = "token-";
  private static final String TOKEN_PATH =
      "/computeMetadata/v1/instance/service-accounts/default/token";
  private static final String CLOUD_PLATFORM_SCOPE =
      "https://www.googleapis.com/auth/cloud-platform";
  private static final Instant START = Instant.parse("2026-01-01T00:00:00Z");
  private static NettyHttpService httpService;

  @BeforeClass
  public static void init() throws Exception {
    CConfiguration cConf = createCConf();

    NamespaceAdmin namespaceAdmin = new InMemoryNamespaceAdmin();
    namespaceAdmin.create(NamespaceMeta.SYSTEM);
    namespaceAdmin.create(NamespaceMeta.DEFAULT);

    InMemoryDiscoveryService discoveryService = new InMemoryDiscoveryService();
    RemoteClientFactory remoteClientFactory =
        new RemoteClientFactory(discoveryService, new NoOpInternalAuthenticator());
    httpService = new CommonNettyHttpServiceBuilder(cConf, "test",
        new NoOpMetricsCollectionService(), ChannelAuthenticationMode.STRICT,
        new ServiceEndpointAuthPolicy(), null, auditLogContexts -> {})
        // GcpMetadataTaskContextUtil connects to the loopback address.
        .setHost(InetAddress.getLoopbackAddress().getHostName())
        .setHttpHandlers(
            new GcpMetadataHttpHandlerInternal(cConf, remoteClientFactory,
                new NoOpRemoteAuthenticator()),
            new FakeProvisionHandler()
        )
        .setChannelPipelineModifier(new ChannelPipelineModifier() {
          @Override
          public void modify(ChannelPipeline pipeline) {
            pipeline.addAfter("compressor", "decompressor", new HttpContentDecompressor());
          }
        })
        .build();
    httpService.start();
    discoveryService.register(
        URIScheme.createDiscoverable(Constants.Service.APP_FABRIC_HTTP, httpService));
  }

  @AfterClass
  public static void finish() throws Exception {
    httpService.stop();
  }

  @After
  public void clearContext() throws Exception {
    // The handler is shared by all tests, so no test may leave a context behind.
    SecurityRequestContext.reset();
    Assert.assertEquals(200, clearContextWithHeader().getResponseCode());
  }

  @Test
  public void testStatus() throws Exception {
    String endpoint = String.format("http://%s:%s/",
        httpService.getBindAddress().getHostName(), httpService.getBindAddress().getPort());
    URL url = new URL(endpoint);
    HttpRequest httpRequest = HttpRequest.get(url).build();
    HttpResponse httpResponse = HttpRequests.execute(httpRequest);
    Assert.assertEquals(403, httpResponse.getResponseCode());

    httpRequest = HttpRequest.get(url).addHeader(
        GcpMetadataHttpHandlerInternal.METADATA_FLAVOR_HEADER_KEY,
        GcpMetadataHttpHandlerInternal.METADATA_FLAVOR_HEADER_VALUE).build();
    httpResponse = HttpRequests.execute(httpRequest);
    Assert.assertEquals(200, httpResponse.getResponseCode());
  }

  @Test
  public void testSetAndClearContext() throws Exception {
    String endpoint = String.format("http://%s:%s",
        httpService.getBindAddress().getHostName(), httpService.getBindAddress().getPort());
    NamespaceId namespaceId = new NamespaceId("test");
    GcpMetadataTaskContext gcpMetadataTaskContext =
        new GcpMetadataTaskContext(namespaceId.getNamespace(),
            "alice", "0.0.0.0", null);

    // set context
    URL url = new URL(String.format("%s/set-context", endpoint));
    HttpRequest httpRequest = HttpRequest.put(url).withBody(GSON.toJson(gcpMetadataTaskContext,
        GcpMetadataTaskContext.class)).addHeader(
        GcpMetadataHttpHandlerInternal.METADATA_FLAVOR_HEADER_KEY,
        GcpMetadataHttpHandlerInternal.METADATA_FLAVOR_HEADER_VALUE).build();
    HttpResponse httpResponse = HttpRequests.execute(httpRequest);
    Assert.assertEquals(200, httpResponse.getResponseCode());
    String expectedResponse = String.format("Context was set successfully with namespace '%s'.",
        namespaceId.getNamespace());
    Assert.assertEquals(expectedResponse, httpResponse.getResponseBodyAsString());

    //clear context
    url = new URL(String.format("%s/clear-context", endpoint));
    httpRequest = HttpRequest.delete(url).addHeader(
        GcpMetadataHttpHandlerInternal.METADATA_FLAVOR_HEADER_KEY,
        GcpMetadataHttpHandlerInternal.METADATA_FLAVOR_HEADER_VALUE).build();
    httpResponse = HttpRequests.execute(httpRequest);
    Assert.assertEquals(200, httpResponse.getResponseCode());
  }

  @Test
  public void testSetContextWithoutMetadataFlavorHeaderIsForbidden() throws Exception {
    HttpResponse response = HttpRequests.execute(
        HttpRequest.put(setContextUrl()).withBody(contextJson("test")).build());
    Assert.assertEquals(403, response.getResponseCode());
    Assert.assertEquals(NO_CONTEXT_TOKEN, fetchAccessToken());
  }

  @Test
  public void testSetContextWithWrongMetadataFlavorValueIsForbidden() throws Exception {
    HttpResponse response = HttpRequests.execute(
        HttpRequest.put(setContextUrl()).withBody(contextJson("test"))
            .addHeader(GcpMetadataHttpHandlerInternal.METADATA_FLAVOR_HEADER_KEY, "NotGoogle")
            .build());
    Assert.assertEquals(403, response.getResponseCode());
    Assert.assertEquals(NO_CONTEXT_TOKEN, fetchAccessToken());
  }

  @Test
  public void testSetContextAcceptsLowercaseMetadataFlavorValue() throws Exception {
    HttpResponse response = HttpRequests.execute(
        HttpRequest.put(setContextUrl()).withBody(contextJson("test"))
            .addHeader(GcpMetadataHttpHandlerInternal.METADATA_FLAVOR_HEADER_KEY, "google")
            .build());
    Assert.assertEquals(200, response.getResponseCode());
    Assert.assertEquals(TOKEN_PREFIX + "test", fetchAccessToken());
  }

  @Test
  public void testForbiddenSetContextKeepsExistingContext() throws Exception {
    setContextWithHeader("test");

    HttpResponse response = HttpRequests.execute(
        HttpRequest.put(setContextUrl()).withBody(contextJson("other")).build());
    Assert.assertEquals(403, response.getResponseCode());
    Assert.assertEquals(TOKEN_PREFIX + "test", fetchAccessToken());
  }

  @Test
  public void testClearContextWithoutMetadataFlavorHeaderIsForbidden() throws Exception {
    setContextWithHeader("test");

    HttpResponse response =
        HttpRequests.execute(HttpRequest.delete(clearContextUrl()).build());
    Assert.assertEquals(403, response.getResponseCode());
    Assert.assertEquals(TOKEN_PREFIX + "test", fetchAccessToken());
  }

  @Test
  public void testClearContextWithWrongMetadataFlavorValueIsForbidden() throws Exception {
    setContextWithHeader("test");

    HttpResponse response = HttpRequests.execute(
        HttpRequest.delete(clearContextUrl())
            .addHeader(GcpMetadataHttpHandlerInternal.METADATA_FLAVOR_HEADER_KEY, "NotGoogle")
            .build());
    Assert.assertEquals(403, response.getResponseCode());
    Assert.assertEquals(TOKEN_PREFIX + "test", fetchAccessToken());
  }

  @Test
  public void testClearContextWithMetadataFlavorHeaderClearsContext() throws Exception {
    setContextWithHeader("test");

    HttpResponse response = clearContextWithHeader();
    Assert.assertEquals(200, response.getResponseCode());
    Assert.assertEquals(NO_CONTEXT_TOKEN, fetchAccessToken());
  }

  @Test
  public void testTaskContextUtilSetsContext() throws Exception {
    CConfiguration cConf = createTaskContextUtilConf();
    // The util copies the caller's identity into the context it sends to the sidecar.
    SecurityRequestContext.setUserId("alice");
    SecurityRequestContext.setUserCredential(
        new Credential("credential", Credential.CredentialType.EXTERNAL));

    GcpMetadataTaskContextUtil.setGcpMetadataTaskContext(new NamespaceId("test"), cConf);
    Assert.assertEquals(TOKEN_PREFIX + "test", fetchAccessToken());
  }

  @Test
  public void testTaskContextUtilClearsContext() throws Exception {
    CConfiguration cConf = createTaskContextUtilConf();
    setContextWithHeader("test");

    GcpMetadataTaskContextUtil.clearGcpMetadataTaskContext(cConf);
    Assert.assertEquals(NO_CONTEXT_TOKEN, fetchAccessToken());
  }

  @Test
  public void testExpiresInCountsDownWithoutRefetching() throws Exception {
    FakeAppFabric appFabric = new FakeAppFabric();
    appFabric.issue("token-1", START.plus(Duration.ofMinutes(60)));
    MutableClock clock = new MutableClock(START);
    NettyHttpService service = startHandler(appFabric, new NoOpRemoteAuthenticator(), clock);
    try {
      setContext(service);

      assertToken(service, "token-1", 3600);
      clock.advance(Duration.ofMinutes(10));
      assertToken(service, "token-1", 3000);
      Assert.assertEquals(1, appFabric.provisionCount.get());
    } finally {
      service.stop();
    }
  }

  @Test
  public void testTokenNearExpiryIsRefetched() throws Exception {
    // App Fabric caches tokens too, so it can hand out one with only 12 minutes left.
    FakeAppFabric appFabric = new FakeAppFabric();
    appFabric.issue("token-1", START.plus(Duration.ofMinutes(12)));
    appFabric.issue("token-2", START.plus(Duration.ofMinutes(67)));
    MutableClock clock = new MutableClock(START);
    NettyHttpService service = startHandler(appFabric, new NoOpRemoteAuthenticator(), clock);
    try {
      setContext(service);

      assertToken(service, "token-1", 720);
      clock.advance(Duration.ofMinutes(6));
      assertToken(service, "token-1", 360);
      // Within the refresh buffer of token-1's expiry.
      clock.advance(Duration.ofMinutes(1));
      assertToken(service, "token-2", 3600);
      Assert.assertEquals(2, appFabric.provisionCount.get());
    } finally {
      service.stop();
    }
  }

  @Test
  public void testNewTokenNearExpiryIsServedWithoutRetrying() throws Exception {
    FakeAppFabric appFabric = new FakeAppFabric();
    appFabric.issue("token-1", START.plus(Duration.ofMinutes(60)));
    appFabric.issue("token-2", START.plus(Duration.ofMinutes(59)));
    MutableClock clock = new MutableClock(START);
    NettyHttpService service = startHandler(appFabric, new NoOpRemoteAuthenticator(), clock);
    try {
      setContext(service);
      assertToken(service, "token-1", 3600);

      // token-1 is now within the refresh buffer. The replacement has even less time left, but it
      // is served as is, with its real lifetime, instead of being fetched again.
      clock.advance(Duration.ofMinutes(56));
      assertToken(service, "token-2", 180);
      Assert.assertEquals(2, appFabric.provisionCount.get());
    } finally {
      service.stop();
    }
  }

  @Test
  public void testFirstTokenNearExpiryIsFetchedOnce() throws Exception {
    FakeAppFabric appFabric = new FakeAppFabric();
    appFabric.issue("token-1", START.plus(Duration.ofMinutes(4)));
    MutableClock clock = new MutableClock(START);
    NettyHttpService service = startHandler(appFabric, new NoOpRemoteAuthenticator(), clock);
    try {
      setContext(service);

      assertToken(service, "token-1", 240);
      Assert.assertEquals(1, appFabric.provisionCount.get());
    } finally {
      service.stop();
    }
  }

  @Test
  public void testClearContextForcesRefetch() throws Exception {
    FakeAppFabric appFabric = new FakeAppFabric();
    appFabric.issue("token-1", START.plus(Duration.ofMinutes(60)));
    appFabric.issue("token-2", START.plus(Duration.ofMinutes(60)));
    MutableClock clock = new MutableClock(START);
    NettyHttpService service = startHandler(appFabric, new NoOpRemoteAuthenticator(), clock);
    try {
      setContext(service);
      assertToken(service, "token-1", 3600);

      clearContext(service);
      setContext(service);

      assertToken(service, "token-2", 3600);
      Assert.assertEquals(2, appFabric.provisionCount.get());
    } finally {
      service.stop();
    }
  }

  @Test
  public void testFallbackTokenReportsRemainingLifetime() throws Exception {
    // No namespace identity, so the handler falls back to the default credentials, whose
    // expiry is reported in epoch seconds.
    FakeAppFabric appFabric = new FakeAppFabric();
    long expiryEpochSecs = START.plus(Duration.ofMinutes(30)).getEpochSecond();
    RemoteAuthenticator remoteAuthenticator = new FixedRemoteAuthenticator(
        new Credential("fallback-token", Credential.CredentialType.EXTERNAL_BEARER, expiryEpochSecs));
    MutableClock clock = new MutableClock(START);
    NettyHttpService service = startHandler(appFabric, remoteAuthenticator, clock);
    try {
      setContext(service);

      assertToken(service, "fallback-token", 1800);
      clock.advance(Duration.ofMinutes(10));
      assertToken(service, "fallback-token", 1200);
      assertTokenForScopes(service, "fallback-token", 1200, CLOUD_PLATFORM_SCOPE);
      clock.advance(Duration.ofMinutes(5));
      assertTokenForScopes(service, "fallback-token", 900, CLOUD_PLATFORM_SCOPE);
    } finally {
      service.stop();
    }
  }

  @Test
  public void testFallbackTokenWithoutExpiryFails() throws Exception {
    FakeAppFabric appFabric = new FakeAppFabric();
    RemoteAuthenticator remoteAuthenticator = new FixedRemoteAuthenticator(
        new Credential("fallback-token", Credential.CredentialType.EXTERNAL_BEARER));
    NettyHttpService service = startHandler(appFabric, remoteAuthenticator,
        new MutableClock(START));
    try {
      setContext(service);

      for (String scopes : new String[] {null, CLOUD_PLATFORM_SCOPE}) {
        HttpResponse response = getToken(service, scopes);
        Assert.assertEquals(500, response.getResponseCode());
        Assert.assertTrue(response.getResponseBodyAsString(),
            response.getResponseBodyAsString().contains("no expiration time"));
      }
    } finally {
      service.stop();
    }
  }

  @Test
  public void testRefreshedUserContextKeepsCachedTokenAndAuthenticatesNextRefetch()
      throws Exception {
    FakeAppFabric appFabric = new FakeAppFabric();
    appFabric.issue("token-1", START.plus(Duration.ofMinutes(12)));
    appFabric.issue("token-bob", START.plus(Duration.ofMinutes(12)));
    appFabric.issue("token-2", START.plus(Duration.ofMinutes(67)));
    MutableClock clock = new MutableClock(START);
    NettyHttpService service = startHandler(appFabric, new NoOpRemoteAuthenticator(), clock);
    try {
      setContext(service, "alice", "user-token-1");
      assertToken(service, "token-1", 720);
      Assert.assertEquals("Bearer user-token-1",
          appFabric.lastAuthHeaders.get(Constants.Security.Headers.RUNTIME_TOKEN));

      // Same user with a null credential or rotated user token still hits the cache without NPE.
      setContext(service, "alice", null);
      assertToken(service, "token-1", 720);
      setContext(service, "alice", "user-token-2");
      clock.advance(Duration.ofMinutes(2));
      assertToken(service, "token-1", 600);
      Assert.assertEquals(1, appFabric.provisionCount.get());

      // A different user misses the sidecar cache so App Fabric enforces PROVISION_CREDENTIAL.
      setContext(service, "bob", "bob-token");
      assertToken(service, "token-bob", 600);
      Assert.assertEquals(2, appFabric.provisionCount.get());
      Assert.assertEquals("Bearer bob-token",
          appFabric.lastAuthHeaders.get(Constants.Security.Headers.RUNTIME_TOKEN));

      // Once alice's token-1 enters the 5m refresh buffer, the sidecar re-provisions with user-token-2.
      setContext(service, "alice", "user-token-2");
      clock.advance(Duration.ofMinutes(5));
      assertToken(service, "token-2", 3600);
      Assert.assertEquals(3, appFabric.provisionCount.get());
      Assert.assertEquals("Bearer user-token-2",
          appFabric.lastAuthHeaders.get(Constants.Security.Headers.RUNTIME_TOKEN));
    } finally {
      service.stop();
    }
  }

  @Test
  public void testExpiredTokenClampsExpiresInToZero() throws Exception {
    FakeAppFabric appFabric = new FakeAppFabric();
    appFabric.issue("token-expired", START.minus(Duration.ofSeconds(10)));
    MutableClock clock = new MutableClock(START);
    NettyHttpService service = startHandler(appFabric, new NoOpRemoteAuthenticator(), clock);
    try {
      setContext(service);
      assertToken(service, "token-expired", 0);
      Assert.assertEquals(1, appFabric.provisionCount.get());
    } finally {
      service.stop();
    }
  }

  @Test
  public void testFailedRefreshServesCachedTokenAndRecovers() throws Exception {
    FakeAppFabric appFabric = new FakeAppFabric();
    appFabric.issue("token-1", START.plus(Duration.ofMinutes(60)));
    MutableClock clock = new MutableClock(START);
    NettyHttpService service = startHandler(appFabric, new NoOpRemoteAuthenticator(), clock);
    try {
      setContext(service);
      assertToken(service, "token-1", 3600);

      // token-1 is within the refresh buffer, but App Fabric fails. It is still valid, so it
      // keeps being served with its real remaining lifetime.
      clock.advance(Duration.ofMinutes(56));
      appFabric.respond(FakeAppFabric.serverError());
      assertToken(service, "token-1", 240);
      Assert.assertEquals(2, appFabric.provisionCount.get());

      // Once App Fabric is healthy again, the next request gets the new token.
      appFabric.issue("token-2", START.plus(Duration.ofMinutes(116)));
      assertToken(service, "token-2", 3600);
      Assert.assertEquals(3, appFabric.provisionCount.get());
    } finally {
      service.stop();
    }
  }

  @Test
  public void testFailedRefetchOfExpiredTokenFails() throws Exception {
    FakeAppFabric appFabric = new FakeAppFabric();
    appFabric.issue("token-1", START.plus(Duration.ofMinutes(60)));
    MutableClock clock = new MutableClock(START);
    NettyHttpService service = startHandler(appFabric, new NoOpRemoteAuthenticator(), clock);
    try {
      setContext(service);
      assertToken(service, "token-1", 3600);

      // Exactly at its expiry token-1 is no longer valid, so it is not served when App Fabric
      // fails.
      clock.advance(Duration.ofMinutes(60));
      appFabric.respond(FakeAppFabric.serverError());
      Assert.assertEquals(500, getToken(service, null).getResponseCode());
      Assert.assertEquals(2, appFabric.provisionCount.get());
    } finally {
      service.stop();
    }
  }

  @Test
  public void testFailedRefreshThatOutlastsTheTokenFails() throws Exception {
    FakeAppFabric appFabric = new FakeAppFabric();
    appFabric.issue("token-1", START.plus(Duration.ofMinutes(60)));
    MutableClock clock = new MutableClock(START);
    NettyHttpService service = startHandler(appFabric, new NoOpRemoteAuthenticator(), clock);
    try {
      setContext(service);
      assertToken(service, "token-1", 3600);

      // token-1 is within the refresh buffer and still valid, but it expires while the refresh
      // is failing. It is then reloaded like any expired token, and that failure is returned.
      clock.advance(Duration.ofMinutes(56));
      appFabric.respond(() -> {
        clock.advance(Duration.ofMinutes(5));
        return FakeAppFabric.serverError().get();
      });
      appFabric.respond(FakeAppFabric.serverError());
      Assert.assertEquals(500, getToken(service, null).getResponseCode());
      Assert.assertEquals(3, appFabric.provisionCount.get());
    } finally {
      service.stop();
    }
  }

  @Test
  public void testSuccessfulRefreshThatOutlastsTheTokenServesNewToken() throws Exception {
    FakeAppFabric appFabric = new FakeAppFabric();
    appFabric.issue("token-1", START.plus(Duration.ofMinutes(60)));
    MutableClock clock = new MutableClock(START);
    NettyHttpService service = startHandler(appFabric, new NoOpRemoteAuthenticator(), clock);
    try {
      setContext(service);
      assertToken(service, "token-1", 3600);

      // token-1 expires while it is being refreshed. The token that the refresh loaded is served,
      // without fetching another one.
      clock.advance(Duration.ofMinutes(56));
      appFabric.respond(() -> {
        clock.advance(Duration.ofMinutes(5));
        return FakeAppFabric.tokenResponse("token-2", START.plus(Duration.ofMinutes(121)));
      });
      assertToken(service, "token-2", 3600);
      Assert.assertEquals(2, appFabric.provisionCount.get());
    } finally {
      service.stop();
    }
  }

  @Test
  public void testRequestDuringRefreshGetsCachedTokenWithoutWaiting() throws Exception {
    FakeAppFabric appFabric = new FakeAppFabric();
    appFabric.issue("token-1", START.plus(Duration.ofMinutes(60)));
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    appFabric.respond(FakeAppFabric.blockingResponse(entered, release,
        () -> FakeAppFabric.tokenResponse("token-2", START.plus(Duration.ofMinutes(116)))));
    MutableClock clock = new MutableClock(START);
    NettyHttpService service = startHandler(appFabric, new NoOpRemoteAuthenticator(), clock);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      setContext(service);
      assertToken(service, "token-1", 3600);

      // The first request inside the refresh buffer refreshes token-1 and is held in App Fabric.
      clock.advance(Duration.ofMinutes(56));
      Future<HttpResponse> requestA = executor.submit(() -> getToken(service, null));
      Assert.assertTrue("Timed out waiting for refresh to reach App Fabric",
          entered.await(10, TimeUnit.SECONDS));

      // A second request meanwhile gets the still-valid token-1 instead of waiting.
      Future<HttpResponse> requestB = executor.submit(() -> getToken(service, null));
      assertTokenResponse(requestB.get(10, TimeUnit.SECONDS), "token-1", 240);
      Assert.assertFalse("Refresh request should still be blocked in App Fabric",
          requestA.isDone());

      release.countDown();
      assertTokenResponse(requestA.get(10, TimeUnit.SECONDS), "token-2", 3600);
      Assert.assertEquals(2, appFabric.provisionCount.get());
    } finally {
      release.countDown();
      executor.shutdownNow();
      executor.awaitTermination(10, TimeUnit.SECONDS);
      service.stop();
    }
  }

  @Test
  public void testNotFoundInsideRefreshWindowKeepsServingCachedToken() throws Exception {
    FakeAppFabric appFabric = new FakeAppFabric();
    appFabric.issue("token-1", START.plus(Duration.ofMinutes(60)));
    // The fallback credential outlives the test, so the fallback can serve it.
    long fallbackExpiryEpochSecs = START.plus(Duration.ofMinutes(120)).getEpochSecond();
    RemoteAuthenticator remoteAuthenticator = new FixedRemoteAuthenticator(new Credential(
        "fallback-token", Credential.CredentialType.EXTERNAL_BEARER, fallbackExpiryEpochSecs));
    MutableClock clock = new MutableClock(START);
    NettyHttpService service = startHandler(appFabric, remoteAuthenticator, clock);
    try {
      setContext(service);
      assertToken(service, "token-1", 3600);

      // The namespace identity is gone (404) while token-1 is within the refresh buffer: token-1
      // is served until it expires.
      clock.advance(Duration.ofMinutes(56));
      assertToken(service, "token-1", 240);
      Assert.assertEquals(2, appFabric.provisionCount.get());

      // After token-1 has expired (t=61m), the handler falls back to the fallback credential (59m left).
      clock.advance(Duration.ofMinutes(5));
      assertToken(service, "fallback-token", 3540);
      Assert.assertEquals(3, appFabric.provisionCount.get());
    } finally {
      service.stop();
    }
  }

  @Test
  public void testFallbackDoesNotCarryOverToNextContext() throws Exception {
    FakeAppFabric appFabric = new FakeAppFabric();
    long fallbackExpiryEpochSecs = START.plus(Duration.ofMinutes(30)).getEpochSecond();
    RemoteAuthenticator remoteAuthenticator = new FixedRemoteAuthenticator(new Credential(
        "fallback-token", Credential.CredentialType.EXTERNAL_BEARER, fallbackExpiryEpochSecs));
    NettyHttpService service = startHandler(appFabric, remoteAuthenticator,
        new MutableClock(START));
    try {
      // ns-a has no identity (404): it falls back to the fallback credential, and asks App Fabric
      // only once.
      setContext(service, "ns-a", "alice", "user-token");
      assertToken(service, "fallback-token", 1800);
      assertToken(service, "fallback-token", 1800);
      Assert.assertEquals(1, appFabric.provisionCount.get());

      // A new context is provisioned again, even without a clear-context in between.
      setContext(service, "ns-b", "alice", "user-token");
      appFabric.issue("token-b", START.plus(Duration.ofMinutes(60)));
      assertToken(service, "token-b", 3600);
    } finally {
      service.stop();
    }
  }

  @Test
  public void testLateNotFoundAfterClearContextDoesNotAffectNextContext() throws Exception {
    FakeAppFabric appFabric = new FakeAppFabric();
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    appFabric.respond(FakeAppFabric.blockingResponse(entered, release,
        () -> FakeAppFabric.response(404)));
    long fallbackExpiryEpochSecs = START.plus(Duration.ofMinutes(30)).getEpochSecond();
    RemoteAuthenticator remoteAuthenticator = new FixedRemoteAuthenticator(new Credential(
        "fallback-token", Credential.CredentialType.EXTERNAL_BEARER, fallbackExpiryEpochSecs));
    NettyHttpService service = startHandler(appFabric, remoteAuthenticator,
        new MutableClock(START));
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      setContext(service, "ns-a", "alice", "user-token");
      Future<HttpResponse> requestA = executor.submit(() -> getToken(service, null));
      Assert.assertTrue("Timed out waiting for ns-a provision to reach App Fabric",
          entered.await(10, TimeUnit.SECONDS));

      // The task of ns-a ends and one for ns-b starts while the request for ns-a is in flight.
      clearContext(service);
      setContext(service, "ns-b", "alice", "user-token");

      // The request for ns-a now gets its NotFound and falls back to the fallback credential.
      release.countDown();
      assertTokenResponse(requestA.get(10, TimeUnit.SECONDS), "fallback-token", 1800);

      // ns-b has an identity, and is still provisioned.
      appFabric.issue("token-b", START.plus(Duration.ofMinutes(60)));
      assertToken(service, "token-b", 3600);
    } finally {
      release.countDown();
      executor.shutdownNow();
      executor.awaitTermination(10, TimeUnit.SECONDS);
      service.stop();
    }
  }

  @Test
  public void testScopesAreCachedSeparately() throws Exception {
    String otherScope = "https://www.googleapis.com/auth/bigquery";
    FakeAppFabric appFabric = new FakeAppFabric();
    appFabric.issue("token-1", START.plus(Duration.ofMinutes(60)));
    appFabric.issue("token-2", START.plus(Duration.ofMinutes(60)));
    NettyHttpService service = startHandler(appFabric, new NoOpRemoteAuthenticator(),
        new MutableClock(START));
    try {
      setContext(service);

      assertTokenForScopes(service, "token-1", 3600, CLOUD_PLATFORM_SCOPE);
      assertTokenForScopes(service, "token-2", 3600, otherScope);
      Assert.assertEquals(2, appFabric.provisionCount.get());

      assertTokenForScopes(service, "token-1", 3600, CLOUD_PLATFORM_SCOPE);
      assertTokenForScopes(service, "token-2", 3600, otherScope);
      Assert.assertEquals(2, appFabric.provisionCount.get());
    } finally {
      service.stop();
    }
  }

  @Test
  public void testNullUserIdIsCached() throws Exception {
    FakeAppFabric appFabric = new FakeAppFabric();
    appFabric.issue("token-1", START.plus(Duration.ofMinutes(60)));
    NettyHttpService service = startHandler(appFabric, new NoOpRemoteAuthenticator(),
        new MutableClock(START));
    try {
      setContext(service, null, null);

      assertToken(service, "token-1", 3600);
      assertToken(service, "token-1", 3600);
      Assert.assertEquals(1, appFabric.provisionCount.get());
    } finally {
      service.stop();
    }
  }

  @Test
  public void testSetContextRejectsEmptyBodyOrMissingNamespace() throws Exception {
    FakeAppFabric appFabric = new FakeAppFabric();
    appFabric.issue("token-1", START.plus(Duration.ofMinutes(60)));
    NettyHttpService service = startHandler(appFabric, new NoOpRemoteAuthenticator(),
        new MutableClock(START));
    try {
      setContext(service);
      assertToken(service, "token-1", 3600);
      URL setContextUrl = new URL(baseUrl(service) + "/set-context");

      HttpResponse response = HttpRequests.execute(
          withMetadataFlavor(HttpRequest.put(setContextUrl)).build());
      Assert.assertEquals(400, response.getResponseCode());
      // The existing context is untouched.
      assertToken(service, "token-1", 3600);

      // A context without a namespace is rejected too.
      response = HttpRequests.execute(
          withMetadataFlavor(HttpRequest.put(setContextUrl)).withBody("{}").build());
      Assert.assertEquals(400, response.getResponseCode());
      assertToken(service, "token-1", 3600);

      response = HttpRequests.execute(withMetadataFlavor(HttpRequest.put(setContextUrl))
          .withBody("{\"namespace\":\"\"}").build());
      Assert.assertEquals(400, response.getResponseCode());
      assertToken(service, "token-1", 3600);
    } finally {
      service.stop();
    }
  }

  @Test
  public void testSetContextDifferentUserDeniedKeepsPreviousContext() throws Exception {
    FakeAppFabric appFabric = new FakeAppFabric();
    appFabric.issue("token-alice", START.plus(Duration.ofMinutes(60)));
    appFabric.respond(FakeAppFabric.forbidden());
    NettyHttpService service = startHandler(appFabric, new NoOpRemoteAuthenticator(),
        new MutableClock(START));
    try {
      setContext(service, "alice", "alice-token");
      assertToken(service, "token-alice", 3600);

      HttpResponse response = setContextResponse(service, "test", "bob", "bob-token");
      Assert.assertEquals(403, response.getResponseCode());
      Assert.assertEquals("Bearer bob-token",
          appFabric.lastAuthHeaders.get(Constants.Security.Headers.RUNTIME_TOKEN));

      // Alice's context and cached token were never overwritten.
      assertToken(service, "token-alice", 3600);
      Assert.assertEquals(2, appFabric.provisionCount.get());
    } finally {
      service.stop();
    }
  }

  @Test
  public void testSetContextDifferentUserOnFallbackNamespaceSucceeds() throws Exception {
    FakeAppFabric appFabric = new FakeAppFabric();
    // No queued responses -> App Fabric returns 404 (no namespace service account).
    Credential fallback = new Credential("default-token", Credential.CredentialType.EXTERNAL_BEARER,
        START.plus(Duration.ofMinutes(60)).getEpochSecond());
    NettyHttpService service = startHandler(appFabric, new FixedRemoteAuthenticator(fallback),
        new MutableClock(START));
    try {
      setContext(service, "alice", "alice-token");
      assertToken(service, "default-token", 3600);

      // Bob switching on a fallback namespace is allowed even though provision returns 404.
      setContext(service, "bob", "bob-token");
      Assert.assertEquals(2, appFabric.provisionCount.get());
      assertToken(service, "default-token", 3600);
    } finally {
      service.stop();
    }
  }

  @Test
  public void testSetContextDifferentUserRetriesTransientUnavailable() throws Exception {
    FakeAppFabric appFabric = new FakeAppFabric();
    appFabric.issue("token-alice", START.plus(Duration.ofMinutes(60)));
    appFabric.respond(FakeAppFabric.unavailable());
    appFabric.respond(FakeAppFabric.unavailable());
    appFabric.issue("token-bob", START.plus(Duration.ofMinutes(60)));
    NettyHttpService service = startHandler(appFabric, new NoOpRemoteAuthenticator(),
        new MutableClock(START));
    try {
      setContext(service, "alice", "alice-token");
      assertToken(service, "token-alice", 3600);

      setContext(service, "bob", "bob-token");
      Assert.assertEquals(4, appFabric.provisionCount.get());
      Assert.assertEquals("Bearer bob-token",
          appFabric.lastAuthHeaders.get(Constants.Security.Headers.RUNTIME_TOKEN));

      // Bob's token was cached by verifyUserAccess, so /token does not call App Fabric again.
      assertToken(service, "token-bob", 3600);
      Assert.assertEquals(4, appFabric.provisionCount.get());
    } finally {
      service.stop();
    }
  }

  @Test
  public void testSetContextDifferentUserUnavailableBeyondRetryLimitFails() throws Exception {
    FakeAppFabric appFabric = new FakeAppFabric();
    appFabric.issue("token-alice", START.plus(Duration.ofMinutes(60)));
    appFabric.respond(FakeAppFabric.unavailable());
    appFabric.respond(FakeAppFabric.unavailable());
    appFabric.respond(FakeAppFabric.unavailable());
    appFabric.respond(FakeAppFabric.unavailable());
    NettyHttpService service = startHandler(appFabric, new NoOpRemoteAuthenticator(),
        new MutableClock(START));
    try {
      setContext(service, "alice", "alice-token");
      assertToken(service, "token-alice", 3600);

      HttpResponse response = setContextResponse(service, "test", "bob", "bob-token");
      Assert.assertEquals(503, response.getResponseCode());
      Assert.assertEquals(5, appFabric.provisionCount.get());

      // Alice's context and cached token were never overwritten.
      assertToken(service, "token-alice", 3600);
      Assert.assertEquals(5, appFabric.provisionCount.get());
    } finally {
      service.stop();
    }
  }

  @Test
  public void testSetContextDifferentUserServerErrorIsNotRetried() throws Exception {
    FakeAppFabric appFabric = new FakeAppFabric();
    appFabric.issue("token-alice", START.plus(Duration.ofMinutes(60)));
    appFabric.respond(FakeAppFabric.serverError());
    NettyHttpService service = startHandler(appFabric, new NoOpRemoteAuthenticator(),
        new MutableClock(START));
    try {
      setContext(service, "alice", "alice-token");
      assertToken(service, "token-alice", 3600);

      HttpResponse response = setContextResponse(service, "test", "bob", "bob-token");
      Assert.assertEquals(500, response.getResponseCode());
      Assert.assertEquals(2, appFabric.provisionCount.get());

      // Alice's context and cached token were never overwritten.
      assertToken(service, "token-alice", 3600);
      Assert.assertEquals(2, appFabric.provisionCount.get());
    } finally {
      service.stop();
    }
  }

  @Test
  public void testSetContextDifferentUserDoesNotAffectConcurrentTokenFetch() throws Exception {
    FakeAppFabric appFabric = new FakeAppFabric();
    appFabric.issue("token-alice", START.plus(Duration.ofMinutes(60)));
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    appFabric.respond(FakeAppFabric.blockingResponse(entered, release, FakeAppFabric.forbidden()));
    NettyHttpService service = startHandler(appFabric, new NoOpRemoteAuthenticator(),
        new MutableClock(START));
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      setContext(service, "alice", "alice-token");
      assertToken(service, "token-alice", 3600);

      final Future<HttpResponse> bobSwitch = executor.submit(
          () -> setContextResponse(service, "test", "bob", "bob-token"));
      Assert.assertTrue("Bob's verification should reach App Fabric",
          entered.await(5, TimeUnit.SECONDS));

      // While Bob's check is in flight, Alice's token requests still see Alice's context.
      assertToken(service, "token-alice", 3600);

      release.countDown();
      Assert.assertEquals(403, bobSwitch.get(5, TimeUnit.SECONDS).getResponseCode());
      assertToken(service, "token-alice", 3600);
    } finally {
      release.countDown();
      executor.shutdownNow();
      service.stop();
    }
  }

  private static CConfiguration createCConf() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, TEMP_FOLDER.newFolder().getAbsolutePath());
    return cConf;
  }

  private static NettyHttpService startService(CConfiguration cConf,
      GcpMetadataHttpHandlerInternal handler) throws Exception {
    NettyHttpService service = new CommonNettyHttpServiceBuilder(cConf, "test",
        new NoOpMetricsCollectionService(), ChannelAuthenticationMode.STRICT,
        new ServiceEndpointAuthPolicy(), null, auditLogContexts -> {})
        .setHttpHandlers(handler)
        .setChannelPipelineModifier(new ChannelPipelineModifier() {
          @Override
          public void modify(ChannelPipeline pipeline) {
            pipeline.addAfter("compressor", "decompressor", new HttpContentDecompressor());
          }
        })
        .build();
    service.start();
    return service;
  }

  private static NettyHttpService startHandler(FakeAppFabric appFabric,
      RemoteAuthenticator remoteAuthenticator, Clock clock) throws Exception {
    CConfiguration cConf = createCConf();
    return startService(cConf, new GcpMetadataHttpHandlerInternal(cConf,
        appFabric.remoteClientFactory(), remoteAuthenticator, clock));
  }

  private static String baseUrl(NettyHttpService service) {
    return String.format("http://%s:%s", service.getBindAddress().getHostName(),
        service.getBindAddress().getPort());
  }

  private static void setContext(NettyHttpService service) throws Exception {
    setContext(service, "alice", "user-token");
  }

  private static void setContext(NettyHttpService service, @Nullable String userId,
      @Nullable String userToken) throws Exception {
    setContext(service, "test", userId, userToken);
  }

  private static void setContext(NettyHttpService service, String namespace,
      @Nullable String userId, @Nullable String userToken) throws Exception {
    Assert.assertEquals(200,
        setContextResponse(service, namespace, userId, userToken).getResponseCode());
  }

  private static HttpResponse setContextResponse(NettyHttpService service, String namespace,
      @Nullable String userId, @Nullable String userToken) throws Exception {
    Credential credential = userToken == null
        ? null : new Credential(userToken, Credential.CredentialType.EXTERNAL_BEARER);
    GcpMetadataTaskContext context =
        new GcpMetadataTaskContext(namespace, userId, "0.0.0.0", credential);
    return HttpRequests.execute(
        withMetadataFlavor(HttpRequest.put(new URL(baseUrl(service) + "/set-context")))
            .withBody(GSON.toJson(context, GcpMetadataTaskContext.class)).build());
  }

  private static void clearContext(NettyHttpService service) throws Exception {
    HttpResponse response = HttpRequests.execute(
        withMetadataFlavor(HttpRequest.delete(new URL(baseUrl(service) + "/clear-context")))
            .build());
    Assert.assertEquals(200, response.getResponseCode());
  }

  private static HttpResponse getToken(NettyHttpService service, @Nullable String scopes)
      throws Exception {
    String url = baseUrl(service) + TOKEN_PATH + (scopes == null ? "" : "?scopes=" + scopes);
    return HttpRequests.execute(HttpRequest.get(new URL(url))
        .addHeader(GcpMetadataHttpHandlerInternal.METADATA_FLAVOR_HEADER_KEY,
            GcpMetadataHttpHandlerInternal.METADATA_FLAVOR_HEADER_VALUE)
        .build());
  }

  private static void assertToken(NettyHttpService service, String expectedToken,
      long expectedExpiresInSecs) throws Exception {
    assertTokenForScopes(service, expectedToken, expectedExpiresInSecs, null);
  }

  private static void assertTokenForScopes(NettyHttpService service, String expectedToken,
      long expectedExpiresInSecs, @Nullable String scopes) throws Exception {
    assertTokenResponse(getToken(service, scopes), expectedToken, expectedExpiresInSecs);
  }

  private static void assertTokenResponse(HttpResponse response, String expectedToken,
      long expectedExpiresInSecs) {
    Assert.assertEquals(200, response.getResponseCode());
    GcpTokenResponse token =
        GSON.fromJson(response.getResponseBodyAsString(), GcpTokenResponse.class);
    Assert.assertNotNull(token.tokenType);
    Assert.assertFalse(token.tokenType.isEmpty());
    Assert.assertEquals(expectedToken, token.accessToken);
    Assert.assertEquals(expectedExpiresInSecs, token.expiresInSecs);
  }

  /**
   * Stands in for the App Fabric credential provisioning endpoint. Answers each provision request
   * with the next queued response, or with 404 (no namespace identity) when none is queued.
   */
  private static final class FakeAppFabric {
    private final Queue<Supplier<HttpResponse>> responses = new ConcurrentLinkedQueue<>();
    private final AtomicInteger provisionCount = new AtomicInteger();
    private volatile Map<String, String> lastAuthHeaders = new HashMap<>();
    /**
     * Queues a successful response carrying the given token.
     */
    void issue(String token, Instant expiry) {
      respond(() -> tokenResponse(token, expiry));
    }

    /**
     * Queues a response that is computed on the thread of the provision request it answers.
     */
    void respond(Supplier<HttpResponse> response) {
      responses.add(response);
    }

    RemoteClientFactory remoteClientFactory() throws Exception {
      RemoteClientFactory remoteClientFactory = Mockito.mock(RemoteClientFactory.class);
      Mockito.when(remoteClientFactory.createRemoteClient(ArgumentMatchers.anyString(),
              ArgumentMatchers.any(), ArgumentMatchers.anyString(), ArgumentMatchers.any()))
          .thenAnswer(invocation -> {
            InternalAuthenticator auth = invocation.getArgument(3);
            RemoteClient remoteClient = Mockito.mock(RemoteClient.class);
            Mockito.when(remoteClient.requestBuilder(ArgumentMatchers.any(HttpMethod.class),
                    ArgumentMatchers.anyString()))
                .thenAnswer(req -> HttpRequest.get(
                    new URL("http://app-fabric/" + req.getArgument(1))));
            Mockito.when(remoteClient.execute(ArgumentMatchers.any(HttpRequest.class),
                    ArgumentMatchers.any()))
                .thenAnswer(req -> provision(auth));
            return remoteClient;
          });
      return remoteClientFactory;
    }

    private HttpResponse provision(@Nullable InternalAuthenticator auth) {
      provisionCount.incrementAndGet();
      Map<String, String> authHeaders = new HashMap<>();
      if (auth != null) {
        auth.applyInternalAuthenticationHeaders(authHeaders::put);
      }
      lastAuthHeaders = authHeaders;
      Supplier<HttpResponse> response = responses.poll();
      return response == null ? response(404) : response.get();
    }

    // Mirrors RemoteClient, which throws UnauthorizedException for a 403 response.
    static Supplier<HttpResponse> forbidden() {
      return () -> {
        throw new UnauthorizedException("User is not authorized to provision credentials");
      };
    }

    // Mirrors RemoteClient, which throws ServiceUnavailableException for a 503 response.
    static Supplier<HttpResponse> unavailable() {
      return () -> {
        throw new ServiceUnavailableException(Constants.Service.APP_FABRIC_HTTP);
      };
    }

    // Mirrors RemoteClient, which throws for a 500 response instead of returning it.
    static Supplier<HttpResponse> serverError() {
      return () -> {
        throw new ServiceException(String.format(
            "Service %s is not available with response code (500): ",
            Constants.Service.APP_FABRIC_HTTP), null, null,
            HttpResponseStatus.INTERNAL_SERVER_ERROR);
      };
    }

    static Supplier<HttpResponse> blockingResponse(CountDownLatch entered, CountDownLatch release,
        Supplier<HttpResponse> response) {
      return () -> {
        entered.countDown();
        try {
          release.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
        return response.get();
      };
    }

    static HttpResponse tokenResponse(String token, Instant expiry) {
      HttpResponse response = response(200);
      Mockito.when(response.getResponseBodyAsString())
          .thenReturn(GSON.toJson(new ProvisionedCredential(token, expiry)));
      return response;
    }

    static HttpResponse response(int code) {
      HttpResponse response = Mockito.mock(HttpResponse.class);
      Mockito.when(response.getResponseCode()).thenReturn(code);
      return response;
    }
  }

  /**
   * A {@link RemoteAuthenticator} that always returns the same credential.
   */
  private static final class FixedRemoteAuthenticator implements RemoteAuthenticator {
    private final Credential credential;

    FixedRemoteAuthenticator(Credential credential) {
      this.credential = credential;
    }

    @Override
    public String getName() {
      return "fixed";
    }

    @Override
    public Credential getCredentials() {
      return credential;
    }

    @Override
    public Credential getCredentials(String scopes) {
      return credential;
    }
  }

  /**
   * A {@link Clock} that only moves when the test advances it.
   */
  private static final class MutableClock extends Clock {
    private volatile Instant now;

    MutableClock(Instant now) {
      this.now = now;
    }

    void advance(Duration duration) {
      now = now.plus(duration);
    }

    @Override
    public ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      throw new UnsupportedOperationException();
    }

    @Override
    public Instant instant() {
      return now;
    }
  }

  private static CConfiguration createTaskContextUtilConf() {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(
        "feature." + Feature.NAMESPACED_SERVICE_ACCOUNTS.getFeatureFlagString(), true);
    cConf.setInt(Constants.ArtifactLocalizer.PORT, httpService.getBindAddress().getPort());
    return cConf;
  }

  private static String baseUrl() {
    return String.format("http://%s:%s",
        httpService.getBindAddress().getHostName(), httpService.getBindAddress().getPort());
  }

  private static URL setContextUrl() throws Exception {
    return new URL(baseUrl() + "/set-context");
  }

  private static URL clearContextUrl() throws Exception {
    return new URL(baseUrl() + "/clear-context");
  }

  private static HttpRequest.Builder withMetadataFlavor(HttpRequest.Builder builder) {
    return builder.addHeader(GcpMetadataHttpHandlerInternal.METADATA_FLAVOR_HEADER_KEY,
        GcpMetadataHttpHandlerInternal.METADATA_FLAVOR_HEADER_VALUE);
  }

  private static String contextJson(String namespace) {
    return GSON.toJson(new GcpMetadataTaskContext(namespace, "alice", "0.0.0.0",
        new Credential("credential", Credential.CredentialType.EXTERNAL)),
        GcpMetadataTaskContext.class);
  }

  private static void setContextWithHeader(String namespace) throws Exception {
    HttpResponse response = HttpRequests.execute(
        withMetadataFlavor(HttpRequest.put(setContextUrl())).withBody(contextJson(namespace))
            .build());
    Assert.assertEquals(200, response.getResponseCode());
  }

  private static HttpResponse clearContextWithHeader() throws Exception {
    return HttpRequests.execute(
        withMetadataFlavor(HttpRequest.delete(clearContextUrl())).build());
  }

  /**
   * Returns the access token the sidecar serves: {@link #NO_CONTEXT_TOKEN} while no context is
   * set, otherwise {@link #TOKEN_PREFIX} followed by the namespace of the context.
   */
  private static String fetchAccessToken() throws Exception {
    URL url = new URL(baseUrl()
        + "/computeMetadata/v1/instance/service-accounts/default/token");
    HttpResponse response =
        HttpRequests.execute(withMetadataFlavor(HttpRequest.get(url)).build());
    Assert.assertEquals(200, response.getResponseCode());
    return GSON.fromJson(response.getResponseBodyAsString(), GcpTokenResponse.class).accessToken;
  }

  /**
   * Stands in for the App Fabric endpoint that provisions a credential for a namespace.
   */
  @Path(Constants.Gateway.INTERNAL_API_VERSION_3)
  public static final class FakeProvisionHandler extends AbstractHttpHandler {

    /**
     * Returns a token that names the requested namespace.
     */
    @GET
    @Path("/namespaces/{namespace}/credentials/workloadIdentity/provision")
    public void provision(io.netty.handler.codec.http.HttpRequest request,
        HttpResponder responder, @PathParam("namespace") String namespace) {
      responder.sendJson(HttpResponseStatus.OK, GSON.toJson(
          new ProvisionedCredential(TOKEN_PREFIX + namespace, Instant.now().plusSeconds(3600))));
    }
  }
}
