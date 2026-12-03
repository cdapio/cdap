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

package io.cdap.cdap.internal.app.runtime.monitor;

import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.TypeLiteral;
import com.google.inject.name.Names;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.api.metrics.MetricsContext;
import io.cdap.cdap.common.HttpExceptionHandler;
import io.cdap.cdap.common.app.RunIds;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.discovery.URIScheme;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.guice.InMemoryDiscoveryModule;
import io.cdap.cdap.common.guice.LocalLocationModule;
import io.cdap.cdap.common.guice.NamespaceAdminTestModule;
import io.cdap.cdap.common.guice.NoOpAuditLogModule;
import io.cdap.cdap.common.guice.RemoteAuthenticatorModules;
import io.cdap.cdap.common.http.CommonNettyHttpServiceFactory;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.common.security.auth.ChannelAuthenticationMode;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.common.utils.TimeProvider;
import io.cdap.cdap.config.Config;
import io.cdap.cdap.config.ConfigStore;
import io.cdap.cdap.config.guice.ConfigStoreModule;
import io.cdap.cdap.data.runtime.ConstantTransactionSystemClient;
import io.cdap.cdap.data.runtime.DataSetsModules;
import io.cdap.cdap.data.runtime.StorageModule;
import io.cdap.cdap.data.runtime.SystemDatasetRuntimeModule;
import io.cdap.cdap.gateway.handlers.RuntimeCallbackAllowlistHttpHandler;
import io.cdap.cdap.gateway.handlers.RuntimeCallbackAllowlistHttpHandlerInternal;
import io.cdap.cdap.proto.ProgramRunStatus;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.AccessTokenCodec;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.auth.context.AuthenticationContextModules;
import io.cdap.cdap.security.auth.verifier.VerifiedPrincipalResolverModule;
import io.cdap.cdap.security.authorization.AccessControllerInstantiator;
import io.cdap.cdap.security.authorization.DefaultAccessEnforcer;
import io.cdap.cdap.security.authorization.InternalAccessEnforcer;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.guice.HttpServerSecurityModule;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.authorization.AccessControllerSpi;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.cdap.spi.data.StructuredTableAdmin;
import io.cdap.cdap.store.StoreDefinition;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.BodyConsumer;
import io.cdap.http.BodyProducer;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.DefaultHttpRequest;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import java.io.Closeable;
import java.io.IOException;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Base64;
import java.util.Collections;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;
import javax.ws.rs.GET;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import org.apache.tephra.TransactionSystemClient;
import org.apache.twill.common.Cancellable;
import org.apache.twill.discovery.DiscoveryService;
import org.apache.twill.discovery.DiscoveryServiceClient;
import org.junit.Assert;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;
import org.slf4j.Logger;
import org.slf4j.Marker;

/**
 * Tests dynamic refresh, failure retention, internal fetch identity, and routing enforcement for
 * {@link RuntimeCallbackAllowlist}.
 */
public class RuntimeCallbackAllowlistRefreshTest {

  private static final String ALLOWLIST_CONFIG_TYPE = "runtime.allowlist";
  private static final String STUDIO_SERVICE = "svc.system.pipeline.studio";
  private static final String DELTA_ASSESSOR_SERVICE = "svc.system.delta.assessor";
  private static final String EXTRA_RULE_JSON =
      "[{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
          + "\"pathTemplate\":\"/v3/namespaces/{namespace}/items/{item}\","
          + "\"namespaceRule\":\"RUN\"}]";

  @ClassRule
  public static final TemporaryFolder TEMP_FOLDER = new TemporaryFolder();

  @Test
  public void testDynamicRefreshAndFailureRetentionOverInternalHttp() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, TEMP_FOLDER.newFolder().getAbsolutePath());
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);

    Injector injector = createAppFabricInjector(cConf);
    TokenManager tokenManager = injector.getInstance(TokenManager.class);
    Services.startAndWait(tokenManager);
    try {
      StoreDefinition.ConfigStore.create(injector.getInstance(StructuredTableAdmin.class));
      ConfigStore configStore = injector.getInstance(ConfigStore.class);
      AccessTokenCodec tokenCodec = injector.getInstance(AccessTokenCodec.class);
      final DiscoveryService discoveryService = injector.getInstance(DiscoveryService.class);
      RemoteClientFactory remoteClientFactory = injector.getInstance(RemoteClientFactory.class);

      AtomicInteger failStatus = new AtomicInteger(0);
      AtomicReference<String> failBody = new AtomicReference<>("injected failure");
      AtomicReference<String> observedUserId = new AtomicReference<>();
      AtomicReference<String> observedTokenUser = new AtomicReference<>();
      RuntimeCallbackAllowlistHttpHandlerInternal realInternalHandler =
          injector.getInstance(RuntimeCallbackAllowlistHttpHandlerInternal.class);

      // Wrapper handler lets the test toggle HTTP failure codes and inspect outbound auth headers
      final InterceptingInternalAllowlistHandler internalEndpoint =
          new InterceptingInternalAllowlistHandler(
              realInternalHandler, tokenCodec, failStatus, failBody,
              observedUserId, observedTokenUser);

      FakeTicker ticker = new FakeTicker();
      Logger logger = Mockito.mock(Logger.class);
      RuntimeCallbackAllowlist allowlist = new RuntimeCallbackAllowlist(
          cConf, RuntimeCallbackAllowlist.createRemoteFetcher(remoteClientFactory), ticker, logger);
      ProgramRunId runId = newRunId();

      // 1. Startup fetch failure (APP_FABRIC_HTTP undiscovered): bundled rules active,
      // non-bundled path reports allowlistUnavailable
      assertAllowlistUnavailable(matchExtraRulePath(allowlist, runId));
      Assert.assertTrue(allowlist.match(
          "/v3/namespaces/runns/securekeys/k", Constants.Service.SECURE_STORE_SERVICE,
          "GET", runId, null).isAllowed());
      Mockito.verify(logger, Mockito.times(1)).error(
          Mockito.anyString(),
          Mockito.eq(RuntimeCallbackAllowlist.EXTRA_RULES_SOURCE),
          Mockito.any(Throwable.class));

      NettyHttpService appFabricService = NettyHttpService.builder("InternalAllowlistTest")
          .setHost(InetAddress.getLocalHost().getCanonicalHostName())
          .setExceptionHandler(new HttpExceptionHandler())
          .setHttpHandlers(internalEndpoint)
          .build();
      appFabricService.start();
      Cancellable registration = discoveryService.register(
          URIScheme.createDiscoverable(Constants.Service.APP_FABRIC_HTTP, appFabricService));
      try {
        // 2. Store extra rule and advance past initial retry interval; verify callAsSystem identity
        putExtraRules(configStore, EXTRA_RULE_JSON);
        ticker.advanceMillis(RuntimeCallbackAllowlist.INITIAL_RETRY_INTERVAL_MS);

        // Simulate being called on a RuntimeServer thread whose SecurityRequestContext is "runtime"
        SecurityRequestContext.reset();
        SecurityRequestContext.setUserId(Constants.Security.Authentication.RUNTIME_IDENTITY);
        SecurityRequestContext.setUserCredential(new Credential(
            "invalid-runtime-cred", Credential.CredentialType.INTERNAL));
        try {
          Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
          Assert.assertEquals(Constants.Security.Authentication.RUNTIME_IDENTITY,
              SecurityRequestContext.getUserId());
        } finally {
          SecurityRequestContext.reset();
        }
        Assert.assertNotNull(observedUserId.get());
        Assert.assertNotEquals(Constants.Security.Authentication.RUNTIME_IDENTITY,
            observedUserId.get());
        Assert.assertNotNull(observedTokenUser.get());
        Assert.assertNotEquals(Constants.Security.Authentication.RUNTIME_IDENTITY,
            observedTokenUser.get());
        Mockito.verify(logger, Mockito.times(1)).warn(
            Mockito.anyString(), Mockito.eq(1),
            Mockito.eq(RuntimeCallbackAllowlist.EXTRA_RULES_SOURCE));

        // 3. Another refresh with unchanged rules does not spam WARN
        ticker.advanceMillis(RuntimeCallbackAllowlist.REFRESH_INTERVAL_MS + 1);
        Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
        Mockito.verify(logger, Mockito.times(1)).warn(
            Mockito.anyString(), Mockito.eq(1),
            Mockito.eq(RuntimeCallbackAllowlist.EXTRA_RULES_SOURCE));

        // 4. Subsequent fetch failure (503) keeps the last good extra rules
        failStatus.set(HttpResponseStatus.SERVICE_UNAVAILABLE.code());
        ticker.advanceMillis(RuntimeCallbackAllowlist.REFRESH_INTERVAL_MS + 1);
        Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
        Mockito.verify(logger, Mockito.times(2)).error(
            Mockito.anyString(),
            Mockito.eq(RuntimeCallbackAllowlist.EXTRA_RULES_SOURCE),
            Mockito.any(Throwable.class));

        // 5. Non-retryable non-200 status (404 even with "[]" body) keeps the last good extra rules
        failStatus.set(HttpResponseStatus.NOT_FOUND.code());
        failBody.set("[]");
        ticker.advanceMillis(RuntimeCallbackAllowlist.REFRESH_INTERVAL_MS + 1);
        Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
        Mockito.verify(logger, Mockito.times(3)).error(
            Mockito.anyString(),
            Mockito.eq(RuntimeCallbackAllowlist.EXTRA_RULES_SOURCE),
            Mockito.any(Throwable.class));

        // 6. HTTP 200 with empty body ("") also keeps last good extra rules
        failStatus.set(HttpResponseStatus.OK.code());
        failBody.set("");
        ticker.advanceMillis(RuntimeCallbackAllowlist.REFRESH_INTERVAL_MS + 1);
        Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
        Mockito.verify(logger, Mockito.times(4)).error(
            Mockito.anyString(),
            Mockito.eq(RuntimeCallbackAllowlist.EXTRA_RULES_SOURCE),
            Mockito.any(Throwable.class));

        // 7. Corrupt payload from App-Fabric also keeps last good extra rules
        failStatus.set(0);
        putExtraRules(configStore, "[corrupt");
        ticker.advanceMillis(RuntimeCallbackAllowlist.REFRESH_INTERVAL_MS + 1);
        Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
        Mockito.verify(logger, Mockito.times(5)).error(
            Mockito.anyString(),
            Mockito.eq(RuntimeCallbackAllowlist.EXTRA_RULES_SOURCE),
            Mockito.any(Throwable.class));

        // 8. Clearing extra rules ([]) removes the rule after the triggered refresh runs
        putExtraRules(configStore, "[]");
        ticker.advanceMillis(RuntimeCallbackAllowlist.REFRESH_INTERVAL_MS + 1);
        // First match after soft TTL returns the stale snapshot while triggering reload
        Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
        assertDenied(matchExtraRulePath(allowlist, runId),
            RuntimeValidationFailure.API_NOT_ALLOWED);

        // 9. Re-enabling the same rule logs WARN again once the triggered refresh completes
        putExtraRules(configStore, EXTRA_RULE_JSON);
        ticker.advanceMillis(RuntimeCallbackAllowlist.REFRESH_INTERVAL_MS + 1);
        assertDenied(matchExtraRulePath(allowlist, runId),
            RuntimeValidationFailure.API_NOT_ALLOWED);
        Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
        Mockito.verify(logger, Mockito.times(2)).warn(
            Mockito.anyString(), Mockito.eq(1),
            Mockito.eq(RuntimeCallbackAllowlist.EXTRA_RULES_SOURCE));
      } finally {
        registration.cancel();
        appFabricService.stop();
      }
    } finally {
      Services.stopAndWait(tokenManager);
    }
  }

  @Test
  public void testColdStartShortRetryThenSucceeds() {
    FakeTicker ticker = new FakeTicker();
    AtomicInteger fetchCount = new AtomicInteger();
    AtomicReference<String> responseRef = new AtomicReference<>();
    RuntimeCallbackAllowlist allowlist = createToggleableAllowlist(responseRef, fetchCount, ticker);
    ProgramRunId runId = newRunId();

    // First fetch fails -> allowlistUnavailable, fetchCount = 1
    assertAllowlistUnavailable(matchExtraRulePath(allowlist, runId));
    Assert.assertEquals(1, fetchCount.get());

    // Make endpoint healthy, advance to 4,999 ms -> no retry yet
    responseRef.set(EXTRA_RULE_JSON);
    ticker.advanceMillis(RuntimeCallbackAllowlist.INITIAL_RETRY_INTERVAL_MS - 1);
    assertAllowlistUnavailable(matchExtraRulePath(allowlist, runId));
    Assert.assertEquals(1, fetchCount.get());

    // Advance 1 ms to 5,000 ms -> retries, succeeds, extra rule matches
    ticker.advanceMillis(1);
    RuntimeCallbackAllowlist.MatchResult recovered = matchExtraRulePath(allowlist, runId);
    Assert.assertTrue(recovered.isAllowed());
    Assert.assertFalse(recovered.isAllowlistUnavailable());
    Assert.assertEquals(2, fetchCount.get());
  }

  @Test
  public void testColdStartRepeatedFailuresRetryEveryFiveSeconds() {
    FakeTicker ticker = new FakeTicker();
    AtomicInteger fetchCount = new AtomicInteger();
    RuntimeCallbackAllowlist allowlist = createToggleableAllowlist(
        new AtomicReference<>(), fetchCount, ticker);
    ProgramRunId runId = newRunId();

    // Multiple callbacks within first 5 s window trigger only 1 fetch
    for (int i = 0; i < 3; i++) {
      assertAllowlistUnavailable(matchExtraRulePath(allowlist, runId));
    }
    Assert.assertEquals(1, fetchCount.get());

    ticker.advanceMillis(RuntimeCallbackAllowlist.INITIAL_RETRY_INTERVAL_MS - 1);
    assertAllowlistUnavailable(matchExtraRulePath(allowlist, runId));
    Assert.assertEquals(1, fetchCount.get());

    // At 5 s -> second attempt; repeated callbacks in [5 s, 10 s) do not re-fetch
    ticker.advanceMillis(1);
    assertAllowlistUnavailable(matchExtraRulePath(allowlist, runId));
    assertAllowlistUnavailable(allowlist.match(
        "/v3/namespaces/runns/items/b", "custom.service", "GET", runId, null));
    Assert.assertEquals(2, fetchCount.get());

    ticker.advanceMillis(RuntimeCallbackAllowlist.INITIAL_RETRY_INTERVAL_MS - 1);
    assertAllowlistUnavailable(matchExtraRulePath(allowlist, runId));
    Assert.assertEquals(2, fetchCount.get());

    // At 10 s -> third attempt
    ticker.advanceMillis(1);
    assertAllowlistUnavailable(matchExtraRulePath(allowlist, runId));
    Assert.assertEquals(3, fetchCount.get());
  }

  @Test
  public void testAfterFirstSuccessFailureRetainsRulesForRefreshInterval() {
    FakeTicker ticker = new FakeTicker();
    AtomicInteger fetchCount = new AtomicInteger();
    AtomicReference<String> responseRef = new AtomicReference<>(EXTRA_RULE_JSON);
    RuntimeCallbackAllowlist allowlist = createToggleableAllowlist(responseRef, fetchCount, ticker);
    ProgramRunId runId = newRunId();

    // Initial load succeeds
    Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
    Assert.assertEquals(1, fetchCount.get());

    // Subsequent fetch fails at 60 s -> keeps last good rules and stays loaded (60 s interval)
    responseRef.set(null);
    ticker.advanceMillis(RuntimeCallbackAllowlist.REFRESH_INTERVAL_MS);
    Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
    assertDenied(
        allowlist.match("/v3/namespaces/runns/other", "custom.service", "GET", runId, null),
        RuntimeValidationFailure.API_NOT_ALLOWED);
    Assert.assertEquals(2, fetchCount.get());

    // Must NOT retry at 5 s or 59,999 ms
    ticker.advanceMillis(RuntimeCallbackAllowlist.INITIAL_RETRY_INTERVAL_MS);
    Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
    Assert.assertEquals(2, fetchCount.get());

    ticker.advanceMillis(RuntimeCallbackAllowlist.REFRESH_INTERVAL_MS
        - RuntimeCallbackAllowlist.INITIAL_RETRY_INTERVAL_MS - 1);
    Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
    Assert.assertEquals(2, fetchCount.get());

    // Retries at 60 s
    ticker.advanceMillis(1);
    Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
    Assert.assertEquals(3, fetchCount.get());
  }

  @Test
  public void testAfterEmptyExtraRulesSuccessFailureDeniesForRefreshInterval() {
    FakeTicker ticker = new FakeTicker();
    AtomicInteger fetchCount = new AtomicInteger();
    AtomicReference<String> responseRef = new AtomicReference<>("[]");
    RuntimeCallbackAllowlist allowlist = createToggleableAllowlist(responseRef, fetchCount, ticker);
    ProgramRunId runId = newRunId();

    assertDenied(matchExtraRulePath(allowlist, runId),
        RuntimeValidationFailure.API_NOT_ALLOWED);
    Assert.assertEquals(1, fetchCount.get());

    responseRef.set(null);
    ticker.advanceMillis(RuntimeCallbackAllowlist.REFRESH_INTERVAL_MS);
    assertDenied(matchExtraRulePath(allowlist, runId),
        RuntimeValidationFailure.API_NOT_ALLOWED);
    Assert.assertEquals(2, fetchCount.get());

    ticker.advanceMillis(RuntimeCallbackAllowlist.INITIAL_RETRY_INTERVAL_MS);
    assertDenied(matchExtraRulePath(allowlist, runId),
        RuntimeValidationFailure.API_NOT_ALLOWED);
    Assert.assertEquals(2, fetchCount.get());
  }

  @Test
  public void testColdStartUnloadedMatchOutcomes() {
    AtomicInteger fetchCount = new AtomicInteger();
    RuntimeCallbackAllowlist allowlist = createToggleableAllowlist(
        new AtomicReference<>(), fetchCount, new FakeTicker());
    ProgramRunId runId = newRunId();
    RuntimeScopes emptyScopes = new RuntimeScopes(
        Collections.emptySet(), Collections.emptySet(), Collections.emptySet(), false);

    // Malformed path is always denied (403) without fetching
    assertDenied(allowlist.match(
        "/v3/namespaces/runns/../secret", Constants.Service.SECURE_STORE_SERVICE,
        "GET", runId, emptyScopes), RuntimeValidationFailure.API_NOT_ALLOWED);

    // Bundled rule allows without fetching
    RuntimeCallbackAllowlist.MatchResult bundled = allowlist.match(
        "/v3/namespaces/runns/securekeys/k", Constants.Service.SECURE_STORE_SERVICE,
        "GET", runId, null);
    Assert.assertTrue(bundled.isAllowed());
    Assert.assertFalse(bundled.isAllowlistUnavailable());

    // Scope denials on bundled rules are final immediately without fetching
    assertDenied(allowlist.match(
        "/v3/namespaces/runns/securekeys/unscoped", Constants.Service.SECURE_STORE_SERVICE,
        "GET", runId, emptyScopes), RuntimeValidationFailure.SECRET);
    assertDenied(allowlist.match(
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/runns"
            + "/connections/unscoped",
        STUDIO_SERVICE, "GET", runId, emptyScopes), RuntimeValidationFailure.CONNECTION);
    assertDenied(allowlist.match(
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/github"
            + "/credential/unscoped",
        STUDIO_SERVICE, "GET", runId, emptyScopes), RuntimeValidationFailure.OAUTH);
    Assert.assertEquals(0, fetchCount.get());

    // Unknown service and unmatched path on a bundled service fetch and report unavailable
    assertAllowlistUnavailable(allowlist.match(
        "/v3/namespaces/runns/items/a", "custom.service", "GET", runId, emptyScopes));
    assertAllowlistUnavailable(allowlist.match(
        "/v3/namespaces/runns/apps", Constants.Service.APP_FABRIC_HTTP, "GET", runId, emptyScopes));
    Assert.assertEquals(1, fetchCount.get());
  }

  @Test
  public void testConcurrentColdStartSingleFlight() throws Exception {
    FakeTicker ticker = new FakeTicker();
    AtomicInteger fetchCount = new AtomicInteger();
    CountDownLatch fetchEntered = new CountDownLatch(1);
    CountDownLatch releaseFetch = new CountDownLatch(1);
    RuntimeCallbackAllowlist allowlist = new RuntimeCallbackAllowlist(
        CConfiguration.create(),
        () -> {
          fetchCount.incrementAndGet();
          fetchEntered.countDown();
          Assert.assertTrue(releaseFetch.await(10, TimeUnit.SECONDS));
          return EXTRA_RULE_JSON;
        },
        ticker, Mockito.mock(Logger.class));
    ProgramRunId runId = newRunId();

    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      final Future<RuntimeCallbackAllowlist.MatchResult> first = executor.submit(() ->
          matchExtraRulePath(allowlist, runId));
      Assert.assertTrue(fetchEntered.await(10, TimeUnit.SECONDS));

      CountDownLatch secondStarted = new CountDownLatch(1);
      AtomicReference<Thread> secondThread = new AtomicReference<>();
      final Future<RuntimeCallbackAllowlist.MatchResult> second = executor.submit(() -> {
        secondThread.set(Thread.currentThread());
        secondStarted.countDown();
        return allowlist.match("/v3/namespaces/runns/items/b", "custom.service", "GET", runId,
            null);
      });
      Assert.assertTrue(secondStarted.await(10, TimeUnit.SECONDS));
      long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (secondThread.get().getState() != Thread.State.BLOCKED) {
        if (System.nanoTime() > deadlineNanos) {
          Assert.fail("Timed out waiting for second thread to block on refreshLock; state="
              + secondThread.get().getState());
        }
        Thread.yield();
      }
      releaseFetch.countDown();

      Assert.assertTrue(first.get(10, TimeUnit.SECONDS).isAllowed());
      Assert.assertTrue(second.get(10, TimeUnit.SECONDS).isAllowed());
      Assert.assertEquals(1, fetchCount.get());
    } finally {
      releaseFetch.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  public void testInterruptedLoadRestoresInterruptFlagAndReportsUnavailable() {
    RuntimeCallbackAllowlist allowlist = new RuntimeCallbackAllowlist(
        CConfiguration.create(),
        () -> {
          throw new InterruptedException("interrupted");
        },
        new FakeTicker(), Mockito.mock(Logger.class));
    ProgramRunId runId = newRunId();
    try {
      assertAllowlistUnavailable(matchExtraRulePath(allowlist, runId));
      Assert.assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  public void testColdStartEnforcedUnloadedRoutingResponses() throws Exception {
    RuntimeScopes scopes = new RuntimeScopes(
        Collections.emptySet(), Collections.emptySet(),
        ImmutableSet.of("allowed-secret"), false);
    RuntimeCallbackAllowlist neverLoaded = createToggleableAllowlist(
        new AtomicReference<>(), new AtomicInteger(), new FakeTicker());

    try (ColdStartWireHarness harness = startColdStartHarness(
        "cold-start-enforced", scopes, neverLoaded, true)) {
      // 1. Non-bundled GET -> 503, not forwarded, no metric, no WARN, no token-failure header
      assertWireStatusWithoutTokenFailureHeader(
          harness.hostPort + serviceUri(harness.runId, "custom.service", "/echo"),
          "GET", null, HttpURLConnection.HTTP_UNAVAILABLE);
      Assert.assertNull(harness.capturedHeaders.get());

      // 2. Non-bundled POST with body -> 503, not forwarded, no token-failure header/metric/WARN
      assertWireStatusWithoutTokenFailureHeader(
          harness.hostPort + serviceUri(harness.runId, "custom.service", "/echo"),
          "POST", "payload", HttpURLConnection.HTTP_UNAVAILABLE);
      Assert.assertNull(harness.capturedBody.get());
      Assert.assertTrue(harness.counters.isEmpty());
      Mockito.verifyNoInteractions(harness.reporterLogger);

      // 3. Scope-denied SECRET, CONNECTION, and OAUTH calls -> 403 (no token-failure header),
      //    not forwarded, failure metrics incremented
      for (String uri : unscopedCallbackUris(harness.runId)) {
        assertWireStatusWithoutTokenFailureHeader(
            harness.hostPort + uri, "GET", null, HttpURLConnection.HTTP_FORBIDDEN);
      }
      Assert.assertEquals(0, harness.scopedCalls.get());
      Assert.assertEquals(Long.valueOf(1L),
          harness.counters.get(RuntimeValidationFailure.SECRET.getMetricName()));
      Assert.assertEquals(Long.valueOf(1L),
          harness.counters.get(RuntimeValidationFailure.CONNECTION.getMetricName()));
      Assert.assertEquals(Long.valueOf(1L),
          harness.counters.get(RuntimeValidationFailure.OAUTH.getMetricName()));

      // 4. Bundled-rule call allowed by scopes -> 200, forwarded, no new failure metric
      assertWireStatusWithoutTokenFailureHeader(
          harness.hostPort + serviceUri(
              harness.runId, Constants.Service.SECURE_STORE_SERVICE,
              "/v3/namespaces/default/securekeys/allowed-secret"),
          "GET", null, HttpURLConnection.HTTP_OK);
      Assert.assertEquals(1, harness.scopedCalls.get());
      Assert.assertNull(
          harness.counters.get(RuntimeValidationFailure.API_NOT_ALLOWED.getMetricName()));

      // 5. Malformed path -> dot-segments rejected with 400 by HttpRequestTargetValidator,
      //    encoded slashes rejected with 403 + api_not_allowed by allowlist (0 downstream calls)
      assertWireStatusWithoutTokenFailureHeader(
          harness.hostPort + serviceUri(harness.runId, Constants.Service.SECURE_STORE_SERVICE,
              "/v3/namespaces/default/%2e%2e/securekeys/allowed-secret"),
          "GET", null, HttpURLConnection.HTTP_BAD_REQUEST);
      assertWireStatusWithoutTokenFailureHeader(
          harness.hostPort + serviceUri(harness.runId, Constants.Service.SECURE_STORE_SERVICE,
              "/v3/namespaces/default/a%2Fb/securekeys/allowed-secret"),
          "GET", null, HttpURLConnection.HTTP_FORBIDDEN);
      Assert.assertEquals(1, harness.scopedCalls.get());
      Assert.assertEquals(Long.valueOf(1L),
          harness.counters.get(RuntimeValidationFailure.API_NOT_ALLOWED.getMetricName()));
    }
  }

  @Test
  public void testColdStartReportOnlyForwardsUnmatchedWithoutMetricsAndReportsBundledDenials()
      throws Exception {
    RuntimeScopes emptyScopes = new RuntimeScopes(
        Collections.emptySet(), Collections.emptySet(), Collections.emptySet(), false);
    RuntimeCallbackAllowlist neverLoaded = createToggleableAllowlist(
        new AtomicReference<>(), new AtomicInteger(), new FakeTicker());

    try (ColdStartWireHarness harness = startColdStartHarness(
        "cold-start-reportonly", emptyScopes, neverLoaded, false)) {
      // 1. Non-bundled GET forwarded without false metrics/WARN
      assertWireStatusWithoutTokenFailureHeader(
          harness.hostPort + serviceUri(harness.runId, "custom.service", "/echo"),
          "GET", null, HttpURLConnection.HTTP_OK);
      Assert.assertNotNull(harness.capturedHeaders.get());

      // 2. Non-bundled POST with body forwarded intact without false metrics/WARN
      assertWireStatusWithoutTokenFailureHeader(
          harness.hostPort + serviceUri(harness.runId, "custom.service", "/echo"),
          "POST", "report-only-payload", HttpURLConnection.HTTP_OK);
      Assert.assertEquals("report-only-payload", harness.capturedBody.get());
      Assert.assertTrue(harness.counters.isEmpty());
      Mockito.verifyNoInteractions(harness.reporterLogger);

      // 3. Scope-denied bundled calls are still forwarded, and report failure metrics and WARNs
      Mockito.when(harness.reporterLogger.isWarnEnabled(Mockito.nullable(Marker.class)))
          .thenReturn(true);
      for (String uri : unscopedCallbackUris(harness.runId)) {
        assertWireStatusWithoutTokenFailureHeader(
            harness.hostPort + uri, "GET", null, HttpURLConnection.HTTP_OK);
      }
      Assert.assertEquals(3, harness.scopedCalls.get());
      Assert.assertEquals(Long.valueOf(1L),
          harness.counters.get(RuntimeValidationFailure.SECRET.getMetricName()));
      Assert.assertEquals(Long.valueOf(1L),
          harness.counters.get(RuntimeValidationFailure.CONNECTION.getMetricName()));
      Assert.assertEquals(Long.valueOf(1L),
          harness.counters.get(RuntimeValidationFailure.OAUTH.getMetricName()));
      Mockito.verify(harness.reporterLogger, Mockito.times(3)).warn(
          Mockito.<Marker>isNull(), Mockito.anyString(),
          Mockito.anyString(), Mockito.eq(harness.runId), Mockito.anyString(),
          Mockito.eq("GET"), Mockito.anyString(), Mockito.eq(false));
    }
  }

  @Test
  public void testEmptyExtraRulesLoadedReturns403InEnforcedMode() throws Exception {
    RuntimeScopes emptyScopes = new RuntimeScopes(
        Collections.emptySet(), Collections.emptySet(), Collections.emptySet(), false);
    RuntimeCallbackAllowlist emptyLoaded = createToggleableAllowlist(
        new AtomicReference<>("[]"), new AtomicInteger(), new FakeTicker());

    try (ColdStartWireHarness harness = startColdStartHarness(
        "empty-extra-rules", emptyScopes, emptyLoaded, true)) {
      assertWireStatusWithoutTokenFailureHeader(
          harness.hostPort + serviceUri(harness.runId, Constants.Service.METADATA_SERVICE, "/echo"),
          "GET", null, HttpURLConnection.HTTP_FORBIDDEN);
      Assert.assertNull(harness.capturedHeaders.get());
      Assert.assertEquals(Long.valueOf(1L),
          harness.counters.get(RuntimeValidationFailure.API_NOT_ALLOWED.getMetricName()));

      assertWireStatusWithoutTokenFailureHeader(
          harness.hostPort + serviceUri(harness.runId, "custom.service", "/echo"),
          "GET", null, HttpURLConnection.HTTP_FORBIDDEN);
      Assert.assertNull(harness.capturedHeaders.get());
    }
  }

  @Test
  public void testColdStartDatasetPutBodyRejectionDeniesInEnforcedAndReportsInReportOnly()
      throws Exception {
    RuntimeScopes emptyScopes = new RuntimeScopes(
        Collections.emptySet(), Collections.emptySet(), Collections.emptySet(), false);
    String customDatasetBody = "{\"typeName\":\"customType\",\"properties\":{}}";
    String tableDatasetBody = "{\"typeName\":\"table\",\"properties\":{}}";

    // 1. Enforced + cold start: custom DATASET_PUT -> 403 + api_not_allowed metric/WARN (no fetch);
    //    bundled Table DATASET_PUT -> 200 (forwarded)
    AtomicInteger enforcedFetches = new AtomicInteger();
    RuntimeCallbackAllowlist neverLoadedEnforced = createToggleableAllowlist(
        new AtomicReference<>(), enforcedFetches, new FakeTicker());
    try (ColdStartWireHarness harness = startColdStartHarness(
        "cold-start-ds-enforced", emptyScopes, neverLoadedEnforced, true)) {
      Mockito.when(harness.reporterLogger.isWarnEnabled(Mockito.nullable(Marker.class)))
          .thenReturn(true);
      String dsUri = harness.hostPort + serviceUri(
          harness.runId, Constants.Service.DATASET_MANAGER,
          "/v3/namespaces/default/data/datasets/customDs");
      assertWireStatusWithoutTokenFailureHeader(
          dsUri, "PUT", customDatasetBody, HttpURLConnection.HTTP_FORBIDDEN);
      Assert.assertEquals(0, harness.scopedCalls.get());
      Assert.assertNull(harness.capturedBody.get());
      Assert.assertEquals(0, enforcedFetches.get());
      Assert.assertEquals(Long.valueOf(1L),
          harness.counters.get(RuntimeValidationFailure.API_NOT_ALLOWED.getMetricName()));
      Mockito.verify(harness.reporterLogger, Mockito.times(1)).warn(
          Mockito.<Marker>isNull(), Mockito.anyString(),
          Mockito.eq(RuntimeValidationFailure.API_NOT_ALLOWED.getReason()),
          Mockito.eq(harness.runId), Mockito.eq(Constants.Service.DATASET_MANAGER),
          Mockito.eq("PUT"), Mockito.anyString(), Mockito.eq(true));

      assertWireStatusWithoutTokenFailureHeader(
          dsUri, "PUT", tableDatasetBody, HttpURLConnection.HTTP_OK);
      Assert.assertEquals(1, harness.scopedCalls.get());
      Assert.assertEquals(tableDatasetBody, harness.capturedBody.get());
      Assert.assertEquals(0, enforcedFetches.get());
      Assert.assertEquals(Long.valueOf(1L),
          harness.counters.get(RuntimeValidationFailure.API_NOT_ALLOWED.getMetricName()));
    }

    // 2. Report-only + cold start: custom DATASET_PUT forwarded with api_not_allowed metric/WARN
    AtomicInteger reportOnlyFetches = new AtomicInteger();
    RuntimeCallbackAllowlist neverLoadedReportOnly = createToggleableAllowlist(
        new AtomicReference<>(), reportOnlyFetches, new FakeTicker());
    try (ColdStartWireHarness harness = startColdStartHarness(
        "cold-start-ds-reportonly", emptyScopes, neverLoadedReportOnly, false)) {
      Mockito.when(harness.reporterLogger.isWarnEnabled(Mockito.nullable(Marker.class)))
          .thenReturn(true);
      String dsUri = harness.hostPort + serviceUri(
          harness.runId, Constants.Service.DATASET_MANAGER,
          "/v3/namespaces/default/data/datasets/customDs");
      assertWireStatusWithoutTokenFailureHeader(
          dsUri, "PUT", customDatasetBody, HttpURLConnection.HTTP_OK);
      Assert.assertEquals(1, harness.scopedCalls.get());
      Assert.assertEquals(customDatasetBody, harness.capturedBody.get());
      Assert.assertEquals(0, reportOnlyFetches.get());
      Assert.assertEquals(Long.valueOf(1L),
          harness.counters.get(RuntimeValidationFailure.API_NOT_ALLOWED.getMetricName()));
      Mockito.verify(harness.reporterLogger, Mockito.times(1)).warn(
          Mockito.<Marker>isNull(), Mockito.anyString(),
          Mockito.eq(RuntimeValidationFailure.API_NOT_ALLOWED.getReason()),
          Mockito.eq(harness.runId), Mockito.eq(Constants.Service.DATASET_MANAGER),
          Mockito.eq("PUT"), Mockito.anyString(), Mockito.eq(false));
    }

    // 3. Enforced + genuinely loaded ([]): prime load with a non-bundled call first, then verify
    //    custom DATASET_PUT -> 403 + api_not_allowed metric with no extra fetch
    AtomicInteger loadedFetches = new AtomicInteger();
    RuntimeCallbackAllowlist emptyLoaded = createToggleableAllowlist(
        new AtomicReference<>("[]"), loadedFetches, new FakeTicker());
    assertDenied(matchExtraRulePath(emptyLoaded, newRunId()),
        RuntimeValidationFailure.API_NOT_ALLOWED);
    Assert.assertEquals(1, loadedFetches.get());
    try (ColdStartWireHarness harness = startColdStartHarness(
        "loaded-ds-enforced", emptyScopes, emptyLoaded, true)) {
      String dsUri = harness.hostPort + serviceUri(
          harness.runId, Constants.Service.DATASET_MANAGER,
          "/v3/namespaces/default/data/datasets/customDs");
      assertWireStatusWithoutTokenFailureHeader(
          dsUri, "PUT", customDatasetBody, HttpURLConnection.HTTP_FORBIDDEN);
      Assert.assertEquals(0, harness.scopedCalls.get());
      Assert.assertEquals(1, loadedFetches.get());
      Assert.assertEquals(Long.valueOf(1L),
          harness.counters.get(RuntimeValidationFailure.API_NOT_ALLOWED.getMetricName()));
    }
  }

  @Test
  public void testColdStartForbiddenServiceDeniedWithoutFetchInEnforcedAndReportOnly()
      throws Exception {
    RuntimeScopes emptyScopes = new RuntimeScopes(
        Collections.emptySet(), Collections.emptySet(), Collections.emptySet(), false);
    ProgramRunId runId = newRunId();

    // 1. Unit check: forbidden service (including mixed case) is denied with 0 fetches;
    //    bundled log.saver publish rule succeeds with 0 fetches while non-bundled log.saver fails;
    //    non-forbidden unknown service fetches and reports allowlistUnavailable
    AtomicInteger unitFetches = new AtomicInteger();
    RuntimeCallbackAllowlist unitAllowlist = createToggleableAllowlist(
        new AtomicReference<>(), unitFetches, new FakeTicker());
    assertDenied(unitAllowlist.match("/v3/metrics/search", Constants.Service.METRICS,
        "GET", runId, emptyScopes), RuntimeValidationFailure.API_NOT_ALLOWED);
    assertDenied(unitAllowlist.match("/v3/metrics/search", "METRICS",
        "GET", runId, emptyScopes), RuntimeValidationFailure.API_NOT_ALLOWED);
    Assert.assertTrue(unitAllowlist.match("/v1/logs/partitions/0/publish",
        Constants.Service.LOGSAVER, "POST", runId, emptyScopes).isAllowed());
    assertDenied(unitAllowlist.match("/v1/logs/other", Constants.Service.LOGSAVER,
        "GET", runId, emptyScopes), RuntimeValidationFailure.API_NOT_ALLOWED);
    Assert.assertEquals(0, unitFetches.get());
    assertAllowlistUnavailable(matchExtraRulePath(unitAllowlist, runId));
    Assert.assertEquals(1, unitFetches.get());

    // 2. Wire enforced cold start: forbidden service -> 403 at validateTargetService (0 fetches,
    //    not forwarded); non-forbidden unknown service -> 503 (triggers fetch, no metric)
    AtomicInteger enforcedFetches = new AtomicInteger();
    RuntimeCallbackAllowlist neverLoadedEnforced = createToggleableAllowlist(
        new AtomicReference<>(), enforcedFetches, new FakeTicker());
    try (ColdStartWireHarness harness = startColdStartHarness(
        "cold-start-forbidden-enforced", emptyScopes, neverLoadedEnforced, true)) {
      assertWireStatusWithoutTokenFailureHeader(
          harness.hostPort + serviceUri(harness.runId, Constants.Service.METRICS, "/echo"),
          "GET", null, HttpURLConnection.HTTP_FORBIDDEN);
      assertWireStatusWithoutTokenFailureHeader(
          harness.hostPort + serviceUri(harness.runId, "METRICS", "/echo"),
          "GET", null, HttpURLConnection.HTTP_FORBIDDEN);
      Assert.assertNull(harness.capturedHeaders.get());
      Assert.assertEquals(0, enforcedFetches.get());

      assertWireStatusWithoutTokenFailureHeader(
          harness.hostPort + serviceUri(harness.runId, "custom.service", "/echo"),
          "GET", null, HttpURLConnection.HTTP_UNAVAILABLE);
      Assert.assertEquals(1, enforcedFetches.get());
      Assert.assertTrue(harness.counters.isEmpty());
    }

    // 3. Wire report-only cold start: forbidden service -> still denied 403 unconditionally at
    //    validateTargetService (0 fetches, not forwarded); non-forbidden unknown service ->
    //    forwarded without metric (triggers fetch)
    AtomicInteger reportOnlyFetches = new AtomicInteger();
    RuntimeCallbackAllowlist neverLoadedReportOnly = createToggleableAllowlist(
        new AtomicReference<>(), reportOnlyFetches, new FakeTicker());
    try (ColdStartWireHarness harness = startColdStartHarness(
        "cold-start-forbidden-reportonly", emptyScopes, neverLoadedReportOnly, false)) {
      assertWireStatusWithoutTokenFailureHeader(
          harness.hostPort + serviceUri(harness.runId, Constants.Service.METRICS, "/echo"),
          "GET", null, HttpURLConnection.HTTP_FORBIDDEN);
      Assert.assertNull(harness.capturedHeaders.get());
      Assert.assertEquals(0, reportOnlyFetches.get());

      harness.capturedHeaders.set(null);
      assertWireStatusWithoutTokenFailureHeader(
          harness.hostPort + serviceUri(harness.runId, "custom.service", "/echo"),
          "GET", null, HttpURLConnection.HTTP_OK);
      Assert.assertNotNull(harness.capturedHeaders.get());
      Assert.assertEquals(1, reportOnlyFetches.get());
      Assert.assertTrue(harness.counters.isEmpty());
    }
  }

  @Test
  public void testBundledAllowedCallsNeverWaitOnFetchAndKeepOutcomesEquivalent() {
    ProgramRunId runId = newRunId();
    RuntimeScopes strictScopes = new RuntimeScopes(
        Collections.emptySet(), Collections.emptySet(), ImmutableSet.of("allowed-secret"), false);
    RuntimeScopes dynamicScopes = new RuntimeScopes(
        Collections.emptySet(), Collections.emptySet(), Collections.emptySet(), true);

    // 1. Failing fetcher: bundled unconditional allow, DATASET_PUT, and wildcard admission all
    //    return allowed with 0 fetches
    FakeTicker failTicker = new FakeTicker();
    AtomicInteger failFetches = new AtomicInteger();
    RuntimeCallbackAllowlist failingAllowlist = createToggleableAllowlist(
        new AtomicReference<>(), failFetches, failTicker);
    RuntimeCallbackAllowlist.MatchResult bundledSecret = failingAllowlist.match(
        "/v3/namespaces/runns/securekeys/allowed-secret",
        Constants.Service.SECURE_STORE_SERVICE, "GET", runId, strictScopes);
    Assert.assertTrue(bundledSecret.isAllowed());
    Assert.assertNull(bundledSecret.getAdmission());

    RuntimeCallbackAllowlist.MatchResult bundledDatasetPut = failingAllowlist.match(
        "/v3/namespaces/runns/data/datasets/myTable",
        Constants.Service.DATASET_MANAGER, "PUT", runId, strictScopes);
    Assert.assertTrue(bundledDatasetPut.isAllowed());
    Assert.assertTrue(bundledDatasetPut.requiresBodyCheck());

    RuntimeCallbackAllowlist.MatchResult bundledWildcard = failingAllowlist.match(
        "/v3/namespaces/runns/securekeys/any-secret",
        Constants.Service.SECURE_STORE_SERVICE, "GET", runId, dynamicScopes);
    Assert.assertTrue(bundledWildcard.isAllowed());
    Assert.assertEquals(RuntimeScopeAdmission.DYNAMIC_SECRET, bundledWildcard.getAdmission());
    Assert.assertEquals(0, failFetches.get());

    // Scope-denied bundled call is denied immediately without fetching
    assertDenied(failingAllowlist.match(
        "/v3/namespaces/runns/securekeys/unscoped-secret",
        Constants.Service.SECURE_STORE_SERVICE, "GET", runId, strictScopes),
        RuntimeValidationFailure.SECRET);
    Assert.assertEquals(0, failFetches.get());

    // Unmatched non-bundled call still triggers extra-rules fetch and reports unavailable
    assertAllowlistUnavailable(matchExtraRulePath(failingAllowlist, runId));
    Assert.assertEquals(1, failFetches.get());

    // After a failed initial load, a stale unloaded snapshot still does not trigger refresh on
    // bundled-allowed or bundled-denied calls
    failTicker.advanceMillis(RuntimeCallbackAllowlist.INITIAL_RETRY_INTERVAL_MS);
    Assert.assertTrue(failingAllowlist.match(
        "/v3/namespaces/runns/securekeys/allowed-secret",
        Constants.Service.SECURE_STORE_SERVICE, "GET", runId, strictScopes).isAllowed());
    assertDenied(failingAllowlist.match(
        "/v3/namespaces/runns/securekeys/unscoped-secret",
        Constants.Service.SECURE_STORE_SERVICE, "GET", runId, strictScopes),
        RuntimeValidationFailure.SECRET);
    Assert.assertEquals(1, failFetches.get());

    // 2. Blocking fetcher: bundled-allowed call never enters or waits on fetcher
    CountDownLatch neverReleased = new CountDownLatch(1);
    AtomicInteger blockingFetches = new AtomicInteger();
    RuntimeCallbackAllowlist blockingAllowlist = new RuntimeCallbackAllowlist(
        CConfiguration.create(),
        () -> {
          blockingFetches.incrementAndGet();
          neverReleased.await();
          return "[]";
        },
        new FakeTicker(), Mockito.mock(Logger.class));
    Assert.assertTrue(blockingAllowlist.match(
        "/v3/namespaces/runns/securekeys/allowed-secret",
        Constants.Service.SECURE_STORE_SERVICE, "GET", runId, strictScopes).isAllowed());
    Assert.assertEquals(0, blockingFetches.get());

    // 3. Loaded -> stale ([60 s, 120 s)) -> past hard max age (>= 120 s):
    //    bundled-allowed calls return immediately and queue background refresh without blocking,
    //    while match outcomes stay equivalent across all states
    FakeTicker ticker = new FakeTicker();
    Queue<Runnable> tasks = new ArrayDeque<>();
    AtomicInteger queuedFetches = new AtomicInteger();
    AtomicReference<String> responseRef = new AtomicReference<>(EXTRA_RULE_JSON);
    RuntimeCallbackAllowlist allowlist = createQueuedAllowlist(
        responseRef, queuedFetches, ticker, tasks::add, Mockito.mock(Logger.class));

    // Initial load triggered by non-bundled call
    Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
    Assert.assertEquals(1, queuedFetches.get());

    // Loaded state outcomes
    assertDenied(allowlist.match("/v3/namespaces/runns/securekeys/unscoped-secret",
        Constants.Service.SECURE_STORE_SERVICE, "GET", runId, strictScopes),
        RuntimeValidationFailure.SECRET);
    Assert.assertTrue(allowlist.match("/v3/namespaces/runns/data/datasets/myTable",
        Constants.Service.DATASET_MANAGER, "PUT", runId, strictScopes).requiresBodyCheck());
    Assert.assertEquals(RuntimeScopeAdmission.DYNAMIC_SECRET,
        allowlist.match("/v3/namespaces/runns/securekeys/any-secret",
            Constants.Service.SECURE_STORE_SERVICE, "GET", runId, dynamicScopes).getAdmission());
    Assert.assertEquals(1, queuedFetches.get());
    Assert.assertTrue(tasks.isEmpty());

    // Stale within [60 s, 120 s): bundled-allowed call returns immediately and queues 1 refresh
    responseRef.set("[]");
    ticker.advanceMillis(RuntimeCallbackAllowlist.REFRESH_INTERVAL_MS);
    Assert.assertTrue(allowlist.match("/v3/namespaces/runns/securekeys/allowed-secret",
        Constants.Service.SECURE_STORE_SERVICE, "GET", runId, strictScopes).isAllowed());
    Assert.assertEquals(1, queuedFetches.get());
    Assert.assertEquals(1, tasks.size());
    tasks.remove().run();
    Assert.assertEquals(2, queuedFetches.get());
    assertDenied(matchExtraRulePath(allowlist, runId), RuntimeValidationFailure.API_NOT_ALLOWED);

    // Past hard max age (>= 120 s): bundled-allowed call still does NOT block synchronously and
    // queues a background refresh instead
    responseRef.set(EXTRA_RULE_JSON);
    ticker.advanceMillis(RuntimeCallbackAllowlist.HARD_MAX_AGE_MS);
    RuntimeCallbackAllowlist.MatchResult pastHardMaxBundled = allowlist.match(
        "/v3/namespaces/runns/data/datasets/myTable",
        Constants.Service.DATASET_MANAGER, "PUT", runId, strictScopes);
    Assert.assertTrue(pastHardMaxBundled.isAllowed());
    Assert.assertTrue(pastHardMaxBundled.requiresBodyCheck());
    Assert.assertEquals(2, queuedFetches.get());
    Assert.assertEquals(1, tasks.size());
    tasks.remove().run();
    Assert.assertEquals(3, queuedFetches.get());
    Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
  }

  @Test
  public void testColdStartBundledDenialsAreFinalWithoutFetchAndMatchLoaded() {
    ProgramRunId runId = newRunId();
    RuntimeScopes strictScopes = new RuntimeScopes(
        Collections.emptySet(), Collections.emptySet(), ImmutableSet.of("allowed-secret"), false);

    AtomicInteger coldFetches = new AtomicInteger();
    RuntimeCallbackAllowlist coldAllowlist = createToggleableAllowlist(
        new AtomicReference<>(), coldFetches, new FakeTicker());

    AtomicInteger loadedFetches = new AtomicInteger();
    RuntimeCallbackAllowlist loadedAllowlist = createToggleableAllowlist(
        new AtomicReference<>("[]"), loadedFetches, new FakeTicker());
    assertDenied(matchExtraRulePath(loadedAllowlist, runId),
        RuntimeValidationFailure.API_NOT_ALLOWED);
    Assert.assertEquals(1, loadedFetches.get());

    // Every restricted bundled rule family: secret, secret metadata, connection, OAuth,
    // non-workflow-local DATASET_DELETE, cross-namespace RUN rules, and cross-app states
    Object[][] cases = {
        {Constants.Service.SECURE_STORE_SERVICE, "GET",
            "/v3/namespaces/runns/securekeys/other-secret", RuntimeValidationFailure.SECRET},
        {Constants.Service.SECURE_STORE_SERVICE, "GET",
            "/v3/namespaces/runns/securekeys/other-secret/metadata",
            RuntimeValidationFailure.SECRET},
        {STUDIO_SERVICE, "GET",
            "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/runns/"
                + "connections/other-conn", RuntimeValidationFailure.CONNECTION},
        {STUDIO_SERVICE, "GET",
            "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/github/"
                + "credential/other-cred", RuntimeValidationFailure.OAUTH},
        {Constants.Service.DATASET_MANAGER, "DELETE",
            "/v3/namespaces/runns/data/datasets/shared-table",
            RuntimeValidationFailure.API_NOT_ALLOWED},
        {Constants.Service.APP_FABRIC_HTTP, "GET",
            "/v3/namespaces/otherns", RuntimeValidationFailure.API_NOT_ALLOWED},
        {Constants.Service.DATASET_MANAGER, "GET",
            "/v3/namespaces/otherns/data/datasets/myTable",
            RuntimeValidationFailure.API_NOT_ALLOWED},
        {Constants.Service.APP_FABRIC_HTTP, "GET",
            "/v3/namespaces/otherns/artifacts/a/versions/1.0/extensions/t/plugins/p",
            RuntimeValidationFailure.API_NOT_ALLOWED},
        {Constants.Service.APP_FABRIC_HTTP, "GET",
            "/v3Internal/namespaces/runns/apps/otherApp/states/k1",
            RuntimeValidationFailure.API_NOT_ALLOWED},
        {DELTA_ASSESSOR_SERVICE, "GET",
            "/v3/namespaces/system/apps/delta/services/assessor/methods/v1/contexts/runns/"
                + "apps/otherApp/generations/1/instances/0/offset",
            RuntimeValidationFailure.API_NOT_ALLOWED},
    };
    for (Object[] c : cases) {
      String service = (String) c[0];
      String method = (String) c[1];
      String path = (String) c[2];
      RuntimeValidationFailure expected = (RuntimeValidationFailure) c[3];

      RuntimeCallbackAllowlist.MatchResult coldResult =
          coldAllowlist.match(path, service, method, runId, strictScopes);
      assertDenied(coldResult, expected);

      RuntimeCallbackAllowlist.MatchResult loadedResult =
          loadedAllowlist.match(path, service, method, runId, strictScopes);
      assertDenied(loadedResult, expected);
      Assert.assertEquals(loadedResult.getLogPath(), coldResult.getLogPath());
    }
    Assert.assertEquals(0, coldFetches.get());
    Assert.assertEquals(1, loadedFetches.get());

    // Loaded and past hard max age (>= 120 s): bundled denial queues background refresh rather
    // than reloading synchronously
    FakeTicker ticker = new FakeTicker();
    Queue<Runnable> tasks = new ArrayDeque<>();
    AtomicInteger queuedFetches = new AtomicInteger();
    RuntimeCallbackAllowlist staleAllowlist = createQueuedAllowlist(
        new AtomicReference<>("[]"), queuedFetches, ticker, tasks::add, Mockito.mock(Logger.class));
    assertDenied(matchExtraRulePath(staleAllowlist, runId),
        RuntimeValidationFailure.API_NOT_ALLOWED);
    Assert.assertEquals(1, queuedFetches.get());

    ticker.advanceMillis(RuntimeCallbackAllowlist.HARD_MAX_AGE_MS);
    assertDenied(staleAllowlist.match("/v3/namespaces/runns/securekeys/other-secret",
        Constants.Service.SECURE_STORE_SERVICE, "GET", runId, strictScopes),
        RuntimeValidationFailure.SECRET);
    Assert.assertEquals(1, queuedFetches.get());
    Assert.assertEquals(1, tasks.size());
    tasks.remove().run();
    Assert.assertEquals(2, queuedFetches.get());
  }

  @Test
  public void testColdStartProtectedAppFabricPathsDeniedWithoutFetchInUnitAndWire()
      throws Exception {
    ProgramRunId runId = newRunId();
    RuntimeScopes emptyScopes = new RuntimeScopes(
        Collections.emptySet(), Collections.emptySet(), Collections.emptySet(), false);

    // 1. Unit check: all three protected prefixes on both appfabric and secure.store.service
    //    (including mixed case/padding) deny immediately with 0 fetches and match loaded outcomes
    AtomicInteger coldFetches = new AtomicInteger();
    RuntimeCallbackAllowlist coldAllowlist = createToggleableAllowlist(
        new AtomicReference<>(), coldFetches, new FakeTicker());
    AtomicInteger loadedFetches = new AtomicInteger();
    RuntimeCallbackAllowlist loadedAllowlist = createToggleableAllowlist(
        new AtomicReference<>("[]"), loadedFetches, new FakeTicker());
    assertDenied(matchExtraRulePath(loadedAllowlist, runId),
        RuntimeValidationFailure.API_NOT_ALLOWED);
    Assert.assertEquals(1, loadedFetches.get());

    String[] services = {
        Constants.Service.APP_FABRIC_HTTP,
        Constants.Service.SECURE_STORE_SERVICE,
        " APPFABRIC ",
        "SECURE.STORE.SERVICE"
    };
    String[][] protectedCalls = {
        {"POST", "/v1/execute"},
        {"POST", "/v1/execute/grant"},
        {"GET", "/v3Internal/location/x"},
        {"GET", "/v3Internal/previews/p1"},
    };
    for (String svc : services) {
      for (String[] call : protectedCalls) {
        RuntimeCallbackAllowlist.MatchResult coldResult =
            coldAllowlist.match(call[1], svc, call[0], runId, emptyScopes);
        assertDenied(coldResult, RuntimeValidationFailure.API_NOT_ALLOWED);
        RuntimeCallbackAllowlist.MatchResult loadedResult =
            loadedAllowlist.match(call[1], svc, call[0], runId, emptyScopes);
        assertDenied(loadedResult, RuntimeValidationFailure.API_NOT_ALLOWED);
        Assert.assertEquals(loadedResult.getLogPath(), coldResult.getLogPath());
      }
    }
    Assert.assertEquals(0, coldFetches.get());
    Assert.assertEquals(1, loadedFetches.get());

    // Neighbouring unmatched paths (2-segment, 1-segment, and protected prefix on non-App-Fabric
    // service) still fetch and report unavailable on cold start
    assertAllowlistUnavailable(coldAllowlist.match(
        "/v1/other", Constants.Service.APP_FABRIC_HTTP, "GET", runId, emptyScopes));
    Assert.assertEquals(1, coldFetches.get());
    assertAllowlistUnavailable(coldAllowlist.match(
        "/v1", Constants.Service.APP_FABRIC_HTTP, "GET", runId, emptyScopes));
    assertAllowlistUnavailable(coldAllowlist.match(
        "/v1/other", Constants.Service.SECURE_STORE_SERVICE, "GET", runId, emptyScopes));
    assertAllowlistUnavailable(coldAllowlist.match(
        "/v1/execute/grant", "custom.service", "POST", runId, emptyScopes));

    // 2. Wire enforced cold start: protected paths and cross-app states -> 403 (no token-failure
    //    header), not forwarded, api_not_allowed metric incremented, 0 fetches
    AtomicInteger enforcedFetches = new AtomicInteger();
    RuntimeCallbackAllowlist enforcedAllowlist = createToggleableAllowlist(
        new AtomicReference<>(), enforcedFetches, new FakeTicker());
    try (ColdStartWireHarness harness = startColdStartHarness(
        "cold-start-protected-enforced", emptyScopes, enforcedAllowlist, true)) {
      assertWireStatusWithoutTokenFailureHeader(
          harness.hostPort + serviceUri(
              harness.runId, Constants.Service.APP_FABRIC_HTTP, "/v1/execute/grant"),
          "POST", "{}", HttpURLConnection.HTTP_FORBIDDEN);
      assertWireStatusWithoutTokenFailureHeader(
          harness.hostPort + serviceUri(
              harness.runId, Constants.Service.SECURE_STORE_SERVICE, "/v1/execute/grant"),
          "POST", "{}", HttpURLConnection.HTTP_FORBIDDEN);
      assertWireStatusWithoutTokenFailureHeader(
          harness.hostPort + serviceUri(
              harness.runId, Constants.Service.APP_FABRIC_HTTP,
              "/v3Internal/namespaces/default/apps/otherApp/states/k1"),
          "GET", null, HttpURLConnection.HTTP_FORBIDDEN);
      Assert.assertEquals(0, harness.scopedCalls.get());
      Assert.assertEquals(0, enforcedFetches.get());
      Assert.assertEquals(Long.valueOf(3L),
          harness.counters.get(RuntimeValidationFailure.API_NOT_ALLOWED.getMetricName()));
    }

    // 3. Wire report-only cold start: same requests forwarded (200), metrics incremented, 0 fetches
    AtomicInteger reportOnlyFetches = new AtomicInteger();
    RuntimeCallbackAllowlist reportOnlyAllowlist = createToggleableAllowlist(
        new AtomicReference<>(), reportOnlyFetches, new FakeTicker());
    try (ColdStartWireHarness harness = startColdStartHarness(
        "cold-start-protected-reportonly", emptyScopes, reportOnlyAllowlist, false)) {
      assertWireStatusWithoutTokenFailureHeader(
          harness.hostPort + serviceUri(
              harness.runId, Constants.Service.APP_FABRIC_HTTP, "/v1/execute/grant"),
          "POST", "{}", HttpURLConnection.HTTP_OK);
      assertWireStatusWithoutTokenFailureHeader(
          harness.hostPort + serviceUri(
              harness.runId, Constants.Service.SECURE_STORE_SERVICE, "/v1/execute/grant"),
          "POST", "{}", HttpURLConnection.HTTP_OK);
      assertWireStatusWithoutTokenFailureHeader(
          harness.hostPort + serviceUri(
              harness.runId, Constants.Service.APP_FABRIC_HTTP,
              "/v3Internal/namespaces/default/apps/otherApp/states/k1"),
          "GET", null, HttpURLConnection.HTTP_OK);
      Assert.assertEquals(3, harness.scopedCalls.get());
      Assert.assertEquals(0, reportOnlyFetches.get());
      Assert.assertEquals(Long.valueOf(3L),
          harness.counters.get(RuntimeValidationFailure.API_NOT_ALLOWED.getMetricName()));
    }
  }

  @Test
  public void testRoutingDeniesRuntimeWriteInEnforcedAndReportOnlyModes() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, TEMP_FOLDER.newFolder().getAbsolutePath());
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);

    Injector injector = createAppFabricInjector(cConf);
    TokenManager tokenManager = injector.getInstance(TokenManager.class);
    Services.startAndWait(tokenManager);
    try {
      StoreDefinition.ConfigStore.create(injector.getInstance(StructuredTableAdmin.class));
      ConfigStore configStore = injector.getInstance(ConfigStore.class);
      Codec<AccessToken> tokenCodec = injector.getInstance(
          Key.get(new TypeLiteral<Codec<AccessToken>>() { }));
      DiscoveryService discoveryService = injector.getInstance(DiscoveryService.class);
      DiscoveryServiceClient discoveryClient = injector.getInstance(DiscoveryServiceClient.class);

      RuntimeCallbackAllowlistHttpHandler allowlistHandler =
          injector.getInstance(RuntimeCallbackAllowlistHttpHandler.class);

      CommonNettyHttpServiceFactory httpServiceFactory =
          injector.getInstance(CommonNettyHttpServiceFactory.class);
      NettyHttpService appFabricService = httpServiceFactory.builder(
              Constants.Service.APP_FABRIC_HTTP, ChannelAuthenticationMode.STRICT)
          .setHost(InetAddress.getLocalHost().getCanonicalHostName())
          .setExceptionHandler(new HttpExceptionHandler())
          .setHttpHandlers(allowlistHandler)
          .build();
      appFabricService.start();
      Cancellable registration = discoveryService.register(
          URIScheme.createDiscoverable(Constants.Service.APP_FABRIC_HTTP, appFabricService));
      try {
        ProgramRunId runId = newRunId();
        String routeUri = String.format(
            "%s/runtime/namespaces/%s/apps/%s/versions/%s/%s/%s/runs/%s/services/%s"
                + "/v3/runtime/allowlist/extra",
            Constants.Gateway.INTERNAL_API_VERSION_3,
            runId.getNamespace(), runId.getApplication(), runId.getVersion(),
            runId.getType().getCategoryName(), runId.getProgram(), runId.getRun(),
            Constants.Service.APP_FABRIC_HTTP);

        RuntimeRequestValidator runtimeValidator = (id, req) ->
            ValidatedRuntimeRequest.runtimeToken(
                new ProgramRunInfo(ProgramRunStatus.RUNNING), runId, null);

        // 1. Enforced mode: denied at RuntimeServiceRoutingHandler with api_not_allowed
        Map<String, Long> enforcedCounters = new ConcurrentHashMap<>();
        CConfiguration enforcedConf = CConfiguration.copy(cConf);
        enforcedConf.setBoolean(Constants.RuntimeMonitor.RUNTIME_TOKEN_VALIDATION_ENABLED, true);
        RuntimeServiceRoutingHandler enforcedRouter = new RuntimeServiceRoutingHandler(
            discoveryClient,
            runtimeValidator,
            tokenManager,
            tokenCodec,
            new RuntimeCallbackAllowlist(enforcedConf),
            new RuntimeValidationReporter(enforcedConf, createCountingMetrics(enforcedCounters)));

        DefaultHttpRequest enforcedReq = new DefaultHttpRequest(
            HttpVersion.HTTP_1_1, HttpMethod.PUT, routeUri);
        HttpResponder enforcedResponder = Mockito.mock(HttpResponder.class);
        Assert.assertThrows(UnauthorizedException.class,
            () -> enforcedRouter.routeServiceWithBody(enforcedReq, enforcedResponder,
                runId.getNamespace(), runId.getApplication(), runId.getVersion(),
                runId.getType().getCategoryName(), runId.getProgram(), runId.getRun(),
                Constants.Service.APP_FABRIC_HTTP));
        Assert.assertEquals(Long.valueOf(1L),
            enforcedCounters.get(RuntimeValidationFailure.API_NOT_ALLOWED.getMetricName()));

        // 2. Report-only mode (RUNTIME token): forwarded with INTERNAL runtime token, rejected 403
        //    by RuntimeCallbackAllowlistHttpHandler
        Map<String, Long> reportCounters = new ConcurrentHashMap<>();
        CConfiguration reportConf = CConfiguration.copy(cConf);
        reportConf.setBoolean(Constants.RuntimeMonitor.RUNTIME_TOKEN_VALIDATION_ENABLED, false);
        RuntimeServiceRoutingHandler reportRouter = new RuntimeServiceRoutingHandler(
            discoveryClient,
            runtimeValidator,
            tokenManager,
            tokenCodec,
            new RuntimeCallbackAllowlist(reportConf),
            new RuntimeValidationReporter(reportConf, createCountingMetrics(reportCounters)));

        HttpResponseStatus reportStatus = sendPutThroughRouter(
            reportRouter, runId, routeUri, EXTRA_RULE_JSON, null, null);
        Assert.assertEquals(HttpResponseStatus.FORBIDDEN, reportStatus);
        Assert.assertEquals(Long.valueOf(1L),
            reportCounters.get(RuntimeValidationFailure.API_NOT_ALLOWED.getMetricName()));

        // 3. System-validated call with CDAP-UserId: runtime and a valid INTERNAL token:
        //    forwarded by router (re-signed as RUNTIME token), rejected 403 on App-Fabric
        RuntimeRequestValidator systemValidator = (id, req) ->
            ValidatedRuntimeRequest.system(new ProgramRunInfo(ProgramRunStatus.RUNNING));
        RuntimeServiceRoutingHandler systemRouter = new RuntimeServiceRoutingHandler(
            discoveryClient,
            systemValidator,
            tokenManager,
            tokenCodec,
            new RuntimeCallbackAllowlist(enforcedConf),
            new RuntimeValidationReporter(enforcedConf, new NoOpMetricsCollectionService()));

        long now = System.currentTimeMillis();
        AccessToken systemInternal = tokenManager.signIdentifier(new UserIdentity(
            Constants.Security.Authentication.RUNTIME_IDENTITY,
            UserIdentity.IdentifierType.INTERNAL, Collections.emptyList(),
            now, now + TimeUnit.MINUTES.toMillis(5)));
        String systemAuthHeader = Credential.CREDENTIAL_TYPE_INTERNAL + " "
            + Base64.getEncoder().encodeToString(tokenCodec.encode(systemInternal));

        HttpResponseStatus systemStatus = sendPutThroughRouter(
            systemRouter, runId, routeUri, EXTRA_RULE_JSON,
            Constants.Security.Authentication.RUNTIME_IDENTITY, systemAuthHeader);
        Assert.assertEquals(HttpResponseStatus.FORBIDDEN, systemStatus);

        // Verify nothing was persisted to ConfigStore
        Assert.assertTrue(configStore.list(
            NamespaceId.SYSTEM.getNamespace(), ALLOWLIST_CONFIG_TYPE).isEmpty());
      } finally {
        registration.cancel();
        appFabricService.stop();
      }
    } finally {
      Services.stopAndWait(tokenManager);
    }
  }

  @Test
  public void testBackgroundRefreshReturnsStaleSnapshotUntilTaskCompletes() {
    FakeTicker ticker = new FakeTicker();
    Queue<Runnable> tasks = new ArrayDeque<>();
    AtomicInteger fetchCount = new AtomicInteger();
    AtomicReference<String> responseRef = new AtomicReference<>("[]");
    RuntimeCallbackAllowlist allowlist = createQueuedAllowlist(
        responseRef, fetchCount, ticker, tasks::add, Mockito.mock(Logger.class));
    ProgramRunId runId = newRunId();

    // First load runs synchronously on calling thread
    assertDenied(matchExtraRulePath(allowlist, runId), RuntimeValidationFailure.API_NOT_ALLOWED);
    Assert.assertEquals(1, fetchCount.get());
    Assert.assertTrue(tasks.isEmpty());

    // Admin adds extra rule; advance to soft TTL (60 s)
    responseRef.set(EXTRA_RULE_JSON);
    ticker.advanceMillis(RuntimeCallbackAllowlist.REFRESH_INTERVAL_MS);

    // Calling thread returns immediately with old snapshot without fetching; 1 task queued
    assertDenied(matchExtraRulePath(allowlist, runId), RuntimeValidationFailure.API_NOT_ALLOWED);
    Assert.assertEquals(1, fetchCount.get());
    Assert.assertEquals(1, tasks.size());

    // Running the queued background task performs the fetch and publishes new rules
    tasks.remove().run();
    Assert.assertEquals(2, fetchCount.get());
    Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
    Assert.assertEquals(2, fetchCount.get());
  }

  @Test
  public void testBackgroundRefreshSingleFlight() {
    FakeTicker ticker = new FakeTicker();
    Queue<Runnable> tasks = new ArrayDeque<>();
    AtomicInteger fetchCount = new AtomicInteger();
    AtomicReference<String> responseRef = new AtomicReference<>("[]");
    RuntimeCallbackAllowlist allowlist = createQueuedAllowlist(
        responseRef, fetchCount, ticker, tasks::add, Mockito.mock(Logger.class));
    ProgramRunId runId = newRunId();

    assertDenied(matchExtraRulePath(allowlist, runId), RuntimeValidationFailure.API_NOT_ALLOWED);
    Assert.assertEquals(1, fetchCount.get());

    responseRef.set(EXTRA_RULE_JSON);
    ticker.advanceMillis(RuntimeCallbackAllowlist.REFRESH_INTERVAL_MS);

    // Multiple callbacks while reload is pending enqueue only one task and cause zero extra fetches
    for (int i = 0; i < 5; i++) {
      assertDenied(matchExtraRulePath(allowlist, runId), RuntimeValidationFailure.API_NOT_ALLOWED);
    }
    Assert.assertEquals(1, tasks.size());
    Assert.assertEquals(1, fetchCount.get());

    tasks.remove().run();
    Assert.assertEquals(2, fetchCount.get());
    Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
  }

  @Test
  public void testBackgroundRefreshFailureRetainsRulesAndRetriesAfterRefreshInterval() {
    FakeTicker ticker = new FakeTicker();
    Queue<Runnable> tasks = new ArrayDeque<>();
    AtomicInteger fetchCount = new AtomicInteger();
    AtomicReference<String> responseRef = new AtomicReference<>(EXTRA_RULE_JSON);
    Logger logger = Mockito.mock(Logger.class);
    RuntimeCallbackAllowlist allowlist = createQueuedAllowlist(
        responseRef, fetchCount, ticker, tasks::add, logger);
    ProgramRunId runId = newRunId();

    Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
    Assert.assertEquals(1, fetchCount.get());

    // Fail background reload at 60 s
    responseRef.set(null);
    ticker.advanceMillis(RuntimeCallbackAllowlist.REFRESH_INTERVAL_MS);
    Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
    Assert.assertEquals(1, tasks.size());
    tasks.remove().run();
    Assert.assertEquals(2, fetchCount.get());
    Mockito.verify(logger, Mockito.times(1)).error(
        Mockito.anyString(),
        Mockito.eq(RuntimeCallbackAllowlist.EXTRA_RULES_SOURCE),
        Mockito.any(Throwable.class));

    // Last good rules stay; no retry at 59,999 ms
    responseRef.set("[]");
    ticker.advanceMillis(RuntimeCallbackAllowlist.REFRESH_INTERVAL_MS - 1);
    Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
    Assert.assertTrue(tasks.isEmpty());
    Assert.assertEquals(2, fetchCount.get());

    // At 60,000 ms after failed attempt, next background reload is queued and succeeds
    ticker.advanceMillis(1);
    Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
    Assert.assertEquals(1, tasks.size());
    tasks.remove().run();
    Assert.assertEquals(3, fetchCount.get());
    assertDenied(matchExtraRulePath(allowlist, runId), RuntimeValidationFailure.API_NOT_ALLOWED);
  }

  @Test
  public void testBackgroundRefreshRecoversAfterUnexpectedErrorAndRejectedExecution() {
    FakeTicker ticker = new FakeTicker();
    Queue<Runnable> tasks = new ArrayDeque<>();
    AtomicInteger fetchCount = new AtomicInteger();
    AtomicBoolean throwError = new AtomicBoolean(false);
    AtomicBoolean rejectSubmissions = new AtomicBoolean(false);
    AtomicReference<String> responseRef = new AtomicReference<>(EXTRA_RULE_JSON);
    Logger logger = Mockito.mock(Logger.class);
    Executor executor = task -> {
      if (rejectSubmissions.get()) {
        throw new RejectedExecutionException("executor saturated");
      }
      tasks.add(task);
    };
    RuntimeCallbackAllowlist allowlist = new RuntimeCallbackAllowlist(
        CConfiguration.create(),
        () -> {
          fetchCount.incrementAndGet();
          if (throwError.get()) {
            throw new AssertionError("boom");
          }
          return responseRef.get();
        },
        ticker, executor, logger);
    ProgramRunId runId = newRunId();

    Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
    Assert.assertEquals(1, fetchCount.get());

    // 1. RejectedExecutionException never fails match() and resets refreshInFlight
    rejectSubmissions.set(true);
    ticker.advanceMillis(RuntimeCallbackAllowlist.REFRESH_INTERVAL_MS);
    Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
    Assert.assertTrue(tasks.isEmpty());
    Mockito.verify(logger, Mockito.times(1)).error(
        Mockito.anyString(),
        Mockito.eq(RuntimeCallbackAllowlist.EXTRA_RULES_SOURCE),
        Mockito.any(RejectedExecutionException.class));

    // 2. Next attempt queues normally and throws unexpected AssertionError inside worker task
    rejectSubmissions.set(false);
    throwError.set(true);
    Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
    Assert.assertEquals(1, tasks.size());
    Runnable failingTask = tasks.remove();
    Assert.assertThrows(AssertionError.class, failingTask::run);
    Assert.assertEquals(2, fetchCount.get());
    Mockito.verify(logger, Mockito.times(1)).error(
        Mockito.anyString(),
        Mockito.eq(RuntimeCallbackAllowlist.EXTRA_RULES_SOURCE),
        Mockito.any(AssertionError.class));

    // 3. Backoff prevents immediate retry/thread-churn storm after Error
    throwError.set(false);
    responseRef.set("[]");
    Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
    Assert.assertTrue(tasks.isEmpty());
    ticker.advanceMillis(RuntimeCallbackAllowlist.REFRESH_INTERVAL_MS - 1);
    Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
    Assert.assertTrue(tasks.isEmpty());

    // 4. After REFRESH_INTERVAL_MS (within [60 s, 120 s) of backed-off timestamp), reload queues
    //    on the background executor (proving refreshInFlight was reset) and succeeds
    ticker.advanceMillis(1);
    Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
    Assert.assertEquals(1, tasks.size());
    tasks.remove().run();
    Assert.assertEquals(3, fetchCount.get());
    assertDenied(matchExtraRulePath(allowlist, runId), RuntimeValidationFailure.API_NOT_ALLOWED);
  }

  @Test
  public void testBackgroundRefreshRecoversAfterErrorOnExecutorSubmit() {
    FakeTicker ticker = new FakeTicker();
    Queue<Runnable> tasks = new ArrayDeque<>();
    AtomicInteger fetchCount = new AtomicInteger();
    AtomicBoolean throwOomOnSubmit = new AtomicBoolean(false);
    AtomicReference<String> responseRef = new AtomicReference<>(EXTRA_RULE_JSON);
    Executor executor = task -> {
      if (throwOomOnSubmit.get()) {
        throw new OutOfMemoryError("simulated submit OOM");
      }
      tasks.add(task);
    };
    RuntimeCallbackAllowlist allowlist = createQueuedAllowlist(
        responseRef, fetchCount, ticker, executor, Mockito.mock(Logger.class));
    ProgramRunId runId = newRunId();

    Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
    Assert.assertEquals(1, fetchCount.get());

    // Error from executor.execute propagates to caller and resets refreshInFlight
    throwOomOnSubmit.set(true);
    responseRef.set("[]");
    ticker.advanceMillis(RuntimeCallbackAllowlist.REFRESH_INTERVAL_MS);
    Assert.assertThrows(OutOfMemoryError.class, () -> matchExtraRulePath(allowlist, runId));
    Assert.assertTrue(tasks.isEmpty());
    Assert.assertEquals(1, fetchCount.get());

    // Next stale match queues exactly one reload and applies the updated rules once run
    throwOomOnSubmit.set(false);
    Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
    Assert.assertEquals(1, tasks.size());
    tasks.remove().run();
    Assert.assertEquals(2, fetchCount.get());
    assertDenied(matchExtraRulePath(allowlist, runId), RuntimeValidationFailure.API_NOT_ALLOWED);
  }

  @Test
  public void testHardMaximumAgeReloadsSynchronouslyWithoutBackgroundExecutor() {
    FakeTicker ticker = new FakeTicker();
    Queue<Runnable> tasks = new ArrayDeque<>();
    AtomicInteger fetchCount = new AtomicInteger();
    AtomicReference<String> responseRef = new AtomicReference<>(EXTRA_RULE_JSON);
    RuntimeCallbackAllowlist allowlist = createQueuedAllowlist(
        responseRef, fetchCount, ticker, tasks::add, Mockito.mock(Logger.class));
    ProgramRunId runId = newRunId();

    Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
    Assert.assertEquals(1, fetchCount.get());

    // Quiet period >= HARD_MAX_AGE_MS (120 s) after rule removal: synchronous reload
    responseRef.set("[]");
    ticker.advanceMillis(RuntimeCallbackAllowlist.HARD_MAX_AGE_MS);
    assertDenied(matchExtraRulePath(allowlist, runId), RuntimeValidationFailure.API_NOT_ALLOWED);
    Assert.assertEquals(2, fetchCount.get());
    Assert.assertTrue("Background executor must not be used past hard maximum age",
        tasks.isEmpty());
  }

  @Test
  public void testRemovedRuleAllowedWhileStaleWithinSoftWindowThenDenied() {
    FakeTicker ticker = new FakeTicker();
    Queue<Runnable> tasks = new ArrayDeque<>();
    AtomicInteger fetchCount = new AtomicInteger();
    AtomicReference<String> responseRef = new AtomicReference<>(EXTRA_RULE_JSON);
    RuntimeCallbackAllowlist allowlist = createQueuedAllowlist(
        responseRef, fetchCount, ticker, tasks::add, Mockito.mock(Logger.class));
    ProgramRunId runId = newRunId();

    Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());

    // Admin removes rule; callback at upper soft boundary (HARD_MAX_AGE_MS - 1) still
    // returns old rule and queues background reload instead of blocking synchronously
    responseRef.set("[]");
    ticker.advanceMillis(RuntimeCallbackAllowlist.HARD_MAX_AGE_MS - 1);
    Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
    Assert.assertEquals(1, fetchCount.get());
    Assert.assertEquals(1, tasks.size());

    // Once background reload runs, the removed rule is denied
    tasks.remove().run();
    Assert.assertEquals(2, fetchCount.get());
    assertDenied(matchExtraRulePath(allowlist, runId), RuntimeValidationFailure.API_NOT_ALLOWED);
  }

  @Test
  public void testBackgroundRefreshClearsSecurityRequestContextOnDaemonThread() throws Exception {
    FakeTicker ticker = new FakeTicker();
    CountDownLatch backgroundFetchDone = new CountDownLatch(1);
    AtomicInteger fetchCount = new AtomicInteger();
    AtomicReference<String> observedUserId = new AtomicReference<>("unset");
    AtomicReference<Credential> observedCredential = new AtomicReference<>(
        new Credential("unset", Credential.CredentialType.INTERNAL));
    AtomicReference<String> observedThreadName = new AtomicReference<>();
    AtomicBoolean observedDaemon = new AtomicBoolean(false);

    ExecutorService defaultExecutor = RuntimeCallbackAllowlist.createDefaultRefreshExecutor();
    try {
      RuntimeCallbackAllowlist allowlist = new RuntimeCallbackAllowlist(
          CConfiguration.create(),
          () -> {
            int n = fetchCount.incrementAndGet();
            if (n == 2) {
              observedUserId.set(SecurityRequestContext.getUserId());
              observedCredential.set(SecurityRequestContext.getUserCredential());
              observedThreadName.set(Thread.currentThread().getName());
              observedDaemon.set(Thread.currentThread().isDaemon());
              backgroundFetchDone.countDown();
            }
            return EXTRA_RULE_JSON;
          },
          ticker, defaultExecutor, Mockito.mock(Logger.class));
      ProgramRunId runId = newRunId();

      // Cold start runs synchronously on calling thread; no background thread spawned yet
      Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
      Assert.assertEquals(1, fetchCount.get());

      // Populate SecurityRequestContext on calling thread before spawning the daemon thread
      ticker.advanceMillis(RuntimeCallbackAllowlist.REFRESH_INTERVAL_MS);
      Credential callerCred = new Credential("caller-secret", Credential.CredentialType.INTERNAL);
      SecurityRequestContext.reset();
      SecurityRequestContext.setUserId(Constants.Security.Authentication.RUNTIME_IDENTITY);
      SecurityRequestContext.setUserCredential(callerCred);
      try {
        Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
        Assert.assertTrue("Timed out waiting for background refresh",
            backgroundFetchDone.await(10, TimeUnit.SECONDS));
        // Caller thread context must be preserved
        Assert.assertEquals(Constants.Security.Authentication.RUNTIME_IDENTITY,
            SecurityRequestContext.getUserId());
        Assert.assertEquals(callerCred, SecurityRequestContext.getUserCredential());
      } finally {
        SecurityRequestContext.reset();
      }

      Assert.assertNull(observedUserId.get());
      Assert.assertNull(observedCredential.get());
      Assert.assertTrue(observedDaemon.get());
      Assert.assertNotNull(observedThreadName.get());
      Assert.assertTrue("Unexpected thread name: " + observedThreadName.get(),
          observedThreadName.get().startsWith("runtime-callback-allowlist-refresh-"));
    } finally {
      defaultExecutor.shutdownNow();
      Assert.assertTrue(defaultExecutor.awaitTermination(10, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testDeeplyNestedJsonOnReloadKeepsLastGoodRules() {
    FakeTicker ticker = new FakeTicker();
    Queue<Runnable> tasks = new ArrayDeque<>();
    AtomicInteger fetchCount = new AtomicInteger();
    AtomicReference<String> responseRef = new AtomicReference<>(EXTRA_RULE_JSON);
    Logger logger = Mockito.mock(Logger.class);
    RuntimeCallbackAllowlist allowlist = createQueuedAllowlist(
        responseRef, fetchCount, ticker, tasks::add, logger);
    ProgramRunId runId = newRunId();

    Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
    Assert.assertEquals(1, fetchCount.get());

    // Deeply nested JSON (depth 10,000 -> 20,000 bytes)
    responseRef.set(deeplyNestedJsonArray(10_000));
    ticker.advanceMillis(RuntimeCallbackAllowlist.REFRESH_INTERVAL_MS);
    Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
    Assert.assertEquals(1, tasks.size());
    tasks.remove().run();
    Assert.assertEquals(2, fetchCount.get());

    // Treated as failed reload: last good extra rules stay active and error is logged
    Assert.assertTrue(matchExtraRulePath(allowlist, runId).isAllowed());
    ArgumentCaptor<Throwable> errorCaptor = ArgumentCaptor.forClass(Throwable.class);
    Mockito.verify(logger, Mockito.times(1)).error(
        Mockito.anyString(),
        Mockito.eq(RuntimeCallbackAllowlist.EXTRA_RULES_SOURCE),
        errorCaptor.capture());
    Throwable logged = errorCaptor.getValue();
    Assert.assertTrue("Expected IllegalArgumentException, got: " + logged,
        logged instanceof IllegalArgumentException);
    Assert.assertNotNull(logged.getMessage());
  }

  @Test
  public void testStackOverflowWhileParsingMapsToIllegalArgument() throws Exception {
    String deeplyNested = deeplyNestedJsonArray(100_000);
    AtomicReference<Throwable> thrown = new AtomicReference<>();
    Thread parser = new Thread(null, () -> {
      try {
        RuntimeCallbackAllowlist.validateAndNormalizeRulesJson(deeplyNested);
      } catch (Throwable t) {
        thrown.set(t);
      }
    }, "small-stack-parser", 256 * 1024L);
    parser.start();
    parser.join(TimeUnit.SECONDS.toMillis(30));
    Assert.assertFalse(parser.isAlive());
    Throwable actual = thrown.get();
    Assert.assertTrue("Expected IllegalArgumentException, got: " + actual,
        actual instanceof IllegalArgumentException);
    Assert.assertNotNull(actual.getMessage());
    Assert.assertTrue("Expected Invalid JSON error, got: " + actual.getMessage(),
        actual.getMessage().contains("Invalid JSON in runtime callback allowlist"));
  }

  private static String deeplyNestedJsonArray(int depth) {
    StringBuilder sb = new StringBuilder(depth * 2);
    for (int i = 0; i < depth; i++) {
      sb.append('[');
    }
    for (int i = 0; i < depth; i++) {
      sb.append(']');
    }
    return sb.toString();
  }

  private static RuntimeCallbackAllowlist createQueuedAllowlist(
      AtomicReference<String> responseRef, AtomicInteger fetchCount, FakeTicker ticker,
      Executor executor, Logger logger) {
    return new RuntimeCallbackAllowlist(
        CConfiguration.create(),
        () -> {
          fetchCount.incrementAndGet();
          String json = responseRef.get();
          if (json == null) {
            throw new IOException("app-fabric unavailable");
          }
          return json;
        },
        ticker, executor, logger);
  }

  private static RuntimeCallbackAllowlist createToggleableAllowlist(
      AtomicReference<String> responseRef, AtomicInteger fetchCount, FakeTicker ticker) {
    return createQueuedAllowlist(
        responseRef, fetchCount, ticker, Runnable::run, Mockito.mock(Logger.class));
  }

  private static void assertAllowlistUnavailable(RuntimeCallbackAllowlist.MatchResult result) {
    Assert.assertFalse(result.isAllowed());
    Assert.assertTrue(result.isAllowlistUnavailable());
    Assert.assertNull(result.getFailure());
  }

  private static void assertDenied(RuntimeCallbackAllowlist.MatchResult result,
      RuntimeValidationFailure expectedFailure) {
    Assert.assertFalse(result.isAllowed());
    Assert.assertFalse(result.isAllowlistUnavailable());
    Assert.assertEquals(expectedFailure, result.getFailure());
  }

  private static ColdStartWireHarness startColdStartHarness(String name, RuntimeScopes scopes,
      RuntimeCallbackAllowlist allowlist, boolean enforcing) throws Exception {
    Injector discoveryInjector = Guice.createInjector(new InMemoryDiscoveryModule());
    ProgramRunId runId = NamespaceId.DEFAULT.app("app").workflow("wf").run(RunIds.generate());
    RuntimeRequestValidator validator = (id, req) -> ValidatedRuntimeRequest.runtimeToken(
        new ProgramRunInfo(ProgramRunStatus.RUNNING), runId, scopes);
    AtomicInteger scopedCalls = new AtomicInteger();
    AtomicReference<Map<String, String>> capturedHeaders = new AtomicReference<>();
    AtomicReference<String> capturedBody = new AtomicReference<>();
    NettyHttpService downstream = NettyHttpService.builder(name + "-downstream")
        .setHost(InetAddress.getLocalHost().getCanonicalHostName())
        .setHttpHandlers(
            new RuntimeServiceRoutingTest.ScopedServiceCaptureHandler(scopedCalls),
            new RuntimeServiceRoutingTest.DatasetCaptureHandler(
                scopedCalls, capturedBody, capturedHeaders),
            new RuntimeServiceRoutingTest.HeaderCaptureHandler(capturedHeaders, capturedBody),
            new AppFabricProbeCaptureHandler(scopedCalls))
        .build();
    downstream.start();
    DiscoveryService discovery = discoveryInjector.getInstance(DiscoveryService.class);
    Cancellable appFabricReg = discovery.register(
        URIScheme.createDiscoverable(Constants.Service.APP_FABRIC_HTTP, downstream));
    Cancellable secretReg = discovery.register(
        URIScheme.createDiscoverable(Constants.Service.SECURE_STORE_SERVICE, downstream));
    Cancellable studioReg = discovery.register(
        URIScheme.createDiscoverable(STUDIO_SERVICE, downstream));
    Cancellable customReg = discovery.register(
        URIScheme.createDiscoverable("custom.service", downstream));
    Cancellable datasetReg = discovery.register(
        URIScheme.createDiscoverable(Constants.Service.DATASET_MANAGER, downstream));
    Cancellable metadataReg = discovery.register(
        URIScheme.createDiscoverable(Constants.Service.METADATA_SERVICE, downstream));
    Cancellable metricsReg = discovery.register(
        URIScheme.createDiscoverable(Constants.Service.METRICS, downstream));

    CConfiguration reporterConf = CConfiguration.create();
    reporterConf.setBoolean(Constants.RuntimeMonitor.RUNTIME_TOKEN_VALIDATION_ENABLED, enforcing);
    Map<String, Long> counters = new ConcurrentHashMap<>();
    Logger reporterLogger = Mockito.mock(Logger.class);
    RuntimeValidationReporter reporter = new RuntimeValidationReporter(
        reporterConf, createCountingMetrics(counters), reporterLogger, TimeProvider.SYSTEM_TIME);
    RuntimeServiceRoutingHandler routingHandler = new RuntimeServiceRoutingHandler(
        discoveryInjector.getInstance(DiscoveryServiceClient.class),
        validator,
        headerSetter -> headerSetter.accept(Constants.Security.Headers.RUNTIME_TOKEN,
            "CDAP-Internal exchanged"),
        allowlist,
        reporter);
    NettyHttpService routingServer = NettyHttpService.builder(name + "-wire")
        .setHost(InetAddress.getLocalHost().getCanonicalHostName())
        .setHttpHandlers(routingHandler)
        .setExceptionHandler(new RuntimeServer.RuntimeHttpExceptionHandler())
        .build();
    try {
      routingServer.start();
    } catch (Exception e) {
      metricsReg.cancel();
      metadataReg.cancel();
      datasetReg.cancel();
      customReg.cancel();
      studioReg.cancel();
      secretReg.cancel();
      appFabricReg.cancel();
      downstream.stop();
      throw e;
    }
    return new ColdStartWireHarness(runId, downstream, routingServer,
        ImmutableList.of(metricsReg, metadataReg, datasetReg, customReg, studioReg, secretReg,
            appFabricReg),
        scopedCalls, capturedHeaders, capturedBody, counters, reporterLogger);
  }

  private static String serviceUri(ProgramRunId runId, String service, String servicePath) {
    return String.format(
        "%s/runtime/namespaces/%s/apps/%s/versions/%s/%s/%s/runs/%s/services/%s%s",
        Constants.Gateway.INTERNAL_API_VERSION_3,
        runId.getNamespace(), runId.getApplication(), runId.getVersion(),
        runId.getType().getCategoryName(), runId.getProgram(), runId.getRun(),
        service, servicePath);
  }

  private static ProgramRunId newRunId() {
    return new NamespaceId("runns").app("myApp", "1.0").workflow("wf").run(RunIds.generate());
  }

  private static RuntimeCallbackAllowlist.MatchResult matchExtraRulePath(
      RuntimeCallbackAllowlist allowlist, ProgramRunId runId) {
    return allowlist.match("/v3/namespaces/" + runId.getNamespace() + "/items/a",
        "custom.service", "GET", runId, null);
  }

  private static void assertWireStatusWithoutTokenFailureHeader(String url, String method,
      @Nullable String body, int expectedStatus) throws IOException {
    HttpURLConnection conn = (HttpURLConnection) new URL(url).openConnection();
    try {
      conn.setRequestMethod(method);
      if (body != null) {
        conn.setDoOutput(true);
        try (OutputStream os = conn.getOutputStream()) {
          os.write(body.getBytes(StandardCharsets.UTF_8));
        }
      }
      Assert.assertEquals("Unexpected status for " + method + " " + url,
          expectedStatus, conn.getResponseCode());
      Assert.assertNull("Response must omit X-CDAP-Runtime-Token-Failure for " + url,
          conn.getHeaderField(Constants.Security.Headers.RUNTIME_TOKEN_FAILURE));
    } finally {
      conn.disconnect();
    }
  }

  private static ImmutableList<String> unscopedCallbackUris(ProgramRunId runId) {
    return ImmutableList.of(
        serviceUri(runId, Constants.Service.SECURE_STORE_SERVICE,
            "/v3/namespaces/default/securekeys/unscoped-secret"),
        serviceUri(runId, STUDIO_SERVICE,
            "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/default"
                + "/connections/unscoped-conn"),
        serviceUri(runId, STUDIO_SERVICE,
            "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/github"
                + "/credential/unscoped-cred"));
  }

  private static void putExtraRules(ConfigStore configStore, String rulesJson) {
    configStore.createOrUpdate(NamespaceId.SYSTEM.getNamespace(), ALLOWLIST_CONFIG_TYPE,
        new Config("extra", Collections.singletonMap("rules", rulesJson)));
  }

  private static HttpResponseStatus sendPutThroughRouter(RuntimeServiceRoutingHandler router,
      ProgramRunId runId, String routeUri, String body, @Nullable String userIdHeader,
      @Nullable String runtimeTokenHeader) throws Exception {
    DefaultHttpRequest req = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.PUT, routeUri);
    byte[] bodyBytes = body.getBytes(StandardCharsets.UTF_8);
    req.headers().set("Content-Type", "application/json");
    req.headers().set("Content-Length", bodyBytes.length);
    if (userIdHeader != null) {
      req.headers().set(Constants.Security.Headers.USER_ID, userIdHeader);
    }
    if (runtimeTokenHeader != null) {
      req.headers().set(Constants.Security.Headers.RUNTIME_TOKEN, runtimeTokenHeader);
    }

    AtomicReference<HttpResponseStatus> statusRef = new AtomicReference<>();
    Answer<Void> captureStatus = inv -> {
      statusRef.set(inv.getArgument(0));
      return null;
    };
    HttpResponder responder = Mockito.mock(HttpResponder.class);
    Mockito.doAnswer(captureStatus).when(responder).sendContent(
        Mockito.any(HttpResponseStatus.class), Mockito.any(BodyProducer.class), Mockito.any());
    Mockito.doAnswer(captureStatus).when(responder).sendContent(
        Mockito.any(HttpResponseStatus.class), Mockito.any(ByteBuf.class), Mockito.any());
    Mockito.doAnswer(captureStatus).when(responder).sendStatus(Mockito.any());
    Mockito.doAnswer(captureStatus).when(responder).sendString(Mockito.any(), Mockito.anyString());

    BodyConsumer consumer = router.routeServiceWithBody(req, responder,
        runId.getNamespace(), runId.getApplication(), runId.getVersion(),
        runId.getType().getCategoryName(), runId.getProgram(), runId.getRun(),
        Constants.Service.APP_FABRIC_HTTP);
    Assert.assertNotNull(consumer);
    consumer.chunk(Unpooled.wrappedBuffer(bodyBytes), responder);
    consumer.finished(responder);
    return statusRef.get();
  }

  private static Injector createAppFabricInjector(CConfiguration cConf) {
    AccessControllerInstantiator instantiator = Mockito.mock(AccessControllerInstantiator.class);
    Mockito.when(instantiator.get()).thenReturn(Mockito.mock(AccessControllerSpi.class));
    return Guice.createInjector(
        new ConfigModule(cConf),
        new IOModule(),
        RemoteAuthenticatorModules.getNoOpModule(),
        new LocalLocationModule(),
        new InMemoryDiscoveryModule(),
        new SystemDatasetRuntimeModule().getInMemoryModules(),
        new DataSetsModules().getInMemoryModules(),
        new NamespaceAdminTestModule(),
        new StorageModule(),
        new ConfigStoreModule(),
        new NoOpAuditLogModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new HttpServerSecurityModule(HttpServerSecurityModule.Profile.STRICT),
        new VerifiedPrincipalResolverModule(),
        new UserCredentialAeadEncryptionModule(),
        new AuthenticationContextModules().getMasterModule(),
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(MetricsCollectionService.class).to(NoOpMetricsCollectionService.class);
            bind(TransactionSystemClient.class).to(ConstantTransactionSystemClient.class);
            bind(AccessControllerInstantiator.class).toInstance(instantiator);
            bind(Key.get(AccessEnforcer.class,
                Names.named(DefaultAccessEnforcer.INTERNAL_ACCESS_ENFORCER)))
                .to(InternalAccessEnforcer.class);
            bind(AccessEnforcer.class).to(DefaultAccessEnforcer.class);
          }
        });
  }

  private static MetricsCollectionService createCountingMetrics(Map<String, Long> counters) {
    return new NoOpMetricsCollectionService() {
      @Override
      public MetricsContext getContext(Map<String, String> tags) {
        return new MetricsContext() {
          @Override
          public void increment(String metricName, long value) {
            counters.merge(metricName, value, Long::sum);
          }

          @Override
          public void gauge(String metricName, long value) {
          }

          @Override
          public void event(String metricName, long value) {
          }

          @Override
          public MetricsContext childContext(Map<String, String> childTags) {
            return this;
          }

          @Override
          public MetricsContext childContext(String tagName, String tagValue) {
            return this;
          }

          @Override
          public Map<String, String> getTags() {
            return tags;
          }
        };
      }
    };
  }

  /**
   * Public HTTP handler wrapping {@link RuntimeCallbackAllowlistHttpHandlerInternal} so
   * NettyHttpService can reflectively dispatch requests while tests inspect headers and inject
   * HTTP failures.
   */
  public static final class InterceptingInternalAllowlistHandler extends AbstractHttpHandler {

    private final RuntimeCallbackAllowlistHttpHandlerInternal delegate;
    private final AccessTokenCodec tokenCodec;
    private final AtomicInteger failStatus;
    private final AtomicReference<String> failBody;
    private final AtomicReference<String> observedUserId;
    private final AtomicReference<String> observedTokenUser;

    InterceptingInternalAllowlistHandler(RuntimeCallbackAllowlistHttpHandlerInternal delegate,
        AccessTokenCodec tokenCodec, AtomicInteger failStatus,
        AtomicReference<String> failBody,
        AtomicReference<String> observedUserId, AtomicReference<String> observedTokenUser) {
      this.delegate = delegate;
      this.tokenCodec = tokenCodec;
      this.failStatus = failStatus;
      this.failBody = failBody;
      this.observedUserId = observedUserId;
      this.observedTokenUser = observedTokenUser;
    }

    @GET
    @Path(Constants.Gateway.INTERNAL_API_VERSION_3 + "/runtime/allowlist/extra")
    public void getExtra(HttpRequest request, HttpResponder responder) throws Exception {
      observedUserId.set(request.headers().get(Constants.Security.Headers.USER_ID));
      String auth = request.headers().get(Constants.Security.Headers.RUNTIME_TOKEN);
      if (auth != null && auth.startsWith(Credential.CREDENTIAL_TYPE_INTERNAL + " ")) {
        String encoded = auth.substring((Credential.CREDENTIAL_TYPE_INTERNAL + " ").length());
        AccessToken decoded = tokenCodec.decode(Base64.getDecoder().decode(encoded));
        observedTokenUser.set(decoded.getIdentifier().getUsername());
      }
      int status = failStatus.get();
      if (status != 0) {
        responder.sendString(HttpResponseStatus.valueOf(status), failBody.get());
        return;
      }
      delegate.getExtraRules(request, responder);
    }
  }

  public static final class AppFabricProbeCaptureHandler extends AbstractHttpHandler {

    private final AtomicInteger calls;

    private AppFabricProbeCaptureHandler(AtomicInteger calls) {
      this.calls = calls;
    }

    @POST
    @Path("/v1/execute/grant")
    public void executeGrant(HttpRequest request, HttpResponder responder) {
      calls.incrementAndGet();
      responder.sendString(HttpResponseStatus.OK, "ok");
    }

    @GET
    @Path("/v3Internal/namespaces/{namespace}/apps/{app}/states/{key}")
    public void getAppState(HttpRequest request, HttpResponder responder) {
      calls.incrementAndGet();
      responder.sendString(HttpResponseStatus.OK, "ok");
    }
  }

  private static final class ColdStartWireHarness implements Closeable {

    private final ProgramRunId runId;
    private final NettyHttpService downstream;
    private final NettyHttpService routingServer;
    private final ImmutableList<Cancellable> registrations;
    private final AtomicInteger scopedCalls;
    private final AtomicReference<Map<String, String>> capturedHeaders;
    private final AtomicReference<String> capturedBody;
    private final Map<String, Long> counters;
    private final Logger reporterLogger;
    private final String hostPort;

    private ColdStartWireHarness(ProgramRunId runId, NettyHttpService downstream,
        NettyHttpService routingServer, ImmutableList<Cancellable> registrations,
        AtomicInteger scopedCalls, AtomicReference<Map<String, String>> capturedHeaders,
        AtomicReference<String> capturedBody, Map<String, Long> counters, Logger reporterLogger) {
      this.runId = runId;
      this.downstream = downstream;
      this.routingServer = routingServer;
      this.registrations = registrations;
      this.scopedCalls = scopedCalls;
      this.capturedHeaders = capturedHeaders;
      this.capturedBody = capturedBody;
      this.counters = counters;
      this.reporterLogger = reporterLogger;
      this.hostPort = "http://" + routingServer.getBindAddress().getHostName() + ":"
          + routingServer.getBindAddress().getPort();
    }

    @Override
    public void close() throws IOException {
      IOException failure = null;
      try {
        routingServer.stop();
      } catch (Exception e) {
        if (e instanceof InterruptedException) {
          Thread.currentThread().interrupt();
        }
        failure = new IOException("Failed to stop routing server", e);
      } finally {
        for (Cancellable reg : registrations) {
          reg.cancel();
        }
        try {
          downstream.stop();
        } catch (Exception e) {
          if (e instanceof InterruptedException) {
            Thread.currentThread().interrupt();
          }
          if (failure != null) {
            failure.addSuppressed(e);
          } else {
            failure = new IOException("Failed to stop downstream server", e);
          }
        }
      }
      if (failure != null) {
        throw failure;
      }
    }
  }

  private static final class FakeTicker extends Ticker {

    private final AtomicLong nanos = new AtomicLong();

    @Override
    public long read() {
      return nanos.get();
    }

    private void advanceMillis(long millis) {
      nanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(millis));
    }
  }
}
