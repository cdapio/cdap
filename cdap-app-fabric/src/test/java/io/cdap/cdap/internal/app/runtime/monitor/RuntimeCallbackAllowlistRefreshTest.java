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
import io.cdap.cdap.common.guice.RemoteAuthenticatorModules;
import io.cdap.cdap.common.http.AuthenticationChannelHandler;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.common.service.Services;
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
import io.cdap.cdap.security.authorization.AccessControllerInstantiator;
import io.cdap.cdap.security.authorization.DefaultAccessEnforcer;
import io.cdap.cdap.security.authorization.InternalAccessEnforcer;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.authorization.AccessControllerSpi;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.cdap.spi.data.StructuredTableAdmin;
import io.cdap.cdap.store.StoreDefinition;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.BodyConsumer;
import io.cdap.http.BodyProducer;
import io.cdap.http.ChannelPipelineModifier;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelPipeline;
import io.netty.handler.codec.http.DefaultHttpRequest;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.util.concurrent.EventExecutor;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;
import javax.ws.rs.GET;
import javax.ws.rs.Path;
import org.apache.tephra.TransactionSystemClient;
import org.apache.twill.common.Cancellable;
import org.apache.twill.discovery.DiscoveryService;
import org.apache.twill.discovery.DiscoveryServiceClient;
import org.junit.Assert;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;
import org.slf4j.Logger;

/**
 * Tests dynamic refresh, failure retention, internal fetch identity, and routing enforcement for
 * {@link RuntimeCallbackAllowlist}.
 */
public class RuntimeCallbackAllowlistRefreshTest {

  private static final String ALLOWLIST_CONFIG_TYPE = "runtime.allowlist";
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
      DiscoveryService discoveryService = injector.getInstance(DiscoveryService.class);
      RemoteClientFactory remoteClientFactory = injector.getInstance(RemoteClientFactory.class);

      AtomicInteger failStatus = new AtomicInteger(0);
      AtomicReference<String> failBody = new AtomicReference<>("injected failure");
      AtomicReference<String> observedUserId = new AtomicReference<>();
      AtomicReference<String> observedTokenUser = new AtomicReference<>();
      RuntimeCallbackAllowlistHttpHandlerInternal realInternalHandler =
          injector.getInstance(RuntimeCallbackAllowlistHttpHandlerInternal.class);

      // Wrapper handler lets the test toggle HTTP failure codes and inspect outbound auth headers
      InterceptingInternalAllowlistHandler internalEndpoint =
          new InterceptingInternalAllowlistHandler(
              realInternalHandler, tokenCodec, failStatus, failBody,
              observedUserId, observedTokenUser);

      FakeTicker ticker = new FakeTicker();
      Logger logger = Mockito.mock(Logger.class);
      RuntimeCallbackAllowlist allowlist = new RuntimeCallbackAllowlist(
          cConf, RuntimeCallbackAllowlist.createRemoteFetcher(remoteClientFactory), ticker, logger);
      ProgramRunId runId = new NamespaceId("runns").app("myApp", "1.0")
          .workflow("wf").run(RunIds.generate());

      // 1. Startup fetch failure (APP_FABRIC_HTTP undiscovered): bundled rules only (fail closed)
      Assert.assertFalse(allowlist.match(
          "/v3/namespaces/runns/items/a", "custom.service", "GET", runId, null).isAllowed());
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
        // 2. Store extra rule and advance past refresh interval; verify callAsSystem identity
        putExtraRules(configStore, EXTRA_RULE_JSON);
        ticker.advanceMillis(RuntimeCallbackAllowlist.REFRESH_INTERVAL_MS + 1);

        // Simulate being called on a RuntimeServer thread whose SecurityRequestContext is "runtime"
        SecurityRequestContext.reset();
        SecurityRequestContext.setUserId(Constants.Security.Authentication.RUNTIME_IDENTITY);
        SecurityRequestContext.setUserCredential(new Credential(
            "invalid-runtime-cred", Credential.CredentialType.INTERNAL));
        try {
          Assert.assertTrue(allowlist.match(
              "/v3/namespaces/runns/items/a", "custom.service", "GET", runId, null).isAllowed());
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
        Assert.assertTrue(allowlist.match(
            "/v3/namespaces/runns/items/a", "custom.service", "GET", runId, null).isAllowed());
        Mockito.verify(logger, Mockito.times(1)).warn(
            Mockito.anyString(), Mockito.eq(1),
            Mockito.eq(RuntimeCallbackAllowlist.EXTRA_RULES_SOURCE));

        // 4. Subsequent fetch failure (503) keeps the last good extra rules
        failStatus.set(HttpResponseStatus.SERVICE_UNAVAILABLE.code());
        ticker.advanceMillis(RuntimeCallbackAllowlist.REFRESH_INTERVAL_MS + 1);
        Assert.assertTrue(allowlist.match(
            "/v3/namespaces/runns/items/a", "custom.service", "GET", runId, null).isAllowed());
        Mockito.verify(logger, Mockito.times(2)).error(
            Mockito.anyString(),
            Mockito.eq(RuntimeCallbackAllowlist.EXTRA_RULES_SOURCE),
            Mockito.any(Throwable.class));

        // 5. Non-retryable non-200 status (404 even with "[]" body) keeps the last good extra rules
        failStatus.set(HttpResponseStatus.NOT_FOUND.code());
        failBody.set("[]");
        ticker.advanceMillis(RuntimeCallbackAllowlist.REFRESH_INTERVAL_MS + 1);
        Assert.assertTrue(allowlist.match(
            "/v3/namespaces/runns/items/a", "custom.service", "GET", runId, null).isAllowed());
        Mockito.verify(logger, Mockito.times(3)).error(
            Mockito.anyString(),
            Mockito.eq(RuntimeCallbackAllowlist.EXTRA_RULES_SOURCE),
            Mockito.any(Throwable.class));

        // 6. HTTP 200 with empty body ("") also keeps last good extra rules
        failStatus.set(HttpResponseStatus.OK.code());
        failBody.set("");
        ticker.advanceMillis(RuntimeCallbackAllowlist.REFRESH_INTERVAL_MS + 1);
        Assert.assertTrue(allowlist.match(
            "/v3/namespaces/runns/items/a", "custom.service", "GET", runId, null).isAllowed());
        Mockito.verify(logger, Mockito.times(4)).error(
            Mockito.anyString(),
            Mockito.eq(RuntimeCallbackAllowlist.EXTRA_RULES_SOURCE),
            Mockito.any(Throwable.class));

        // 7. Corrupt payload from App-Fabric also keeps last good extra rules
        failStatus.set(0);
        putExtraRules(configStore, "[corrupt");
        ticker.advanceMillis(RuntimeCallbackAllowlist.REFRESH_INTERVAL_MS + 1);
        Assert.assertTrue(allowlist.match(
            "/v3/namespaces/runns/items/a", "custom.service", "GET", runId, null).isAllowed());
        Mockito.verify(logger, Mockito.times(5)).error(
            Mockito.anyString(),
            Mockito.eq(RuntimeCallbackAllowlist.EXTRA_RULES_SOURCE),
            Mockito.any(Throwable.class));

        // 8. Clearing extra rules ([]) removes the rule after refresh
        putExtraRules(configStore, "[]");
        ticker.advanceMillis(RuntimeCallbackAllowlist.REFRESH_INTERVAL_MS + 1);
        Assert.assertFalse(allowlist.match(
            "/v3/namespaces/runns/items/a", "custom.service", "GET", runId, null).isAllowed());

        // 9. Re-enabling the same rule logs WARN again
        putExtraRules(configStore, EXTRA_RULE_JSON);
        ticker.advanceMillis(RuntimeCallbackAllowlist.REFRESH_INTERVAL_MS + 1);
        Assert.assertTrue(allowlist.match(
            "/v3/namespaces/runns/items/a", "custom.service", "GET", runId, null).isAllowed());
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

      NettyHttpService appFabricService = NettyHttpService.builder(
              Constants.Service.APP_FABRIC_HTTP)
          .setHost(InetAddress.getLocalHost().getCanonicalHostName())
          .setExceptionHandler(new HttpExceptionHandler())
          .setChannelPipelineModifier(new ChannelPipelineModifier() {
            @Override
            public void modify(ChannelPipeline pipeline) {
              EventExecutor dispatcherExecutor = pipeline.context("dispatcher").executor();
              pipeline.addBefore(dispatcherExecutor, "dispatcher", "authenticator",
                  new AuthenticationChannelHandler(true, false, false, null, null));
            }
          })
          .setHttpHandlers(allowlistHandler)
          .build();
      appFabricService.start();
      Cancellable registration = discoveryService.register(
          URIScheme.createDiscoverable(Constants.Service.APP_FABRIC_HTTP, appFabricService));
      try {
        ProgramRunId runId = new NamespaceId("runns").app("myApp", "1.0")
            .workflow("wf").run(RunIds.generate());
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

        // 3. Legacy token with CDAP-UserId: runtime (as set by RuntimeIdentityHandler) and a
        //    valid INTERNAL token: forwarded by router, rejected 403 by handler
        RuntimeRequestValidator legacyValidator = (id, req) ->
            ValidatedRuntimeRequest.legacy(new ProgramRunInfo(ProgramRunStatus.RUNNING));
        RuntimeServiceRoutingHandler legacyRouter = new RuntimeServiceRoutingHandler(
            discoveryClient,
            legacyValidator,
            tokenManager,
            tokenCodec,
            new RuntimeCallbackAllowlist(enforcedConf),
            new RuntimeValidationReporter(enforcedConf, new NoOpMetricsCollectionService()));

        long now = System.currentTimeMillis();
        AccessToken legacyInternal = tokenManager.signIdentifier(new UserIdentity(
            Constants.Security.Authentication.RUNTIME_IDENTITY,
            UserIdentity.IdentifierType.INTERNAL, Collections.emptyList(),
            now, now + TimeUnit.MINUTES.toMillis(5)));
        String legacyAuthHeader = Credential.CREDENTIAL_TYPE_INTERNAL + " "
            + Base64.getEncoder().encodeToString(tokenCodec.encode(legacyInternal));

        HttpResponseStatus legacyStatus = sendPutThroughRouter(
            legacyRouter, runId, routeUri, EXTRA_RULE_JSON,
            Constants.Security.Authentication.RUNTIME_IDENTITY, legacyAuthHeader);
        Assert.assertEquals(HttpResponseStatus.FORBIDDEN, legacyStatus);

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
        new CoreSecurityRuntimeModule().getInMemoryModules(),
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
