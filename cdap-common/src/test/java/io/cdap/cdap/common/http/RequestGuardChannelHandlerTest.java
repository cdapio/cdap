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

package io.cdap.cdap.common.http;

import io.cdap.cdap.api.auditlogging.AuditLogWriter;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.ChannelAuthenticationMode;
import io.cdap.cdap.common.security.auth.EndpointAuthPolicyFragment;
import io.cdap.cdap.common.security.auth.EndpointAuthRule;
import io.cdap.cdap.common.security.auth.HandlerKey;
import io.cdap.cdap.common.security.auth.ServiceEndpointAuthPolicy;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.authentication.UnauthenticatedException;
import io.cdap.cdap.security.spi.authorization.AuditLogContext;
import io.cdap.cdap.security.spi.authorization.AuditLogRequest;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.DecoderException;
import io.netty.handler.codec.DecoderResult;
import io.netty.handler.codec.TooLongFrameException;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.DefaultHttpContent;
import io.netty.handler.codec.http.DefaultHttpRequest;
import io.netty.handler.codec.http.DefaultLastHttpContent;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.LastHttpContent;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.ws.rs.GET;
import javax.ws.rs.Path;
import org.junit.Assert;
import org.junit.Test;

/**
 * Unit tests for {@link RequestGuardChannelHandler}, {@link SecurityContextChannelHandler},
 * {@link VerifiedCallerContext}, and {@link ServiceEndpointAuthPolicy}.
 */
public class RequestGuardChannelHandlerTest {

  /**
   * Verifies that pipelined HTTP requests are rejected with 400 and close the channel before
   * downstream handlers see the second request, and that interim 100 Continue responses do not
   * clear {@code inFlight} prematurely.
   */
  @Test
  public void testAntiPipeliningAndExpectContinue() {
    EmbeddedChannel channel = new EmbeddedChannel(new RequestGuardChannelHandler(null));

    DefaultHttpRequest req1 = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST,
        "/v3/namespaces/default/apps");
    Assert.assertTrue(channel.writeInbound(req1));
    Assert.assertSame(req1, channel.readInbound());

    // Interim 100 Continue response must NOT clear inFlight.
    DefaultFullHttpResponse continueResp = new DefaultFullHttpResponse(
        HttpVersion.HTTP_1_1, HttpResponseStatus.CONTINUE);
    Assert.assertTrue(channel.writeOutbound(continueResp));
    Assert.assertSame(continueResp, channel.readOutbound());

    // A pipelined second request arriving before req1's body & final response finish must fail 400.
    DefaultFullHttpRequest req2 = new DefaultFullHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3Internal/secret",
        Unpooled.copiedBuffer("body", StandardCharsets.UTF_8));
    Assert.assertFalse(channel.writeInbound(req2));
    Assert.assertEquals(0, req2.refCnt());
    Assert.assertFalse(channel.isOpen());

    FullHttpResponse errorResp = channel.readOutbound();
    Assert.assertNotNull(errorResp);
    Assert.assertEquals(HttpResponseStatus.BAD_REQUEST, errorResp.status());
    errorResp.release();
  }

  /**
   * Verifies that sequential keep-alive requests succeed once BOTH inbound {@link LastHttpContent}
   * and final non-1xx outbound {@link LastHttpContent} have completed.
   */
  @Test
  public void testSequentialKeepAliveSucceedsAfterBothSidesComplete() {
    EmbeddedChannel channel = new EmbeddedChannel(new RequestGuardChannelHandler(null));

    DefaultHttpRequest req1 = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST,
        "/v3/ping");
    Assert.assertTrue(channel.writeInbound(req1));
    Assert.assertSame(req1, channel.readInbound());

    // Write final outbound response before inbound LastHttpContent arrives.
    DefaultFullHttpResponse resp1 = new DefaultFullHttpResponse(
        HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
    Assert.assertTrue(channel.writeOutbound(resp1));
    Assert.assertSame(resp1, channel.readOutbound());

    // Finish inbound body so both sides are complete.
    LastHttpContent last = new DefaultLastHttpContent();
    Assert.assertTrue(channel.writeInbound(last));
    Assert.assertSame(last, channel.readInbound());

    // Next sequential request on the same keep-alive connection must now succeed.
    DefaultFullHttpRequest req2 = new DefaultFullHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/version");
    Assert.assertTrue(channel.writeInbound(req2));
    Assert.assertSame(req2, channel.readInbound());
    req2.release();
    channel.finishAndReleaseAll();
  }

  /**
   * Verifies the URI hygiene matrix: accepts dotted IDs, Base64 keys, single-slash location paths,
   * and {@code %2F}-encoded connection names while rejecting double slashes, dot-segments,
   * authority/absolute-form targets, backslashes, control bytes, and malformed escapes.
   */
  @Test
  public void testUriHygieneMatrix() {
    RequestGuardChannelHandler guard = new RequestGuardChannelHandler(null);

    // Valid URIs (including internal duplicate slashes collapsed cleanly during canonicalization)
    Assert.assertNull(guard.validateRequestTarget("/ping"));
    Assert.assertNull(guard.validateRequestTarget("/v3/namespaces/default/apps/a..b"));
    Assert.assertNull(guard.validateRequestTarget("/v3Internal/location/var/cdap/file.jar"));
    Assert.assertNull(guard.validateRequestTarget("/v3Internal//location/var/cdap/file"));
    Assert.assertEquals("/v3Internal/location/var/cdap/file",
        new HttpRequestTargetValidator().extractCanonicalPath("/v3Internal//location/var/cdap/file"));
    Assert.assertNull(guard.validateRequestTarget(
        "/v3/namespaces/default/apps/pipeline/services/studio/methods/v1/contexts/default/connections/conn%2Fname"));
    Assert.assertNull(guard.validateRequestTarget(
        "/v3/namespaces/default/apps/myApp/states/YWJj+/123=?foo=bar&baz=1"));

    // Invalid URIs (including fragments, encoded slash dot-segments, and leading // or /%2F)
    Assert.assertNotNull(guard.validateRequestTarget(""));
    Assert.assertNotNull(guard.validateRequestTarget("http://evil.example/v3/ping"));
    Assert.assertNotNull(guard.validateRequestTarget("//evil.example/v3/ping"));
    Assert.assertNotNull(guard.validateRequestTarget("/v3/../v3Internal/secret"));
    Assert.assertNotNull(guard.validateRequestTarget("/v3/./ping"));
    Assert.assertNotNull(guard.validateRequestTarget("/v3/%2e%2e/v3Internal/secret"));
    Assert.assertNotNull(guard.validateRequestTarget("/v3/%2E/ping"));
    Assert.assertNotNull(guard.validateRequestTarget("/v3/..#fragment"));
    Assert.assertNotNull(guard.validateRequestTarget("/v3/namespaces/ns1/a%2F..%2F..%2Fvictim/b"));
    Assert.assertNotNull(guard.validateRequestTarget("/v3/namespaces/ns1/a%2f.%2fb"));
    Assert.assertNotNull(guard.validateRequestTarget("/%2fv3Internal/secret"));
    Assert.assertNotNull(guard.validateRequestTarget("/%2Fv3Internal/secret"));
    Assert.assertNotNull(guard.validateRequestTarget("/v3/foo\\bar"));
    Assert.assertNotNull(guard.validateRequestTarget("/v3/foo%5cbar"));
    Assert.assertNotNull(guard.validateRequestTarget("/v3/%zz"));
    Assert.assertNotNull(guard.validateRequestTarget("/v3/foo%00bar"));
    Assert.assertNotNull(guard.validateRequestTarget("/v3/foo bar"));
  }

  /**
   * Verifies that a failed {@link io.netty.handler.codec.http.HttpContent} decoder result is
   * rejected with {@code 400 Bad Request} and closes the channel cleanly.
   */
  @Test
  public void testFailedHttpContentDecoderResultRejectedWith400() {
    EmbeddedChannel channel = new EmbeddedChannel(new RequestGuardChannelHandler(null));
    DefaultHttpRequest req = new DefaultHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.POST, "/v3/version");
    Assert.assertTrue(channel.writeInbound(req));
    Assert.assertSame(req, channel.readInbound());

    DefaultHttpContent badChunk = new DefaultHttpContent(
        Unpooled.copiedBuffer("corrupt", StandardCharsets.UTF_8));
    badChunk.setDecoderResult(
        DecoderResult.failure(new IllegalArgumentException("bad chunk")));
    Assert.assertFalse(channel.writeInbound(badChunk));
    Assert.assertEquals(0, badChunk.refCnt());
    Assert.assertFalse(channel.isOpen());

    FullHttpResponse resp = channel.readOutbound();
    Assert.assertNotNull(resp);
    Assert.assertEquals(HttpResponseStatus.BAD_REQUEST, resp.status());
    resp.release();
  }

  /**
   * Verifies duplicate reserved identity and internal routing headers (including
   * {@code X-CDAP-Worker-Client-Token}) are rejected with 400 and release inbound buffers.
   */
  @Test
  public void testDuplicateIdentityHeadersRejected() {
    for (String headerName : Constants.Security.Headers.RESERVED_INTERNAL_HEADERS) {
      EmbeddedChannel channel = new EmbeddedChannel(new RequestGuardChannelHandler(null));
      DefaultFullHttpRequest req = new DefaultFullHttpRequest(
          HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/version");
      req.headers().add(headerName, "value-1");
      req.headers().add(headerName, "value-2");

      Assert.assertFalse("Expected duplicate " + headerName + " to be rejected",
          channel.writeInbound(req));
      Assert.assertEquals(0, req.refCnt());
      Assert.assertFalse(channel.isOpen());

      FullHttpResponse resp = channel.readOutbound();
      Assert.assertNotNull(resp);
      Assert.assertEquals(HttpResponseStatus.BAD_REQUEST, resp.status());
      resp.release();
    }
  }

  /**
   * Verifies percent-encoded control bytes are rejected in the path component while remaining
   * permitted in query parameter values.
   */
  @Test
  public void testQueryStringEncodedControlBytesAllowedPathRejected() {
    HttpRequestTargetValidator validator = new HttpRequestTargetValidator();
    Assert.assertNull(validator.validate("/v3/namespaces/default/apps?query=line1%0Aline2%09tab"));
    Assert.assertEquals("encoded_control_byte", validator.validate("/v3/namespaces/default%0A/apps"));
    Assert.assertEquals("encoded_control_byte", validator.validate("/v3/namespaces/default%00/apps"));
  }

  /**
   * Verifies {@link SecurityContextChannelHandler} fails closed when {@code VERIFIED_CALLER} is
   * absent, binds non-inheritable {@link VerifiedCallerContext} when present, and clears both
   * contexts in {@code finally}.
   */
  @Test
  public void testSecurityContextChannelHandlerFailClosedAndNonInheritable() throws Exception {
    // 1. Missing VerifiedCaller -> fail closed 401 and release chunk.
    EmbeddedChannel unauthChannel = new EmbeddedChannel(new SecurityContextChannelHandler(null));
    DefaultHttpContent chunk = new DefaultHttpContent(
        Unpooled.copiedBuffer("payload", StandardCharsets.UTF_8));
    Assert.assertFalse(unauthChannel.writeInbound(chunk));
    Assert.assertEquals(0, chunk.refCnt());
    FullHttpResponse unauthResp = unauthChannel.readOutbound();
    Assert.assertEquals(HttpResponseStatus.UNAUTHORIZED, unauthResp.status());
    unauthResp.release();

    // 2. Present VerifiedCaller -> bound on request thread, NOT inherited by child threads, cleared.
    AtomicReference<VerifiedCaller> observedCaller = new AtomicReference<>();
    AtomicBoolean childSawCaller = new AtomicBoolean(true);
    DefaultCallerIdentityAccessor accessor = new DefaultCallerIdentityAccessor();

    EmbeddedChannel authChannel = new EmbeddedChannel(
        new SecurityContextChannelHandler(null),
        new ChannelInboundHandlerAdapter() {
          @Override
          public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
            observedCaller.set(accessor.getVerifiedCaller().orElse(null));
            Assert.assertEquals("alice", SecurityRequestContext.getUserId());
            Thread child = new Thread(() -> childSawCaller.set(accessor.isRequestThread()));
            child.start();
            child.join();
            ctx.fireChannelRead(msg);
          }
        });

    VerifiedCaller expected = new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
        .setUserIp("10.0.0.5")
        .build();
    authChannel.attr(ChannelAuthAttributes.VERIFIED_CALLER).set(expected);
    DefaultFullHttpRequest req = new DefaultFullHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/version");
    Assert.assertTrue(authChannel.writeInbound(req));
    Assert.assertEquals(expected, observedCaller.get());
    Assert.assertFalse("VerifiedCallerContext must NOT be inheritable by child threads",
        childSawCaller.get());
    Assert.assertFalse("VerifiedCallerContext must be cleared after dispatch",
        accessor.isRequestThread());
    Assert.assertNull("SecurityRequestContext must be cleared after dispatch",
        SecurityRequestContext.getUserId());
    authChannel.finishAndReleaseAll();
  }

  /**
   * Verifies {@link ServiceEndpointAuthPolicy} prefix-aware defaults, explicit rule precedence,
   * worker-wrapped denial on direct-only endpoints, and conflict detection across fragments.
   */
  @Test
  public void testServiceEndpointAuthPolicyDefaultsAndConflicts() {
    EndpointAuthPolicyFragment frag1 = new EndpointAuthPolicyFragment.Builder("frag1")
        .addRule(String.class, "ping", "GET",
            new EndpointAuthRule.Builder().allowAnonymous().build())
        .build();

    ServiceEndpointAuthPolicy policy = new ServiceEndpointAuthPolicy(
        Collections.singletonList(frag1));

    // /v3Internal defaults to SYSTEM-only.
    EndpointAuthRule internalDefault = policy.resolve(
        new HandlerKey(Object.class, "internalOp", "GET"), "/v3Internal/apps");
    Assert.assertTrue(internalDefault.isAllowed(
        new VerifiedCaller.Builder(CallerTrustTier.SYSTEM, "cdap").build()));
    Assert.assertFalse(internalDefault.isAllowed(
        new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice").build()));
    Assert.assertFalse(internalDefault.isAllowed(
        new VerifiedCaller.Builder(CallerTrustTier.TASK_WORKER, "task-worker").build()));

    // /v3 defaults to SYSTEM + direct EXTERNAL_USER (never worker-wrapped EXTERNAL_USER).
    EndpointAuthRule v3Default = policy.resolve(
        new HandlerKey(Object.class, "listApps", "GET"), "/v3/namespaces/default/apps");
    Assert.assertTrue(v3Default.isAllowed(
        new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice").build()));
    Assert.assertFalse(v3Default.isAllowed(
        new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
            .setDelegatedViaWorker(WorkerScope.TASK_WORKER)
            .build()));

    // Conflicting rules for the same HandlerKey must fail fast at construction.
    EndpointAuthPolicyFragment conflicting = new EndpointAuthPolicyFragment.Builder("frag2")
        .addRule(String.class, "ping", "GET",
            new EndpointAuthRule.Builder().allowDirectTiers(CallerTrustTier.SYSTEM).build())
        .build();
    try {
      new ServiceEndpointAuthPolicy(Arrays.asList(frag1, conflicting));
      Assert.fail("Expected IllegalArgumentException on conflicting HandlerKey rules");
    } catch (IllegalArgumentException expected) {
      Assert.assertTrue(expected.getMessage().contains("Conflicting"));
    }
  }

  /**
   * Verifies that with {@code execThreadPoolSize > 0} (which runs {@code HttpDispatcher} on
   * {@code netty-http}'s {@code NonStickyOrderedEventExecutor}), {@link VerifiedCallerContext} and
   * {@link SecurityRequestContext} remain bound on the worker thread executing the HTTP handler.
   */
  @Test
  public void testResolvedAuthContextBoundUnderExecThreadPool() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);

    DefaultCallerIdentityAccessor accessor = new DefaultCallerIdentityAccessor();
    AtomicReference<VerifiedCaller> observedCaller = new AtomicReference<>();
    AtomicReference<String> observedUserId = new AtomicReference<>();
    VerifiedCaller expectedCaller = new VerifiedCaller.Builder(CallerTrustTier.SYSTEM, "cdap")
        .setUserIp("127.0.0.1")
        .build();

    NettyHttpService service = new CommonNettyHttpServiceBuilder(
        cConf, "exec-pool-security-test", new NoOpMetricsCollectionService(),
        ChannelAuthenticationMode.STRICT, new ServiceEndpointAuthPolicy(),
        (request, rule) -> expectedCaller, null, null)
        .setResolvedHandlerAuthEnabled(true)
        .setExecThreadPoolSize(4)
        .setHost("127.0.0.1")
        .setPort(0)
        .setHttpHandlers(new ExecPoolProbeHandler(accessor, observedCaller, observedUserId))
        .build();

    service.start();
    try {
      URL url = new URL("http", "127.0.0.1", service.getBindAddress().getPort(), "/v3/probe");
      HttpURLConnection conn = (HttpURLConnection) url.openConnection();
      try {
        Assert.assertEquals(200, conn.getResponseCode());
      } finally {
        conn.disconnect();
      }
      Assert.assertEquals(expectedCaller, observedCaller.get());
      Assert.assertEquals("cdap", observedUserId.get());
    } finally {
      service.stop();
    }
  }

  /**
   * Verifies {@link SecurityContextChannelHandler#exceptionCaught} maps pipeline exceptions to
   * expected HTTP statuses (413/400/401/403/500) and suppresses duplicate error responses once
   * non-1xx response headers have already been written.
   */
  @Test
  public void testSecurityContextChannelHandlerExceptionMappingAndResponseStartedGuard() {
    assertExceptionMappedToStatus(new TooLongFrameException("too large"),
        HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE);
    assertExceptionMappedToStatus(new DecoderException("malformed"),
        HttpResponseStatus.BAD_REQUEST);
    assertExceptionMappedToStatus(new UnauthenticatedException("unauth"),
        HttpResponseStatus.UNAUTHORIZED);
    assertExceptionMappedToStatus(new UnauthorizedException("forbidden"),
        HttpResponseStatus.FORBIDDEN);
    assertExceptionMappedToStatus(new IllegalStateException("unexpected"),
        HttpResponseStatus.INTERNAL_SERVER_ERROR);

    // Interim 100 Continue must NOT suppress a subsequent 500 error response.
    EmbeddedChannel continueChannel = new EmbeddedChannel(new SecurityContextChannelHandler(null));
    DefaultFullHttpResponse continueResp = new DefaultFullHttpResponse(
        HttpVersion.HTTP_1_1, HttpResponseStatus.CONTINUE);
    Assert.assertTrue(continueChannel.writeOutbound(continueResp));
    Assert.assertSame(continueResp, continueChannel.readOutbound());
    continueResp.release();
    continueChannel.pipeline().fireExceptionCaught(new IllegalStateException("post-100 failure"));
    FullHttpResponse post100Error = continueChannel.readOutbound();
    Assert.assertNotNull(post100Error);
    Assert.assertEquals(HttpResponseStatus.INTERNAL_SERVER_ERROR, post100Error.status());
    post100Error.release();
    Assert.assertFalse(continueChannel.isOpen());

    // Once a non-1xx response header has been written, a later exception must close without
    // writing a second HTTP response on the same stream.
    EmbeddedChannel startedChannel = new EmbeddedChannel(new SecurityContextChannelHandler(null));
    DefaultFullHttpResponse okResp = new DefaultFullHttpResponse(
        HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
    Assert.assertTrue(startedChannel.writeOutbound(okResp));
    Assert.assertSame(okResp, startedChannel.readOutbound());
    okResp.release();
    startedChannel.pipeline().fireExceptionCaught(new IllegalStateException("mid-stream failure"));
    Assert.assertNull("Must not write a second HTTP response after headers started",
        startedChannel.readOutbound());
    Assert.assertFalse(startedChannel.isOpen());

    // WorkerRoutingChannelHandler must reset RESPONSE_STARTED on a fresh HttpRequest.
    EmbeddedChannel routingChannel = new EmbeddedChannel(
        new WorkerRoutingChannelHandler(new ChannelInboundHandlerAdapter() {
          @Override
          public void channelRead(ChannelHandlerContext ctx, Object msg) {
            ctx.fireChannelRead(msg);
          }
        }));
    routingChannel.attr(ChannelAuthAttributes.RESPONSE_STARTED).set(Boolean.TRUE);
    DefaultFullHttpRequest nextReq = new DefaultFullHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/ping");
    Assert.assertTrue(routingChannel.writeInbound(nextReq));
    Assert.assertEquals(Boolean.FALSE,
        routingChannel.attr(ChannelAuthAttributes.RESPONSE_STARTED).get());
    Assert.assertSame(nextReq, routingChannel.readInbound());
    nextReq.release();
    routingChannel.finishAndReleaseAll();
  }

  /**
   * Verifies {@link AuditLogChannelHandler} publishes audit requests cleanly and swallows audit
   * sink {@link IOException} failures so client responses are never dropped and primary handler
   * exceptions are never masked.
   */
  @Test
  public void testAuditLogChannelHandlerFailureNeverDropsResponseOrMasksException() {
    // 1. Successful publish clears channel audit attributes before keep-alive reuse.
    List<AuditLogRequest> published = new ArrayList<>();
    EmbeddedChannel okChannel = new EmbeddedChannel(
        new AuditLogChannelHandler(true, published::add, new ChannelInboundHandlerAdapter() {
          @Override
          public void channelRead(ChannelHandlerContext ctx, Object msg) {
            SecurityRequestContext.setUserIp("10.1.2.3");
            SecurityRequestContext.enqueueAuditLogContext(new AuditLogContext.Builder()
                .setAuditLoggingRequired(true)
                .setAuditLogBody("audit-entry")
                .build());
            SecurityRequestContext.setAuditLogRequestBuilder(
                new AuditLogRequest.Builder().uri("/v3/test").operationResponseCode(200));
          }
        }));
    try {
      okChannel.writeInbound(new DefaultFullHttpRequest(
          HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/test"));
      Assert.assertEquals(1, published.size());
      Assert.assertEquals("10.1.2.3", published.get(0).getUserIp());
      Assert.assertNull(okChannel.attr(ChannelAuthAttributes.AUDIT_LOG_CONTEXT_QUEUE).get());
      Assert.assertNull(okChannel.attr(ChannelAuthAttributes.AUDIT_LOG_REQ_BUILDER).get());
      Assert.assertNull(okChannel.attr(ChannelAuthAttributes.AUDIT_LOG_USER_IP).get());
    } finally {
      SecurityRequestContext.reset();
      okChannel.finishAndReleaseAll();
    }

    // 2. Audit sink IOException on write/channelRead/close must never drop outbound response or
    //    mask a primary handler exception.
    AtomicInteger publishAttempts = new AtomicInteger();
    AuditLogWriter failingWriter = req -> {
      publishAttempts.incrementAndGet();
      throw new IOException("audit sink unavailable");
    };

    EmbeddedChannel writeChannel = new EmbeddedChannel(
        new AuditLogChannelHandler(true, failingWriter));
    writeChannel.attr(ChannelAuthAttributes.AUDIT_LOG_CONTEXT_QUEUE).set(
        new ArrayDeque<>(Collections.singletonList(new AuditLogContext.Builder()
            .setAuditLoggingRequired(true).setAuditLogBody("entry").build())));
    writeChannel.attr(ChannelAuthAttributes.AUDIT_LOG_REQ_BUILDER).set(
        new AuditLogRequest.Builder().uri("/v3/test").operationResponseCode(200));
    DefaultFullHttpResponse outbound = new DefaultFullHttpResponse(
        HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
    Assert.assertTrue(writeChannel.writeOutbound(outbound));
    FullHttpResponse readBack = writeChannel.readOutbound();
    Assert.assertSame(outbound, readBack);
    Assert.assertEquals(1, publishAttempts.get());
    readBack.release();
    writeChannel.finishAndReleaseAll();

    // Primary handler exception must NOT be masked by an audit sink failure in finally.
    IllegalStateException primaryFailure = new IllegalStateException("handler boom");
    AtomicReference<Throwable> caught = new AtomicReference<>();
    EmbeddedChannel failingHandlerChannel = new EmbeddedChannel(
        new AuditLogChannelHandler(true, failingWriter, new ChannelInboundHandlerAdapter() {
          @Override
          public void channelRead(ChannelHandlerContext ctx, Object msg) {
            SecurityRequestContext.enqueueAuditLogContext(new AuditLogContext.Builder()
                .setAuditLoggingRequired(true).setAuditLogBody("entry").build());
            SecurityRequestContext.setAuditLogRequestBuilder(
                new AuditLogRequest.Builder().uri("/v3/fail").operationResponseCode(500));
            throw primaryFailure;
          }
        }),
        new ChannelInboundHandlerAdapter() {
          @Override
          public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            caught.set(cause);
          }
        });
    try {
      failingHandlerChannel.writeInbound(new DefaultFullHttpRequest(
          HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/fail"));
      Assert.assertSame("Primary exception must not be masked by audit publish failure",
          primaryFailure, caught.get());
    } finally {
      SecurityRequestContext.reset();
      failingHandlerChannel.finishAndReleaseAll();
    }
  }

  /**
   * Verifies {@link DefaultInternalSystemContextRunner} clears caller identity while running as
   * system, preserves audit state, and restores both contexts on normal return and exception.
   */
  @Test
  public void testDefaultInternalSystemContextRunnerIsolationAndRestoration() throws Exception {
    DefaultInternalSystemContextRunner runner = new DefaultInternalSystemContextRunner();
    DefaultCallerIdentityAccessor accessor = new DefaultCallerIdentityAccessor();
    VerifiedCaller outerCaller = new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
        .setUserIp("10.0.0.7")
        .build();
    Credential outerCred = new Credential("tok", Credential.CredentialType.EXTERNAL_ENCRYPTED);
    AuditLogContext auditEntry = new AuditLogContext.Builder()
        .setAuditLoggingRequired(true)
        .setAuditLogBody("outer-audit")
        .build();

    try {
      VerifiedCallerContext.set(outerCaller);
      SecurityRequestContext.setUserId("alice");
      SecurityRequestContext.setUserIp("10.0.0.7");
      SecurityRequestContext.setUserCredential(outerCred);
      SecurityRequestContext.enqueueAuditLogContext(auditEntry);

      String result = runner.runAsSystem(() -> {
        Assert.assertNull(accessor.getVerifiedCaller().orElse(null));
        Assert.assertNull(SecurityRequestContext.getUserId());
        Assert.assertNull(SecurityRequestContext.getUserIp());
        Assert.assertNull(SecurityRequestContext.getUserCredential());
        Assert.assertEquals(1, SecurityRequestContext.getAuditLogQueue().size());
        return "system-ok";
      });
      Assert.assertEquals("system-ok", result);
      Assert.assertEquals(outerCaller, accessor.getVerifiedCaller().orElse(null));
      Assert.assertEquals("alice", SecurityRequestContext.getUserId());
      Assert.assertEquals("10.0.0.7", SecurityRequestContext.getUserIp());
      Assert.assertEquals(outerCred, SecurityRequestContext.getUserCredential());

      try {
        runner.runAsSystem(() -> {
          throw new IOException("inner failure");
        });
        Assert.fail("Expected IOException to propagate");
      } catch (IOException expected) {
        Assert.assertEquals("inner failure", expected.getMessage());
      }
      Assert.assertEquals(outerCaller, accessor.getVerifiedCaller().orElse(null));
      Assert.assertEquals("alice", SecurityRequestContext.getUserId());
      Assert.assertEquals("10.0.0.7", SecurityRequestContext.getUserIp());
      Assert.assertEquals(outerCred, SecurityRequestContext.getUserCredential());
    } finally {
      VerifiedCallerContext.clear();
      SecurityRequestContext.reset();
    }
  }

  /**
   * Verifies that an unexpected {@link RuntimeException} from credential verification in
   * {@link AuthenticationHandlerHook#preCall} maps to HTTP {@code 500} with a generic body rather
   * than leaking internal details or leaving the channel hanging.
   */
  @Test
  public void testAuthenticationHandlerHookUnexpectedRuntimeExceptionReturns500() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);

    NettyHttpService service = new CommonNettyHttpServiceBuilder(
        cConf, "auth-hook-500-test", new NoOpMetricsCollectionService(),
        ChannelAuthenticationMode.STRICT, new ServiceEndpointAuthPolicy(),
        (request, rule) -> {
          throw new IllegalStateException("internal-verifier-secret");
        }, null, null)
        .setResolvedHandlerAuthEnabled(true)
        .setHost("127.0.0.1")
        .setPort(0)
        .setHttpHandlers(new ExecPoolProbeHandler(
            new DefaultCallerIdentityAccessor(), new AtomicReference<>(), new AtomicReference<>()))
        .build();

    service.start();
    try {
      URL url = new URL("http", "127.0.0.1", service.getBindAddress().getPort(), "/v3/probe");
      HttpURLConnection conn = (HttpURLConnection) url.openConnection();
      try {
        Assert.assertEquals(HttpResponseStatus.INTERNAL_SERVER_ERROR.code(),
            conn.getResponseCode());
        try (InputStream err = conn.getErrorStream()) {
          Assert.assertNotNull(err);
          byte[] buf = new byte[128];
          int read = err.read(buf);
          String body = new String(buf, 0, read, StandardCharsets.UTF_8);
          Assert.assertEquals("Internal Server Error", body);
        }
      } finally {
        conn.disconnect();
      }
    } finally {
      service.stop();
    }
  }

  private void assertExceptionMappedToStatus(Throwable cause, HttpResponseStatus expectedStatus) {
    EmbeddedChannel channel = new EmbeddedChannel(new SecurityContextChannelHandler(null));
    channel.pipeline().fireExceptionCaught(cause);
    FullHttpResponse resp = channel.readOutbound();
    Assert.assertNotNull("Expected response for " + cause.getClass().getSimpleName(), resp);
    Assert.assertEquals(expectedStatus, resp.status());
    resp.release();
    Assert.assertFalse(channel.isOpen());
  }

  /**
   * Minimal handler capturing {@link VerifiedCallerContext} and {@link SecurityRequestContext}
   * inside a real Netty exec-pool dispatch.
   */
  @Path("/v3")
  public static final class ExecPoolProbeHandler extends AbstractHttpHandler {

    private final DefaultCallerIdentityAccessor accessor;
    private final AtomicReference<VerifiedCaller> observedCaller;
    private final AtomicReference<String> observedUserId;

    private ExecPoolProbeHandler(DefaultCallerIdentityAccessor accessor,
        AtomicReference<VerifiedCaller> observedCaller,
        AtomicReference<String> observedUserId) {
      this.accessor = accessor;
      this.observedCaller = observedCaller;
      this.observedUserId = observedUserId;
    }

    @GET
    @Path("/probe")
    public void probe(HttpRequest request, HttpResponder responder) {
      observedCaller.set(accessor.getVerifiedCaller().orElse(null));
      observedUserId.set(SecurityRequestContext.getUserId());
      responder.sendStatus(HttpResponseStatus.OK);
    }
  }
}
