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

import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.EndpointAuthPolicyFragment;
import io.cdap.cdap.common.security.auth.EndpointAuthRule;
import io.cdap.cdap.common.security.auth.HandlerKey;
import io.cdap.cdap.common.security.auth.ServiceEndpointAuthPolicy;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.DefaultHttpContent;
import io.netty.handler.codec.http.DefaultHttpRequest;
import io.netty.handler.codec.http.DefaultLastHttpContent;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.LastHttpContent;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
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
        io.netty.handler.codec.DecoderResult.failure(new IllegalArgumentException("bad chunk")));
    Assert.assertFalse(channel.writeInbound(badChunk));
    Assert.assertEquals(0, badChunk.refCnt());
    Assert.assertFalse(channel.isOpen());

    FullHttpResponse resp = channel.readOutbound();
    Assert.assertNotNull(resp);
    Assert.assertEquals(HttpResponseStatus.BAD_REQUEST, resp.status());
    resp.release();
  }

  /**
   * Verifies duplicate identity headers are rejected with 400 and release inbound buffers.
   */
  @Test
  public void testDuplicateIdentityHeadersRejected() {
    EmbeddedChannel channel = new EmbeddedChannel(new RequestGuardChannelHandler(null));
    DefaultFullHttpRequest req = new DefaultFullHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/version");
    req.headers().add(Constants.Security.Headers.USER_ID, "alice");
    req.headers().add(Constants.Security.Headers.USER_ID, "bob");

    Assert.assertFalse(channel.writeInbound(req));
    Assert.assertEquals(0, req.refCnt());
    Assert.assertFalse(channel.isOpen());

    // Duplicate identity headers rejected
    FullHttpResponse resp = channel.readOutbound();
    Assert.assertEquals(HttpResponseStatus.BAD_REQUEST, resp.status());
    resp.release();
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
}
