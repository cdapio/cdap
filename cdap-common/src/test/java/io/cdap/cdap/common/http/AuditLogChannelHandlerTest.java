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
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.authorization.AuditLogContext;
import io.cdap.cdap.security.spi.authorization.AuditLogRequest;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.DefaultHttpContent;
import io.netty.handler.codec.http.DefaultHttpRequest;
import io.netty.handler.codec.http.DefaultLastHttpContent;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpVersion;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

/**
 * Unit tests for {@link AuditLogChannelHandler} covering immediate publication, streaming
 * {@code HttpContent} accumulation, channel {@code close()} flush and cleanup, disabled mode, and
 * {@link AuditLogWriter} publish failure handling.
 */
public class AuditLogChannelHandlerTest {

  @After
  public void tearDown() {
    SecurityRequestContext.reset();
  }

  private static AuditLogContext newContext(String entity) {
    return new AuditLogContext.Builder()
        .setAuditLogBody("GET_" + entity)
        .setAuditLoggingRequired(true)
        .build();
  }

  private static AuditLogRequest.Builder newRequestBuilder(String uri) {
    return new AuditLogRequest.Builder()
        .operationResponseCode(200)
        .handler("TestHandler")
        .uri(uri)
        .method("get")
        .methodType("GET")
        .startTimeNanos(1L)
        .endTimeNanos(2L);
  }

  @Test
  public void testStreamingHttpContentAccumulatesAndPublishesOnFinalChunk() {
    List<AuditLogRequest> published = new ArrayList<>();
    AtomicInteger readIndex = new AtomicInteger(0);
    ChannelInboundHandlerAdapter delegate = new ChannelInboundHandlerAdapter() {
      @Override
      public void channelRead(ChannelHandlerContext ctx, Object msg) {
        int step = readIndex.incrementAndGet();
        SecurityRequestContext.reset();
        if (step == 1) {
          SecurityRequestContext.setUserIp("10.0.0.1");
          SecurityRequestContext.enqueueAuditLogContext(newContext("ns1"));
        } else if (step == 2) {
          SecurityRequestContext.enqueueAuditLogContext(newContext("app1"));
        } else {
          SecurityRequestContext.setAuditLogRequestBuilder(newRequestBuilder("/v3/namespaces/ns1"));
        }
      }
    };

    EmbeddedChannel channel = new EmbeddedChannel(
        new AuditLogChannelHandler(true, published::add, delegate));
    try {
      channel.writeInbound(
          new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/v3/namespaces/ns1"));
      Assert.assertTrue("Should wait for builder before publishing", published.isEmpty());

      channel.writeInbound(new DefaultHttpContent(Unpooled.wrappedBuffer(new byte[] {1, 2})));
      Assert.assertTrue("Intermediate content chunk should accumulate events", published.isEmpty());

      channel.writeInbound(new DefaultLastHttpContent());
      Assert.assertEquals(1, published.size());
      AuditLogRequest req = published.get(0);
      Assert.assertEquals("10.0.0.1", req.getUserIp());
      Assert.assertEquals(2, req.getAuditLogContextQueue().size());
      Assert.assertNull(channel.attr(ChannelAuthAttributes.AUDIT_LOG_CONTEXT_QUEUE).get());
      Assert.assertNull(channel.attr(ChannelAuthAttributes.AUDIT_LOG_REQ_BUILDER).get());
      Assert.assertNull(channel.attr(ChannelAuthAttributes.AUDIT_LOG_USER_IP).get());
    } finally {
      channel.finishAndReleaseAll();
    }
  }

  @Test
  public void testClosePublishesPendingAndClearsAttributes() {
    List<AuditLogRequest> published = new ArrayList<>();
    EmbeddedChannel channel = new EmbeddedChannel(
        new AuditLogChannelHandler(true, published::add));
    try {
      channel.attr(ChannelAuthAttributes.AUDIT_LOG_USER_IP).set("10.0.0.9");
      channel.attr(ChannelAuthAttributes.AUDIT_LOG_REQ_BUILDER)
          .set(newRequestBuilder("/v3/close-test"));
      Queue<AuditLogContext> queue = new ArrayDeque<>();
      queue.add(newContext("close-entity"));
      channel.attr(ChannelAuthAttributes.AUDIT_LOG_CONTEXT_QUEUE).set(queue);

      channel.close().syncUninterruptibly();
      Assert.assertEquals(1, published.size());
      Assert.assertEquals("10.0.0.9", published.get(0).getUserIp());
      Assert.assertEquals(1, published.get(0).getAuditLogContextQueue().size());
      Assert.assertNull(channel.attr(ChannelAuthAttributes.AUDIT_LOG_CONTEXT_QUEUE).get());
      Assert.assertNull(channel.attr(ChannelAuthAttributes.AUDIT_LOG_REQ_BUILDER).get());
      Assert.assertNull(channel.attr(ChannelAuthAttributes.AUDIT_LOG_USER_IP).get());
    } finally {
      channel.finishAndReleaseAll();
    }
  }

  @Test
  public void testMissingUserIpPublishesEmptyUserIpPlaceholder() {
    List<AuditLogRequest> published = new ArrayList<>();
    ChannelInboundHandlerAdapter delegate = new ChannelInboundHandlerAdapter() {
      @Override
      public void channelRead(ChannelHandlerContext ctx, Object msg) {
        SecurityRequestContext.reset();
        SecurityRequestContext.enqueueAuditLogContext(newContext("ns-no-ip"));
        SecurityRequestContext.setAuditLogRequestBuilder(newRequestBuilder("/v3/no-ip"));
      }
    };

    EmbeddedChannel channel = new EmbeddedChannel(
        new AuditLogChannelHandler(true, published::add, delegate));
    try {
      channel.writeInbound(
          new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/no-ip"));
      Assert.assertEquals(1, published.size());
      Assert.assertEquals(AuditLogChannelHandler.EMPTY_USER_IP, published.get(0).getUserIp());
      Assert.assertNull(channel.attr(ChannelAuthAttributes.AUDIT_LOG_USER_IP).get());
    } finally {
      channel.finishAndReleaseAll();
    }
  }

  @Test
  public void testCloseWithoutUserIpPublishesEmptyUserIpPlaceholder() {
    List<AuditLogRequest> published = new ArrayList<>();
    EmbeddedChannel channel = new EmbeddedChannel(
        new AuditLogChannelHandler(true, published::add));
    try {
      channel.attr(ChannelAuthAttributes.AUDIT_LOG_REQ_BUILDER)
          .set(newRequestBuilder("/v3/close-no-ip"));
      Queue<AuditLogContext> queue = new ArrayDeque<>();
      queue.add(newContext("close-no-ip"));
      channel.attr(ChannelAuthAttributes.AUDIT_LOG_CONTEXT_QUEUE).set(queue);

      channel.close().syncUninterruptibly();
      Assert.assertEquals(1, published.size());
      Assert.assertEquals(AuditLogChannelHandler.EMPTY_USER_IP, published.get(0).getUserIp());
    } finally {
      channel.finishAndReleaseAll();
    }
  }

  @Test
  public void testPublishFailureSwallowedAndAttributesCleared() {
    AtomicInteger attempts = new AtomicInteger(0);
    AuditLogWriter failingWriter = request -> {
      attempts.incrementAndGet();
      throw new IOException("simulated audit sink outage");
    };
    ChannelInboundHandlerAdapter delegate = new ChannelInboundHandlerAdapter() {
      @Override
      public void channelRead(ChannelHandlerContext ctx, Object msg) {
        SecurityRequestContext.reset();
        SecurityRequestContext.setUserIp("10.0.0.5");
        SecurityRequestContext.enqueueAuditLogContext(newContext("ns-fail"));
        SecurityRequestContext.setAuditLogRequestBuilder(newRequestBuilder("/v3/fail-test"));
      }
    };

    EmbeddedChannel channel = new EmbeddedChannel(
        new AuditLogChannelHandler(true, failingWriter, delegate));
    try {
      channel.writeInbound(
          new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/fail-test"));
      Assert.assertEquals(1, attempts.get());
      Assert.assertNull(channel.attr(ChannelAuthAttributes.AUDIT_LOG_CONTEXT_QUEUE).get());
      Assert.assertNull(channel.attr(ChannelAuthAttributes.AUDIT_LOG_REQ_BUILDER).get());
      Assert.assertNull(channel.attr(ChannelAuthAttributes.AUDIT_LOG_USER_IP).get());
    } finally {
      channel.finishAndReleaseAll();
    }
  }

  @Test
  public void testDisabledAuditLoggingNeverPublishes() {
    AtomicInteger calls = new AtomicInteger(0);
    ChannelInboundHandlerAdapter delegate = new ChannelInboundHandlerAdapter() {
      @Override
      public void channelRead(ChannelHandlerContext ctx, Object msg) {
        SecurityRequestContext.reset();
        SecurityRequestContext.enqueueAuditLogContext(newContext("ns-disabled"));
        SecurityRequestContext.setAuditLogRequestBuilder(newRequestBuilder("/v3/disabled"));
      }
    };

    EmbeddedChannel channel = new EmbeddedChannel(
        new AuditLogChannelHandler(false, req -> calls.incrementAndGet(), delegate));
    try {
      channel.writeInbound(
          new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/disabled"));
      channel.close().syncUninterruptibly();
      Assert.assertEquals(0, calls.get());
    } finally {
      channel.finishAndReleaseAll();
    }
  }
}
