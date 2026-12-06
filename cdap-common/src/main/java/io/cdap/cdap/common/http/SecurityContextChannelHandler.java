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

import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.common.security.auth.AuthMetricsUtil;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.authentication.UnauthenticatedException;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.cdap.security.spi.encryption.CipherException;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandler;
import io.netty.channel.ChannelOutboundHandler;
import io.netty.channel.ChannelPromise;
import io.netty.handler.codec.DecoderException;
import io.netty.handler.codec.TooLongFrameException;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpStatusClass;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.util.ReferenceCountUtil;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Stage 3 executor-thread {@link ChannelDuplexHandler} wrapping {@code netty-http}'s
 * {@code "dispatcher"} (and {@link AuditLogChannelHandler}) synchronously on the dispatcher's
 * {@code EventExecutor}.
 *
 * <p>Reads the already-verified {@link VerifiedCaller} stored by {@link AuthenticationHandlerHook}
 * in {@link ChannelAuthAttributes#VERIFIED_CALLER}, binds it to the non-inheritable
 * {@link VerifiedCallerContext} and {@link SecurityRequestContext} for the synchronous duration of
 * handler dispatch and audit log capture, drops any trailing chunks on rejected channels, and
 * unconditionally clears both contexts in {@code finally}.
 */
public final class SecurityContextChannelHandler extends ChannelDuplexHandler {

  private static final Logger LOG = LoggerFactory.getLogger(SecurityContextChannelHandler.class);

  @Nullable
  private final MetricsCollectionService metricsCollectionService;
  @Nullable
  private final ChannelInboundHandler delegate;

  /**
   * Creates a {@link SecurityContextChannelHandler} forwarding inbound events down the pipeline.
   *
   * @param metricsCollectionService optional metrics service for rejection counters
   */
  public SecurityContextChannelHandler(
      @Nullable MetricsCollectionService metricsCollectionService) {
    this(metricsCollectionService, null);
  }

  /**
   * Creates a {@link SecurityContextChannelHandler} invoking {@code delegate} synchronously on the
   * same worker thread so thread-local caller contexts remain bound throughout dispatch even when
   * running on a {@code NonStickyOrderedEventExecutor}.
   *
   * @param metricsCollectionService optional metrics service for rejection counters
   * @param delegate optional downstream inbound/duplex handler invoked synchronously
   */
  SecurityContextChannelHandler(
      @Nullable MetricsCollectionService metricsCollectionService,
      @Nullable ChannelInboundHandler delegate) {
    this.metricsCollectionService = metricsCollectionService;
    this.delegate = delegate;
  }

  @Override
  public void handlerAdded(ChannelHandlerContext ctx) throws Exception {
    if (delegate != null) {
      delegate.handlerAdded(ctx);
    } else {
      super.handlerAdded(ctx);
    }
  }

  @Override
  public void handlerRemoved(ChannelHandlerContext ctx) throws Exception {
    if (delegate != null) {
      delegate.handlerRemoved(ctx);
    } else {
      super.handlerRemoved(ctx);
    }
  }

  @Override
  public void channelRegistered(ChannelHandlerContext ctx) throws Exception {
    if (delegate != null) {
      delegate.channelRegistered(ctx);
    } else {
      super.channelRegistered(ctx);
    }
  }

  @Override
  public void channelUnregistered(ChannelHandlerContext ctx) throws Exception {
    if (delegate != null) {
      delegate.channelUnregistered(ctx);
    } else {
      super.channelUnregistered(ctx);
    }
  }

  @Override
  public void channelActive(ChannelHandlerContext ctx) throws Exception {
    if (delegate != null) {
      delegate.channelActive(ctx);
    } else {
      super.channelActive(ctx);
    }
  }

  @Override
  public void channelInactive(ChannelHandlerContext ctx) throws Exception {
    if (delegate != null) {
      delegate.channelInactive(ctx);
    } else {
      super.channelInactive(ctx);
    }
  }

  @Override
  public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
    if (Boolean.TRUE.equals(ctx.channel().attr(ChannelAuthAttributes.REQUEST_REJECTED).get())) {
      ReferenceCountUtil.release(msg);
      return;
    }

    VerifiedCaller caller = ctx.channel().attr(ChannelAuthAttributes.VERIFIED_CALLER).get();
    if (caller == null) {
      // Fail closed: no message may reach HttpDispatcher without a VerifiedCaller.
      ctx.channel().attr(ChannelAuthAttributes.REQUEST_REJECTED).set(Boolean.TRUE);
      ReferenceCountUtil.release(msg);
      AuthMetricsUtil.recordRejection(metricsCollectionService, "missing_channel_caller");
      LOG.debug("Dropped request before dispatcher: missing VerifiedCaller on channel");
      sendStatusAndClose(ctx, HttpResponseStatus.UNAUTHORIZED);
      return;
    }

    bindThreadContexts(ctx, caller);
    try {
      if (delegate != null) {
        delegate.channelRead(ctx, msg);
      } else {
        ctx.fireChannelRead(msg);
      }
    } finally {
      VerifiedCallerContext.clear();
      SecurityRequestContext.reset();
    }
  }

  @Override
  public void channelReadComplete(ChannelHandlerContext ctx) throws Exception {
    if (delegate != null) {
      delegate.channelReadComplete(ctx);
    } else {
      super.channelReadComplete(ctx);
    }
  }

  @Override
  public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
    if (delegate != null) {
      delegate.userEventTriggered(ctx, evt);
    } else {
      super.userEventTriggered(ctx, evt);
    }
  }

  @Override
  public void channelWritabilityChanged(ChannelHandlerContext ctx) throws Exception {
    if (delegate != null) {
      delegate.channelWritabilityChanged(ctx);
    } else {
      super.channelWritabilityChanged(ctx);
    }
  }

  @Override
  public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise)
      throws Exception {
    if (msg instanceof HttpResponse
        && ((HttpResponse) msg).status().codeClass() != HttpStatusClass.INFORMATIONAL) {
      ctx.channel().attr(ChannelAuthAttributes.RESPONSE_STARTED).set(Boolean.TRUE);
    }
    if (delegate instanceof ChannelOutboundHandler) {
      ((ChannelOutboundHandler) delegate).write(ctx, msg, promise);
    } else {
      super.write(ctx, msg, promise);
    }
  }

  @Override
  public void close(ChannelHandlerContext ctx, ChannelPromise promise) throws Exception {
    if (delegate instanceof ChannelOutboundHandler) {
      ((ChannelOutboundHandler) delegate).close(ctx, promise);
    } else {
      super.close(ctx, promise);
    }
  }

  @Override
  public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
    ctx.channel().attr(ChannelAuthAttributes.REQUEST_REJECTED).set(Boolean.TRUE);
    ctx.channel().attr(ChannelAuthAttributes.VERIFIED_CALLER).set(null);
    VerifiedCallerContext.clear();
    SecurityRequestContext.reset();

    boolean responseStarted =
        Boolean.TRUE.equals(ctx.channel().attr(ChannelAuthAttributes.RESPONSE_STARTED).get());
    if (cause instanceof TooLongFrameException) {
      AuthMetricsUtil.recordRejection(metricsCollectionService, "payload_too_large");
      LOG.debug("Request payload exceeded limit in channel pipeline: {}", cause.getMessage());
      closeOrSendStatus(ctx, responseStarted, HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE);
      return;
    }
    if (cause instanceof DecoderException) {
      AuthMetricsUtil.recordRejection(metricsCollectionService, "pipeline_decode_error");
      LOG.debug("Malformed HTTP payload in channel pipeline: {}", cause.getMessage());
      closeOrSendStatus(ctx, responseStarted, HttpResponseStatus.BAD_REQUEST);
      return;
    }
    if (cause instanceof UnauthenticatedException || cause instanceof CipherException) {
      AuthMetricsUtil.recordRejection(metricsCollectionService, "pipeline_unauthenticated");
      LOG.debug("Authentication failure in channel pipeline: {}", cause.getMessage());
      closeOrSendStatus(ctx, responseStarted, HttpResponseStatus.UNAUTHORIZED);
      return;
    }
    if (cause instanceof UnauthorizedException) {
      AuthMetricsUtil.recordRejection(metricsCollectionService, "pipeline_unauthorized");
      LOG.debug("Authorization failure in channel pipeline: {}", cause.getMessage());
      closeOrSendStatus(ctx, responseStarted, HttpResponseStatus.FORBIDDEN);
      return;
    }
    LOG.error("Unexpected internal error in HTTP channel pipeline", cause);
    closeOrSendStatus(ctx, responseStarted, HttpResponseStatus.INTERNAL_SERVER_ERROR);
  }

  /**
   * Populates {@link VerifiedCallerContext} (non-inheritable) and {@link SecurityRequestContext}
   * from the channel's {@link VerifiedCaller}. For {@link CallerTrustTier#ANONYMOUS},
   * {@link SecurityRequestContext} stays empty while {@link VerifiedCallerContext} holds
   * {@code ANONYMOUS} so system authentication contexts fail closed.
   */
  private void bindThreadContexts(ChannelHandlerContext ctx, VerifiedCaller caller) {
    SecurityRequestContext.reset();
    VerifiedCallerContext.set(caller);
    String userIp = caller.getUserIp().orElse(null);
    ctx.channel().attr(ChannelAuthAttributes.AUDIT_LOG_USER_IP).set(userIp);

    if (caller.getTrustTier() == CallerTrustTier.ANONYMOUS) {
      if (userIp != null) {
        SecurityRequestContext.setUserIp(userIp);
      }
      return;
    }

    SecurityRequestContext.setUserId(caller.getPrincipalName());
    caller.getCredential().ifPresent(SecurityRequestContext::setUserCredential);
    if (userIp != null) {
      SecurityRequestContext.setUserIp(userIp);
    }
  }

  /**
   * Closes the channel directly if response headers were already written or the channel is
   * inactive; otherwise writes a generic error status response and closes the channel.
   */
  private void closeOrSendStatus(ChannelHandlerContext ctx, boolean responseStarted,
      HttpResponseStatus status) {
    if (responseStarted || !ctx.channel().isActive()) {
      ctx.close();
      return;
    }
    sendStatusAndClose(ctx, status);
  }

  /**
   * Sends a generic status response with zero content length and {@code Connection: close}, then
   * closes the channel.
   */
  private void sendStatusAndClose(ChannelHandlerContext ctx, HttpResponseStatus status) {
    HttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, status);
    HttpUtil.setContentLength(response, 0);
    HttpUtil.setKeepAlive(response, false);
    ctx.channel().writeAndFlush(response).addListener(ChannelFutureListener.CLOSE);
  }
}
