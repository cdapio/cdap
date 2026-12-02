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
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.authentication.UnauthenticatedException;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.cdap.security.spi.encryption.CipherException;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.util.ReferenceCountUtil;
import java.util.Collections;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Stage 3 executor-thread {@link ChannelInboundHandlerAdapter} placed immediately before
 * {@code netty-http}'s {@code "dispatcher"} on the dispatcher's {@code EventExecutor}.
 *
 * <p>Reads the already-verified {@link VerifiedCaller} stored by {@link AuthenticationHandlerHook}
 * in {@link ChannelAuthAttributes#VERIFIED_CALLER}, binds it to the non-inheritable
 * {@link VerifiedCallerContext} and {@link SecurityRequestContext} for the duration of handler
 * dispatch, drops any trailing chunks on rejected channels, and unconditionally clears both
 * contexts in {@code finally}.
 */
public final class SecurityContextChannelHandler extends ChannelInboundHandlerAdapter {

  public static final String HANDLER_NAME = "security-context";

  private static final Logger LOG = LoggerFactory.getLogger(SecurityContextChannelHandler.class);

  @Nullable
  private final MetricsCollectionService metricsCollectionService;

  /**
   * Creates a {@link SecurityContextChannelHandler}.
   *
   * @param metricsCollectionService optional metrics service for rejection counters
   */
  public SecurityContextChannelHandler(
      @Nullable MetricsCollectionService metricsCollectionService) {
    this.metricsCollectionService = metricsCollectionService;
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
      recordRejection("missing_channel_caller");
      LOG.debug("Dropped request before dispatcher: missing VerifiedCaller on channel");
      sendStatusAndClose(ctx, HttpResponseStatus.UNAUTHORIZED);
      return;
    }

    bindThreadContexts(ctx, caller);
    try {
      ctx.fireChannelRead(msg);
    } finally {
      VerifiedCallerContext.clear();
      SecurityRequestContext.reset();
    }
  }

  @Override
  public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
    ctx.channel().attr(ChannelAuthAttributes.REQUEST_REJECTED).set(Boolean.TRUE);
    ctx.channel().attr(ChannelAuthAttributes.VERIFIED_CALLER).set(null);
    VerifiedCallerContext.clear();
    SecurityRequestContext.reset();

    if (cause instanceof UnauthenticatedException || cause instanceof CipherException) {
      recordRejection("pipeline_unauthenticated");
      LOG.debug("Authentication failure in channel pipeline: {}", cause.getMessage());
      sendStatusAndClose(ctx, HttpResponseStatus.UNAUTHORIZED);
      return;
    }
    if (cause instanceof UnauthorizedException) {
      recordRejection("pipeline_unauthorized");
      LOG.debug("Authorization failure in channel pipeline: {}", cause.getMessage());
      sendStatusAndClose(ctx, HttpResponseStatus.FORBIDDEN);
      return;
    }
    LOG.error("Unexpected internal error in HTTP channel pipeline", cause);
    sendStatusAndClose(ctx, HttpResponseStatus.INTERNAL_SERVER_ERROR);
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
   * Sends a generic status response with zero content length and {@code Connection: close}, then
   * closes the channel.
   */
  private void sendStatusAndClose(ChannelHandlerContext ctx, HttpResponseStatus status) {
    HttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, status);
    HttpUtil.setContentLength(response, 0);
    HttpUtil.setKeepAlive(response, false);
    ctx.channel().writeAndFlush(response).addListener(ChannelFutureListener.CLOSE);
  }

  /**
   * Records a rejection metric without emitting WARN/ERROR logs.
   */
  private void recordRejection(String reason) {
    if (metricsCollectionService != null) {
      metricsCollectionService.getContext(Collections.singletonMap(
              Constants.Metrics.Authorization.AUTH_REJECT_REASON_TAG, reason))
          .increment(Constants.Metrics.Authorization.AUTH_REJECTED, 1L);
    }
  }
}
