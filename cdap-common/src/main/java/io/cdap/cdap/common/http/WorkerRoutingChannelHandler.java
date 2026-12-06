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

import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandler;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.util.ReferenceCountUtil;
import java.util.Objects;
import javax.annotation.Nullable;

/**
 * Worker-executor wrapper around {@code netty-http}'s {@code "router"} ({@code RequestRouter})
 * registered under the same {@code "router"} handler name on {@code dispatcher}'s per-channel
 * {@code OrderedEventExecutor}.
 *
 * <p>Running {@code RequestRouter} on the worker executor moves all route matching and
 * {@link AuthenticationHandlerHook#preCall} cryptographic verification (HMAC + AEAD decryption)
 * off the Netty I/O event loop while still rejecting unauthenticated requests on headers before
 * {@code RequestRouter} attaches {@code HttpObjectAggregator} or
 * {@code HttpServerExpectContinueHandler}. Because this handler shares the channel's FIFO
 * {@code OrderedEventExecutor} with {@link SecurityContextChannelHandler},
 * {@link AuditLogChannelHandler}, and {@code HttpDispatcher}, per-request channel attributes are
 * reset strictly after any prior keep-alive request completes dispatch and audit cleanup.
 */
final class WorkerRoutingChannelHandler extends ChannelInboundHandlerAdapter {

  private static final ThreadLocal<Channel> CURRENT_ROUTING_CHANNEL = new ThreadLocal<>();

  private final ChannelInboundHandler delegate;

  /**
   * Wraps {@code netty-http}'s {@code "router"} inbound handler so it can be re-registered on
   * {@code dispatcher}'s worker executor group without violating Netty's non-{@code @Sharable}
   * multiplicity check.
   *
   * @param delegate the original {@code "router"} handler removed from the I/O event loop
   */
  WorkerRoutingChannelHandler(ChannelInboundHandler delegate) {
    this.delegate = Objects.requireNonNull(delegate, "delegate");
  }

  /**
   * Returns the Netty {@link Channel} currently executing inside {@code RequestRouter} on the
   * worker executor, allowing {@link AuthenticationHandlerHook} to bind {@code VerifiedCaller}
   * into a typed channel attribute without using mutable HTTP headers.
   *
   * @return active channel, or {@code null} if {@link RequestGuardChannelHandler} was bypassed
   */
  @Nullable
  static Channel currentChannel() {
    return CURRENT_ROUTING_CHANNEL.get();
  }

  @Override
  public void handlerAdded(ChannelHandlerContext ctx) throws Exception {
    delegate.handlerAdded(ctx);
  }

  @Override
  public void handlerRemoved(ChannelHandlerContext ctx) throws Exception {
    delegate.handlerRemoved(ctx);
  }

  @Override
  public void channelRegistered(ChannelHandlerContext ctx) throws Exception {
    delegate.channelRegistered(ctx);
  }

  @Override
  public void channelUnregistered(ChannelHandlerContext ctx) throws Exception {
    delegate.channelUnregistered(ctx);
  }

  @Override
  public void channelActive(ChannelHandlerContext ctx) throws Exception {
    delegate.channelActive(ctx);
  }

  @Override
  public void channelInactive(ChannelHandlerContext ctx) throws Exception {
    delegate.channelInactive(ctx);
  }

  @Override
  public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
    if (Boolean.TRUE.equals(ctx.channel().attr(ChannelAuthAttributes.REQUEST_REJECTED).get())) {
      ReferenceCountUtil.release(msg);
      return;
    }

    if (msg instanceof HttpRequest) {
      // Reset per-request auth and audit attributes on the worker OrderedEventExecutor strictly
      // after any previous keep-alive request has completed dispatch and audit publication.
      ctx.channel().attr(ChannelAuthAttributes.VERIFIED_CALLER).set(null);
      ctx.channel().attr(ChannelAuthAttributes.REQUEST_REJECTED).set(Boolean.FALSE);
      ctx.channel().attr(ChannelAuthAttributes.RESPONSE_STARTED).set(Boolean.FALSE);
      ctx.channel().attr(ChannelAuthAttributes.AUDIT_LOG_REQ_BUILDER).set(null);
      ctx.channel().attr(ChannelAuthAttributes.AUDIT_LOG_USER_IP).set(null);
      ctx.channel().attr(ChannelAuthAttributes.AUDIT_LOG_CONTEXT_QUEUE).set(null);

      // Consume the Stage-1 guard token; if RequestGuardChannelHandler did not pass this request,
      // leave CURRENT_ROUTING_CHANNEL unset so AuthenticationHandlerHook fails closed with 401.
      boolean guardPassed = Boolean.TRUE.equals(
          ctx.channel().attr(ChannelAuthAttributes.GUARD_PASSED).getAndSet(Boolean.FALSE));
      if (guardPassed) {
        CURRENT_ROUTING_CHANNEL.set(ctx.channel());
      }
      try {
        delegate.channelRead(ctx, msg);
      } finally {
        CURRENT_ROUTING_CHANNEL.remove();
      }
      return;
    }

    delegate.channelRead(ctx, msg);
  }

  @Override
  public void channelReadComplete(ChannelHandlerContext ctx) throws Exception {
    delegate.channelReadComplete(ctx);
  }

  @Override
  public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
    delegate.userEventTriggered(ctx, evt);
  }

  @Override
  public void channelWritabilityChanged(ChannelHandlerContext ctx) throws Exception {
    delegate.channelWritabilityChanged(ctx);
  }

  @Override
  public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) throws Exception {
    delegate.exceptionCaught(ctx, cause);
  }
}
