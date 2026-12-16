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
import io.cdap.cdap.common.logging.LogSamplers;
import io.cdap.cdap.common.logging.Loggers;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.authorization.AuditLogContext;
import io.cdap.cdap.security.spi.authorization.AuditLogRequest;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandler;
import io.netty.channel.ChannelPromise;
import java.util.ArrayDeque;
import java.util.Queue;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Dedicated {@link ChannelDuplexHandler} responsible for capturing {@link AuditLogContext} events
 * from {@link SecurityRequestContext}, pairing them strictly with the active request's
 * {@code userIp} and {@link AuditLogRequest.Builder}, and publishing immediately via
 * {@link AuditLogWriter} once the handler finishes (before any subsequent keep-alive request can
 * reuse the channel).
 */
public final class AuditLogChannelHandler extends ChannelDuplexHandler {

  private static final Logger LOG = LoggerFactory.getLogger(AuditLogChannelHandler.class);
  private static final Logger OUTAGE_LOG =
      Loggers.sampling(LOG, LogSamplers.limitRate(TimeUnit.MINUTES.toMillis(1)));

  /**
   * Caller IP recorded when a request carries no {@code CDAP-UserIP} header, for example internal
   * calls between CDAP services. Matches the value CDAP sent before 6.11.2, so audit consumers never
   * receive a {@code null} caller IP.
   */
  static final String EMPTY_USER_IP = "CDAP-empty-user-ip";

  private final boolean auditLoggingEnabled;
  @Nullable
  private final AuditLogWriter auditLogWriter;
  @Nullable
  private final ChannelInboundHandler delegate;

  /**
   * Creates an {@link AuditLogChannelHandler} forwarding inbound events down the pipeline.
   *
   * @param auditLoggingEnabled whether dataplane audit logging is enabled
   * @param auditLogWriter audit log writer (may be {@code null} when disabled)
   */
  public AuditLogChannelHandler(boolean auditLoggingEnabled,
      @Nullable AuditLogWriter auditLogWriter) {
    this(auditLoggingEnabled, auditLogWriter, null);
  }

  /**
   * Creates an {@link AuditLogChannelHandler} optionally wrapping a downstream inbound handler
   * synchronously on the same worker thread (required under {@code NonStickyOrderedEventExecutor}
   * where {@code ctx.fireChannelRead} re-enqueues downstream handlers).
   *
   * @param auditLoggingEnabled whether dataplane audit logging is enabled
   * @param auditLogWriter audit log writer (may be {@code null} when disabled)
   * @param delegate optional downstream inbound handler invoked synchronously
   */
  AuditLogChannelHandler(boolean auditLoggingEnabled,
      @Nullable AuditLogWriter auditLogWriter,
      @Nullable ChannelInboundHandler delegate) {
    this.auditLoggingEnabled = auditLoggingEnabled;
    this.auditLogWriter = auditLogWriter;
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
    try {
      if (delegate != null) {
        delegate.channelRead(ctx, msg);
      } else {
        ctx.fireChannelRead(msg);
      }
    } finally {
      captureAndPublishAuditLogMetadata(ctx);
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
  public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) throws Exception {
    if (delegate != null) {
      delegate.exceptionCaught(ctx, cause);
    } else {
      super.exceptionCaught(ctx, cause);
    }
  }

  @Override
  public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise)
      throws Exception {
    publishPendingAuditLogRequest(ctx);
    super.write(ctx, msg, promise);
  }

  @Override
  public void close(ChannelHandlerContext ctx, ChannelPromise promise) throws Exception {
    try {
      publishPendingAuditLogRequest(ctx);
    } finally {
      clearAuditAttributes(ctx);
      super.close(ctx, promise);
    }
  }

  /**
   * Captures audit events, request builder, and current-request {@code userIp} populated during
   * handler invocation (including {@code AuditLogSetterHook.postCall}) and publishes immediately
   * when the request has both a builder and audit events so nothing lingers across keep-alive
   * requests.
   */
  private void captureAndPublishAuditLogMetadata(ChannelHandlerContext ctx) {
    if (!auditLoggingEnabled) {
      return;
    }
    Queue<AuditLogContext> threadQueue = SecurityRequestContext.getAuditLogQueue();
    Queue<AuditLogContext> channelQueue =
        ctx.channel().attr(ChannelAuthAttributes.AUDIT_LOG_CONTEXT_QUEUE).get();
    if (!threadQueue.isEmpty()) {
      if (channelQueue == null) {
        channelQueue = new ArrayDeque<>(threadQueue);
      } else {
        channelQueue.addAll(threadQueue);
      }
      ctx.channel().attr(ChannelAuthAttributes.AUDIT_LOG_CONTEXT_QUEUE).set(channelQueue);
    }

    String currentUserIp = SecurityRequestContext.getUserIp();
    if (currentUserIp != null) {
      ctx.channel().attr(ChannelAuthAttributes.AUDIT_LOG_USER_IP).set(currentUserIp);
    }

    AuditLogRequest.Builder builder = SecurityRequestContext.getAuditLogRequestBuilder();
    if (builder != null) {
      ctx.channel().attr(ChannelAuthAttributes.AUDIT_LOG_REQ_BUILDER).set(builder);
    }

    // WrappedHttpResponder invokes postCall() after writing the response, so both the builder and
    // audit queue are now ready on the active request thread: publish and clear immediately so a
    // reused keep-alive connection never sees stale audit state or mismatched userIp.
    if (ctx.channel().attr(ChannelAuthAttributes.AUDIT_LOG_REQ_BUILDER).get() != null) {
      publishPendingAuditLogRequest(ctx);
      clearAuditAttributes(ctx);
    }
  }

  /**
   * Publishes any pending {@link AuditLogRequest} attached to the channel and clears attributes.
   * Publish failures are logged with rate limiting and swallowed so audit sink errors never alter
   * client responses or mask handler exceptions.
   */
  private void publishPendingAuditLogRequest(ChannelHandlerContext ctx) {
    if (!auditLoggingEnabled || auditLogWriter == null) {
      return;
    }
    AuditLogRequest auditLogRequest = buildAndClearAuditLogRequest(ctx);
    if (auditLogRequest != null) {
      try {
        auditLogWriter.publish(auditLogRequest);
      } catch (Exception e) {
        OUTAGE_LOG.warn("Failed to publish audit log", e);
      }
    }
  }

  /**
   * Builds the {@link AuditLogRequest} from channel attributes and clears them afterward.
   */
  @Nullable
  private AuditLogRequest buildAndClearAuditLogRequest(ChannelHandlerContext ctx) {
    Queue<AuditLogContext> queue =
        ctx.channel().attr(ChannelAuthAttributes.AUDIT_LOG_CONTEXT_QUEUE).get();
    if (queue == null || queue.isEmpty()) {
      return null;
    }

    AuditLogRequest.Builder builder =
        ctx.channel().attr(ChannelAuthAttributes.AUDIT_LOG_REQ_BUILDER).get();
    if (builder == null) {
      builder = SecurityRequestContext.getAuditLogRequestBuilder();
    }
    if (builder == null) {
      // Wait for postCall() / channelRead finally before publishing or discarding.
      return null;
    }

    String userIp = ctx.channel().attr(ChannelAuthAttributes.AUDIT_LOG_USER_IP).get();
    if (userIp == null) {
      userIp = SecurityRequestContext.getUserIp();
    }
    if (userIp == null) {
      // Internal callers do not always send CDAP-UserIP. Audit log subscribers pass the IP to
      // Service Control, which rejects null, so publish the placeholder instead.
      userIp = EMPTY_USER_IP;
    }

    clearAuditAttributes(ctx);

    return builder
        .userIp(userIp)
        .auditLogContextQueue(queue)
        .build();
  }

  /**
   * Clears audit-related channel attributes after publication or completion.
   */
  private void clearAuditAttributes(ChannelHandlerContext ctx) {
    ctx.channel().attr(ChannelAuthAttributes.AUDIT_LOG_REQ_BUILDER).set(null);
    ctx.channel().attr(ChannelAuthAttributes.AUDIT_LOG_USER_IP).set(null);
    ctx.channel().attr(ChannelAuthAttributes.AUDIT_LOG_CONTEXT_QUEUE).set(null);
  }
}
