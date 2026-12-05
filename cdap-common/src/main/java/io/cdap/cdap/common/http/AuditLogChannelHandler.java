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
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Queue;
import javax.annotation.Nullable;

/**
 * Dedicated {@link ChannelDuplexHandler} responsible for capturing {@link AuditLogContext} events
 * from {@link SecurityRequestContext}, pairing them strictly with the active request's
 * {@code userIp} and {@link AuditLogRequest.Builder}, and publishing immediately via
 * {@link AuditLogWriter} once the handler finishes (before any subsequent keep-alive request can
 * reuse the channel).
 */
public final class AuditLogChannelHandler extends ChannelDuplexHandler {

  public static final String HANDLER_NAME = "audit-log";

  private final boolean auditLoggingEnabled;
  @Nullable
  private final AuditLogWriter auditLogWriter;

  /**
   * Creates an {@link AuditLogChannelHandler}.
   *
   * @param auditLoggingEnabled whether dataplane audit logging is enabled
   * @param auditLogWriter audit log writer (may be {@code null} when disabled)
   */
  public AuditLogChannelHandler(boolean auditLoggingEnabled,
      @Nullable AuditLogWriter auditLogWriter) {
    this.auditLoggingEnabled = auditLoggingEnabled;
    this.auditLogWriter = auditLogWriter;
  }

  @Override
  public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
    try {
      ctx.fireChannelRead(msg);
    } finally {
      captureAndPublishAuditLogMetadata(ctx);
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
  private void captureAndPublishAuditLogMetadata(ChannelHandlerContext ctx) throws IOException {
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
   */
  private void publishPendingAuditLogRequest(ChannelHandlerContext ctx) throws IOException {
    if (!auditLoggingEnabled || auditLogWriter == null) {
      return;
    }
    AuditLogRequest auditLogRequest = buildAndClearAuditLogRequest(ctx);
    if (auditLogRequest != null) {
      auditLogWriter.publish(auditLogRequest);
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
