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
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.HttpContent;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaders;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpStatusClass;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.LastHttpContent;
import io.netty.util.ReferenceCountUtil;
import java.util.Collections;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Stage 1 pre-router Netty {@link ChannelDuplexHandler} running on the I/O event loop immediately
 * before {@code netty-http}'s {@code "router"} handler.
 *
 * <p>Enforces three pre-routing invariants:
 * <ol>
 *   <li><b>Anti-pipelining:</b> Tracks an {@code inFlight} flag cleared only after BOTH the
 *       inbound request's {@link LastHttpContent} has arrived AND the outbound final (non-1xx)
 *       response's {@link LastHttpContent} has been written. Any second {@link HttpRequest}
 *       arriving while {@code inFlight} is true is rejected with {@code 400 Bad Request} and the
 *       connection is closed immediately before {@code RequestRouter} sees it.</li>
 *   <li><b>Request-target hygiene:</b> Requires origin-form targets (starting with {@code '/'},
 *       never {@code "//"} or absolute-form {@code "http://..."}), rejects double slashes
 *       ({@code "//"}), control/null bytes, backslashes ({@code '\'} / {@code "%5c"}), malformed
 *       percent-escapes, illegal URI characters, and dot-segments ({@code '.'}, {@code ".."},
 *       {@code "%2e"}) while preserving legal dotted IDs (such as {@code "a..b"}), Base64 state
 *       keys, and {@code "%2F"}-encoded connection names.</li>
 *   <li><b>Identity header uniqueness:</b> Rejects duplicate {@code CDAP-UserId},
 *       {@code X-CDAP-Runtime-Token}, or {@code CDAP-UserIP} headers.</li>
 * </ol>
 *
 * <p>Client-triggered rejections emit metrics and {@code DEBUG} logs only (never {@code WARN} or
 * {@code ERROR}).
 */
public final class RequestGuardChannelHandler extends ChannelDuplexHandler {

  public static final String HANDLER_NAME = "request-guard";

  private static final Logger LOG = LoggerFactory.getLogger(RequestGuardChannelHandler.class);

  @Nullable
  private final MetricsCollectionService metricsCollectionService;
  private final HttpRequestTargetValidator targetValidator;

  // All fields below are mutated strictly on the channel's single-threaded I/O EventLoop.
  private boolean inFlight;
  private boolean inboundComplete;
  private boolean outboundFinalComplete;
  private boolean currentResponseInformational;
  private boolean closing;

  /**
   * Creates a {@link RequestGuardChannelHandler} that rejects leading {@code "//"} authority-form
   * targets while permitting duplicate internal path slashes to normalize cleanly for existing
   * clients.
   *
   * @param metricsCollectionService optional metrics service for rejection counters
   */
  public RequestGuardChannelHandler(@Nullable MetricsCollectionService metricsCollectionService) {
    this(metricsCollectionService, false);
  }

  /**
   * Package-private constructor permitting configurable double-slash behavior.
   *
   * @param metricsCollectionService optional metrics service
   * @param rejectDoubleSlash whether {@code "//"} inside paths is rejected
   */
  RequestGuardChannelHandler(@Nullable MetricsCollectionService metricsCollectionService,
      boolean rejectDoubleSlash) {
    this.metricsCollectionService = metricsCollectionService;
    this.targetValidator = new HttpRequestTargetValidator(rejectDoubleSlash);
  }

  @Override
  public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
    if (closing) {
      ReferenceCountUtil.release(msg);
      return;
    }

    if (msg instanceof HttpRequest) {
      HttpRequest request = (HttpRequest) msg;
      if (inFlight) {
        rejectBadRequest(ctx, msg, "pipelined_request");
        return;
      }

      if (request.decoderResult().isFailure()) {
        rejectBadRequest(ctx, msg, "http_decode_failure");
        return;
      }

      String targetRejection = validateRequestTarget(request.uri());
      if (targetRejection != null) {
        rejectBadRequest(ctx, msg, targetRejection);
        return;
      }

      String headerRejection = validateIdentityHeaders(request.headers());
      if (headerRejection != null) {
        rejectBadRequest(ctx, msg, headerRejection);
        return;
      }

      inFlight = true;
      inboundComplete = msg instanceof LastHttpContent;
      outboundFinalComplete = false;
      currentResponseInformational = false;

      // Mark that Stage 1 framing/URI/header checks passed for this request. Per-request auth and
      // audit attributes are reset on the worker OrderedEventExecutor by
      // WorkerRoutingChannelHandler strictly after any previous keep-alive request finishes.
      ctx.channel().attr(ChannelAuthAttributes.REQUEST_REJECTED).set(Boolean.FALSE);
      ctx.channel().attr(ChannelAuthAttributes.GUARD_PASSED).set(Boolean.TRUE);
      ctx.fireChannelRead(msg);
      return;
    }

    if (msg instanceof HttpContent) {
      HttpContent content = (HttpContent) msg;
      if (Boolean.TRUE.equals(ctx.channel().attr(ChannelAuthAttributes.REQUEST_REJECTED).get())) {
        ReferenceCountUtil.release(msg);
        return;
      }
      if (content.decoderResult().isFailure()) {
        rejectBadRequest(ctx, msg, "http_content_decode_failure");
        return;
      }
      if (msg instanceof LastHttpContent) {
        inboundComplete = true;
        if (outboundFinalComplete) {
          inFlight = false;
        }
      }
      ctx.fireChannelRead(msg);
      return;
    }

    ctx.fireChannelRead(msg);
  }

  @Override
  public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise)
      throws Exception {
    if (msg instanceof HttpResponse) {
      HttpResponse response = (HttpResponse) msg;
      currentResponseInformational =
          response.status().codeClass() == HttpStatusClass.INFORMATIONAL;
    }
    ChannelPromise effectivePromise = promise;
    if (msg instanceof LastHttpContent) {
      if (!currentResponseInformational) {
        outboundFinalComplete = true;
        if (Boolean.TRUE.equals(ctx.channel().attr(ChannelAuthAttributes.REQUEST_REJECTED).get())) {
          closing = true;
          effectivePromise = promise.isVoid() ? ctx.newPromise() : promise;
          effectivePromise.addListener(ChannelFutureListener.CLOSE);
        } else if (inboundComplete) {
          inFlight = false;
        }
      }
      currentResponseInformational = false;
    }
    super.write(ctx, msg, effectivePromise);
  }

  @Override
  public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
    if (closing) {
      ctx.close();
      return;
    }
    closing = true;
    recordRejection("guard_exception");
    LOG.debug("Closing channel after pre-router error: {}", cause.getMessage());
    sendBadRequestAndClose(ctx);
  }

  /**
   * Validates the wire request target against origin-form, fragment, control-byte,
   * percent-encoding, backslash, double-slash, encoded-slash, and dot-segment hygiene rules via
   * {@link HttpRequestTargetValidator}.
   *
   * @param rawUri wire request target
   * @return rejection reason tag, or {@code null} when valid
   */
  @Nullable
  String validateRequestTarget(@Nullable String rawUri) {
    return targetValidator.validate(rawUri);
  }

  /**
   * Rejects duplicate identity headers so forwarders and authenticators always observe a single
   * unambiguous identity value.
   */
  @Nullable
  private String validateIdentityHeaders(HttpHeaders headers) {
    if (headers.getAll(Constants.Security.Headers.USER_ID).size() > 1) {
      return "duplicate_user_id_header";
    }
    if (headers.getAll(Constants.Security.Headers.RUNTIME_TOKEN).size() > 1) {
      return "duplicate_runtime_token_header";
    }
    if (headers.getAll(Constants.Security.Headers.USER_IP).size() > 1) {
      return "duplicate_user_ip_header";
    }
    if (headers.getAll(HttpHeaderNames.AUTHORIZATION).size() > 1) {
      return "duplicate_authorization_header";
    }
    if (headers.getAll(Constants.Security.Headers.IMPERSONATION_USER).size() > 1) {
      return "duplicate_impersonation_user_header";
    }
    if (headers.getAll(Constants.Security.Headers.TASK_ID).size() > 1) {
      return "duplicate_task_id_header";
    }
    return null;
  }

  /**
   * Releases the inbound message, records metrics at DEBUG only, sends a generic 400 Bad Request,
   * and closes the channel.
   */
  private void rejectBadRequest(ChannelHandlerContext ctx, Object msg, String reason) {
    closing = true;
    ctx.channel().attr(ChannelAuthAttributes.GUARD_PASSED).set(Boolean.FALSE);
    ctx.channel().attr(ChannelAuthAttributes.REQUEST_REJECTED).set(Boolean.TRUE);
    ctx.channel().attr(ChannelAuthAttributes.VERIFIED_CALLER).set(null);
    ReferenceCountUtil.release(msg);
    recordRejection(reason);
    LOG.debug("Rejected malformed or pipelined HTTP request ({})", reason);
    sendBadRequestAndClose(ctx);
  }

  /**
   * Writes a generic {@code 400 Bad Request} with {@code Connection: close} and closes the channel.
   */
  private void sendBadRequestAndClose(ChannelHandlerContext ctx) {
    DefaultFullHttpResponse response = new DefaultFullHttpResponse(
        HttpVersion.HTTP_1_1, HttpResponseStatus.BAD_REQUEST);
    HttpUtil.setContentLength(response, 0);
    HttpUtil.setKeepAlive(response, false);
    ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE);
  }

  /**
   * Emits a rejection counter metric tagged with {@code reason}.
   */
  private void recordRejection(String reason) {
    if (metricsCollectionService != null) {
      metricsCollectionService.getContext(Collections.singletonMap(
              Constants.Metrics.Authorization.AUTH_REJECT_REASON_TAG, reason))
          .increment(Constants.Metrics.Authorization.AUTH_REJECTED, 1L);
    }
  }
}
