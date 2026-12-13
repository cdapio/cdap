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
import io.cdap.cdap.common.security.auth.AuthenticationRequest;
import io.cdap.cdap.common.security.auth.HandlerKey;
import io.cdap.cdap.common.security.auth.RequestAuthenticator;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.security.spi.authentication.UnauthenticatedException;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.http.AbstractHandlerHook;
import io.cdap.http.HttpResponder;
import io.cdap.http.internal.HandlerInfo;
import io.netty.channel.Channel;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaderValues;
import io.netty.handler.codec.http.HttpHeaders;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Non-removable {@link AbstractHandlerHook} executing inside {@code netty-http}'s
 * {@code RequestRouter} (wrapped by {@link WorkerRoutingChannelHandler} on the worker executor
 * group) on the resolved {@link HandlerInfo} before {@code HttpObjectAggregator} or
 * {@code HttpServerExpectContinueHandler} is attached.
 *
 * <p>Authenticates and enforces the resolved {@link HandlerKey} policy via
 * {@link RequestAuthenticator}, storing the resulting {@link VerifiedCaller} directly into the
 * channel attribute {@link ChannelAuthAttributes#VERIFIED_CALLER} (never via HTTP headers). On
 * denial, marks the channel rejected, writes a generic {@code 401} or {@code 403} response with
 * {@code Connection: close}, and returns {@code false} so no request body is buffered.
 */
public final class AuthenticationHandlerHook extends AbstractHandlerHook {

  private static final Logger LOG = LoggerFactory.getLogger(AuthenticationHandlerHook.class);
  private static final String BAD_REQUEST_BODY = "Bad Request";
  private static final String UNAUTHORIZED_BODY = "Unauthorized";
  private static final String FORBIDDEN_BODY = "Forbidden";
  private static final String INTERNAL_ERROR_BODY = "Internal Server Error";

  private final RequestAuthenticator requestAuthenticator;
  private final HttpRequestTargetValidator targetValidator = new HttpRequestTargetValidator();

  /**
   * Creates an {@link AuthenticationHandlerHook} backed by {@code requestAuthenticator}.
   *
   * @param requestAuthenticator server request authenticator
   */
  public AuthenticationHandlerHook(RequestAuthenticator requestAuthenticator) {
    this.requestAuthenticator = Objects.requireNonNull(requestAuthenticator,
        "requestAuthenticator");
  }

  @Override
  public boolean preCall(HttpRequest request, HttpResponder responder, HandlerInfo handlerInfo) {
    Channel channel = WorkerRoutingChannelHandler.currentChannel();
    if (channel == null) {
      // Fail closed if RequestGuardChannelHandler or WorkerRoutingChannelHandler was bypassed.
      LOG.debug("Rejected request because pre-router RequestGuardChannelHandler was not active");
      sendGenericError(responder, HttpResponseStatus.UNAUTHORIZED, UNAUTHORIZED_BODY);
      return false;
    }

    String canonicalPath = targetValidator.extractCanonicalPath(request.uri());
    String extractedRawPath = targetValidator.extractRawPath(request.uri());
    if (canonicalPath == null || extractedRawPath == null) {
      markRejected(channel);
      sendGenericError(responder, HttpResponseStatus.BAD_REQUEST, BAD_REQUEST_BODY);
      return false;
    }
    HandlerKey handlerKey = new HandlerKey(handlerInfo.getHandlerName(),
        handlerInfo.getMethodName(), request.method().name());

    AuthenticationRequest authRequest = buildAuthenticationRequest(request, extractedRawPath,
        canonicalPath, channel);
    try {
      VerifiedCaller verifiedCaller = requestAuthenticator.authenticate(authRequest, handlerKey);
      channel.attr(ChannelAuthAttributes.VERIFIED_CALLER).set(verifiedCaller);
      channel.attr(ChannelAuthAttributes.REQUEST_REJECTED).set(Boolean.FALSE);
      return true;
    } catch (UnauthenticatedException e) {
      markRejected(channel);
      sendGenericError(responder, HttpResponseStatus.UNAUTHORIZED, UNAUTHORIZED_BODY);
      return false;
    } catch (UnauthorizedException e) {
      markRejected(channel);
      sendGenericError(responder, HttpResponseStatus.FORBIDDEN, FORBIDDEN_BODY);
      return false;
    } catch (RuntimeException e) {
      markRejected(channel);
      LOG.error("Unexpected authentication pipeline error on {}", handlerKey, e);
      sendGenericError(responder, HttpResponseStatus.INTERNAL_SERVER_ERROR, INTERNAL_ERROR_BODY);
      return false;
    }
  }

  /**
   * Builds an immutable {@link AuthenticationRequest} snapshot from the Netty request and channel.
   */
  private AuthenticationRequest buildAuthenticationRequest(HttpRequest request, String rawPath,
      String normalizedPath, Channel channel) {
    HttpHeaders nettyHeaders = request.headers();
    Map<String, List<String>> headerMap = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    for (Map.Entry<String, String> entry : nettyHeaders) {
      headerMap.computeIfAbsent(entry.getKey(), k -> new ArrayList<>()).add(entry.getValue());
    }
    return new AuthenticationRequest.Builder(request.method().name(), request.uri(), normalizedPath)
        .setRawPath(rawPath)
        .setUserId(nettyHeaders.get(Constants.Security.Headers.USER_ID))
        .setRuntimeTokenHeader(nettyHeaders.get(Constants.Security.Headers.RUNTIME_TOKEN))
        .setUserIp(nettyHeaders.get(Constants.Security.Headers.USER_IP))
        .setAuthorizationHeader(nettyHeaders.get(HttpHeaderNames.AUTHORIZATION))
        .setRemoteAddress(channel.remoteAddress())
        .setHeaders(headerMap)
        .build();
  }

  /**
   * Clears verified caller state and marks the channel rejected so any trailing content chunks are
   * dropped.
   */
  private void markRejected(Channel channel) {
    channel.attr(ChannelAuthAttributes.VERIFIED_CALLER).set(null);
    channel.attr(ChannelAuthAttributes.REQUEST_REJECTED).set(Boolean.TRUE);
  }

  /**
   * Sends a generic authentication or authorization failure response with
   * {@code Connection: close} and no internal error details.
   */
  private void sendGenericError(HttpResponder responder, HttpResponseStatus status, String body) {
    DefaultHttpHeaders headers = new DefaultHttpHeaders();
    headers.set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
    responder.sendString(status, body, headers);
  }
}
