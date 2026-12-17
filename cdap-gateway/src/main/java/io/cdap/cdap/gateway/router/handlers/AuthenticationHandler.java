/*
 * Copyright © 2017-2021 Cask Data, Inc.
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

package io.cdap.cdap.gateway.router.handlers;

import com.google.common.cache.Cache;
import com.google.common.util.concurrent.UncheckedExecutionException;
import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.http.HttpRequestTargetValidator;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.logging.AuditLogEntry;
import io.cdap.cdap.common.utils.Networks;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.AuthenticationMode;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.auth.UserIdentityExtractionException;
import io.cdap.cdap.security.auth.UserIdentityExtractionResponse;
import io.cdap.cdap.security.auth.UserIdentityExtractionState;
import io.cdap.cdap.security.auth.UserIdentityExtractor;
import io.cdap.cdap.security.auth.UserIdentityPair;
import io.cdap.cdap.security.spi.encryption.CipherException;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandler;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.HttpContent;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaders;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.LastHttpContent;
import io.netty.util.ReferenceCountUtil;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Collections;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A {@link ChannelInboundHandler} for authenticating all incoming HTTP requests at the Router
 * perimeter in both {@code PROXY} and {@code MANAGED} authentication modes.
 */
public class AuthenticationHandler extends ChannelInboundHandlerAdapter {

  private static final Logger LOG = LoggerFactory.getLogger(AuthenticationHandler.class);
  private static final Logger AUDIT_LOGGER = LoggerFactory.getLogger(
      Constants.Router.AUDIT_LOGGER_NAME);
  private static final long PROXY_MINTED_EXTERNAL_TOKEN_TTL_MS = TimeUnit.MINUTES.toMillis(5L);
  public static final long PROXY_MINTED_EXTERNAL_TOKEN_CACHE_TTL_MS =
      TimeUnit.MINUTES.toMillis(4L);
  public static final long PROXY_MINTED_EXTERNAL_TOKEN_CACHE_MAX_SIZE = 10_000L;
  private static final String STATIC_UNAUTHORIZED_BODY =
      "{\"error\":\"unauthorized\",\"error_description\":\"Authentication failed\"}";
  private static final String STATIC_BAD_REQUEST_BODY =
      "{\"error\":\"bad_request\",\"error_description\":\"Malformed request target\"}";
  private static final String STATIC_MALFORMED_CONTENT_BODY =
      "{\"error\":\"bad_request\",\"error_description\":\"Malformed request content\"}";
  private static final String STATIC_SERVICE_UNAVAILABLE_BODY =
      "{\"error\":\"service_unavailable\",\"error_description\":\"Authentication service unavailable\"}";

  private final String realm;
  @Nullable
  private final Pattern bypassPattern;
  private final boolean auditLogEnabled;
  private final AuthenticationMode authenticationMode;
  private final boolean internalAuthEnabled;
  @Nullable
  private final String proxyUserIdHeader;
  private final UserIdentityExtractor userIdentityExtractor;
  private final CredentialCipherService credentialCipherService;
  @Nullable
  private final TokenManager tokenManager;
  @Nullable
  private final Codec<AccessToken> accessTokenCodec;
  private final Supplier<JsonArray> authServerUrlsSupplier;
  @Nullable
  private final Cache<String, String> proxyMintedTokenCache;
  private final HttpRequestTargetValidator targetValidator =
      new HttpRequestTargetValidator();
  @Nullable
  private HttpRequest currentRequest;
  private boolean closing;

  /**
   * Constructs a hardened {@link AuthenticationHandler} sharing Router-wide discovery, bypass
   * regex, and bearer-less {@code PROXY} token cache resources.
   *
   * @param cConf cluster configuration
   * @param userIdentityExtractor configured identity extractor
   * @param credentialCipherService unified AEAD credential cipher service
   * @param tokenManager optional token manager for minting short-lived external tokens in
   *     bearer-less {@code PROXY} mode
   * @param accessTokenCodec optional exposed access token codec
   * @param authServerUrlsSupplier non-blocking supplier of {@code auth_uri} entries for
   *     {@code MANAGED} mode
   * @param proxyMintedTokenCache optional shared cache of signed external tokens keyed by username
   *     (non-null in {@code PROXY} mode)
   * @param bypassPattern optional precompiled bypass path regex
   */
  public AuthenticationHandler(CConfiguration cConf,
      UserIdentityExtractor userIdentityExtractor,
      CredentialCipherService credentialCipherService,
      @Nullable TokenManager tokenManager,
      @Nullable Codec<AccessToken> accessTokenCodec,
      Supplier<JsonArray> authServerUrlsSupplier,
      @Nullable Cache<String, String> proxyMintedTokenCache,
      @Nullable Pattern bypassPattern) {
    Objects.requireNonNull(cConf, "cConf");
    this.realm = cConf.get(Constants.Security.CFG_REALM);
    this.bypassPattern = bypassPattern;
    this.auditLogEnabled = cConf.getBoolean(Constants.Router.ROUTER_AUDIT_LOG_ENABLED);
    this.authenticationMode = cConf.getEnum(Constants.Security.Authentication.MODE,
        AuthenticationMode.MANAGED);
    this.internalAuthEnabled = cConf.getBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, false);
    String rawProxyHeader =
        cConf.getTrimmed(Constants.Security.Authentication.PROXY_USER_ID_HEADER);
    this.proxyUserIdHeader = (rawProxyHeader == null || rawProxyHeader.isEmpty())
        ? null : rawProxyHeader;
    this.userIdentityExtractor = Objects.requireNonNull(userIdentityExtractor,
        "userIdentityExtractor");
    this.credentialCipherService = Objects.requireNonNull(credentialCipherService,
        "credentialCipherService");
    this.tokenManager = tokenManager;
    this.accessTokenCodec = accessTokenCodec;
    this.authServerUrlsSupplier = Objects.requireNonNull(authServerUrlsSupplier,
        "authServerUrlsSupplier");
    this.proxyMintedTokenCache = proxyMintedTokenCache;
  }

  @Override
  public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
    if (closing) {
      ReferenceCountUtil.release(msg);
      return;
    }
    if (!(msg instanceof HttpRequest)) {
      if (msg instanceof HttpContent) {
        HttpContent content = (HttpContent) msg;
        if (content.decoderResult().isFailure()) {
          closing = true;
          ReferenceCountUtil.release(msg);
          HttpRequest activeRequest = currentRequest;
          currentRequest = null;
          if (ctx.channel().isActive()) {
            writeStaticErrorAndClose(ctx, activeRequest, HttpResponseStatus.BAD_REQUEST,
                STATIC_MALFORMED_CONTENT_BODY, null);
          }
          return;
        }
        if (msg instanceof LastHttpContent) {
          currentRequest = null;
        }
      }
      ctx.fireChannelRead(msg);
      return;
    }

    HttpRequest request = (HttpRequest) msg;
    currentRequest = null;
    if (request.decoderResult().isFailure()) {
      sendStaticErrorAndClose(ctx, request, HttpResponseStatus.BAD_REQUEST,
          STATIC_BAD_REQUEST_BODY, null);
      return;
    }
    String canonicalPath = targetValidator.extractCanonicalPath(request.uri());
    if (canonicalPath == null) {
      sendStaticErrorAndClose(ctx, request, HttpResponseStatus.BAD_REQUEST,
          STATIC_BAD_REQUEST_BODY, null);
      return;
    }

    // Bypass check requires the raw URI path (without query/fragment) to match the canonical path
    // identically so encoded slashes (%2F) or dot-segments cannot create auth/routing divergence.
    String rawPath = extractRawPath(request.uri());
    if (isBypassed(rawPath, canonicalPath)) {
      stripInboundIdentityHeaders(request);
      currentRequest = (msg instanceof LastHttpContent) ? null : request;
      ctx.fireChannelRead(msg);
      return;
    }

    UserIdentityExtractionResponse extractionResponse;
    try {
      extractionResponse = userIdentityExtractor.extract(request);
    } catch (UserIdentityExtractionException | RuntimeException e) {
      LOG.debug("User identity extraction failed: {}", e.getMessage());
      extractionResponse = new UserIdentityExtractionResponse(
          UserIdentityExtractionState.ERROR_INVALID_TOKEN, "Authentication failed");
    }
    if (extractionResponse == null) {
      extractionResponse = new UserIdentityExtractionResponse(
          UserIdentityExtractionState.ERROR_INVALID_TOKEN, "Authentication failed");
    }
    if (extractionResponse.success()) {
      UserIdentityPair userIdentityPair = extractionResponse.getIdentityPair();
      stripInboundIdentityHeaders(request);

      Credential credential;
      try {
        credential = getUserCredential(userIdentityPair);
      } catch (IOException | RuntimeException e) {
        LOG.debug("Failed to protect or mint user credential at Router: {}", e.getMessage());
        sendStaticErrorAndClose(ctx, request, HttpResponseStatus.SERVICE_UNAVAILABLE,
            STATIC_SERVICE_UNAVAILABLE_BODY, null);
        return;
      }

      if (credential != null) {
        request.headers().set(Constants.Security.Headers.RUNTIME_TOKEN,
            String.format("%s %s", credential.getType().getQualifiedName(), credential.getValue()));
      }
      request.headers().set(Constants.Security.Headers.USER_ID,
          userIdentityPair.getUserIdentity().getUsername());
      String clientIP = Networks.getIP(ctx.channel().remoteAddress());
      if (clientIP != null) {
        request.headers().set(Constants.Security.Headers.USER_IP, clientIP);
      }
      currentRequest = (msg instanceof LastHttpContent) ? null : request;
      ctx.fireChannelRead(msg);
      return;
    }

    // Reject with 401 without blocking the Netty event loop or leaking internal details.
    if (authenticationMode == AuthenticationMode.PROXY) {
      LOG.debug("PROXY mode authentication failed: state={}", extractionResponse.getState());
      sendStaticErrorAndClose(ctx, request, HttpResponseStatus.UNAUTHORIZED,
          STATIC_UNAUTHORIZED_BODY, null);
      return;
    }

    // MANAGED mode 401 with non-blocking cached auth_uri.
    HttpHeaders headers = new DefaultHttpHeaders();
    JsonObject jsonObject = new JsonObject();
    if (extractionResponse.getState()
        .equals(UserIdentityExtractionState.ERROR_MISSING_CREDENTIAL)) {
      headers.add(HttpHeaderNames.WWW_AUTHENTICATE, String.format("Bearer realm=\"%s\"", realm));
      LOG.debug("Authentication failed due to missing credentials");
    } else {
      String shortError = extractionResponse.getState().toString();
      headers.add(HttpHeaderNames.WWW_AUTHENTICATE,
          String.format("Bearer realm=\"%s\" error=\"%s\"", realm, shortError));
      jsonObject.addProperty("error", shortError);
      jsonObject.addProperty("error_description", "Authentication failed");
      LOG.debug("Authentication failed due to state {}", shortError);
    }
    jsonObject.add("auth_uri", authServerUrlsSupplier.get());
    sendStaticErrorAndClose(ctx, request, HttpResponseStatus.UNAUTHORIZED,
        jsonObject.toString(), headers);
  }

  /**
   * Strips spoofable identity headers before auditing, sends a static JSON error response,
   * releases the inbound request, and closes the channel.
   */
  private void sendStaticErrorAndClose(ChannelHandlerContext ctx, HttpRequest request,
      HttpResponseStatus status, String jsonBody, @Nullable HttpHeaders extraHeaders) {
    closing = true;
    currentRequest = null;
    try {
      stripInboundIdentityHeaders(request);
      writeStaticErrorAndClose(ctx, request, status, jsonBody, extraHeaders);
    } finally {
      ReferenceCountUtil.release(request);
    }
  }

  /**
   * Writes a static JSON error response, emits an audit log entry when {@code auditRequest} is
   * present, and closes the channel.
   */
  private void writeStaticErrorAndClose(ChannelHandlerContext ctx,
      @Nullable HttpRequest auditRequest, HttpResponseStatus status, String jsonBody,
      @Nullable HttpHeaders extraHeaders) {
    ByteBuf content = Unpooled.copiedBuffer(jsonBody, StandardCharsets.UTF_8);
    HttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, status, content);
    HttpUtil.setContentLength(response, content.readableBytes());
    HttpUtil.setKeepAlive(response, false);
    if (extraHeaders != null) {
      response.headers().setAll(extraHeaders);
    }
    response.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json;charset=UTF-8");
    if (auditRequest != null) {
      auditLogIfNeeded(auditRequest, response, ctx.channel());
    }
    ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE);
  }

  /**
   * Unconditionally removes all reserved internal security headers, the internal request timestamp
   * header, and any configured proxy user identity header before emitting verified headers,
   * auditing errors, or forwarding bypassed requests.
   */
  private void stripInboundIdentityHeaders(HttpRequest request) {
    HttpHeaders headers = request.headers();
    for (String reservedHeader : Constants.Security.Headers.RESERVED_INTERNAL_HEADERS) {
      headers.remove(reservedHeader);
    }
    headers.remove(io.cdap.cdap.common.http.HttpHeaderNames.CDAP_REQ_TIMESTAMP_HDR);
    if (proxyUserIdHeader != null) {
      headers.remove(proxyUserIdHeader);
    }
  }

  /**
   * Strips query string and fragment from {@code rawUri} without percent-decoding so bypass regex
   * evaluation matches the exact raw path segment boundaries used by netty-http routing.
   */
  private String extractRawPath(String rawUri) {
    int queryIdx = rawUri.indexOf('?');
    int fragIdx = rawUri.indexOf('#');
    int endIdx = rawUri.length();
    if (queryIdx >= 0 && queryIdx < endIdx) {
      endIdx = queryIdx;
    }
    if (fragIdx >= 0 && fragIdx < endIdx) {
      endIdx = fragIdx;
    }
    return rawUri.substring(0, endIdx);
  }

  /**
   * Checks if the request path is already canonical (no encoded-slash or dot-segment divergence)
   * and matches {@code router.bypass.auth.regex}.
   */
  private boolean isBypassed(String rawPath, String canonicalPath) {
    return bypassPattern != null
        && rawPath.equals(canonicalPath)
        && bypassPattern.matcher(rawPath).matches();
  }

  /**
   * Builds the outbound {@link Credential} from {@link UserIdentityPair}, enforcing user-bound
   * AEAD wrapping with an authenticated TTL via {@link CredentialCipherService} (failing closed if
   * encryption is disabled) and minting short-lived signed {@code EXTERNAL} tokens for bearer-less
   * trusted proxies when internal auth is enabled.
   */
  @Nullable
  private Credential getUserCredential(UserIdentityPair userIdentityPair)
      throws CipherException, IOException {
    String userCredential = userIdentityPair.getUserCredential();
    UserIdentity userIdentity = userIdentityPair.getUserIdentity();
    if (userIdentity.getIdentifierType() == UserIdentity.IdentifierType.INTERNAL) {
      if (userCredential == null || userCredential.isEmpty()) {
        throw new IllegalStateException("Verified INTERNAL identity is missing its signed token");
      }
      return new Credential(userCredential, Credential.CredentialType.INTERNAL);
    }

    String username = userIdentity.getUsername();
    String plaintextCredential = userCredential;
    long wrapTtlMs;
    if (plaintextCredential == null || plaintextCredential.isEmpty()) {
      if (authenticationMode != AuthenticationMode.PROXY || !internalAuthEnabled) {
        return null;
      }
      if (tokenManager == null || accessTokenCodec == null) {
        throw new IllegalStateException(
            "Token signing components are required to mint proxy external tokens");
      }
      plaintextCredential = getOrMintProxyExternalToken(username);
      wrapTtlMs = PROXY_MINTED_EXTERNAL_TOKEN_TTL_MS;
    } else {
      long remainingMs = userIdentity.getExpireTimestamp() - System.currentTimeMillis();
      if (remainingMs <= 0L) {
        throw new CipherException("External user credential has expired");
      }
      wrapTtlMs = Math.min(remainingMs, PROXY_MINTED_EXTERNAL_TOKEN_TTL_MS);
    }

    if (!credentialCipherService.isEncryptionEnabled()) {
      throw new CipherException("User credential AEAD encryption must be enabled at the Router");
    }
    return credentialCipherService.wrapExternalCredential(username, plaintextCredential, wrapTtlMs);
  }

  /**
   * Atomically returns a cached short-lived signed {@code EXTERNAL} token for {@code username},
   * minting and caching a fresh token on cache miss so repeated bearer-less {@code PROXY} requests
   * share a stable credential digest in downstream authorization caches.
   */
  private String getOrMintProxyExternalToken(String username) throws IOException {
    if (proxyMintedTokenCache == null) {
      return mintProxyExternalToken(username);
    }
    try {
      return proxyMintedTokenCache.get(username, () -> mintProxyExternalToken(username));
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      if (cause instanceof IOException) {
        throw (IOException) cause;
      }
      if (cause instanceof RuntimeException) {
        throw (RuntimeException) cause;
      }
      throw new IOException("Failed to mint signed external token", cause);
    } catch (UncheckedExecutionException e) {
      Throwable cause = e.getCause();
      if (cause instanceof RuntimeException) {
        throw (RuntimeException) cause;
      }
      throw new IOException("Failed to mint signed external token", cause);
    }
  }

  /**
   * Mints a short-lived signed {@code EXTERNAL} access token for {@code username}.
   */
  private String mintProxyExternalToken(String username) throws IOException {
    long now = System.currentTimeMillis();
    UserIdentity externalIdentity = new UserIdentity(username,
        UserIdentity.IdentifierType.EXTERNAL, Collections.emptyList(),
        now, now + PROXY_MINTED_EXTERNAL_TOKEN_TTL_MS);
    AccessToken signedToken = tokenManager.signIdentifier(externalIdentity);
    return Base64.getEncoder().encodeToString(accessTokenCodec.encode(signedToken));
  }

  private void auditLogIfNeeded(HttpRequest request, HttpResponse response, Channel channel) {
    if (!auditLogEnabled) {
      return;
    }

    AuditLogEntry logEntry = new AuditLogEntry(request, Networks.getIP(channel.remoteAddress()));
    logEntry.setResponse(response);

    AUDIT_LOGGER.trace(logEntry.toString());
  }
}
