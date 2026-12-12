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
import com.google.common.cache.CacheBuilder;
import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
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
import io.cdap.cdap.security.auth.UserIdentityExtractionResponse;
import io.cdap.cdap.security.auth.UserIdentityExtractionState;
import io.cdap.cdap.security.auth.UserIdentityExtractor;
import io.cdap.cdap.security.auth.UserIdentityPair;
import io.cdap.cdap.security.server.GrantAccessToken;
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
import io.netty.util.ReferenceCountUtil;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import javax.annotation.Nullable;
import org.apache.twill.discovery.Discoverable;
import org.apache.twill.discovery.DiscoveryServiceClient;
import org.apache.twill.discovery.ServiceDiscovered;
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

  private final CConfiguration cConf;
  private final SConfiguration sConf;
  private final String realm;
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
  private final Cache<String, String> proxyMintedTokenCache;
  private final HttpRequestTargetValidator targetValidator =
      new HttpRequestTargetValidator();
  private boolean closing;

  /**
   * Constructs a hardened {@link AuthenticationHandler} with a per-handler token cache.
   *
   * @param cConf cluster configuration
   * @param sConf secure configuration
   * @param discoveryServiceClient discovery client (used non-blockingly in {@code MANAGED} mode)
   * @param userIdentityExtractor configured identity extractor
   * @param credentialCipherService unified AEAD credential cipher service
   * @param tokenManager optional token manager for minting short-lived external tokens in OSS
   *     bearer-less {@code PROXY} mode
   * @param accessTokenCodec optional exposed access token codec
   * @param authServerUrlsSupplier non-blocking supplier of {@code auth_uri} entries for
   *     {@code MANAGED} mode
   */
  public AuthenticationHandler(CConfiguration cConf, SConfiguration sConf,
      DiscoveryServiceClient discoveryServiceClient,
      UserIdentityExtractor userIdentityExtractor,
      CredentialCipherService credentialCipherService,
      @Nullable TokenManager tokenManager,
      @Nullable Codec<AccessToken> accessTokenCodec,
      @Nullable Supplier<JsonArray> authServerUrlsSupplier) {
    this(cConf, sConf, discoveryServiceClient, userIdentityExtractor, credentialCipherService,
        tokenManager, accessTokenCodec, authServerUrlsSupplier, createProxyMintedTokenCache());
  }

  /**
   * Constructs a hardened {@link AuthenticationHandler} sharing a Router-wide cache for
   * bearer-less {@code PROXY} minted external tokens so downstream authorization caches see stable
   * credential digests across requests.
   *
   * @param cConf cluster configuration
   * @param sConf secure configuration
   * @param discoveryServiceClient discovery client (used non-blockingly in {@code MANAGED} mode)
   * @param userIdentityExtractor configured identity extractor
   * @param credentialCipherService unified AEAD credential cipher service
   * @param tokenManager optional token manager for minting short-lived external tokens in OSS
   *     bearer-less {@code PROXY} mode
   * @param accessTokenCodec optional exposed access token codec
   * @param authServerUrlsSupplier non-blocking supplier of {@code auth_uri} entries for
   *     {@code MANAGED} mode
   * @param proxyMintedTokenCache shared cache of signed external tokens keyed by username
   */
  public AuthenticationHandler(CConfiguration cConf, SConfiguration sConf,
      DiscoveryServiceClient discoveryServiceClient,
      UserIdentityExtractor userIdentityExtractor,
      CredentialCipherService credentialCipherService,
      @Nullable TokenManager tokenManager,
      @Nullable Codec<AccessToken> accessTokenCodec,
      @Nullable Supplier<JsonArray> authServerUrlsSupplier,
      @Nullable Cache<String, String> proxyMintedTokenCache) {
    this.cConf = cConf;
    this.sConf = sConf;
    this.realm = cConf.get(Constants.Security.CFG_REALM);
    this.bypassPattern = createBypassPattern(cConf);
    this.auditLogEnabled = cConf.getBoolean(Constants.Router.ROUTER_AUDIT_LOG_ENABLED);
    this.authenticationMode = cConf.getEnum(Constants.Security.Authentication.MODE,
        AuthenticationMode.MANAGED);
    this.internalAuthEnabled = cConf.getBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, false);
    String rawProxyHeader =
        cConf.getTrimmed(Constants.Security.Authentication.PROXY_USER_ID_HEADER);
    this.proxyUserIdHeader = (rawProxyHeader == null || rawProxyHeader.isEmpty())
        ? null : rawProxyHeader;
    this.userIdentityExtractor = userIdentityExtractor;
    this.credentialCipherService = credentialCipherService;
    this.tokenManager = tokenManager;
    this.accessTokenCodec = accessTokenCodec;
    this.authServerUrlsSupplier = authServerUrlsSupplier != null
        ? authServerUrlsSupplier
        : createNonBlockingAuthUrlSupplier(cConf, discoveryServiceClient);
    this.proxyMintedTokenCache = proxyMintedTokenCache != null
        ? proxyMintedTokenCache
        : createProxyMintedTokenCache();
  }

  /**
   * Creates a bounded cache for Router-minted short-lived bearer-less {@code PROXY} external
   * tokens with an expiry shorter than {@link #PROXY_MINTED_EXTERNAL_TOKEN_TTL_MS}.
   *
   * @return bounded token cache keyed by username
   */
  private static Cache<String, String> createProxyMintedTokenCache() {
    return CacheBuilder.newBuilder()
        .maximumSize(PROXY_MINTED_EXTERNAL_TOKEN_CACHE_MAX_SIZE)
        .expireAfterWrite(PROXY_MINTED_EXTERNAL_TOKEN_CACHE_TTL_MS, TimeUnit.MILLISECONDS)
        .build();
  }

  @Override
  public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
    if (closing) {
      ReferenceCountUtil.release(msg);
      return;
    }
    if (!(msg instanceof HttpRequest)) {
      if (msg instanceof HttpContent
          && ((HttpContent) msg).decoderResult().isFailure()) {
        closing = true;
        ReferenceCountUtil.release(msg);
        ByteBuf content = Unpooled.copiedBuffer(STATIC_BAD_REQUEST_BODY, StandardCharsets.UTF_8);
        HttpResponse response = new DefaultFullHttpResponse(
            HttpVersion.HTTP_1_1, HttpResponseStatus.BAD_REQUEST, content);
        HttpUtil.setContentLength(response, content.readableBytes());
        HttpUtil.setKeepAlive(response, false);
        response.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json;charset=UTF-8");
        ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE);
        return;
      }
      ctx.fireChannelRead(msg);
      return;
    }

    HttpRequest request = (HttpRequest) msg;
    if (request.decoderResult().isFailure()) {
      sendStaticErrorAndClose(ctx, request, HttpResponseStatus.BAD_REQUEST,
          STATIC_BAD_REQUEST_BODY, null);
      return;
    }
    String canonicalPath = extractCanonicalPath(request.uri());
    if (canonicalPath == null) {
      sendStaticErrorAndClose(ctx, request, HttpResponseStatus.BAD_REQUEST,
          STATIC_BAD_REQUEST_BODY, null);
      return;
    }

    // Bypass check evaluated strictly on canonical path without query string; strip all internal
    // identity headers before forwarding.
    if (isBypassed(canonicalPath)) {
      stripInboundIdentityHeaders(request);
      ctx.fireChannelRead(msg);
      return;
    }

    UserIdentityExtractionResponse extractionResponse = userIdentityExtractor.extract(request);
    if (extractionResponse.success()) {
      UserIdentityPair userIdentityPair = extractionResponse.getIdentityPair();
      stripInboundIdentityHeaders(request);

      Credential credential;
      try {
        credential = getUserCredential(userIdentityPair);
      } catch (CipherException | IOException e) {
        LOG.debug("Failed to protect or mint user credential at Router: {}", e.getMessage());
        sendStaticErrorAndClose(ctx, request, HttpResponseStatus.UNAUTHORIZED,
            STATIC_UNAUTHORIZED_BODY, null);
        return;
      }

      if (cConf.getBoolean(Constants.Security.Authentication.PROPAGATE_USER_CREDENTIAL, true)
          && credential != null && credential.getValue() != null) {
        request.headers().set(Constants.Security.Headers.RUNTIME_TOKEN,
            String.format("%s %s", credential.getType().getQualifiedName(), credential.getValue()));
      }
      request.headers().set(Constants.Security.Headers.USER_ID,
          userIdentityPair.getUserIdentity().getUsername());
      String clientIP = Networks.getIP(ctx.channel().remoteAddress());
      if (clientIP != null) {
        request.headers().set(Constants.Security.Headers.USER_IP, clientIP);
      }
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
   * Sends a static JSON error response, optionally emits a router audit log entry, releases the
   * inbound request, and closes the channel.
   */
  private void sendStaticErrorAndClose(ChannelHandlerContext ctx, HttpRequest request,
      HttpResponseStatus status, String jsonBody, @Nullable HttpHeaders extraHeaders) {
    closing = true;
    try {
      ByteBuf content = Unpooled.copiedBuffer(jsonBody, StandardCharsets.UTF_8);
      HttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, status, content);
      HttpUtil.setContentLength(response, content.readableBytes());
      HttpUtil.setKeepAlive(response, false);
      if (extraHeaders != null) {
        response.headers().setAll(extraHeaders);
      }
      response.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json;charset=UTF-8");
      auditLogIfNeeded(request, response, ctx.channel());
      ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE);
    } finally {
      ReferenceCountUtil.release(request);
    }
  }

  /**
   * Unconditionally removes all inbound security and proxy identity headers before emitting
   * verified headers or forwarding bypassed requests.
   */
  private void stripInboundIdentityHeaders(HttpRequest request) {
    HttpHeaders headers = request.headers();
    headers.remove(HttpHeaderNames.AUTHORIZATION);
    headers.remove(Constants.Security.Headers.USER_ID);
    headers.remove(Constants.Security.Headers.USER_IP);
    headers.remove(Constants.Security.Headers.RUNTIME_TOKEN);
    headers.remove(Constants.Security.Headers.IMPERSONATION_USER);
    headers.remove(Constants.Security.Headers.TASK_ID);
    if (proxyUserIdHeader != null) {
      headers.remove(proxyUserIdHeader);
    }
  }

  /**
   * Validates and canonicalizes the request target via the shared
   * {@link io.cdap.cdap.common.http.HttpRequestTargetValidator}, returning {@code null} on
   * malformed URIs, fragments, authority injection, encoded slashes, or dot-segment traversal.
   */
  @Nullable
  private String extractCanonicalPath(String rawUri) {
    return targetValidator.extractCanonicalPath(rawUri);
  }

  /**
   * Checks if the canonical request path matches {@code router.bypass.auth.regex}.
   */
  private boolean isBypassed(String canonicalPath) {
    return bypassPattern != null && bypassPattern.matcher(canonicalPath).matches();
  }

  /**
   * Builds the outbound {@link Credential} from {@link UserIdentityPair}, using verbatim UTF-8
   * user-bound AEAD wrapping via {@link CredentialCipherService} when enabled, minting a
   * short-lived signed {@code EXTERNAL} token for bearer-less trusted proxies when internal auth
   * is enabled, and returning {@code null} (never {@code "CDAP-External null"}) when no credential
   * is available.
   */
  @Nullable
  private Credential getUserCredential(UserIdentityPair userIdentityPair)
      throws CipherException, IOException {
    String userCredential = userIdentityPair.getUserCredential();
    UserIdentity userIdentity = userIdentityPair.getUserIdentity();
    if (userIdentity.getIdentifierType() == UserIdentity.IdentifierType.INTERNAL) {
      if (userCredential == null || userCredential.isEmpty()) {
        return null;
      }
      return new Credential(userCredential, Credential.CredentialType.INTERNAL);
    }

    String username = userIdentity.getUsername();
    if (userCredential == null || userCredential.isEmpty()) {
      if (authenticationMode == AuthenticationMode.PROXY
          && internalAuthEnabled
          && tokenManager != null
          && accessTokenCodec != null) {
        String encodedToken = getOrMintProxyExternalToken(username);
        if (credentialCipherService.isEncryptionEnabled()) {
          return credentialCipherService.wrapExternalCredential(username, encodedToken);
        }
        return new Credential(encodedToken, Credential.CredentialType.EXTERNAL);
      }
      return null;
    }

    if (!credentialCipherService.isEncryptionEnabled()) {
      return new Credential(userCredential, Credential.CredentialType.EXTERNAL);
    }
    return credentialCipherService.wrapExternalCredential(username, userCredential);
  }

  /**
   * Returns a cached short-lived signed {@code EXTERNAL} token for {@code username}, minting and
   * caching a fresh token on cache miss so repeated bearer-less {@code PROXY} requests share a
   * stable credential digest in downstream authorization caches.
   */
  private String getOrMintProxyExternalToken(String username) throws IOException {
    String cached = proxyMintedTokenCache.getIfPresent(username);
    if (cached != null) {
      return cached;
    }
    long now = System.currentTimeMillis();
    UserIdentity externalIdentity = new UserIdentity(username,
        UserIdentity.IdentifierType.EXTERNAL, Collections.emptyList(),
        now, now + PROXY_MINTED_EXTERNAL_TOKEN_TTL_MS);
    AccessToken signedToken = tokenManager.signIdentifier(externalIdentity);
    String encodedToken = Base64.getEncoder().encodeToString(
        accessTokenCodec.encode(signedToken));
    proxyMintedTokenCache.put(username, encodedToken);
    return encodedToken;
  }

  private void auditLogIfNeeded(HttpRequest request, HttpResponse response, Channel channel) {
    if (!auditLogEnabled) {
      return;
    }

    AuditLogEntry logEntry = new AuditLogEntry(request, Networks.getIP(channel.remoteAddress()));
    logEntry.setResponse(response);

    AUDIT_LOGGER.trace(logEntry.toString());
  }

  /**
   * Creates a non-blocking supplier returning configured or discovered external authentication
   * server URLs without blocking the Netty event loop.
   */
  private static Supplier<JsonArray> createNonBlockingAuthUrlSupplier(CConfiguration cConf,
      DiscoveryServiceClient discoveryServiceClient) {
    List<String> configuredUrls = getConfiguredAuthServerURLs(cConf);
    if (!configuredUrls.isEmpty()) {
      return () -> {
        JsonArray result = new JsonArray();
        for (String url : configuredUrls) {
          result.add(new JsonPrimitive(url));
        }
        return result;
      };
    }

    String protocol = getProtocol(cConf);
    int port = getPort(cConf);
    ServiceDiscovered serviceDiscovered = discoveryServiceClient.discover(
        Constants.Service.EXTERNAL_AUTHENTICATION);
    return () -> {
      JsonArray result = new JsonArray();
      for (Discoverable discoverable : serviceDiscovered) {
        String url = String.format("%s://%s:%d/%s", protocol,
            discoverable.getSocketAddress().getHostString(), port,
            GrantAccessToken.Paths.GET_TOKEN);
        result.add(new JsonPrimitive(url));
      }
      return result;
    };
  }

  @Nullable
  private static Pattern createBypassPattern(CConfiguration cConf) {
    String pattern = cConf.get(Constants.Security.Router.BYPASS_AUTHENTICATION_REGEX);
    if (pattern == null || pattern.trim().isEmpty()) {
      return null;
    }
    try {
      return Pattern.compile(pattern);
    } catch (PatternSyntaxException e) {
      throw new IllegalArgumentException(
          "Invalid regular expression " + pattern + " for configuration "
              + Constants.Security.Router.BYPASS_AUTHENTICATION_REGEX, e);
    }
  }

  private static List<String> getConfiguredAuthServerURLs(CConfiguration cConf) {
    List<String> urls = new ArrayList<>();
    for (String url : cConf.getTrimmedStrings(Constants.Security.AUTH_SERVER_ANNOUNCE_URLS)) {
      if (!url.isEmpty()) {
        urls.add(url + "/" + GrantAccessToken.Paths.GET_TOKEN);
      }
    }
    return Collections.unmodifiableList(urls);
  }

  private static String getProtocol(CConfiguration cConf) {
    return cConf.getBoolean(Constants.Security.SSL.EXTERNAL_ENABLED) ? "https" : "http";
  }

  private static int getPort(CConfiguration cConf) {
    return cConf.getBoolean(Constants.Security.SSL.EXTERNAL_ENABLED)
        ? cConf.getInt(Constants.Security.AuthenticationServer.SSL_PORT)
        : cConf.getInt(Constants.Security.AUTH_SERVER_BIND_PORT);
  }
}
