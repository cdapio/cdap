/*
 * Copyright © 2020-2026 Cask Data, Inc.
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

package io.cdap.cdap.internal.app.runtime.monitor;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.inject.Inject;
import io.cdap.cdap.api.common.HttpErrorStatusProvider;
import io.cdap.cdap.api.security.AccessException;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.GoneException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.internal.remote.InternalAuthenticator;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.common.service.ServiceDiscoverable;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.authorization.AuthorizationUtil;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.http.BodyConsumer;
import io.cdap.http.HttpResponder;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.CompositeByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.DefaultHttpRequest;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaders;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import javax.ws.rs.DELETE;
import javax.ws.rs.GET;
import javax.ws.rs.POST;
import javax.ws.rs.PUT;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import org.apache.twill.discovery.DiscoveryServiceClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The HTTP handler for routing allowlisted CDAP service requests from remote program runtimes,
 * validating callback APIs and per-run {@link RuntimeScopes} via {@link RuntimeCallbackAllowlist},
 * and re-signing outbound internal service requests with a short-lived 60-second run-bound
 * {@code RUNTIME} token.
 */
@Path(Constants.Gateway.INTERNAL_API_VERSION_3
    + "/runtime/namespaces/{namespace}/apps/{app}/versions/{version}/{program-type}/{program}/runs/{run}")
public class RuntimeServiceRoutingHandler extends AbstractServiceRoutingHandler {

  static final long EXCHANGE_TOKEN_EXPIRATION_MS = TimeUnit.SECONDS.toMillis(60L);
  static final int MAX_BUFFERED_BODY_BYTES = 10 * 1024 * 1024;

  private static final Logger LOG = LoggerFactory.getLogger(RuntimeServiceRoutingHandler.class);
  private static final Pattern SAFE_SERVICE_NAME = Pattern.compile("^[A-Za-z0-9_.-]+$");
  private static final Set<String> ALLOWED_SERVICES = Collections.unmodifiableSet(
      new HashSet<>(Arrays.asList(
          Constants.Service.APP_FABRIC_HTTP,
          Constants.Service.SECURE_STORE_SERVICE,
          Constants.Service.DATASET_MANAGER,
          Constants.Service.METADATA_SERVICE,
          Constants.Service.LOGSAVER
      )));

  private final boolean internalAuthEnabled;
  private final RuntimeRequestValidator requestValidator;
  private final RuntimeTokenExchanger tokenExchanger;
  private final RuntimeCallbackAllowlist allowlist;
  private final RuntimeValidationReporter validationReporter;
  private final int maxBufferedBodyBytes;
  private final ThreadLocal<Map<String, String>> preparedIdentityHeaders = new ThreadLocal<>();

  /**
   * Constructs a {@link RuntimeServiceRoutingHandler} wired via Guice.
   *
   * @param cConf cluster configuration
   * @param discoveryServiceClient discovery client for backend services
   * @param requestValidator validator verifying caller trust tier, run binding, and liveness
   * @param tokenManager token manager signing outbound short-lived {@code RUNTIME} tokens
   * @param accessTokenCodec exposed {@code Codec<AccessToken>}
   * @param tokenClaimsCodec encoder for canonical {@code RUNTIME} token usernames
   * @param allowlist callback API and scope allowlist
   * @param validationReporter validation metrics and logging reporter
   */
  @Inject
  RuntimeServiceRoutingHandler(CConfiguration cConf,
      DiscoveryServiceClient discoveryServiceClient,
      RuntimeRequestValidator requestValidator,
      TokenManager tokenManager,
      Codec<AccessToken> accessTokenCodec,
      TokenClaimsCodec tokenClaimsCodec,
      RuntimeCallbackAllowlist allowlist,
      RuntimeValidationReporter validationReporter) {
    this(cConf.getBoolean(Constants.Security.INTERNAL_AUTH_ENABLED),
        discoveryServiceClient,
        requestValidator,
        createRuntimeTokenExchanger(tokenManager, accessTokenCodec, tokenClaimsCodec),
        allowlist,
        validationReporter,
        MAX_BUFFERED_BODY_BYTES);
  }

  RuntimeServiceRoutingHandler(DiscoveryServiceClient discoveryServiceClient,
      RuntimeRequestValidator requestValidator,
      TokenManager tokenManager,
      Codec<AccessToken> accessTokenCodec,
      RuntimeCallbackAllowlist allowlist,
      RuntimeValidationReporter validationReporter) {
    this(true,
        discoveryServiceClient,
        requestValidator,
        createRuntimeTokenExchanger(tokenManager, accessTokenCodec, new TokenClaimsCodec()),
        allowlist,
        validationReporter,
        MAX_BUFFERED_BODY_BYTES);
  }

  RuntimeServiceRoutingHandler(DiscoveryServiceClient discoveryServiceClient,
      RuntimeRequestValidator requestValidator,
      InternalAuthenticator internalAuthenticator,
      RuntimeCallbackAllowlist allowlist,
      RuntimeValidationReporter validationReporter) {
    this(true,
        discoveryServiceClient,
        requestValidator,
        (runId, oauthProvider, oauthCredential, headerSetter) ->
            internalAuthenticator.applyInternalAuthenticationHeaders(headerSetter),
        allowlist,
        validationReporter,
        MAX_BUFFERED_BODY_BYTES);
  }

  RuntimeServiceRoutingHandler(DiscoveryServiceClient discoveryServiceClient,
      RuntimeRequestValidator requestValidator,
      InternalAuthenticator internalAuthenticator,
      RuntimeCallbackAllowlist allowlist,
      RuntimeValidationReporter validationReporter,
      int maxBufferedBodyBytes) {
    this(true,
        discoveryServiceClient,
        requestValidator,
        (runId, oauthProvider, oauthCredential, headerSetter) ->
            internalAuthenticator.applyInternalAuthenticationHeaders(headerSetter),
        allowlist,
        validationReporter,
        maxBufferedBodyBytes);
  }

  private RuntimeServiceRoutingHandler(boolean internalAuthEnabled,
      DiscoveryServiceClient discoveryServiceClient,
      RuntimeRequestValidator requestValidator,
      RuntimeTokenExchanger tokenExchanger,
      RuntimeCallbackAllowlist allowlist,
      RuntimeValidationReporter validationReporter,
      int maxBufferedBodyBytes) {
    super(discoveryServiceClient);
    Preconditions.checkArgument(maxBufferedBodyBytes > 0,
        "maxBufferedBodyBytes must be positive: %s", maxBufferedBodyBytes);
    this.internalAuthEnabled = internalAuthEnabled;
    this.requestValidator = Objects.requireNonNull(requestValidator, "requestValidator");
    this.tokenExchanger = Objects.requireNonNull(tokenExchanger, "tokenExchanger");
    this.allowlist = Objects.requireNonNull(allowlist, "allowlist");
    this.validationReporter = Objects.requireNonNull(validationReporter, "validationReporter");
    this.maxBufferedBodyBytes = maxBufferedBodyBytes;
  }

  /**
   * Builds a {@link RuntimeTokenExchanger} that mints a short-lived 60-second run-bound
   * {@link UserIdentity.IdentifierType#RUNTIME} token for outbound internal service hops,
   * optionally carrying a single-credential {@code oauth:<provider>/<credential>} claim when
   * routing an allowlisted OAuth credential read.
   */
  private static RuntimeTokenExchanger createRuntimeTokenExchanger(
      TokenManager tokenManager, Codec<AccessToken> accessTokenCodec,
      TokenClaimsCodec tokenClaimsCodec) {
    return (runId, oauthProvider, oauthCredential, headerSetter) -> {
      long now = System.currentTimeMillis();
      List<String> groups = (oauthProvider != null && oauthCredential != null)
          ? tokenClaimsCodec.encodeRuntimeOAuthClaims(oauthProvider, oauthCredential)
          : Collections.emptyList();
      UserIdentity identity = new UserIdentity(
          tokenClaimsCodec.encodeRuntimeUsername(runId),
          UserIdentity.IdentifierType.RUNTIME,
          groups,
          now,
          now + EXCHANGE_TOKEN_EXPIRATION_MS);
      AccessToken accessToken = tokenManager.signIdentifier(identity);
      String encodedToken;
      try {
        encodedToken = Base64.getEncoder().encodeToString(accessTokenCodec.encode(accessToken));
      } catch (IOException e) {
        throw new RuntimeException("Failed to encode exchanged runtime token", e);
      }
      headerSetter.accept(Constants.Security.Headers.RUNTIME_TOKEN,
          Credential.CREDENTIAL_TYPE_INTERNAL + " " + encodedToken);
    };
  }

  /**
   * Handles GET and DELETE calls from program runtime to access allowlisted CDAP services.
   */
  @Path("/services/{service}/**")
  @GET
  @DELETE
  public void routeService(HttpRequest request, HttpResponder responder,
      @PathParam("namespace") String namespace, @PathParam("app") String app,
      @PathParam("version") String version,
      @PathParam("program-type") String programType,
      @PathParam("program") String program, @PathParam("run") String run,
      @PathParam("service") String service) throws Exception {
    PreparedRoute prepared = prepareRoute(request, namespace, app, version,
        programType, program, run, service, false);
    preparedIdentityHeaders.set(prepared.identityHeaders);
    try {
      routeService(prepared.forwardRequest, responder, service, prepared.servicePath);
    } finally {
      preparedIdentityHeaders.remove();
    }
  }

  /**
   * Handles PUT and POST calls from program runtime to access allowlisted CDAP services.
   */
  @Path("/services/{service}/**")
  @PUT
  @POST
  public BodyConsumer routeServiceWithBody(HttpRequest request,
      HttpResponder responder, @PathParam("namespace") String namespace,
      @PathParam("app") String app, @PathParam("version") String version,
      @PathParam("program-type") String programType,
      @PathParam("program") String program, @PathParam("run") String run,
      @PathParam("service") String service) throws Exception {
    PreparedRoute prepared = prepareRoute(request, namespace, app, version,
        programType, program, run, service, true);
    if (prepared.match != null && prepared.match.requiresBodyCheck()) {
      return new BufferingBodyConsumer(prepared.forwardRequest, service, prepared.servicePath,
          prepared.tokenRunId, prepared.match, prepared.identityHeaders);
    }
    preparedIdentityHeaders.set(prepared.identityHeaders);
    try {
      return routeServiceWithBody(prepared.forwardRequest, responder, service,
          prepared.servicePath);
    } finally {
      preparedIdentityHeaders.remove();
    }
  }

  @Override
  protected void validateTargetService(HttpRequest request, String service)
      throws AccessException, BadRequestException {
    if (service == null || service.isEmpty()) {
      throw new BadRequestException("Target service must not be empty");
    }
    if (!SAFE_SERVICE_NAME.matcher(service).matches()) {
      throw new UnauthorizedException(String.format(
          "Runtime routing request with unsafe service name '%s' is not permitted", service));
    }
    if (ALLOWED_SERVICES.contains(service) || isSystemAppService(service)
        || allowlist.hasService(service)) {
      return;
    }
    throw new UnauthorizedException(String.format(
        "Runtime routing request to disallowed service '%s' is not permitted", service));
  }

  @Override
  protected Map<String, String> buildOutboundIdentityHeaders(HttpRequest request, String service)
      throws AccessException {
    Map<String, String> headers = preparedIdentityHeaders.get();
    if (headers != null) {
      return headers;
    }
    if (!internalAuthEnabled) {
      return Collections.emptyMap();
    }
    throw new UnauthorizedException(String.format(
        "Missing prepared outbound identity headers for runtime routing to '%s'", service));
  }

  /**
   * Validates the inbound runtime request, enforces callback allowlist and target service checks,
   * and constructs the sanitized outbound request with freshly minted short-lived {@code RUNTIME}
   * authentication headers.
   */
  private PreparedRoute prepareRoute(HttpRequest request, String namespace, String app,
      String version, String programType, String program, String run, String service,
      boolean hasBody) throws BadRequestException, AccessException, GoneException {
    rejectDuplicateIdentityHeaders(request);
    ApplicationId appId = new NamespaceId(namespace).app(app, version);
    ProgramRunId urlRunId = new ProgramRunId(appId,
        ProgramType.valueOfCategoryName(programType, BadRequestException::new),
        program, run);
    ValidatedRuntimeRequest validated = requestValidator.validate(urlRunId, request);
    String prefix = getPrefix(namespace, app, version, programType, program, run, service);
    if (request.uri() == null || !request.uri().startsWith(prefix + "/")) {
      throw new BadRequestException("Invalid service routing path");
    }
    String rawServicePath = request.uri().substring(prefix.length());
    String canonicalServicePath = extractCanonicalServicePath(request.uri(), prefix);

    if (!validated.isRuntimeToken()) {
      validateTargetService(request, service);
      if (!internalAuthEnabled) {
        return new PreparedRoute(request, canonicalServicePath, null, null,
            Collections.emptyMap());
      }
      RuntimeCallbackAllowlist.MatchResult legacyOAuthMatch = allowlist.match(
          rawServicePath, service, request.method().name(), urlRunId, null);
      ExchangedRequest exchanged = buildExchangedRequest(request, urlRunId,
          legacyOAuthMatch.isOAuthRule() ? legacyOAuthMatch : null);
      return new PreparedRoute(exchanged.request, canonicalServicePath, urlRunId, null,
          exchanged.identityHeaders);
    }

    ProgramRunId tokenRunId = validated.getTokenRunId();
    RuntimeCallbackAllowlist.MatchResult match = allowlist.match(
        rawServicePath, service, request.method().name(), tokenRunId, validated.getRuntimeScopes());
    if (!match.isAllowed() || (!hasBody && match.requiresBodyCheck())) {
      RuntimeValidationFailure failure = match.isAllowed()
          ? RuntimeValidationFailure.API_NOT_ALLOWED : match.getFailure();
      boolean enforce = validationReporter.reportFailure(
          failure, tokenRunId, service, request.method().name(), match.getLogPath());
      if (enforce) {
        throw new UnauthorizedException(denialMessage(failure));
      }
    } else if (match.getAdmission() != null) {
      validationReporter.reportAdmission(
          match.getAdmission(), tokenRunId, service, request.method().name(), match.getLogPath());
    }
    validateTargetService(request, service);
    ExchangedRequest exchanged = buildExchangedRequest(request, tokenRunId, match);
    return new PreparedRoute(exchanged.request, canonicalServicePath, tokenRunId, match,
        exchanged.identityHeaders);
  }

  /**
   * Returns {@code true} if {@code service} is a valid discoverable system-namespace program
   * service ({@code svc.system.<app>.<service>} or {@code spk.system.<app>.<spark>}). Fails closed
   * on malformed discoverable names.
   */
  private boolean isSystemAppService(String service) {
    if (!ServiceDiscoverable.isUserService(service)) {
      return false;
    }
    try {
      return NamespaceId.SYSTEM.equals(ServiceDiscoverable.getId(service).getNamespaceId());
    } catch (RuntimeException e) {
      return false;
    }
  }

  private static String denialMessage(RuntimeValidationFailure failure) {
    switch (failure) {
      case SECRET:
        return "Secret access is not allowed by runtime scopes";
      case CONNECTION:
        return "Connection access is not allowed by runtime scopes";
      case OAUTH:
        return "OAuth credential access is not allowed by runtime scopes";
      default:
        return "Callback API is not allowed";
    }
  }

  /**
   * Builds a fresh downstream request containing only {@code Content-Type},
   * {@code If-Modified-Since}, freshly minted short-lived {@code RUNTIME} authentication headers
   * bound to {@code targetRunId} (plus an {@code oauth:<provider>/<credential>} claim when
   * {@code match} matched the OAuth credential read rule), and {@code CDAP-UserId: runtime}.
   */
  private ExchangedRequest buildExchangedRequest(HttpRequest request, ProgramRunId targetRunId,
      @Nullable RuntimeCallbackAllowlist.MatchResult match) {
    HttpHeaders headers = new DefaultHttpHeaders();
    String contentType = request.headers().get(HttpHeaderNames.CONTENT_TYPE);
    if (contentType != null) {
      headers.set(HttpHeaderNames.CONTENT_TYPE, contentType);
    }
    String ifModifiedSince = request.headers().get(HttpHeaderNames.IF_MODIFIED_SINCE);
    if (ifModifiedSince != null) {
      headers.set(HttpHeaderNames.IF_MODIFIED_SINCE, ifModifiedSince);
    }
    String oauthProvider = match != null ? match.getOAuthProvider() : null;
    String oauthCredential = match != null ? match.getOAuthCredential() : null;
    Map<String, String> identityHeaders = new LinkedHashMap<>(2);
    AuthorizationUtil.callAsSystem(() -> {
      tokenExchanger.applyRuntimeAuthenticationHeaders(
          targetRunId, oauthProvider, oauthCredential, (name, value) -> {
            headers.set(name, value);
            identityHeaders.put(name, value);
          });
      return null;
    });
    headers.set(Constants.Security.Headers.USER_ID,
        Constants.Security.Authentication.RUNTIME_IDENTITY);
    identityHeaders.put(Constants.Security.Headers.USER_ID,
        Constants.Security.Authentication.RUNTIME_IDENTITY);
    HttpRequest forwardRequest = new DefaultHttpRequest(
        request.protocolVersion(), request.method(), request.uri(), headers);
    return new ExchangedRequest(forwardRequest, Collections.unmodifiableMap(identityHeaders));
  }

  private static String getPrefix(String namespace, String app, String version,
      String programType, String program, String run, String service) {
    return String.format(
        "%s/runtime/namespaces/%s/apps/%s/versions/%s/%s/%s/runs/%s/services/%s",
        Constants.Gateway.INTERNAL_API_VERSION_3, namespace, app, version,
        programType, program, run, service);
  }

  /**
   * Functional interface for minting outbound run-bound authentication headers.
   */
  @FunctionalInterface
  private interface RuntimeTokenExchanger {

    void applyRuntimeAuthenticationHeaders(ProgramRunId runId,
        @Nullable String oauthProvider, @Nullable String oauthCredential,
        BiConsumer<String, String> headerSetter);
  }

  private static final class ExchangedRequest {

    private final HttpRequest request;
    private final Map<String, String> identityHeaders;

    private ExchangedRequest(HttpRequest request, Map<String, String> identityHeaders) {
      this.request = request;
      this.identityHeaders = identityHeaders;
    }
  }

  private static final class PreparedRoute {

    private final HttpRequest forwardRequest;
    private final String servicePath;
    @Nullable
    private final ProgramRunId tokenRunId;
    @Nullable
    private final RuntimeCallbackAllowlist.MatchResult match;
    private final Map<String, String> identityHeaders;

    private PreparedRoute(HttpRequest forwardRequest, String servicePath,
        @Nullable ProgramRunId tokenRunId,
        @Nullable RuntimeCallbackAllowlist.MatchResult match,
        Map<String, String> identityHeaders) {
      this.forwardRequest = forwardRequest;
      this.servicePath = servicePath;
      this.tokenRunId = tokenRunId;
      this.match = match;
      this.identityHeaders = identityHeaders;
    }
  }

  /**
   * Buffers a bounded request body so allowlist body rules can be verified before opening the
   * downstream service call and replaying the buffered bytes. In report-only mode, if a body
   * exceeds {@code maxBufferedBodyBytes}, switches to streaming pass-through so Netty buffer
   * memory stays bounded while the full request is still forwarded (downstream
   * {@code HttpURLConnection} buffering remains as in {@link AbstractServiceRoutingHandler}).
   */
  private final class BufferingBodyConsumer extends BodyConsumer {

    private final HttpRequest forwardRequest;
    private final String service;
    private final String servicePath;
    private final ProgramRunId tokenRunId;
    private final RuntimeCallbackAllowlist.MatchResult match;
    private final Map<String, String> identityHeaders;
    private final CompositeByteBuf buffer;
    @Nullable
    private BodyConsumer streamingDownstream;
    @Nullable
    private HttpResponseStatus errorStatus;
    @Nullable
    private String errorMessage;
    private boolean released;

    private BufferingBodyConsumer(HttpRequest forwardRequest, String service, String servicePath,
        ProgramRunId tokenRunId, RuntimeCallbackAllowlist.MatchResult match,
        Map<String, String> identityHeaders) {
      this.forwardRequest = forwardRequest;
      this.service = service;
      this.servicePath = servicePath;
      this.tokenRunId = tokenRunId;
      this.match = match;
      this.identityHeaders = identityHeaders;
      this.buffer = Unpooled.compositeBuffer();
    }

    @Override
    public void chunk(ByteBuf request, HttpResponder responder) {
      if (errorStatus != null) {
        return;
      }
      int readable = request.readableBytes();
      if (readable == 0) {
        return;
      }
      if (streamingDownstream != null) {
        if (!relayChunk(streamingDownstream, request, responder)) {
          streamingDownstream = null;
        }
        return;
      }
      if (released) {
        return;
      }
      if (readable > maxBufferedBodyBytes - buffer.readableBytes()) {
        boolean enforce = validationReporter.reportFailure(
            RuntimeValidationFailure.API_NOT_ALLOWED,
            tokenRunId, service, forwardRequest.method().name(), match.getLogPath());
        if (enforce) {
          releaseBuffer();
          recordError(HttpResponseStatus.FORBIDDEN,
              "Callback API request body exceeds maximum allowed size of "
                  + maxBufferedBodyBytes + " bytes");
          return;
        }
        switchToStreamingDownstream(request, responder);
        return;
      }
      buffer.addComponent(true, request.retain());
    }

    @Override
    public void finished(HttpResponder responder) {
      try {
        if (errorStatus == null) {
          if (streamingDownstream != null) {
            BodyConsumer downstream = streamingDownstream;
            streamingDownstream = null;
            finishDownstream(downstream, responder);
          } else {
            finishBuffered(responder);
          }
        }
        // Re-check errorStatus because finishDownstream or finishBuffered above may record an error.
        if (errorStatus != null) {
          responder.sendString(errorStatus, Strings.nullToEmpty(errorMessage));
        }
      } finally {
        releaseBuffer();
      }
    }

    @Override
    public void handleError(Throwable cause) {
      releaseBuffer();
      if (streamingDownstream != null && errorStatus == null) {
        BodyConsumer downstream = streamingDownstream;
        streamingDownstream = null;
        downstream.handleError(cause);
      }
      LOG.warn("Exception raised while buffering callback request for service '{}'",
          service, cause);
    }

    private void finishBuffered(HttpResponder responder) {
      byte[] bodyBytes = new byte[buffer.readableBytes()];
      buffer.getBytes(buffer.readerIndex(), bodyBytes);
      if (!allowlist.checkBody(match, tokenRunId, bodyBytes)) {
        boolean enforce = validationReporter.reportFailure(
            RuntimeValidationFailure.API_NOT_ALLOWED,
            tokenRunId, service, forwardRequest.method().name(), match.getLogPath());
        if (enforce) {
          recordError(HttpResponseStatus.FORBIDDEN, "Callback API request body is not allowed");
          return;
        }
      }
      BodyConsumer downstream = openDownstream(responder);
      if (downstream == null) {
        return;
      }
      if (buffer.isReadable() && !relayChunk(downstream, buffer, responder)) {
        return;
      }
      finishDownstream(downstream, responder);
    }

    private void switchToStreamingDownstream(ByteBuf currentChunk, HttpResponder responder) {
      BodyConsumer downstream;
      try {
        downstream = openDownstream(responder);
        if (downstream == null
            || (buffer.isReadable() && !relayChunk(downstream, buffer, responder))) {
          return;
        }
      } finally {
        releaseBuffer();
      }
      if (relayChunk(downstream, currentChunk, responder)) {
        streamingDownstream = downstream;
      }
    }

    @Nullable
    private BodyConsumer openDownstream(HttpResponder responder) {
      preparedIdentityHeaders.set(identityHeaders);
      try {
        return RuntimeServiceRoutingHandler.this.routeServiceWithBody(
            forwardRequest, responder, service, servicePath);
      } catch (Exception e) {
        recordDownstreamError(null, e, "Failed to open downstream request to service '{}'");
        return null;
      } finally {
        preparedIdentityHeaders.remove();
      }
    }

    private boolean relayChunk(BodyConsumer downstream, ByteBuf chunk, HttpResponder responder) {
      try {
        downstream.chunk(chunk, responder);
        return true;
      } catch (RuntimeException e) {
        recordDownstreamError(downstream, e, "Failed to relay callback request to service '{}'");
        return false;
      }
    }

    private void finishDownstream(BodyConsumer downstream, HttpResponder responder) {
      try {
        downstream.finished(responder);
      } catch (RuntimeException e) {
        recordDownstreamError(downstream, e, "Failed to finish relayed request to service '{}'");
      }
    }

    private void recordDownstreamError(@Nullable BodyConsumer downstream, Exception e,
        String warnFormat) {
      if (e instanceof HttpErrorStatusProvider) {
        recordError(
            HttpResponseStatus.valueOf(((HttpErrorStatusProvider) e).getStatusCode()),
            e.getMessage());
      } else {
        LOG.warn(warnFormat, service, e);
        recordError(HttpResponseStatus.INTERNAL_SERVER_ERROR,
            "Failed to forward callback request");
      }
      if (downstream != null) {
        downstream.handleError(e);
      }
    }

    private void recordError(HttpResponseStatus status, @Nullable String message) {
      errorStatus = status;
      errorMessage = message;
    }

    private void releaseBuffer() {
      if (!released) {
        released = true;
        buffer.release();
      }
    }
  }
}
