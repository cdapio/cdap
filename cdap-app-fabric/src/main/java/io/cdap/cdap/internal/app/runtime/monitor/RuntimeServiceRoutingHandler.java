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
import io.cdap.cdap.api.service.ServiceUnavailableException;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.GoneException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.internal.remote.InternalAuthenticator;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.logging.LogSamplers;
import io.cdap.cdap.common.logging.Loggers;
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
  private static final Logger SAMPLED_LOG = Loggers.sampling(
      LOG, LogSamplers.limitRate(TimeUnit.SECONDS.toMillis(10L)));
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
    HttpRequest outboundRequest = buildOutboundRequest(prepared);
    routeService(outboundRequest, responder, service, prepared.servicePath);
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
      return new BufferingBodyConsumer(prepared, service);
    }
    HttpRequest outboundRequest = buildOutboundRequest(prepared);
    return routeServiceWithBody(outboundRequest, responder, service, prepared.servicePath);
  }

  @Override
  protected boolean isRequestPreValidated(HttpRequest request) {
    return request instanceof ExchangedHttpRequest;
  }

  @Override
  protected void validateTargetService(HttpRequest request, String service)
      throws AccessException, BadRequestException {
    validateTargetService(request, service, null, null);
  }

  /**
   * Validates that {@code service} is permitted as a runtime routing destination, enforcing the
   * immutable forbidden-service and non-system user-service floors before inspecting bundled or
   * dynamically loaded extra rules. When rejecting a {@code RUNTIME}-token call, records an
   * {@link RuntimeValidationFailure#API_NOT_ALLOWED} metric before throwing.
   */
  private void validateTargetService(HttpRequest request, String service,
      @Nullable ProgramRunId runtimeTokenRunId, @Nullable String canonicalServicePath)
      throws AccessException, BadRequestException {
    if (service == null || service.isEmpty()) {
      throw new BadRequestException("Target service must not be empty");
    }
    if (!isSafeServiceName(service)) {
      throw new UnauthorizedException(String.format(
          "Runtime routing request with unsafe service name '%s' is not permitted", service));
    }
    // Immutable forbidden-service floor: never permit critical control-plane infrastructure
    // (unless explicitly matched by a bundled rule such as log.saver publish) or non-system user
    // program services regardless of extra allowlist rules or report-only mode.
    if ((RuntimeCallbackAllowlist.isForbiddenService(service)
            && !allowlist.hasBundledService(service))
        || (ServiceDiscoverable.isUserService(service) && !isSystemAppService(service))) {
      reportDisallowedServiceFailure(runtimeTokenRunId, service, request, canonicalServicePath);
      throw new UnauthorizedException(String.format(
          "Runtime routing request to forbidden service '%s' is not permitted", service));
    }
    if (ALLOWED_SERVICES.contains(service) || isSystemAppService(service)) {
      return;
    }
    RuntimeCallbackAllowlist.ServiceStatus status = allowlist.checkService(service);
    if (status == RuntimeCallbackAllowlist.ServiceStatus.ALLOWED) {
      return;
    }
    if (status == RuntimeCallbackAllowlist.ServiceStatus.UNAVAILABLE) {
      if (runtimeTokenRunId != null) {
        if (validationReporter.isValidationEnabled()) {
          throw new ServiceUnavailableException(Constants.Service.RUNTIME,
              "Runtime callback allowlist extra rules have not been loaded yet");
        }
        SAMPLED_LOG.debug("Extra runtime callback allowlist rules not yet loaded; allowing target "
            + "service '{}' in report-only mode", service);
        return;
      }
      throw new UnauthorizedException(String.format(
          "Runtime routing request to disallowed service '%s' is not permitted", service));
    }
    reportDisallowedServiceFailure(runtimeTokenRunId, service, request, canonicalServicePath);
    throw new UnauthorizedException(String.format(
        "Runtime routing request to disallowed service '%s' is not permitted", service));
  }

  /**
   * Emits an {@link RuntimeValidationFailure#API_NOT_ALLOWED} validation failure event when a
   * {@code RUNTIME}-token request is rejected at target-service validation.
   */
  private void reportDisallowedServiceFailure(@Nullable ProgramRunId runtimeTokenRunId,
      String service, HttpRequest request, @Nullable String canonicalServicePath) {
    if (runtimeTokenRunId != null) {
      validationReporter.reportFailure(
          RuntimeValidationFailure.API_NOT_ALLOWED,
          runtimeTokenRunId,
          service,
          request.method().name(),
          RuntimeCallbackAllowlist.extractLogPath(canonicalServicePath));
    }
  }

  @Override
  protected Map<String, String> buildOutboundIdentityHeaders(HttpRequest request, String service)
      throws AccessException {
    if (request instanceof ExchangedHttpRequest) {
      return ((ExchangedHttpRequest) request).getIdentityHeaders();
    }
    if (!internalAuthEnabled) {
      return Collections.emptyMap();
    }
    throw new UnauthorizedException(String.format(
        "Missing prepared outbound identity headers for runtime routing to '%s'", service));
  }

  /**
   * Validates the inbound runtime request, enforces target service and callback allowlist checks,
   * and captures the routing state needed to mint short-lived outbound {@code RUNTIME} credentials
   * right before opening the downstream connection.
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
    String canonicalServicePath = extractCanonicalServicePath(request.uri(), prefix);
    ProgramRunId runtimeTokenRunId = validated.isRuntimeToken() ? validated.getTokenRunId() : null;
    validateTargetService(request, service, runtimeTokenRunId, canonicalServicePath);

    if (!validated.isRuntimeToken()) {
      ProgramRunId targetRunId = internalAuthEnabled ? urlRunId : null;
      return new PreparedRoute(request, canonicalServicePath, targetRunId, null, false);
    }

    ProgramRunId tokenRunId = validated.getTokenRunId();
    RuntimeCallbackAllowlist.MatchResult match = allowlist.match(
        canonicalServicePath, service, request.method().name(), tokenRunId,
        validated.getRuntimeScopes());
    if (match.isAllowlistUnavailable()) {
      if (validationReporter.isValidationEnabled()) {
        throw new ServiceUnavailableException(Constants.Service.RUNTIME,
            "Runtime callback allowlist extra rules have not been loaded yet");
      }
      LOG.debug("Extra runtime callback allowlist rules not yet loaded; forwarding request in "
              + "report-only mode: run={}, service={}, method={}, path={}",
          tokenRunId, service, request.method().name(), match.getLogPath());
    } else if (!match.isAllowed() || (!hasBody && match.requiresBodyCheck())) {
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
    return new PreparedRoute(request, canonicalServicePath, tokenRunId, match,
        validated.getRuntimeScopes() != null);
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
   * Builds the outbound {@link HttpRequest} for {@code prepared}. When internal auth is enabled,
   * constructs a sanitized {@link ExchangedHttpRequest} carrying only {@code Content-Type},
   * {@code If-Modified-Since}, a freshly minted 60-second run-bound {@code RUNTIME} token (with
   * an {@code oauth:<provider>/<credential>} claim only when {@code prepared.match} is an allowed
   * OAuth rule), and {@code CDAP-UserId: runtime}.
   */
  private HttpRequest buildOutboundRequest(PreparedRoute prepared) {
    if (!internalAuthEnabled || prepared.targetRunId == null) {
      return prepared.originalRequest;
    }
    HttpRequest request = prepared.originalRequest;
    HttpHeaders headers = new DefaultHttpHeaders();
    String contentType = request.headers().get(HttpHeaderNames.CONTENT_TYPE);
    if (contentType != null) {
      headers.set(HttpHeaderNames.CONTENT_TYPE, contentType);
    }
    String ifModifiedSince = request.headers().get(HttpHeaderNames.IF_MODIFIED_SINCE);
    if (ifModifiedSince != null) {
      headers.set(HttpHeaderNames.IF_MODIFIED_SINCE, ifModifiedSince);
    }
    String oauthProvider = (prepared.runtimeScopesPresent && prepared.match != null)
        ? prepared.match.getOAuthProvider() : null;
    String oauthCredential = (prepared.runtimeScopesPresent && prepared.match != null)
        ? prepared.match.getOAuthCredential() : null;
    Map<String, String> identityHeaders = new LinkedHashMap<>(2);
    AuthorizationUtil.callAsSystem(() -> {
      tokenExchanger.applyRuntimeAuthenticationHeaders(
          prepared.targetRunId, oauthProvider, oauthCredential, (name, value) -> {
            headers.set(name, value);
            identityHeaders.put(name, value);
          });
      return null;
    });
    headers.set(Constants.Security.Headers.USER_ID,
        Constants.Security.Authentication.RUNTIME_IDENTITY);
    identityHeaders.put(Constants.Security.Headers.USER_ID,
        Constants.Security.Authentication.RUNTIME_IDENTITY);
    return new ExchangedHttpRequest(
        request, headers, Collections.unmodifiableMap(identityHeaders));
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

  /**
   * Sanitized outbound {@link HttpRequest} produced exclusively by
   * {@link #buildOutboundRequest(PreparedRoute)}, carrying the pre-validated and freshly minted
   * outbound identity headers without using a {@link ThreadLocal}.
   */
  private static final class ExchangedHttpRequest extends DefaultHttpRequest {

    private final Map<String, String> identityHeaders;

    private ExchangedHttpRequest(HttpRequest original, HttpHeaders sanitizedHeaders,
        Map<String, String> identityHeaders) {
      super(original.protocolVersion(), original.method(), original.uri(), sanitizedHeaders);
      this.identityHeaders = identityHeaders;
    }

    Map<String, String> getIdentityHeaders() {
      return identityHeaders;
    }
  }

  private static final class PreparedRoute {

    private final HttpRequest originalRequest;
    private final String servicePath;
    @Nullable
    private final ProgramRunId targetRunId;
    @Nullable
    private final RuntimeCallbackAllowlist.MatchResult match;
    private final boolean runtimeScopesPresent;

    private PreparedRoute(HttpRequest originalRequest, String servicePath,
        @Nullable ProgramRunId targetRunId,
        @Nullable RuntimeCallbackAllowlist.MatchResult match,
        boolean runtimeScopesPresent) {
      this.originalRequest = originalRequest;
      this.servicePath = servicePath;
      this.targetRunId = targetRunId;
      this.match = match;
      this.runtimeScopesPresent = runtimeScopesPresent;
    }
  }

  /**
   * Buffers a bounded request body so allowlist body rules can be verified before minting the
   * short-lived outbound {@code RUNTIME} token, opening the downstream service call, and replaying
   * the buffered bytes. In report-only mode, if a body exceeds {@code maxBufferedBodyBytes},
   * switches to streaming pass-through so Netty buffer memory stays bounded while the full request
   * is still forwarded.
   */
  private final class BufferingBodyConsumer extends BodyConsumer {

    private final PreparedRoute prepared;
    private final String service;
    private final CompositeByteBuf buffer;
    @Nullable
    private BodyConsumer streamingDownstream;
    @Nullable
    private HttpResponseStatus errorStatus;
    @Nullable
    private String errorMessage;
    private boolean released;

    private BufferingBodyConsumer(PreparedRoute prepared, String service) {
      this.prepared = prepared;
      this.service = service;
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
            prepared.targetRunId, service, prepared.originalRequest.method().name(),
            prepared.match.getLogPath());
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
      SAMPLED_LOG.warn("Exception raised while buffering callback request for service '{}'",
          service, cause);
    }

    private void finishBuffered(HttpResponder responder) {
      byte[] bodyBytes = new byte[buffer.readableBytes()];
      buffer.getBytes(buffer.readerIndex(), bodyBytes);
      if (!allowlist.checkBody(prepared.match, prepared.targetRunId, bodyBytes)) {
        boolean enforce = validationReporter.reportFailure(
            RuntimeValidationFailure.API_NOT_ALLOWED,
            prepared.targetRunId, service, prepared.originalRequest.method().name(),
            prepared.match.getLogPath());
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
      try {
        HttpRequest outboundRequest = buildOutboundRequest(prepared);
        return RuntimeServiceRoutingHandler.this.routeServiceWithBody(
            outboundRequest, responder, service, prepared.servicePath);
      } catch (Exception e) {
        recordDownstreamError(null, e, "Failed to open downstream request to service '{}'");
        return null;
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
        SAMPLED_LOG.warn(warnFormat, service, e);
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
