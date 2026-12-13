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

package io.cdap.cdap.internal.app.worker.sidecar;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.inject.Inject;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.http.HttpRequestTargetValidator;
import io.cdap.cdap.common.internal.remote.ClientValidator;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.logging.LogSamplers;
import io.cdap.cdap.common.logging.Loggers;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.InvalidTokenException;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.auth.context.SystemInternalTokenIssuer;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * In-process {@link ClientValidator} verifying that {@code X-CDAP-Worker-Client-Token} is
 * single-valued and carries a valid, operation-scoped
 * {@link UserIdentity.IdentifierType#TASK_DISPATCH} token signed by the internal
 * {@link TokenManager} for the expected CDAP system service identity.
 *
 * <p>The expected operation ({@code op:run} vs. {@code op:token}) is derived strictly from the
 * request's HTTP method and normalized URI path so a token minted for {@code /v3Internal/worker/run}
 * can never be replayed against {@code /v3Internal/worker/token} (and vice versa). For
 * {@code op:run}, the signed {@code task:<taskId>} and {@code ns:<namespace>} claims are checked
 * against any supplied {@code X-CDAP-Task-Id} and {@code X-CDAP-Namespace} headers.
 */
public final class TaskDispatchClientValidator implements ClientValidator {

  static final String WORKER_RUN_PATH = Constants.Gateway.INTERNAL_API_VERSION_3 + "/worker/run";
  static final String WORKER_TOKEN_PATH =
      Constants.Gateway.INTERNAL_API_VERSION_3 + "/worker/token";
  static final String VALIDATE_RUN_PATH =
      Constants.Gateway.INTERNAL_API_VERSION_3 + "/worker/validateClient/run";
  static final String VALIDATE_TOKEN_PATH =
      Constants.Gateway.INTERNAL_API_VERSION_3 + "/worker/validateClient/token";

  private static final Logger LOG = LoggerFactory.getLogger(TaskDispatchClientValidator.class);
  private static final Logger UNAVAILABLE_LOG = Loggers.sampling(
      LOG, LogSamplers.limitRate(TimeUnit.MINUTES.toMillis(1)));
  private static final HttpRequestTargetValidator TARGET_VALIDATOR =
      new HttpRequestTargetValidator(true);

  private final TokenManager tokenManager;
  private final Codec<AccessToken> accessTokenCodec;
  private final TokenClaimsCodec claimsCodec;
  private final String expectedSystemIdentity;

  /**
   * Guice constructor sharing {@link SystemInternalTokenIssuer} and {@link TokenClaimsCodec}.
   *
   * @param systemTokenIssuer shared master identity resolver
   * @param tokenManager token manager holding the internal signing key
   * @param accessTokenCodec codec used to decode access tokens
   * @param claimsCodec structured claim parser
   */
  @Inject
  public TaskDispatchClientValidator(SystemInternalTokenIssuer systemTokenIssuer,
      TokenManager tokenManager, Codec<AccessToken> accessTokenCodec,
      TokenClaimsCodec claimsCodec) {
    Objects.requireNonNull(systemTokenIssuer, "systemTokenIssuer cannot be null");
    this.tokenManager = Objects.requireNonNull(tokenManager, "tokenManager cannot be null");
    this.accessTokenCodec = Objects.requireNonNull(accessTokenCodec,
        "accessTokenCodec cannot be null");
    this.claimsCodec = Objects.requireNonNull(claimsCodec, "claimsCodec cannot be null");
    String expectedIdentity = systemTokenIssuer.resolveSystemUserId();
    Preconditions.checkArgument(!Strings.isNullOrEmpty(expectedIdentity),
        "Expected system service identity cannot be empty");
    this.expectedSystemIdentity = expectedIdentity;
  }

  /**
   * Convenience constructor for call sites that do not inject {@link SystemInternalTokenIssuer}.
   *
   * @param cConf cluster configuration
   * @param tokenManager token manager holding the internal signing key
   * @param accessTokenCodec codec used to decode access tokens
   */
  public TaskDispatchClientValidator(CConfiguration cConf,
      TokenManager tokenManager, Codec<AccessToken> accessTokenCodec) {
    this(new SystemInternalTokenIssuer(cConf, accessTokenCodec, tokenManager),
        tokenManager, accessTokenCodec, new TokenClaimsCodec());
  }

  @Override
  public HttpResponseStatus checkClient(HttpRequest request) {
    Objects.requireNonNull(request, "request cannot be null");
    if (!tokenManager.isRunning()) {
      UNAVAILABLE_LOG.warn(
          "TokenManager is not running; task worker client validation is unavailable");
      return HttpResponseStatus.SERVICE_UNAVAILABLE;
    }

    String expectedOp = resolveExpectedOperation(request);
    if (expectedOp == null) {
      return HttpResponseStatus.FORBIDDEN;
    }

    List<String> clientTokens = request.headers().getAll(
        Constants.Security.Headers.WORKER_CLIENT_TOKEN);
    if (clientTokens.size() != 1) {
      return HttpResponseStatus.FORBIDDEN;
    }

    try {
      verifyClientToken(clientTokens.get(0), expectedOp, request);
      return HttpResponseStatus.OK;
    } catch (Exception e) {
      LOG.debug("Rejected task dispatch client token check for {} {}: {}",
          request.method(), request.uri(), e.getMessage());
      return HttpResponseStatus.FORBIDDEN;
    }
  }

  /**
   * Derives the expected {@code TASK_DISPATCH} operation claim strictly from the request's HTTP
   * method and normalized URI path. Returns {@code null} for any disallowed method or path.
   */
  @Nullable
  private String resolveExpectedOperation(HttpRequest request) {
    String normalizedPath = TARGET_VALIDATOR.extractCanonicalPath(request.uri());
    if (normalizedPath == null) {
      return null;
    }
    HttpMethod method = request.method();
    if (HttpMethod.POST.equals(method)
        && (WORKER_RUN_PATH.equals(normalizedPath) || VALIDATE_RUN_PATH.equals(normalizedPath))) {
      return TokenClaimsCodec.TASK_DISPATCH_OP_RUN;
    }
    if ((HttpMethod.GET.equals(method) && WORKER_TOKEN_PATH.equals(normalizedPath))
        || (HttpMethod.POST.equals(method) && VALIDATE_TOKEN_PATH.equals(normalizedPath))) {
      return TokenClaimsCodec.TASK_DISPATCH_OP_TOKEN;
    }
    return null;
  }

  /**
   * Decodes and validates a {@code CDAP-Internal} {@code TASK_DISPATCH} token header value against
   * the expected operation and any supplied task/namespace request headers.
   */
  private void verifyClientToken(@Nullable String clientToken, String expectedOp,
      HttpRequest request) throws IOException, InvalidTokenException {
    String prefix = Credential.CREDENTIAL_TYPE_INTERNAL + " ";
    if (clientToken == null || !clientToken.startsWith(prefix)) {
      throw new UnauthorizedException("No internal client token");
    }
    String rawEncoded = clientToken.substring(prefix.length());
    if (rawEncoded.isEmpty()) {
      throw new UnauthorizedException("Empty internal client token");
    }
    AccessToken accessToken = accessTokenCodec.decode(Base64.getDecoder().decode(rawEncoded));
    if (accessToken == null || accessToken.getIdentifier() == null) {
      throw new UnauthorizedException("Invalid internal client token");
    }
    tokenManager.validateSecret(accessToken);
    UserIdentity identity = accessToken.getIdentifier();
    if (!UserIdentity.IdentifierType.TASK_DISPATCH.equals(identity.getIdentifierType())
        || Constants.Security.Authentication.RUNTIME_IDENTITY.equals(identity.getUsername())
        || !expectedSystemIdentity.equals(identity.getUsername())) {
      throw new UnauthorizedException("Client token is not a system service task dispatch token");
    }

    TokenClaimsCodec.ParsedClaims claims = claimsCodec.parseClaims(identity.getGroups());
    if (!expectedOp.equals(claims.getOperation().orElse(null))) {
      throw new UnauthorizedException("Client token operation scope mismatch");
    }
    String claimedTaskId = claims.getTaskId().orElse(null);
    if (claimedTaskId == null || claimedTaskId.isEmpty()) {
      throw new UnauthorizedException("Client token missing task identifier claim");
    }

    if (TokenClaimsCodec.TASK_DISPATCH_OP_RUN.equals(expectedOp)) {
      String claimedNamespace = claims.getNamespace().orElse(null);
      if (claimedNamespace == null || claimedNamespace.isEmpty()) {
        throw new UnauthorizedException("Run dispatch token missing namespace claim");
      }
      verifyRequiredSingleHeaderMatch(request, Constants.Security.Headers.TASK_ID, claimedTaskId);
      verifyRequiredSingleHeaderMatch(
          request, Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE, claimedNamespace);
    }
  }

  /**
   * Verifies that {@code headerName} is present exactly once on {@code request} and matches
   * {@code expectedValue} verbatim without leading or trailing whitespace.
   */
  private void verifyRequiredSingleHeaderMatch(HttpRequest request, String headerName,
      String expectedValue) throws UnauthorizedException {
    List<String> values = request.headers().getAll(headerName);
    if (values.isEmpty()) {
      throw new UnauthorizedException("Missing required header " + headerName);
    }
    if (values.size() != 1) {
      throw new UnauthorizedException("Duplicate header " + headerName);
    }
    String actual = values.get(0);
    if (actual == null || !expectedValue.equals(actual)) {
      throw new UnauthorizedException("Header " + headerName + " does not match token claim");
    }
  }
}
