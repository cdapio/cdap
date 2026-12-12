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
import com.google.common.base.Throwables;
import com.google.inject.Inject;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.internal.remote.ClientValidator;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.logging.LogSamplers;
import io.cdap.cdap.common.logging.Loggers;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.InvalidTokenException;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.impersonation.SecurityUtil;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.util.Base64;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.authentication.util.KerberosName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * In-process {@link ClientValidator} that verifies the {@code X-CDAP-Worker-Client-Token} header
 * contains a valid {@link UserIdentity.IdentifierType#TASK_DISPATCH} token signed by the internal
 * {@link TokenManager} for the expected CDAP system service identity.
 *
 * <p>Shared by trusted components that hold the internal signing key directly, including
 * {@link TaskWorkerClientAuthHttpHandler} in the artifact localizer sidecar and
 * {@code TaskWorkerManagerService} at the task worker manager front door.
 */
public final class TaskDispatchClientValidator implements ClientValidator {

  // Log rejections at most once a minute so bad clients cannot flood the logs.
  private static final Logger REJECTION_LOG = Loggers.sampling(
      LoggerFactory.getLogger(TaskDispatchClientValidator.class),
      LogSamplers.limitRate(TimeUnit.MINUTES.toMillis(1)));

  private final TokenManager tokenManager;
  private final Codec<AccessToken> accessTokenCodec;
  private final String expectedSystemIdentity;

  /**
   * Creates a validator for the configured system service identity.
   *
   * @param cConf the CDAP configuration
   * @param tokenManager the token manager holding the internal token signing key
   * @param accessTokenCodec codec used to decode client access tokens
   */
  @Inject
  public TaskDispatchClientValidator(CConfiguration cConf,
      TokenManager tokenManager, Codec<AccessToken> accessTokenCodec) {
    Objects.requireNonNull(cConf, "cConf cannot be null");
    this.tokenManager = Objects.requireNonNull(tokenManager, "tokenManager cannot be null");
    this.accessTokenCodec = Objects.requireNonNull(accessTokenCodec,
        "accessTokenCodec cannot be null");
    String expectedIdentity = resolveExpectedSystemIdentity(cConf);
    Preconditions.checkArgument(!Strings.isNullOrEmpty(expectedIdentity),
        "Expected system service identity cannot be empty");
    this.expectedSystemIdentity = expectedIdentity;
  }

  @Override
  public HttpResponseStatus checkClient(HttpRequest request) {
    Objects.requireNonNull(request, "request cannot be null");
    if (!tokenManager.isRunning()) {
      REJECTION_LOG.warn(
          "TokenManager is not running; task worker client validation is unavailable");
      return HttpResponseStatus.SERVICE_UNAVAILABLE;
    }
    String clientToken = request.headers().get(Constants.Security.Headers.WORKER_CLIENT_TOKEN);
    try {
      verifyClientToken(clientToken);
      return HttpResponseStatus.OK;
    } catch (Exception e) {
      REJECTION_LOG.warn("Rejected a task that failed the client check: {}",
          Throwables.getRootCause(e).toString());
      return HttpResponseStatus.FORBIDDEN;
    }
  }

  /**
   * Decodes and validates a {@code CDAP-Internal} {@code TASK_DISPATCH} token header value.
   */
  private void verifyClientToken(@Nullable String clientToken)
      throws IOException, InvalidTokenException {
    String prefix = Credential.CREDENTIAL_TYPE_INTERNAL + " ";
    if (clientToken == null || !clientToken.startsWith(prefix)) {
      throw new UnauthorizedException("No internal client token");
    }
    AccessToken accessToken = accessTokenCodec.decode(
        Base64.getDecoder().decode(clientToken.substring(prefix.length())));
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
  }

  /**
   * Resolves the short principal name expected on system service {@code TASK_DISPATCH} tokens.
   */
  static String resolveExpectedSystemIdentity(CConfiguration cConf) {
    try {
      if (SecurityUtil.isKerberosEnabled(cConf) && UserGroupInformation.isSecurityEnabled()) {
        return new KerberosName(SecurityUtil.getMasterPrincipal(cConf)).getShortName();
      }
      return UserGroupInformation.getCurrentUser().getShortUserName();
    } catch (IOException e) {
      throw new IllegalStateException("Failed to determine expected system service identity", e);
    }
  }
}
