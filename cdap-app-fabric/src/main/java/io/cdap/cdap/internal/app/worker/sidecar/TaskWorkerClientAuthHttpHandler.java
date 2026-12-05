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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.base.Throwables;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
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
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.util.Base64;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.authentication.util.KerberosName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Validates task worker client tokens for {@link ArtifactLocalizerService} over loopback HTTP.
 *
 * <p>Task workers run user code, so they do not mount the key used to verify internal access
 * tokens. The artifact localizer sidecar holds the key and validates incoming client tokens on
 * behalf of the task worker.
 */
@Path(Constants.Gateway.INTERNAL_API_VERSION_3 + "/worker")
public class TaskWorkerClientAuthHttpHandler extends AbstractHttpHandler {

  // Log rejections at most once a minute so bad clients cannot flood the logs.
  private static final Logger REJECTION_LOG = Loggers.sampling(
      LoggerFactory.getLogger(TaskWorkerClientAuthHttpHandler.class),
      LogSamplers.limitRate(TimeUnit.MINUTES.toMillis(1)));

  private final TokenManager tokenManager;
  private final Codec<AccessToken> accessTokenCodec;
  private final String expectedSystemIdentity;

  /**
   * Creates a handler using the configured system service identity.
   *
   * @param cConf the CDAP configuration
   * @param tokenManager the token manager holding the internal token signing key
   * @param accessTokenCodec codec used to decode client access tokens
   */
  public TaskWorkerClientAuthHttpHandler(CConfiguration cConf,
      TokenManager tokenManager, Codec<AccessToken> accessTokenCodec) {
    String expectedSystemIdentity = getExpectedSystemIdentity(cConf);
    Preconditions.checkArgument(!Strings.isNullOrEmpty(expectedSystemIdentity),
        "Expected system service identity cannot be empty");
    this.tokenManager = tokenManager;
    this.accessTokenCodec = accessTokenCodec;
    this.expectedSystemIdentity = expectedSystemIdentity;
  }

  /**
   * Validates the {@code X-CDAP-Worker-Client-Token} header on a task worker client check.
   *
   * @param request the HTTP request containing the client token header
   * @param responder the responder used to send 200, 403, or 503
   */
  @POST
  @Path("/validateClient")
  public void validateClient(HttpRequest request, HttpResponder responder) {
    if (!tokenManager.isRunning()) {
      REJECTION_LOG.warn(
          "TokenManager is not running; task worker client validation is unavailable");
      responder.sendString(HttpResponseStatus.SERVICE_UNAVAILABLE,
          "TokenManager is not running");
      return;
    }
    String clientToken = request.headers().get(Constants.Security.Headers.WORKER_CLIENT_TOKEN);
    try {
      checkClient(clientToken);
      responder.sendStatus(HttpResponseStatus.OK);
    } catch (Exception e) {
      REJECTION_LOG.warn("Rejected a task that failed the client check: {}",
          Throwables.getRootCause(e).toString());
      responder.sendString(HttpResponseStatus.FORBIDDEN,
          "Only CDAP system services can run tasks on task workers");
    }
  }

  private void checkClient(@Nullable String clientToken)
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

  @VisibleForTesting
  static String getExpectedSystemIdentity(CConfiguration cConf) {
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
