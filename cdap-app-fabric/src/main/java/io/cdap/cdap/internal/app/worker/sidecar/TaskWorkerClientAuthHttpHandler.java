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
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.internal.remote.ClientValidator;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import javax.ws.rs.POST;
import javax.ws.rs.Path;

/**
 * Validates task worker client tokens for {@link ArtifactLocalizerService} over loopback HTTP.
 *
 * <p>Task workers run user code, so they do not mount the key used to verify internal access
 * tokens. The artifact localizer sidecar holds the key and validates incoming client tokens on
 * behalf of the task worker.
 */
@Path(Constants.Gateway.INTERNAL_API_VERSION_3 + "/worker")
public class TaskWorkerClientAuthHttpHandler extends AbstractHttpHandler {

  private final ClientValidator clientValidator;

  /**
   * Creates a handler using the configured system service identity.
   *
   * @param cConf the CDAP configuration
   * @param tokenManager the token manager holding the internal token signing key
   * @param accessTokenCodec codec used to decode client access tokens
   */
  public TaskWorkerClientAuthHttpHandler(CConfiguration cConf,
      TokenManager tokenManager, Codec<AccessToken> accessTokenCodec) {
    this.clientValidator = new TaskDispatchClientValidator(cConf, tokenManager, accessTokenCodec);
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
    HttpResponseStatus status = clientValidator.checkClient(request);
    if (HttpResponseStatus.OK.equals(status)) {
      responder.sendStatus(HttpResponseStatus.OK);
    } else if (HttpResponseStatus.SERVICE_UNAVAILABLE.equals(status)) {
      responder.sendString(HttpResponseStatus.SERVICE_UNAVAILABLE,
          "TokenManager is not running");
    } else {
      responder.sendString(HttpResponseStatus.FORBIDDEN,
          "Only CDAP system services can run tasks on task workers");
    }
  }

  @VisibleForTesting
  static String getExpectedSystemIdentity(CConfiguration cConf) {
    return TaskDispatchClientValidator.resolveExpectedSystemIdentity(cConf);
  }
}
