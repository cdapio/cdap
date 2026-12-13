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

import com.google.gson.Gson;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.security.auth.SidecarWorkerRoleTokenSupplier;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.util.Objects;
import javax.ws.rs.GET;
import javax.ws.rs.Path;

/**
 * Loopback-only HTTP handler mounted exclusively on worker sidecar instances of
 * {@link ArtifactLocalizerService} ({@code TASK_WORKER} or {@code PREVIEW_RUNNER}) to serve
 * short-lived signed worker role tokens at {@code GET /v3Internal/sidecar/role-token}.
 */
@Path(Constants.Gateway.INTERNAL_API_VERSION_3 + "/sidecar")
public final class WorkerRoleTokenHttpHandlerInternal extends AbstractHttpHandler {

  private static final Gson GSON = new Gson();
  private final WorkerTokenIssuer workerTokenIssuer;

  /**
   * Creates a {@link WorkerRoleTokenHttpHandlerInternal}.
   *
   * @param workerTokenIssuer sidecar worker role token issuer
   */
  WorkerRoleTokenHttpHandlerInternal(WorkerTokenIssuer workerTokenIssuer) {
    this.workerTokenIssuer = Objects.requireNonNull(workerTokenIssuer, "workerTokenIssuer");
  }

  /**
   * Mints and returns a short-lived signed role token for the co-located worker container.
   */
  @GET
  @Path("/role-token")
  public void getRoleToken(HttpRequest request, HttpResponder responder) throws Exception {
    SidecarWorkerRoleTokenSupplier.RoleTokenPayload payload = workerTokenIssuer.issueRoleToken();
    responder.sendString(HttpResponseStatus.OK, GSON.toJson(payload),
        new DefaultHttpHeaders()
            .set(HttpHeaderNames.CONTENT_TYPE, "application/json")
            .set(HttpHeaderNames.CACHE_CONTROL, "no-store"));
  }
}
