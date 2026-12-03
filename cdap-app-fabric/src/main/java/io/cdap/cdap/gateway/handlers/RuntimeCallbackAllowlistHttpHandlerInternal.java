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

package io.cdap.cdap.gateway.handlers;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.internal.app.runtime.monitor.RuntimeCallbackAllowlistStore;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import javax.ws.rs.GET;
import javax.ws.rs.Path;

/**
 * Internal HTTP handler for reading extra runtime callback allowlist rules.
 */
@Singleton
@Path(Constants.Gateway.INTERNAL_API_VERSION_3)
public class RuntimeCallbackAllowlistHttpHandlerInternal extends AbstractHttpHandler {

  private final RuntimeCallbackAllowlistStore allowlistStore;

  @Inject
  RuntimeCallbackAllowlistHttpHandlerInternal(RuntimeCallbackAllowlistStore allowlistStore) {
    this.allowlistStore = allowlistStore;
  }

  /**
   * Returns the configured extra runtime callback allowlist rules as a JSON array.
   */
  @GET
  @Path(RuntimeCallbackAllowlistHttpHandler.ALLOWLIST_EXTRA_PATH)
  public void getExtraRules(HttpRequest request, HttpResponder responder) {
    responder.sendJson(HttpResponseStatus.OK, allowlistStore.getRulesJson());
  }
}
