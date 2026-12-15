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

package io.cdap.cdap.common.internal.remote;

import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;

/**
 * Validates incoming task worker requests before admitting them for execution.
 */
@FunctionalInterface
public interface ClientValidator {

  /**
   * Shared no-op validator admitting all requests when internal authentication is disabled.
   */
  ClientValidator NO_OP = request -> HttpResponseStatus.OK;

  /**
   * Checks whether the client that sent the given request is authorized to execute a task.
   *
   * @param request the incoming HTTP request
   * @return {@link HttpResponseStatus#OK} if the request may run,
   *     {@link HttpResponseStatus#SERVICE_UNAVAILABLE} if validation is temporarily unavailable,
   *     or another status such as {@link HttpResponseStatus#FORBIDDEN} to reject the request
   */
  HttpResponseStatus checkClient(HttpRequest request);
}
