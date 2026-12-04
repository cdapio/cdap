/*
 * Copyright © 2021 Cask Data, Inc.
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
 *
 */

package io.cdap.cdap.etl.common;

import com.google.gson.Gson;
import io.cdap.cdap.api.ServiceDiscoverer;
import io.cdap.cdap.api.exception.ErrorCategory;
import io.cdap.cdap.api.exception.ErrorCategory.ErrorCategoryEnum;
import io.cdap.cdap.api.macro.InvalidMacroException;
import io.cdap.cdap.api.macro.MacroEvaluator;
import io.cdap.cdap.api.retry.RetryableException;
import io.cdap.cdap.etl.proto.connection.Connection;
import io.cdap.cdap.proto.id.NamespaceId;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * A {@link MacroEvaluator} for resolving the {@code ${conn(connection-name)}} macro function. It
 * uses the studio service for getting connection information at runtime.
 */
public class ConnectionMacroEvaluator extends AbstractServiceRetryableMacroEvaluator {

  public static final String FUNCTION_NAME = "conn";
  private static final String SERVICE_NAME = "Connection";

  private final String namespace;
  private final ServiceDiscoverer serviceDiscoverer;
  private final Gson gson;

  /**
   * Creates a connection macro evaluator for the given namespace.
   *
   * @param namespace namespace containing the connections
   * @param serviceDiscoverer service discoverer used to reach the studio service
   */
  public ConnectionMacroEvaluator(String namespace, ServiceDiscoverer serviceDiscoverer) {
    super(SERVICE_NAME, FUNCTION_NAME);
    this.namespace = namespace;
    this.serviceDiscoverer = serviceDiscoverer;
    this.gson = new Gson();
  }

  /**
   * Evaluates the connection macro function by calling the Connection service to retrieve the
   * connection information.
   *
   * @param args should contains exactly one arguments. The argument should contain the
   *     connection name
   * @return the json representation of the properties of the connection
   */
  @Override
  Map<String, String> evaluateMacroMap(String macroFunction,
      String... args) throws InvalidMacroException, IOException, RetryableException {
    if (args.length != 1) {
      throw new InvalidMacroException(
          "Macro '" + FUNCTION_NAME + "' should have exactly 1 arguments",
          new ErrorCategory(ErrorCategoryEnum.MACROS, String.format("%s-%s", SERVICE_NAME,
              FUNCTION_NAME)));
    }
    String rawConnName = args[0];
    if (rawConnName == null || rawConnName.trim().isEmpty()
        || ".".equals(rawConnName) || "..".equals(rawConnName)) {
      throw new InvalidMacroException(
          "Macro '" + FUNCTION_NAME + "' requires a non-empty connection name",
          new ErrorCategory(ErrorCategoryEnum.MACROS, String.format("%s-%s", SERVICE_NAME,
              FUNCTION_NAME)));
    }

    // only encode the connection name here since / will get encoded to %2f and some router cannot recognize it
    // we don't need to worry about space getting converted to plus here since connection lookup is based on id,
    // space and plus both get converted to _ in the id
    String connName = URLEncoder.encode(rawConnName, StandardCharsets.UTF_8.name());

    HttpURLConnection urlConn = serviceDiscoverer.openConnection(NamespaceId.SYSTEM.getNamespace(),
        Constants.PIPELINEID,
        Constants.STUDIO_SERVICE_NAME,
        String.format("v1/contexts/%s/connections/%s?requireUse=true",
            namespace, connName));
    Connection connection = gson.fromJson(validateAndRetrieveContent(SERVICE_NAME, urlConn),
        Connection.class);
    return connection.getPlugin().getProperties();
  }

  @Override
  String evaluateMacro(String macroFunction, String... args)
      throws InvalidMacroException, RetryableException {
    throw new UnsupportedOperationException(
        String.format("This function %s can only be evaluated as map, use evaluateMacroMap instead",
            macroFunction));
  }
}
