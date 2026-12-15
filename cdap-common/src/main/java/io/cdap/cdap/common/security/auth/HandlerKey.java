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

package io.cdap.cdap.common.security.auth;

import java.util.Locale;
import java.util.Objects;

/**
 * Immutable lookup key identifying a resolved {@code netty-http} handler method and HTTP verb:
 * {@code (handlerClassName, methodName, httpMethod)}.
 */
public final class HandlerKey {

  private final String handlerClassName;
  private final String methodName;
  private final String httpMethod;

  /**
   * Creates a {@link HandlerKey} from an explicit handler class, method name, and HTTP verb.
   *
   * @param handlerClass declaring {@code HttpHandler} class
   * @param methodName handler Java method name
   * @param httpMethod HTTP verb (normalized to uppercase)
   */
  public HandlerKey(Class<?> handlerClass, String methodName, String httpMethod) {
    this(Objects.requireNonNull(handlerClass, "handlerClass").getName(), methodName, httpMethod);
  }

  /**
   * Creates a {@link HandlerKey} from fully qualified class name, method name, and HTTP verb.
   *
   * @param handlerClassName fully qualified declaring class name matching {@code HandlerInfo}
   * @param methodName handler Java method name
   * @param httpMethod HTTP verb (normalized to uppercase)
   */
  public HandlerKey(String handlerClassName, String methodName, String httpMethod) {
    this.handlerClassName = Objects.requireNonNull(handlerClassName, "handlerClassName");
    this.methodName = Objects.requireNonNull(methodName, "methodName");
    this.httpMethod = Objects.requireNonNull(httpMethod, "httpMethod").toUpperCase(Locale.ROOT);
  }

  /**
   * Returns the fully qualified declaring handler class name.
   *
   * @return handler class name
   */
  public String getHandlerClassName() {
    return handlerClassName;
  }

  /**
   * Returns the handler Java method name.
   *
   * @return method name
   */
  public String getMethodName() {
    return methodName;
  }

  /**
   * Returns the normalized uppercase HTTP verb.
   *
   * @return HTTP verb
   */
  public String getHttpMethod() {
    return httpMethod;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof HandlerKey)) {
      return false;
    }
    HandlerKey that = (HandlerKey) o;
    return handlerClassName.equals(that.handlerClassName)
        && methodName.equals(that.methodName)
        && httpMethod.equals(that.httpMethod);
  }

  @Override
  public int hashCode() {
    return Objects.hash(handlerClassName, methodName, httpMethod);
  }

  @Override
  public String toString() {
    return httpMethod + " " + handlerClassName + "#" + methodName;
  }
}
