/*
 * Copyright © 2019 Cask Data, Inc.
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

package io.cdap.cdap.api.service.http;

import io.cdap.cdap.api.annotation.Beta;
import io.cdap.cdap.api.macro.InvalidMacroException;
import io.cdap.cdap.api.macro.MacroEvaluator;
import io.cdap.cdap.api.macro.MacroParserOptions;
import io.cdap.cdap.api.security.AccessException;
import io.cdap.cdap.api.security.store.SecureStore;
import io.cdap.cdap.api.security.store.SecureStoreManager;
import io.cdap.cdap.api.service.SystemNamespaceAdmin;
import io.cdap.cdap.api.service.worker.RunnableTaskRequest;
import io.cdap.cdap.security.spi.authorization.ContextAccessEnforcer;
import io.cdap.cdap.spi.data.transaction.TransactionRunner;
import java.io.IOException;
import java.util.Map;
import java.util.Optional;

/**
 * A System HttpServiceContext that exposes capabilities beyond those available to service contexts
 * for user services.
 */
@Beta
public interface SystemHttpServiceContext extends HttpServiceContext, TransactionRunner,
    SystemNamespaceAdmin {

  /**
   * Evaluates lookup macros and the 'secure' macro function using provided macro evaluator.
   *
   * @param namespace namespace in which macros needs to be evaluated
   * @param properties key-value map of properties to evaluate
   * @param evaluator macro evaluator to be used to evaluate macros
   * @return map of evaluated macros
   * @throws InvalidMacroException indicates that there is an invalid macro
   */
  default Map<String, String> evaluateMacros(String namespace, Map<String, String> properties,
      MacroEvaluator evaluator) throws InvalidMacroException {
    return evaluateMacros(namespace, properties, evaluator,
        MacroParserOptions.builder()
            .setFunctionWhitelist("secure")
            .setEscaping(false)
            .build());
  }

  /**
   * Evaluates macros using provided macro evaluator with the provided parsing options.
   *
   * @param namespace namespace in which macros needs to be evaluated
   * @param properties key-value map of properties to evaluate
   * @param evaluator macro evaluator to be used to evaluate macros
   * @param options macro parsing options
   * @return map of evaluated macros
   * @throws InvalidMacroException indicates that there is an invalid macro
   */
  Map<String, String> evaluateMacros(String namespace, Map<String, String> properties,
      MacroEvaluator evaluator, MacroParserOptions options) throws InvalidMacroException;

  /**
   * Get preferences for the given namespace.
   * <p>
   * This method fetches preferences for the supplied namespace when the method is unvoked, unlike
   * {@link io.cdap.cdap.api.RuntimeContext#getRuntimeArguments()} which returns arguments at the
   * time the context was created.
   * <p>
   * This might be a network call, depending on the underlying implementation.
   *
   * @param namespace the name of the namespace to fetch preferences for.
   * @param resolved true if resolved properties are desired.
   * @return Map containing Preferences keys and values.
   * @throws IOException is the preferences for the supplied namespace could not be fetched.
   * @throws IllegalArgumentException if the namespace doesn't exist.
   */
  default Map<String, String> getPreferencesForNamespace(String namespace, boolean resolved)
      throws IOException, IllegalArgumentException, AccessException {
    throw new UnsupportedOperationException("Not implemented");
  }

  /**
   * @return {@link ContextAccessEnforcer} that can be used to enforce access for current request
   */
  ContextAccessEnforcer getContextAccessEnforcer();

  /**
   * Runs the task from {@link RunnableTaskRequest} remotely on a task worker
   *
   * @param runnableTaskRequest Details of the task
   * @return byte[] result
   * @throws IOException if there is a problem in connecting to remote worker
   */
  byte[] runTask(RunnableTaskRequest runnableTaskRequest) throws Exception;

  /**
   * Returns boolean indicating whether remote task execution is enabled
   */
  boolean isRemoteTaskEnabled();

  /**
   * Returns a map of configuration properties that match the specified prefix from the
   * system configuration (Cconf).
   * The keys in the returned map will have the prefix removed.
   *
   * @param prefix the prefix to filter configuration properties by
   * @return a map of configuration properties matching the prefix
   */
  default Map<String, String> getConfiguration(String prefix) {
    throw new UnsupportedOperationException("Not implemented");
  }

  /**
   * Returns a {@link SecureStore} restricted to the {@code system} namespace that executes using
   * the platform's system identity. System service handlers must explicitly authorize the invoking
   * caller before reading system-owned secrets.
   *
   * @return a system-namespace {@link SecureStore}
   * @throws IllegalStateException if called from a service outside the {@code system} namespace
   */
  default SecureStore getSystemSecureStore() {
    throw new UnsupportedOperationException("Not implemented");
  }

  /**
   * Returns a {@link SecureStoreManager} restricted to the {@code system} namespace that executes
   * using the platform's system identity. System service handlers must explicitly authorize the
   * invoking caller before mutating system-owned secrets or managing secret leases.
   *
   * @return a system-namespace {@link SecureStoreManager}
   * @throws IllegalStateException if called from a service outside the {@code system} namespace
   */
  default SecureStoreManager getSystemSecureStoreManager() {
    throw new UnsupportedOperationException("Not implemented");
  }

  /**
   * Returns the cryptographically verified non-{@code system} namespace bound to the current
   * worker-delegated external-user request, if any.
   *
   * <p>Returns {@link Optional#empty()} for direct callers, {@code SYSTEM} callers, remote
   * program runtimes, non-system services, or when the bound namespace is blank or {@code system}.
   *
   * @return the verified delegated namespace for the current request, or empty
   */
  default Optional<String> getDelegatedNamespace() {
    return Optional.empty();
  }
}
