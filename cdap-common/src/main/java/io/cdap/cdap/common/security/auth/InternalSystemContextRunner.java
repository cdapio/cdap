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

/**
 * Executes a tightly scoped internal control-plane operation under {@link CallerTrustTier#SYSTEM}
 * after outer caller RBAC has already succeeded, unconditionally restoring the caller's previous
 * {@code VerifiedCallerContext} and {@code SecurityRequestContext} user details before returning.
 */
public interface InternalSystemContextRunner {

  /**
   * Throwing action executed under the scoped {@link CallerTrustTier#SYSTEM} context.
   *
   * @param <T> return value type
   * @param <E> checked exception type
   */
  @FunctionalInterface
  interface ScopedAction<T, E extends Exception> {

    /**
     * Runs the scoped internal action.
     *
     * @return action result
     * @throws E on action failure
     */
    T run() throws E;
  }

  /**
   * Executes {@code action} with {@code VerifiedCallerContext} bound to a
   * {@link CallerTrustTier#SYSTEM} caller named {@code internalPrincipalName} and
   * {@code SecurityRequestContext} user details cleared (preserving audit log state), then
   * unconditionally restores both prior contexts in {@code finally}.
   *
   * @param internalPrincipalName principal name for the internal system hop
   * @param action scoped operation to run as {@code SYSTEM}
   * @param <T> return type
   * @param <E> checked exception type
   * @return result of {@code action}
   * @throws E if {@code action} throws
   */
  <T, E extends Exception> T runAsSystem(String internalPrincipalName,
      ScopedAction<T, E> action) throws E;
}
