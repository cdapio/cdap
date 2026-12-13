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

import io.cdap.cdap.proto.security.Credential;
import javax.annotation.Nullable;

/**
 * Executes a tightly scoped internal control-plane operation with request-thread caller contexts
 * cleared so internal clients authenticate as the process system identity (after outer caller RBAC
 * has already succeeded), unconditionally restoring both prior contexts before returning.
 */
public interface InternalSystemContextRunner {

  /**
   * Throwing action executed under the scoped system context.
   *
   * @param <T> return value type
   * @param <E> checked exception type
   */
  @FunctionalInterface
  interface ScopedAction<T, E extends Throwable> {

    /**
     * Runs the scoped internal action.
     *
     * @return action result
     * @throws E on action failure
     */
    T run() throws E;
  }

  /**
   * Executes {@code action} with {@code VerifiedCallerContext} and {@code SecurityRequestContext}
   * user details cleared (preserving audit log state) so outbound internal calls authenticate as
   * the process system identity, then unconditionally restores both prior contexts in
   * {@code finally}.
   *
   * @param action scoped operation to run with cleared caller contexts
   * @param <T> return type
   * @param <E> checked exception type
   * @return result of {@code action}
   * @throws E if {@code action} throws
   */
  <T, E extends Throwable> T runAsSystem(ScopedAction<T, E> action) throws E;

  /**
   * Executes {@code action} with {@code VerifiedCallerContext} bound to a
   * {@link CallerTrustTier#EXTERNAL_USER} caller and {@code SecurityRequestContext} updated to
   * {@code (userId, credential)}, unconditionally restoring both prior contexts in {@code finally}.
   *
   * <p>This operation strictly scopes down to {@link CallerTrustTier#EXTERNAL_USER} and must only
   * be invoked after verifying the inbound hop is authorized to impersonate {@code userId}.
   *
   * @param userId non-blank impersonated username
   * @param credential optional short-lived user credential
   * @param action scoped operation to run as the external user
   * @param <T> return type
   * @param <E> checked exception type
   * @return result of {@code action}
   * @throws E if {@code action} throws
   */
  default <T, E extends Throwable> T runAsExternalUser(String userId,
      @Nullable Credential credential, ScopedAction<T, E> action) throws E {
    throw new UnsupportedOperationException("runAsExternalUser is not implemented");
  }
}
