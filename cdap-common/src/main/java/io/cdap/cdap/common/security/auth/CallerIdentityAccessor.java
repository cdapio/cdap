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

import java.util.Optional;

/**
 * Injectable read-only accessor for the {@link VerifiedCaller} bound to the current HTTP request
 * thread via the non-inheritable {@code VerifiedCallerContext}.
 */
public interface CallerIdentityAccessor {

  /**
   * Returns the verified caller bound to the current request thread, or empty when executing off
   * an HTTP request thread.
   *
   * @return optional verified caller
   */
  Optional<VerifiedCaller> getVerifiedCaller();

  /**
   * Returns {@code true} when the current thread is actively servicing an HTTP request (including
   * {@link CallerTrustTier#ANONYMOUS} routes).
   *
   * @return {@code true} if executing on an HTTP request thread
   */
  default boolean isRequestThread() {
    return getVerifiedCaller().isPresent();
  }
}
