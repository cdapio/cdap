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

package io.cdap.cdap.common.http;

import io.cdap.cdap.common.security.auth.VerifiedCaller;
import java.util.Optional;
import javax.annotation.Nullable;

/**
 * Non-inheritable thread-local holder for the {@link VerifiedCaller} bound to the active HTTP
 * request thread.
 *
 * <p>Unlike {@code SecurityRequestContext} (which lives in public {@code cdap-security-spi} and
 * uses {@link InheritableThreadLocal}), this holder uses a plain {@link ThreadLocal} so verified
 * trust tiers never leak into worker or pool threads spawned while servicing a request. Mutation is
 * strictly package-private so only {@link SecurityContextChannelHandler} updates it; handlers and
 * services read through the injectable
 * {@link io.cdap.cdap.common.security.auth.CallerIdentityAccessor}.
 */
final class VerifiedCallerContext {

  private static final ThreadLocal<VerifiedCaller> CURRENT_CALLER = new ThreadLocal<>();

  private VerifiedCallerContext() {
  }

  /**
   * Binds the verified caller to the current request thread.
   *
   * @param caller verified caller, or {@code null} to clear
   */
  static void set(@Nullable VerifiedCaller caller) {
    if (caller == null) {
      CURRENT_CALLER.remove();
    } else {
      CURRENT_CALLER.set(caller);
    }
  }

  /**
   * Clears any verified caller bound to the current thread.
   */
  static void clear() {
    CURRENT_CALLER.remove();
  }

  /**
   * Returns the verified caller bound to the current thread, if any.
   *
   * @return optional verified caller
   */
  static Optional<VerifiedCaller> get() {
    return Optional.ofNullable(CURRENT_CALLER.get());
  }
}
