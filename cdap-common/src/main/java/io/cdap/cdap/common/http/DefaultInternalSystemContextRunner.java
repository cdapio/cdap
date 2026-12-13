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

import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.InternalSystemContextRunner;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import java.util.Objects;
import javax.annotation.Nullable;

/**
 * Default {@link InternalSystemContextRunner} living in {@code io.cdap.cdap.common.http} so
 * {@link VerifiedCallerContext} mutation stays package-private.
 *
 * <p>Temporarily clears both {@link VerifiedCallerContext} and {@link SecurityRequestContext} user
 * details so {@code SystemAuthenticationContext} (internal auth enabled) mints a fresh signed
 * {@code INTERNAL} OS-master token via its off-request-thread path and
 * {@code MasterAuthenticationContext} (internal auth disabled) resolves the OS master user, while
 * restoring both contexts intact in {@code finally}.
 */
public final class DefaultInternalSystemContextRunner implements InternalSystemContextRunner {

  @Override
  public <T, E extends Throwable> T runAsSystem(ScopedAction<T, E> action) throws E {
    Objects.requireNonNull(action, "action");
    VerifiedCaller priorCaller = VerifiedCallerContext.get().orElse(null);
    String priorUserId = SecurityRequestContext.getUserId();
    Credential priorCredential = SecurityRequestContext.getUserCredential();
    String priorUserIp = SecurityRequestContext.getUserIp();
    try {
      VerifiedCallerContext.clear();
      SecurityRequestContext.resetUserDetails();
      return action.run();
    } finally {
      restoreContexts(priorCaller, priorUserId, priorCredential, priorUserIp);
    }
  }

  @Override
  public <T, E extends Throwable> T runAsExternalUser(String userId,
      @Nullable Credential credential, ScopedAction<T, E> action) throws E {
    Objects.requireNonNull(userId, "userId");
    Objects.requireNonNull(action, "action");
    String trimmedUserId = userId.trim();
    if (trimmedUserId.isEmpty()) {
      throw new IllegalArgumentException("userId must not be blank");
    }
    VerifiedCaller priorCaller = VerifiedCallerContext.get().orElse(null);
    String priorUserId = SecurityRequestContext.getUserId();
    Credential priorCredential = SecurityRequestContext.getUserCredential();
    String priorUserIp = SecurityRequestContext.getUserIp();

    VerifiedCaller.Builder callerBuilder = new VerifiedCaller.Builder(
        CallerTrustTier.EXTERNAL_USER, trimmedUserId);
    if (credential != null) {
      callerBuilder.setCredential(credential);
    }
    try {
      VerifiedCallerContext.set(callerBuilder.build());
      SecurityRequestContext.setUserId(trimmedUserId);
      SecurityRequestContext.setUserCredential(credential);
      SecurityRequestContext.setUserIp(null);
      return action.run();
    } finally {
      restoreContexts(priorCaller, priorUserId, priorCredential, priorUserIp);
    }
  }

  /**
   * Restores the saved {@link VerifiedCallerContext} and {@link SecurityRequestContext} user
   * details unconditionally.
   */
  private void restoreContexts(@Nullable VerifiedCaller priorCaller,
      @Nullable String priorUserId,
      @Nullable Credential priorCredential,
      @Nullable String priorUserIp) {
    if (priorCaller != null) {
      VerifiedCallerContext.set(priorCaller);
    } else {
      VerifiedCallerContext.clear();
    }
    if (priorUserId == null && priorCredential == null && priorUserIp == null) {
      SecurityRequestContext.resetUserDetails();
    } else {
      SecurityRequestContext.setUserId(priorUserId);
      SecurityRequestContext.setUserCredential(priorCredential);
      SecurityRequestContext.setUserIp(priorUserIp);
    }
  }
}
