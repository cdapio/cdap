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

import com.google.inject.Inject;
import io.cdap.cdap.common.security.auth.InternalSystemContextRunner;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import java.util.Objects;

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

  /**
   * Creates a {@link DefaultInternalSystemContextRunner}.
   */
  @Inject
  public DefaultInternalSystemContextRunner() {
  }

  @Override
  public <T, E extends Exception> T runAsSystem(String internalPrincipalName,
      ScopedAction<T, E> action) throws E {
    Objects.requireNonNull(internalPrincipalName, "internalPrincipalName");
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
      VerifiedCallerContext.set(priorCaller);
      if (priorUserId == null && priorCredential == null && priorUserIp == null) {
        SecurityRequestContext.resetUserDetails();
      } else {
        SecurityRequestContext.setUserId(priorUserId);
        SecurityRequestContext.setUserCredential(priorCredential);
        SecurityRequestContext.setUserIp(priorUserIp);
      }
    }
  }
}
