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

package io.cdap.cdap.security.impersonation;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.cdap.cdap.internal.app.runtime.SystemArguments;
import io.cdap.cdap.proto.id.KerberosPrincipalId;
import io.cdap.cdap.proto.security.AccessPermission;
import io.cdap.cdap.security.spi.authorization.ContextAccessEnforcer;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Authorizes runtime Kerberos principal impersonation configured via
 * {@link SystemArguments#RUNTIME_PRINCIPAL_NAME} (including scoped variants resolved by
 * {@link io.cdap.cdap.api.common.RuntimeArguments#extractScope}) for the current request context.
 */
@Singleton
public class RuntimeImpersonationAuthorizer {

  private static final Logger LOG = LoggerFactory.getLogger(RuntimeImpersonationAuthorizer.class);
  private static final String SCOPED_RUNTIME_PRINCIPAL_SUFFIX =
      "." + SystemArguments.RUNTIME_PRINCIPAL_NAME;

  private final ContextAccessEnforcer contextAccessEnforcer;

  @Inject
  public RuntimeImpersonationAuthorizer(ContextAccessEnforcer contextAccessEnforcer) {
    this.contextAccessEnforcer = contextAccessEnforcer;
  }

  /**
   * Enforces {@link AccessPermission#IMPERSONATE} for every non-blank runtime principal configured
   * in {@code userArgs} under either {@link SystemArguments#RUNTIME_PRINCIPAL_NAME} or any scoped
   * key ending with {@code "." + SystemArguments.RUNTIME_PRINCIPAL_NAME}.
   */
  public void authorize(@Nullable Map<String, String> userArgs) {
    if (userArgs == null || userArgs.isEmpty()) {
      return;
    }
    Set<String> checkedPrincipals = null;
    for (Map.Entry<String, String> entry : userArgs.entrySet()) {
      String key = entry.getKey();
      String principal = entry.getValue();
      if (!isRuntimePrincipalKey(key) || principal == null || principal.trim().isEmpty()) {
        continue;
      }
      if (checkedPrincipals == null) {
        checkedPrincipals = new HashSet<>();
      }
      if (checkedPrincipals.add(principal)) {
        LOG.debug("Checking authorisation for runtime config principal: {} (key: {})",
            principal, key);
        KerberosPrincipalId kid = new KerberosPrincipalId(principal);
        contextAccessEnforcer.enforce(kid, AccessPermission.IMPERSONATE);
      }
    }
  }

  private static boolean isRuntimePrincipalKey(@Nullable String key) {
    return key != null && (SystemArguments.RUNTIME_PRINCIPAL_NAME.equals(key)
        || key.endsWith(SCOPED_RUNTIME_PRINCIPAL_SUFFIX));
  }
}
