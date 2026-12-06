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

package io.cdap.cdap.security.auth.verifier;

import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.proto.security.Principal;
import java.util.Objects;

/**
 * Immutable result of cryptographically resolving a {@link Principal} for authorization
 * enforcement, role management, or permission management.
 */
public final class ResolvedPrincipal {

  private final VerifiedCaller verifiedCaller;
  private final Principal extensionPrincipal;

  /**
   * Creates a {@link ResolvedPrincipal}.
   *
   * @param verifiedCaller cryptographically verified caller metadata derived solely from the
   *     subject {@link Principal}'s credential
   * @param extensionPrincipal principal carrying the unwrapped credential ready for the RBAC
   *     authorization extension (for {@code EXTERNAL_USER} callers)
   */
  ResolvedPrincipal(VerifiedCaller verifiedCaller, Principal extensionPrincipal) {
    this.verifiedCaller = Objects.requireNonNull(verifiedCaller, "verifiedCaller");
    this.extensionPrincipal = Objects.requireNonNull(extensionPrincipal, "extensionPrincipal");
  }

  /**
   * Returns the verified caller metadata derived from the subject {@link Principal}.
   *
   * @return verified caller
   */
  public VerifiedCaller getVerifiedCaller() {
    return verifiedCaller;
  }

  /**
   * Returns the {@link Principal} carrying the unwrapped external credential suitable for passing
   * to the configured authorization extension.
   *
   * @return principal for authorization extension
   */
  public Principal getExtensionPrincipal() {
    return extensionPrincipal;
  }
}
