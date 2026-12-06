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

import io.cdap.cdap.api.security.AccessException;
import io.cdap.cdap.proto.security.Principal;

/**
 * Shared injectable collaborator used by {@code DefaultAccessEnforcer},
 * {@code DelegatingRoleController}, and {@code DelegatingPermissionManager} to cryptographically
 * verify a {@link Principal}'s credential and unwrap encrypted external credentials before
 * delegating to the authorization extension.
 *
 * <p>Implementations MUST derive caller trust solely from {@code subjectPrincipal.getFullCredential()}
 * and NEVER from HTTP channel thread-locals so remote enforcement RPCs
 * ({@code RemotePrivilegesHandler}) evaluate the body-supplied subject safely.
 */
public interface VerifiedPrincipalResolver {

  /**
   * Re-verifies {@code subjectPrincipal}'s credential and produces a {@link ResolvedPrincipal}.
   *
   * @param subjectPrincipal subject principal being authorized (or caller principal for role/grant
   *     mutations)
   * @return verified and resolved principal
   * @throws AccessException if the credential is missing, malformed, tampered, expired, or
   *     violates encryption policy
   */
  ResolvedPrincipal resolve(Principal subjectPrincipal) throws AccessException;
}
