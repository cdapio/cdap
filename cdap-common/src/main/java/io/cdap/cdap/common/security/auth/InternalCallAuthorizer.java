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

import io.cdap.cdap.api.security.AccessException;
import java.util.EnumSet;
import java.util.Set;

/**
 * Injectable component for handler-level authorization checks against the current request's
 * cryptographically verified {@link CallerTrustTier}.
 */
public interface InternalCallAuthorizer {

  /**
   * Verifies that the current request caller holds one of the allowed trust tiers.
   *
   * @param allowedTiers non-empty set of permitted trust tiers
   * @return the verified caller satisfying the check
   * @throws AccessException if the caller is unauthenticated or does not hold an allowed tier
   */
  VerifiedCaller requireTier(Set<CallerTrustTier> allowedTiers) throws AccessException;

  /**
   * Verifies that the current request caller holds one of the specified trust tiers.
   *
   * @param first first permitted trust tier
   * @param rest optional additional permitted trust tiers
   * @return the verified caller satisfying the check
   * @throws AccessException if the caller is unauthenticated or does not hold an allowed tier
   */
  default VerifiedCaller requireTier(CallerTrustTier first, CallerTrustTier... rest)
      throws AccessException {
    return requireTier(EnumSet.of(first, rest));
  }

  /**
   * Verifies that the current request caller holds the {@link CallerTrustTier#SYSTEM} trust tier.
   *
   * @return the verified system caller
   * @throws AccessException if the caller is not a verified {@code SYSTEM} caller
   */
  default VerifiedCaller requireSystem() throws AccessException {
    return requireTier(EnumSet.of(CallerTrustTier.SYSTEM));
  }
}
