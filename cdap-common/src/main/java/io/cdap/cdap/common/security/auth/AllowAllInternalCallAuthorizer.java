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

import com.google.inject.Inject;
import java.util.Set;

/**
 * {@link InternalCallAuthorizer} implementation for local/isolated server scopes
 * ({@link ChannelAuthenticationMode#LOOPBACK_LOCAL},
 * {@link ChannelAuthenticationMode#PER_RUN_TOKEN},
 * {@link ChannelAuthenticationMode#USER_PROGRAM_SERVICE}) or when security is disabled.
 */
public final class AllowAllInternalCallAuthorizer implements InternalCallAuthorizer {

  private static final VerifiedCaller LOCAL_SYSTEM_CALLER =
      new VerifiedCaller.Builder(CallerTrustTier.SYSTEM, "local-system").build();

  private final CallerIdentityAccessor callerIdentityAccessor;

  /**
   * Creates an allow-all authorizer that returns the current verified caller when present, or a
   * local system caller when running in a local or security-disabled server.
   *
   * @param callerIdentityAccessor accessor for the current thread's verified caller
   */
  @Inject
  AllowAllInternalCallAuthorizer(CallerIdentityAccessor callerIdentityAccessor) {
    this.callerIdentityAccessor = callerIdentityAccessor;
  }

  @Override
  public VerifiedCaller requireTier(Set<CallerTrustTier> allowedTiers) {
    return callerIdentityAccessor.getVerifiedCaller().orElse(LOCAL_SYSTEM_CALLER);
  }
}
