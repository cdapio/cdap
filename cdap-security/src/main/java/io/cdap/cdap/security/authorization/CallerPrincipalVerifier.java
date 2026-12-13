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

package io.cdap.cdap.security.authorization;

import io.cdap.cdap.api.security.AccessException;
import io.cdap.cdap.common.http.DefaultCallerIdentityAccessor;
import io.cdap.cdap.common.security.auth.CallerIdentityAccessor;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.security.auth.verifier.ResolvedPrincipal;
import io.cdap.cdap.security.auth.verifier.VerifiedPrincipalResolver;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import java.util.Objects;

/**
 * Shared package-private helper resolving and verifying strictly the active caller
 * {@link Principal} (never a target principal argument) for privilege and role management
 * operations.
 */
final class CallerPrincipalVerifier {

  private final AuthenticationContext authenticationContext;
  private final VerifiedPrincipalResolver verifiedPrincipalResolver;
  private final CallerIdentityAccessor callerIdentityAccessor;

  CallerPrincipalVerifier(AuthenticationContext authenticationContext,
      VerifiedPrincipalResolver verifiedPrincipalResolver) {
    this(authenticationContext, verifiedPrincipalResolver, new DefaultCallerIdentityAccessor());
  }

  CallerPrincipalVerifier(AuthenticationContext authenticationContext,
      VerifiedPrincipalResolver verifiedPrincipalResolver,
      CallerIdentityAccessor callerIdentityAccessor) {
    this.authenticationContext = Objects.requireNonNull(authenticationContext,
        "authenticationContext");
    this.verifiedPrincipalResolver = Objects.requireNonNull(verifiedPrincipalResolver,
        "verifiedPrincipalResolver");
    this.callerIdentityAccessor = Objects.requireNonNull(callerIdentityAccessor,
        "callerIdentityAccessor");
  }

  /**
   * Resolves and cryptographically verifies the current caller's {@link Principal}, rejecting any
   * tier other than {@link CallerTrustTier#SYSTEM} or direct (non-worker-delegated)
   * {@link CallerTrustTier#EXTERNAL_USER}.
   *
   * @param operationDescription short description used in denial messages
   * @return verified caller principal suitable for passing to the authorization extension
   * @throws AccessException if caller verification fails or the caller tier is disallowed
   */
  Principal resolveVerifiedCaller(String operationDescription) throws AccessException {
    Principal rawCaller = authenticationContext.getPrincipal();
    ResolvedPrincipal resolved = verifiedPrincipalResolver.resolve(rawCaller);
    CallerTrustTier tier = resolved.getVerifiedCaller().getTrustTier();
    if (tier != CallerTrustTier.SYSTEM && tier != CallerTrustTier.EXTERNAL_USER) {
      throw new UnauthorizedException(
          "Caller tier " + tier + " cannot perform " + operationDescription);
    }
    if (tier == CallerTrustTier.EXTERNAL_USER) {
      VerifiedCaller activeCaller = callerIdentityAccessor.getVerifiedCaller().orElse(null);
      if (activeCaller != null
          && activeCaller.isDelegatedViaWorker()
          && Objects.equals(activeCaller.getPrincipalName(), rawCaller.getName())) {
        throw new UnauthorizedException(
            "Worker-delegated callers cannot perform " + operationDescription);
      }
    }
    return resolved.getExtensionPrincipal();
  }
}
