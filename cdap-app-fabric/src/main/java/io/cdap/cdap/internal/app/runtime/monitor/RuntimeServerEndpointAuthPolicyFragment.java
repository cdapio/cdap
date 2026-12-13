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

package io.cdap.cdap.internal.app.runtime.monitor;

import com.google.inject.Provider;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.EndpointAuthPolicyFragment;
import io.cdap.cdap.common.security.auth.EndpointAuthRule;

/**
 * Co-located {@link Provider} of the {@link EndpointAuthPolicyFragment} for {@link RuntimeServer}.
 *
 * <p>Enables run-bound {@link CallerTrustTier#RUNTIME} (and {@link CallerTrustTier#SYSTEM})
 * access on {@link RuntimeHandler} and {@link RuntimeServiceRoutingHandler} with token-derived
 * runtime identity.
 */
public final class RuntimeServerEndpointAuthPolicyFragment
    implements Provider<EndpointAuthPolicyFragment> {

  private final EndpointAuthPolicyFragment fragment;

  /**
   * Builds the {@link RuntimeServer} endpoint authorization policy fragment.
   *
   * <p>Enables token-derived identity for run-bound {@link CallerTrustTier#RUNTIME} tokens while
   * continuing to permit verified {@link CallerTrustTier#SYSTEM} callers.
   */
  public RuntimeServerEndpointAuthPolicyFragment() {
    EndpointAuthRule runtimeRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.RUNTIME, CallerTrustTier.SYSTEM)
        .enableRuntimeTokenIdentityDerivation()
        .build();
    // RuntimeServiceRoutingHandler embeds the forwarded target service path (such as
    // /v3Internal/namespaces/system/artifacts/... or /v3/namespaces/system/apps/pipeline/...)
    // inside the request URI. RuntimeServiceRoutingHandler validates the run namespace and
    // enforces exact RUN / RUN_OR_SYSTEM / NONE allowlist rules on the forwarded path, while
    // StrictCredentialVerifier continues rejecting foreign namespaces and /contexts/system.
    EndpointAuthRule runtimeRoutingRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.RUNTIME, CallerTrustTier.SYSTEM)
        .enableRuntimeTokenIdentityDerivation()
        .allowSystemNamespace()
        .build();
    this.fragment = new EndpointAuthPolicyFragment.Builder("runtime-server")
        .addRule(RuntimeHandler.class, "writeMessages", "POST", runtimeRule)
        .addRule(RuntimeHandler.class, "writeSparkEventLogs", "POST", runtimeRule)
        .addRule(RuntimeServiceRoutingHandler.class, "routeService", "GET", runtimeRoutingRule)
        .addRule(RuntimeServiceRoutingHandler.class, "routeService", "DELETE", runtimeRoutingRule)
        .addRule(RuntimeServiceRoutingHandler.class, "routeServiceWithBody", "PUT",
            runtimeRoutingRule)
        .addRule(RuntimeServiceRoutingHandler.class, "routeServiceWithBody", "POST",
            runtimeRoutingRule)
        .build();
  }

  /**
   * Returns the immutable {@link RuntimeServer} {@link EndpointAuthPolicyFragment}.
   *
   * @return runtime server policy fragment
   */
  @Override
  public EndpointAuthPolicyFragment get() {
    return fragment;
  }
}
