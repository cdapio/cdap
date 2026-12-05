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

import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.EndpointAuthPolicyFragment;
import io.cdap.cdap.common.security.auth.EndpointAuthRule;

/**
 * Co-located {@link EndpointAuthPolicyFragment} supplier for {@link RuntimeServer}.
 *
 * <p>Enables run-bound {@link CallerTrustTier#RUNTIME} (and {@link CallerTrustTier#SYSTEM})
 * access on {@link RuntimeHandler} and {@link RuntimeServiceRoutingHandler} with token-derived
 * runtime identity (eliminating the legacy pre-auth {@code RuntimeIdentityHandler}).
 */
public final class RuntimeServerEndpointAuthPolicyFragment {

  private final EndpointAuthPolicyFragment fragment;

  /**
   * Builds the {@link RuntimeServer} endpoint authorization policy fragment.
   *
   * <p>Enables token-derived runtime identity (including legacy v2 {@code (INTERNAL, "runtime")}
   * upgrade-cutover tokens strictly on {@link RuntimeServer}, where
   * {@link DirectRuntimeRequestValidator} enforces {@code runtime.scopes} refusal with
   * {@code X-CDAP-Runtime-Token-Failure: legacy_token} while internal master servers
   * unconditionally reject legacy runtime tokens).
   */
  public RuntimeServerEndpointAuthPolicyFragment() {
    EndpointAuthRule runtimeRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.RUNTIME, CallerTrustTier.SYSTEM)
        .enableRuntimeTokenIdentityDerivation(true)
        .build();
    this.fragment = new EndpointAuthPolicyFragment.Builder("runtime-server")
        .addRule(RuntimeHandler.class, "writeMessages", "POST", runtimeRule)
        .addRule(RuntimeHandler.class, "writeSparkEventLogs", "POST", runtimeRule)
        .addRule(RuntimeServiceRoutingHandler.class, "routeService", "GET", runtimeRule)
        .addRule(RuntimeServiceRoutingHandler.class, "routeService", "DELETE", runtimeRule)
        .addRule(RuntimeServiceRoutingHandler.class, "routeServiceWithBody", "PUT", runtimeRule)
        .addRule(RuntimeServiceRoutingHandler.class, "routeServiceWithBody", "POST", runtimeRule)
        .build();
  }

  /**
   * Returns the immutable {@link RuntimeServer} {@link EndpointAuthPolicyFragment}.
   *
   * @return runtime server policy fragment
   */
  public EndpointAuthPolicyFragment getFragment() {
    return fragment;
  }
}
