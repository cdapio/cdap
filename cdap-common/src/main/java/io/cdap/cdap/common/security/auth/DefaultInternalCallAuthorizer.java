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
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.api.security.AccessException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.security.spi.authentication.UnauthenticatedException;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import java.util.Collections;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import javax.annotation.Nullable;

/**
 * Default {@link InternalCallAuthorizer} enforcing {@link CallerTrustTier} membership from the
 * non-inheritable {@link CallerIdentityAccessor} when security and internal authentication are
 * enabled.
 */
public final class DefaultInternalCallAuthorizer implements InternalCallAuthorizer {

  private static final VerifiedCaller SECURITY_DISABLED_CALLER =
      new VerifiedCaller.Builder(CallerTrustTier.SYSTEM, "security-disabled").build();

  private final boolean enforcementEnabled;
  private final CallerIdentityAccessor callerIdentityAccessor;
  @Nullable
  private volatile MetricsCollectionService metricsCollectionService;

  /**
   * Creates a strict {@link InternalCallAuthorizer} driven by {@link CConfiguration}.
   *
   * @param cConf cluster configuration
   * @param callerIdentityAccessor accessor for the verified request caller
   */
  @Inject
  DefaultInternalCallAuthorizer(CConfiguration cConf,
      CallerIdentityAccessor callerIdentityAccessor) {
    this(cConf.getBoolean(Constants.Security.INTERNAL_AUTH_ENABLED),
        callerIdentityAccessor, null);
  }

  /**
   * Optionally injects {@link MetricsCollectionService} when bound in the injector.
   *
   * @param metricsCollectionService optional metrics service
   */
  @Inject(optional = true)
  void setMetricsCollectionService(@Nullable MetricsCollectionService metricsCollectionService) {
    this.metricsCollectionService = metricsCollectionService;
  }

  /**
   * Package-private constructor for explicit wiring and testing.
   *
   * @param enforcementEnabled whether strict tier checks are enforced
   * @param callerIdentityAccessor accessor for the verified request caller
   * @param metricsCollectionService optional metrics service
   */
  DefaultInternalCallAuthorizer(boolean enforcementEnabled,
      CallerIdentityAccessor callerIdentityAccessor,
      @Nullable MetricsCollectionService metricsCollectionService) {
    this.enforcementEnabled = enforcementEnabled;
    this.callerIdentityAccessor = Objects.requireNonNull(callerIdentityAccessor,
        "callerIdentityAccessor");
    this.metricsCollectionService = metricsCollectionService;
  }

  @Override
  public VerifiedCaller requireTier(Set<CallerTrustTier> allowedTiers) throws AccessException {
    Objects.requireNonNull(allowedTiers, "allowedTiers");
    if (!enforcementEnabled) {
      return callerIdentityAccessor.getVerifiedCaller().orElse(SECURITY_DISABLED_CALLER);
    }

    VerifiedCaller caller = callerIdentityAccessor.getVerifiedCaller().orElse(null);
    if (caller == null) {
      recordRejection("missing_verified_caller");
      throw new UnauthenticatedException(
          "Rejected internal call: no verified caller bound to current request thread");
    }

    if (caller.getTrustTier() == CallerTrustTier.ANONYMOUS) {
      recordRejection("anonymous_caller_denied");
      throw new UnauthenticatedException("Rejected anonymous caller on tier-restricted endpoint");
    }

    if (!allowedTiers.contains(caller.getTrustTier())) {
      recordRejection(
          "disallowed_tier_" + caller.getTrustTier().name().toLowerCase(Locale.ROOT));
      throw new UnauthorizedException(String.format(
          "Rejected caller tier %s (allowed: %s)", caller.getTrustTier(), allowedTiers));
    }
    return caller;
  }

  /**
   * Records an internal authorization rejection metric.
   */
  private void recordRejection(String reason) {
    MetricsCollectionService metrics = this.metricsCollectionService;
    if (metrics != null) {
      metrics.getContext(Collections.singletonMap(
              Constants.Metrics.Authorization.AUTH_REJECT_REASON_TAG, reason))
          .increment(Constants.Metrics.Authorization.AUTH_REJECTED, 1L);
    }
  }
}
