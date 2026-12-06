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

import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.Objects;
import java.util.Set;

/**
 * Immutable authentication and trust-tier authorization rule for a resolved HTTP handler endpoint.
 */
public final class EndpointAuthRule {

  private final boolean allowAnonymous;
  private final Set<CallerTrustTier> allowedDirectTiers;
  private final Set<WorkerScope> allowedWorkerExternalScopes;
  private final Set<WorkerScope> allowedWorkerTaskDelegationScopes;
  private final boolean runtimeTokenIdentityDerivation;
  private final boolean legacyRuntimeTokenAllowed;

  private EndpointAuthRule(Builder builder) {
    this.allowAnonymous = builder.allowAnonymous;
    this.allowedDirectTiers = builder.allowedDirectTiers.isEmpty()
        ? Collections.emptySet()
        : Collections.unmodifiableSet(EnumSet.copyOf(builder.allowedDirectTiers));
    this.allowedWorkerExternalScopes = builder.allowedWorkerExternalScopes.isEmpty()
        ? Collections.emptySet()
        : Collections.unmodifiableSet(EnumSet.copyOf(builder.allowedWorkerExternalScopes));
    this.allowedWorkerTaskDelegationScopes = builder.allowedWorkerTaskDelegationScopes.isEmpty()
        ? Collections.emptySet()
        : Collections.unmodifiableSet(EnumSet.copyOf(builder.allowedWorkerTaskDelegationScopes));
    this.runtimeTokenIdentityDerivation = builder.runtimeTokenIdentityDerivation;
    this.legacyRuntimeTokenAllowed = builder.legacyRuntimeTokenAllowed;
  }

  /**
   * Returns {@code true} if unauthenticated callers are explicitly permitted on this endpoint.
   *
   * @return {@code true} when anonymous access is allowed
   */
  public boolean isAllowAnonymous() {
    return allowAnonymous;
  }

  /**
   * Returns the set of direct (non-worker-wrapped) caller trust tiers permitted on this endpoint.
   *
   * @return unmodifiable set of allowed direct trust tiers
   */
  public Set<CallerTrustTier> getAllowedDirectTiers() {
    return allowedDirectTiers;
  }

  /**
   * Returns the worker scopes permitted to present {@code w1:} wrapped {@code EXTERNAL_USER}
   * credentials on this endpoint.
   *
   * @return unmodifiable set of permitted worker scopes for external user credentials
   */
  public Set<WorkerScope> getAllowedWorkerExternalScopes() {
    return allowedWorkerExternalScopes;
  }

  /**
   * Returns the worker scopes permitted to present {@code w1:} wrapped {@code TASK_DELEGATION}
   * credentials on this endpoint.
   *
   * @return unmodifiable set of permitted worker scopes for task delegation credentials
   */
  public Set<WorkerScope> getAllowedWorkerTaskDelegationScopes() {
    return allowedWorkerTaskDelegationScopes;
  }

  /**
   * Returns {@code true} when the verifier should derive principal identity from the verified
   * runtime token rather than requiring exact match against inbound {@code CDAP-UserId} (scoped
   * strictly to {@code RuntimeServer} {@code /v3Internal/runtime/**}).
   *
   * @return {@code true} if runtime token identity derivation is enabled
   */
  public boolean isRuntimeTokenIdentityDerivation() {
    return runtimeTokenIdentityDerivation;
  }

  /**
   * Returns {@code true} when legacy v2 {@code (INTERNAL, "runtime")} tokens are accepted on this
   * endpoint during upgrade cutover (scoped strictly to {@code RuntimeServer}).
   *
   * @return {@code true} if legacy v2 runtime tokens are accepted
   */
  public boolean isLegacyRuntimeTokenAllowed() {
    return legacyRuntimeTokenAllowed;
  }

  /**
   * Evaluates whether the given verified caller is permitted by this rule. When
   * {@link #isAllowAnonymous()} is {@code true}, both unauthenticated callers and any validly
   * verified caller are permitted (invalid or forged credentials are rejected earlier during
   * verification).
   *
   * @param caller cryptographically verified caller
   * @return {@code true} if allowed, {@code false} if denied
   */
  public boolean isAllowed(VerifiedCaller caller) {
    Objects.requireNonNull(caller, "caller");
    if (allowAnonymous) {
      return true;
    }
    CallerTrustTier tier = caller.getTrustTier();
    if (tier == CallerTrustTier.ANONYMOUS) {
      return false;
    }
    WorkerScope scope = caller.getDelegatedViaWorker().orElse(null);
    if (scope != null) {
      if (tier == CallerTrustTier.EXTERNAL_USER) {
        return allowedWorkerExternalScopes.contains(scope);
      }
      if (tier == CallerTrustTier.TASK_DELEGATION) {
        return allowedWorkerTaskDelegationScopes.contains(scope);
      }
      return false;
    }
    return allowedDirectTiers.contains(tier);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof EndpointAuthRule)) {
      return false;
    }
    EndpointAuthRule that = (EndpointAuthRule) o;
    return allowAnonymous == that.allowAnonymous
        && runtimeTokenIdentityDerivation == that.runtimeTokenIdentityDerivation
        && legacyRuntimeTokenAllowed == that.legacyRuntimeTokenAllowed
        && allowedDirectTiers.equals(that.allowedDirectTiers)
        && allowedWorkerExternalScopes.equals(that.allowedWorkerExternalScopes)
        && allowedWorkerTaskDelegationScopes.equals(that.allowedWorkerTaskDelegationScopes);
  }

  @Override
  public int hashCode() {
    return Objects.hash(allowAnonymous, allowedDirectTiers, allowedWorkerExternalScopes,
        allowedWorkerTaskDelegationScopes, runtimeTokenIdentityDerivation,
        legacyRuntimeTokenAllowed);
  }

  @Override
  public String toString() {
    return "EndpointAuthRule{"
        + "allowAnonymous=" + allowAnonymous
        + ", allowedDirectTiers=" + allowedDirectTiers
        + ", allowedWorkerExternalScopes=" + allowedWorkerExternalScopes
        + ", allowedWorkerTaskDelegationScopes=" + allowedWorkerTaskDelegationScopes
        + ", runtimeTokenIdentityDerivation=" + runtimeTokenIdentityDerivation
        + ", legacyRuntimeTokenAllowed=" + legacyRuntimeTokenAllowed
        + '}';
  }

  /**
   * Builder for creating immutable {@link EndpointAuthRule} instances.
   */
  public static final class Builder {

    private boolean allowAnonymous;
    private final EnumSet<CallerTrustTier> allowedDirectTiers =
        EnumSet.noneOf(CallerTrustTier.class);
    private final EnumSet<WorkerScope> allowedWorkerExternalScopes =
        EnumSet.noneOf(WorkerScope.class);
    private final EnumSet<WorkerScope> allowedWorkerTaskDelegationScopes =
        EnumSet.noneOf(WorkerScope.class);
    private boolean runtimeTokenIdentityDerivation;
    private boolean legacyRuntimeTokenAllowed;

    /**
     * Marks this endpoint as permitting unauthenticated access ({@link CallerTrustTier#ANONYMOUS}).
     *
     * @return this builder
     */
    public Builder allowAnonymous() {
      this.allowAnonymous = true;
      return this;
    }

    /**
     * Allows the specified direct (non-worker-wrapped) trust tiers.
     *
     * @param tiers one or more trust tiers
     * @return this builder
     */
    public Builder allowDirectTiers(CallerTrustTier... tiers) {
      Objects.requireNonNull(tiers, "tiers");
      for (CallerTrustTier tier : tiers) {
        if (tier == CallerTrustTier.ANONYMOUS) {
          this.allowAnonymous = true;
        } else {
          this.allowedDirectTiers.add(Objects.requireNonNull(tier, "tier"));
        }
      }
      return this;
    }

    /**
     * Allows the specified collection of direct trust tiers.
     *
     * @param tiers collection of trust tiers
     * @return this builder
     */
    public Builder allowDirectTiers(Collection<CallerTrustTier> tiers) {
      Objects.requireNonNull(tiers, "tiers");
      for (CallerTrustTier tier : tiers) {
        allowDirectTiers(tier);
      }
      return this;
    }

    /**
     * Allows worker-wrapped {@code EXTERNAL_USER} credentials from the specified worker scopes.
     *
     * @param scopes one or more worker scopes
     * @return this builder
     */
    public Builder allowWorkerWrappedExternal(WorkerScope... scopes) {
      Objects.requireNonNull(scopes, "scopes");
      for (WorkerScope scope : scopes) {
        this.allowedWorkerExternalScopes.add(Objects.requireNonNull(scope, "scope"));
      }
      return this;
    }

    /**
     * Allows worker-wrapped {@code TASK_DELEGATION} credentials from the specified worker scopes.
     *
     * @param scopes one or more worker scopes
     * @return this builder
     */
    public Builder allowWorkerWrappedTaskDelegation(WorkerScope... scopes) {
      Objects.requireNonNull(scopes, "scopes");
      for (WorkerScope scope : scopes) {
        this.allowedWorkerTaskDelegationScopes.add(Objects.requireNonNull(scope, "scope"));
      }
      return this;
    }

    /**
     * Enables runtime token identity derivation (scoped strictly to {@code RuntimeServer}).
     *
     * @param allowLegacyV2 whether legacy v2 {@code (INTERNAL, "runtime")} tokens are also accepted
     * @return this builder
     */
    public Builder enableRuntimeTokenIdentityDerivation(boolean allowLegacyV2) {
      this.runtimeTokenIdentityDerivation = true;
      this.legacyRuntimeTokenAllowed = allowLegacyV2;
      return this;
    }

    /**
     * Builds the immutable {@link EndpointAuthRule}.
     *
     * @return endpoint authorization rule
     */
    public EndpointAuthRule build() {
      return new EndpointAuthRule(this);
    }
  }
}
