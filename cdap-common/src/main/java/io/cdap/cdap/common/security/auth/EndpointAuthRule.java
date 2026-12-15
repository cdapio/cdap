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
  private final boolean allowSystemNamespace;
  private final boolean requireBoundApplication;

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
    this.allowSystemNamespace = builder.allowSystemNamespace;
    this.requireBoundApplication = builder.requireBoundApplication;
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
   * Returns {@code true} when namespace-bound callers may access {@code /namespaces/system/...}
   * on this endpoint in addition to their own bound namespace (for example, shared read-only
   * system artifact or system service routes).
   *
   * @return {@code true} if {@code /namespaces/system/...} is allowed for namespace-bound callers
   */
  public boolean isAllowSystemNamespace() {
    return allowSystemNamespace;
  }

  /**
   * Returns {@code true} when {@link CallerTrustTier#RUNTIME} callers must also match their bound
   * {@link io.cdap.cdap.proto.id.ProgramRunId#getApplication()} against the {@code /apps/<app>}
   * segment of the request path.
   *
   * @return {@code true} if bound-application path matching is required for runtime callers
   */
  public boolean isRequireBoundApplication() {
    return requireBoundApplication;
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
        && allowSystemNamespace == that.allowSystemNamespace
        && requireBoundApplication == that.requireBoundApplication
        && allowedDirectTiers.equals(that.allowedDirectTiers)
        && allowedWorkerExternalScopes.equals(that.allowedWorkerExternalScopes)
        && allowedWorkerTaskDelegationScopes.equals(that.allowedWorkerTaskDelegationScopes);
  }

  @Override
  public int hashCode() {
    return Objects.hash(allowAnonymous, allowedDirectTiers, allowedWorkerExternalScopes,
        allowedWorkerTaskDelegationScopes, runtimeTokenIdentityDerivation,
        allowSystemNamespace, requireBoundApplication);
  }

  @Override
  public String toString() {
    return "EndpointAuthRule{"
        + "allowAnonymous=" + allowAnonymous
        + ", allowedDirectTiers=" + allowedDirectTiers
        + ", allowedWorkerExternalScopes=" + allowedWorkerExternalScopes
        + ", allowedWorkerTaskDelegationScopes=" + allowedWorkerTaskDelegationScopes
        + ", runtimeTokenIdentityDerivation=" + runtimeTokenIdentityDerivation
        + ", allowSystemNamespace=" + allowSystemNamespace
        + ", requireBoundApplication=" + requireBoundApplication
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
    private boolean allowSystemNamespace;
    private boolean requireBoundApplication;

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
     * Enables run-bound {@code RUNTIME} token identity derivation (scoped strictly to
     * {@code RuntimeServer}).
     *
     * @return this builder
     */
    public Builder enableRuntimeTokenIdentityDerivation() {
      this.runtimeTokenIdentityDerivation = true;
      return this;
    }

    /**
     * Marks this endpoint as permitting namespace-bound callers to target
     * {@code /namespaces/system/...} in addition to their own bound namespace.
     *
     * @return this builder
     */
    public Builder allowSystemNamespace() {
      this.allowSystemNamespace = true;
      return this;
    }

    /**
     * Requires {@link CallerTrustTier#RUNTIME} callers to match their bound application name on
     * {@code /apps/<app>} path segments.
     *
     * @return this builder
     */
    public Builder requireBoundApplication() {
      this.requireBoundApplication = true;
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
