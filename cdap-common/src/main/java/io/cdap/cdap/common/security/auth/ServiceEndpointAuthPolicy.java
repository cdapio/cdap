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

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable per-server endpoint authorization policy composed from one or more co-located
 * {@link EndpointAuthPolicyFragment} instances.
 *
 * <p>Resolution follows strict prefix-aware default-deny semantics when no explicit
 * {@link HandlerKey} rule is registered:
 * <ul>
 *   <li>{@code /v3/**} defaults to {@link CallerTrustTier#SYSTEM} and direct (unwrapped)
 *       {@link CallerTrustTier#EXTERNAL_USER}.</li>
 *   <li>{@code /v3Internal/**}, {@code /v1/**}, and all other prefixes default to
 *       {@link CallerTrustTier#SYSTEM} only.</li>
 * </ul>
 */
public final class ServiceEndpointAuthPolicy {

  private static final EndpointAuthRule DEFAULT_INTERNAL_RULE =
      new EndpointAuthRule.Builder()
          .allowDirectTiers(CallerTrustTier.SYSTEM)
          .build();

  private static final EndpointAuthRule DEFAULT_V3_RULE =
      new EndpointAuthRule.Builder()
          .allowDirectTiers(CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER)
          .build();

  private final Map<HandlerKey, EndpointAuthRule> handlerRules;
  private final List<EndpointAuthPolicyFragment.DynamicRuleEntry> dynamicRules;

  /**
   * Creates an empty {@link ServiceEndpointAuthPolicy} containing no explicit rules (relying on
   * annotation-scanned rules from mounted handlers and prefix-aware default-deny semantics).
   */
  public ServiceEndpointAuthPolicy() {
    this(Collections.emptyList());
  }

  /**
   * Composes an immutable {@link ServiceEndpointAuthPolicy} from the supplied fragments. Throws
   * {@link IllegalArgumentException} if two fragments declare conflicting rules for the same
   * {@link HandlerKey}.
   *
   * @param fragments policy fragments contributed by the server's handler modules
   */
  public ServiceEndpointAuthPolicy(Collection<EndpointAuthPolicyFragment> fragments) {
    Objects.requireNonNull(fragments, "fragments");
    Map<HandlerKey, EndpointAuthRule> mergedRules = new HashMap<>();
    List<EndpointAuthPolicyFragment.DynamicRuleEntry> mergedDynamic = new ArrayList<>();

    for (EndpointAuthPolicyFragment fragment : fragments) {
      Objects.requireNonNull(fragment, "fragment");
      for (Map.Entry<HandlerKey, EndpointAuthRule> entry : fragment.getHandlerRules().entrySet()) {
        EndpointAuthRule previous = mergedRules.putIfAbsent(entry.getKey(), entry.getValue());
        if (previous != null && !previous.equals(entry.getValue())) {
          throw new IllegalArgumentException(
              "Conflicting EndpointAuthRule for " + entry.getKey() + " from fragment '"
                  + fragment.getName() + "'");
        }
      }
      mergedDynamic.addAll(fragment.getDynamicRules());
    }

    this.handlerRules = Collections.unmodifiableMap(mergedRules);
    this.dynamicRules = Collections.unmodifiableList(mergedDynamic);
  }

  private ServiceEndpointAuthPolicy(Map<HandlerKey, EndpointAuthRule> handlerRules,
      List<EndpointAuthPolicyFragment.DynamicRuleEntry> dynamicRules) {
    this.handlerRules = Collections.unmodifiableMap(handlerRules);
    this.dynamicRules = Collections.unmodifiableList(dynamicRules);
  }

  /**
   * Returns a new immutable {@link ServiceEndpointAuthPolicy} combining annotation-scanned handler
   * rules with this policy's explicit rules and dynamic rules. Explicit rules on this policy take
   * precedence over scanned annotations for the same {@link HandlerKey}.
   *
   * @param scannedFragment rules discovered from {@link EndpointAuth}-annotated handler methods
   * @return merged endpoint authorization policy
   */
  public ServiceEndpointAuthPolicy mergeWithAnnotations(
      EndpointAuthPolicyFragment scannedFragment) {
    Objects.requireNonNull(scannedFragment, "scannedFragment");
    if (scannedFragment.getHandlerRules().isEmpty()
        && scannedFragment.getDynamicRules().isEmpty()) {
      return this;
    }
    Map<HandlerKey, EndpointAuthRule> merged = new HashMap<>(scannedFragment.getHandlerRules());
    merged.putAll(this.handlerRules);
    List<EndpointAuthPolicyFragment.DynamicRuleEntry> mergedDynamic = this.dynamicRules;
    if (!scannedFragment.getDynamicRules().isEmpty()) {
      mergedDynamic = new ArrayList<>(this.dynamicRules);
      mergedDynamic.addAll(scannedFragment.getDynamicRules());
    }
    return new ServiceEndpointAuthPolicy(merged, mergedDynamic);
  }

  /**
   * Resolves the {@link EndpointAuthRule} for the given resolved {@link HandlerKey} and normalized
   * request path.
   *
   * @param handlerKey resolved handler class, method, and HTTP verb from {@code netty-http}
   * @param normalizedPath normalized request path (without query string)
   * @return effective authorization rule (never {@code null})
   */
  public EndpointAuthRule resolve(HandlerKey handlerKey, String normalizedPath) {
    Objects.requireNonNull(handlerKey, "handlerKey");
    Objects.requireNonNull(normalizedPath, "normalizedPath");

    EndpointAuthRule explicit = handlerRules.get(handlerKey);
    if (explicit != null) {
      return explicit;
    }

    for (EndpointAuthPolicyFragment.DynamicRuleEntry dynamicRule : dynamicRules) {
      if (dynamicRule.matches(handlerKey.getHttpMethod(), normalizedPath)) {
        return dynamicRule.getRule();
      }
    }

    return resolvePrefixDefault(normalizedPath);
  }

  /**
   * Returns the unmodifiable map of explicit {@link HandlerKey} rules in this policy.
   *
   * @return explicit handler rules
   */
  public Map<HandlerKey, EndpointAuthRule> getHandlerRules() {
    return handlerRules;
  }

  /**
   * Computes the prefix-aware default-deny rule for endpoints without an explicit rule.
   */
  private EndpointAuthRule resolvePrefixDefault(String normalizedPath) {
    if ("/v3Internal".equals(normalizedPath) || normalizedPath.startsWith("/v3Internal/")) {
      return DEFAULT_INTERNAL_RULE;
    }
    if ("/v1".equals(normalizedPath) || normalizedPath.startsWith("/v1/")) {
      return DEFAULT_INTERNAL_RULE;
    }
    if ("/v3".equals(normalizedPath) || normalizedPath.startsWith("/v3/")) {
      return DEFAULT_V3_RULE;
    }
    return DEFAULT_INTERNAL_RULE;
  }
}
