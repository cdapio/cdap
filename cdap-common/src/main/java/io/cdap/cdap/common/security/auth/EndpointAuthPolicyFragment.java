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
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.BiPredicate;

/**
 * Immutable fragment of endpoint authentication rules contributed by a service Guice module via
 * {@code Multibinder<EndpointAuthPolicyFragment>} keyed alongside its {@code Set<HttpHandler>}.
 */
public final class EndpointAuthPolicyFragment {

  private final String name;
  private final Map<HandlerKey, EndpointAuthRule> handlerRules;
  private final List<DynamicRuleEntry> dynamicRules;

  private EndpointAuthPolicyFragment(Builder builder) {
    this.name = Objects.requireNonNull(builder.name, "name");
    this.handlerRules = Collections.unmodifiableMap(new HashMap<>(builder.handlerRules));
    this.dynamicRules = Collections.unmodifiableList(new ArrayList<>(builder.dynamicRules));
  }

  /**
   * Returns a human-readable fragment name for diagnostics and duplicate detection.
   *
   * @return fragment name
   */
  public String getName() {
    return name;
  }

  /**
   * Returns the exact {@link HandlerKey} to {@link EndpointAuthRule} mappings in this fragment.
   *
   * @return unmodifiable map of handler rules
   */
  public Map<HandlerKey, EndpointAuthRule> getHandlerRules() {
    return handlerRules;
  }

  /**
   * Returns dynamic method/path predicate rules scoped to generated handlers (such as
   * {@code NamespaceId.SYSTEM} system-app {@code ServiceHttpServer} instances).
   *
   * @return unmodifiable list of dynamic rules
   */
  public List<DynamicRuleEntry> getDynamicRules() {
    return dynamicRules;
  }

  /**
   * Predicate-backed rule entry reserved for runtime-generated system-app service handlers whose
   * concrete bytecode class names are generated dynamically at startup.
   */
  public static final class DynamicRuleEntry {

    private final BiPredicate<String, String> methodAndPathMatcher;
    private final EndpointAuthRule rule;

    /**
     * Creates a dynamic rule entry matching {@code (httpMethod, normalizedPath)}.
     *
     * @param methodAndPathMatcher predicate receiving uppercase HTTP method and normalized path
     * @param rule rule applied when the predicate matches
     */
    public DynamicRuleEntry(BiPredicate<String, String> methodAndPathMatcher,
        EndpointAuthRule rule) {
      this.methodAndPathMatcher = Objects.requireNonNull(methodAndPathMatcher,
          "methodAndPathMatcher");
      this.rule = Objects.requireNonNull(rule, "rule");
    }

    /**
     * Tests whether this entry matches the given HTTP verb and normalized path.
     *
     * @param httpMethod uppercase HTTP method
     * @param normalizedPath normalized request path
     * @return {@code true} if matched
     */
    public boolean matches(String httpMethod, String normalizedPath) {
      return methodAndPathMatcher.test(httpMethod, normalizedPath);
    }

    /**
     * Returns the rule associated with this dynamic entry.
     *
     * @return endpoint auth rule
     */
    public EndpointAuthRule getRule() {
      return rule;
    }
  }

  /**
   * Builder for creating immutable {@link EndpointAuthPolicyFragment} instances.
   */
  public static final class Builder {

    private final String name;
    private final Map<HandlerKey, EndpointAuthRule> handlerRules = new HashMap<>();
    private final List<DynamicRuleEntry> dynamicRules = new ArrayList<>();

    /**
     * Creates a new fragment builder with the given diagnostic name.
     *
     * @param name fragment identifier
     */
    public Builder(String name) {
      this.name = Objects.requireNonNull(name, "name");
    }

    /**
     * Registers a rule for a specific handler class, method name, and HTTP verb.
     *
     * @param handlerClass declaring {@code HttpHandler} class
     * @param methodName Java method name on {@code handlerClass}
     * @param httpMethod HTTP verb
     * @param rule endpoint authorization rule
     * @return this builder
     */
    public Builder addRule(Class<?> handlerClass, String methodName, String httpMethod,
        EndpointAuthRule rule) {
      return addRule(new HandlerKey(handlerClass, methodName, httpMethod), rule);
    }

    /**
     * Registers a rule for the given {@link HandlerKey}.
     *
     * @param key resolved handler key
     * @param rule endpoint authorization rule
     * @return this builder
     */
    public Builder addRule(HandlerKey key, EndpointAuthRule rule) {
      Objects.requireNonNull(key, "key");
      Objects.requireNonNull(rule, "rule");
      EndpointAuthRule existing = handlerRules.putIfAbsent(key, rule);
      if (existing != null && !existing.equals(rule)) {
        throw new IllegalArgumentException(
            "Conflicting endpoint auth rule in fragment '" + name + "' for " + key);
      }
      return this;
    }

    /**
     * Adds a scoped dynamic rule for generated system-app service handlers.
     *
     * @param methodAndPathMatcher predicate on {@code (httpMethod, normalizedPath)}
     * @param rule rule applied when matched
     * @return this builder
     */
    public Builder addDynamicRule(BiPredicate<String, String> methodAndPathMatcher,
        EndpointAuthRule rule) {
      this.dynamicRules.add(new DynamicRuleEntry(methodAndPathMatcher, rule));
      return this;
    }

    /**
     * Builds the immutable {@link EndpointAuthPolicyFragment}.
     *
     * @return policy fragment
     */
    public EndpointAuthPolicyFragment build() {
      return new EndpointAuthPolicyFragment(this);
    }
  }
}
