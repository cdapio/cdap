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

import io.cdap.http.HttpHandler;
import java.lang.annotation.Annotation;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import javax.ws.rs.HttpMethod;

/**
 * Scans CDAP core {@link HttpHandler} classes for {@link EndpointAuth} method annotations and
 * synthesizes an immutable {@link EndpointAuthPolicyFragment}.
 *
 * <p>Enforces fail-fast startup invariants:
 * <ul>
 *   <li>Only handler classes loaded by CDAP's own classloader (same classloader as
 *       {@link EndpointAuth}) are scanned, preventing untrusted dynamically loaded user/plugin
 *       JARs from self-annotating authorization rules.</li>
 *   <li>Every {@link EndpointAuth}-annotated method must carry at least one JAX-RS
 *       {@link HttpMethod} annotation (for example {@code @GET}, {@code @POST}, {@code @PUT},
 *       {@code @DELETE}).</li>
 *   <li>Every {@link EndpointAuth} annotation must permit at least one caller (anonymous, direct
 *       tier, or worker-wrapped scope).</li>
 *   <li>Conflicting annotations across overloaded methods sharing the same
 *       {@code (handlerClass, methodName, httpMethod)} fail fast at server build time.</li>
 * </ul>
 */
public final class EndpointAuthAnnotationScanner {

  private static final ClassLoader TRUSTED_CLASS_LOADER = EndpointAuth.class.getClassLoader();

  /**
   * Scans the given registered {@link HttpHandler} instances and builds an
   * {@link EndpointAuthPolicyFragment} from their {@link EndpointAuth}-annotated JAX-RS methods.
   *
   * @param handlers registered HTTP handler instances
   * @return synthesized policy fragment
   */
  public EndpointAuthPolicyFragment scanHandlers(Iterable<? extends HttpHandler> handlers) {
    Objects.requireNonNull(handlers, "handlers");
    Set<Class<?>> handlerClasses = new HashSet<>();
    for (HttpHandler handler : handlers) {
      handlerClasses.add(Objects.requireNonNull(handler, "handler").getClass());
    }
    return scanClasses(handlerClasses);
  }

  /**
   * Scans the given handler classes and builds an {@link EndpointAuthPolicyFragment} from their
   * {@link EndpointAuth}-annotated JAX-RS methods.
   *
   * @param handlerClasses handler classes to scan
   * @return synthesized policy fragment
   */
  public EndpointAuthPolicyFragment scanClasses(Collection<Class<?>> handlerClasses) {
    Objects.requireNonNull(handlerClasses, "handlerClasses");
    Map<HandlerKey, EndpointAuthRule> rules = new HashMap<>();
    for (Class<?> handlerClass : handlerClasses) {
      Objects.requireNonNull(handlerClass, "handlerClass");
      if (!isTrustedClassLoader(handlerClass)) {
        continue;
      }
      scanSingleClass(handlerClass, rules);
    }

    EndpointAuthPolicyFragment.Builder builder =
        new EndpointAuthPolicyFragment.Builder("annotation-scanned");
    for (Map.Entry<HandlerKey, EndpointAuthRule> entry : rules.entrySet()) {
      builder.addRule(entry.getKey(), entry.getValue());
    }
    return builder.build();
  }

  /**
   * Returns {@code true} only if {@code handlerClass} was loaded by CDAP's own classloader (not an
   * isolated user program or plugin classloader).
   */
  private boolean isTrustedClassLoader(Class<?> handlerClass) {
    return handlerClass.getClassLoader() == TRUSTED_CLASS_LOADER;
  }

  /**
   * Scans declared methods of {@code concreteClass} to extract {@link EndpointAuth} rules keyed by
   * {@code concreteClass} (matching {@code netty-http}'s {@code HandlerInfo#getHandlerName()},
   * which registers only {@link Class#getDeclaredMethods()}).
   */
  private void scanSingleClass(Class<?> concreteClass, Map<HandlerKey, EndpointAuthRule> rules) {
    Map<HandlerKey, Optional<EndpointAuthRule>> classRules = new HashMap<>();
    for (Method method : concreteClass.getDeclaredMethods()) {
      if (method.isBridge() || method.isSynthetic()) {
        continue;
      }
      registerMethodRules(concreteClass, method, classRules);
    }
    classRules.forEach((key, rule) -> rule.ifPresent(r -> rules.put(key, r)));
  }

  /**
   * Registers JAX-RS HTTP method rules for a single declared method, failing fast if overloaded
   * methods sharing a {@link HandlerKey} disagree on their {@link EndpointAuth} rule (including
   * mixing annotated and unannotated overloads).
   */
  private void registerMethodRules(Class<?> concreteClass, Method method,
      Map<HandlerKey, Optional<EndpointAuthRule>> classRules) {
    EndpointAuth annotation = method.getAnnotation(EndpointAuth.class);
    List<String> httpVerbs = extractJaxRsHttpVerbs(method);
    if (httpVerbs.isEmpty()) {
      if (annotation != null) {
        throw new IllegalStateException(
            "@EndpointAuth on " + concreteClass.getName() + "#" + method.getName()
                + " requires at least one JAX-RS HTTP method annotation (@GET/@POST/@PUT/@DELETE)");
      }
      return;
    }

    Optional<EndpointAuthRule> rule = Optional.ofNullable(annotation)
        .map(ann -> buildRule(concreteClass, method, ann));
    for (String verb : httpVerbs) {
      HandlerKey key = new HandlerKey(concreteClass, method.getName(), verb);
      Optional<EndpointAuthRule> existing = classRules.putIfAbsent(key, rule);
      if (existing != null && !existing.equals(rule)) {
        throw new IllegalStateException(
            "Conflicting @EndpointAuth annotations on overloaded methods for " + key);
      }
    }
  }

  /**
   * Builds a validated {@link EndpointAuthRule} from an {@link EndpointAuth} annotation.
   */
  private EndpointAuthRule buildRule(Class<?> concreteClass, Method method,
      EndpointAuth annotation) {
    if (!annotation.allowAnonymous()
        && annotation.tiers().length == 0
        && annotation.workerExternal().length == 0
        && annotation.workerDelegation().length == 0) {
      throw new IllegalStateException(
          "@EndpointAuth on " + concreteClass.getName() + "#" + method.getName()
              + " must specify allowAnonymous=true or at least one tier/worker scope");
    }
    EndpointAuthRule.Builder builder = new EndpointAuthRule.Builder();
    if (annotation.allowAnonymous()) {
      builder.allowAnonymous();
    }
    if (annotation.tiers().length > 0) {
      builder.allowDirectTiers(annotation.tiers());
    }
    if (annotation.workerExternal().length > 0) {
      builder.allowWorkerWrappedExternal(annotation.workerExternal());
    }
    if (annotation.workerDelegation().length > 0) {
      builder.allowWorkerWrappedTaskDelegation(annotation.workerDelegation());
    }
    if (annotation.allowSystemNamespace()) {
      builder.allowSystemNamespace();
    }
    return builder.build();
  }

  /**
   * Extracts all JAX-RS HTTP method verbs (via the {@link HttpMethod} meta-annotation) present on
   * {@code method}.
   */
  private List<String> extractJaxRsHttpVerbs(Method method) {
    List<String> verbs = new ArrayList<>();
    for (Annotation ann : method.getAnnotations()) {
      HttpMethod httpMethod = ann.annotationType().getAnnotation(HttpMethod.class);
      if (httpMethod != null && !httpMethod.value().isEmpty()) {
        verbs.add(httpMethod.value());
      }
    }
    return verbs;
  }
}
