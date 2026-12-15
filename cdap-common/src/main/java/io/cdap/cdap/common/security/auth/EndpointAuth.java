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

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Declares the channel-level caller authentication and trust-tier authorization rule for a JAX-RS
 * HTTP handler method.
 *
 * <p>Restricted strictly to {@link ElementType#METHOD} (never class-level) so newly added methods
 * on an existing handler always fail closed to {@link ServiceEndpointAuthPolicy}'s prefix default
 * ({@link CallerTrustTier#SYSTEM} only on {@code /v3Internal/**} and {@code /v1/**};
 * {@link CallerTrustTier#SYSTEM} and direct {@link CallerTrustTier#EXTERNAL_USER} on
 * {@code /v3/**}) until explicitly annotated.
 *
 * <p>Scanned automatically by {@link EndpointAuthAnnotationScanner} when building a server via
 * {@code CommonNettyHttpServiceBuilder}. Only handlers loaded by CDAP's own classloader are
 * scanned so untrusted dynamic program/plugin handlers cannot self-annotate.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface EndpointAuth {

  /**
   * Whether unauthenticated ({@link CallerTrustTier#ANONYMOUS}) callers are explicitly permitted.
   *
   * @return {@code true} to allow anonymous access
   */
  boolean allowAnonymous() default false;

  /**
   * Direct (non-worker-wrapped) caller trust tiers permitted to invoke this endpoint.
   *
   * @return permitted direct caller trust tiers
   */
  CallerTrustTier[] tiers() default {};

  /**
   * Worker scopes permitted to present {@code w1:} worker-wrapped {@code EXTERNAL_USER}
   * credentials on this endpoint.
   *
   * @return permitted worker scopes for external user credentials
   */
  WorkerScope[] workerExternal() default {};

  /**
   * Worker scopes permitted to present {@code w1:} worker-wrapped read-only
   * {@code TASK_DELEGATION} credentials on this endpoint.
   *
   * @return permitted worker scopes for task delegation credentials
   */
  WorkerScope[] workerDelegation() default {};

  /**
   * Whether namespace-bound callers (such as {@link CallerTrustTier#RUNTIME},
   * {@link CallerTrustTier#TASK_DELEGATION}, worker-wrapped {@link CallerTrustTier#EXTERNAL_USER},
   * or namespace-scoped workers) are allowed to target {@code /namespaces/system/...} on this
   * endpoint in addition to their own bound namespace.
   *
   * <p>Defaults to {@code false} (fail closed) and should only be enabled on read-only endpoints
   * serving shared system artifacts or system services. Never exempts {@code /contexts/system/...}.
   *
   * @return {@code true} to allow {@code /namespaces/system/...} access for namespace-bound callers
   */
  boolean allowSystemNamespace() default false;
}
