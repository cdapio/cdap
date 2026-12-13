/*
 * Copyright © 2022-2026 Cask Data, Inc.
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

package io.cdap.cdap.common.http;

import com.google.inject.Inject;
import com.google.inject.Provider;
import io.cdap.cdap.api.auditlogging.AuditLogWriter;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.security.auth.ChannelAuthenticationMode;
import io.cdap.cdap.common.security.auth.CredentialVerifier;
import io.cdap.cdap.common.security.auth.PerRunTokenVerifier;
import io.cdap.cdap.common.security.auth.ServiceEndpointAuthPolicy;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import javax.annotation.Nullable;

/**
 * Factory creating {@link CommonNettyHttpServiceBuilder} instances with a mandatory
 * {@link ChannelAuthenticationMode} backed by an explicit Guice {@code MapBinder} of
 * {@link CredentialVerifier} providers.
 */
public class CommonNettyHttpServiceFactory {

  private final CConfiguration cConf;
  private final MetricsCollectionService metricsCollectionService;
  @Nullable
  private final AuditLogWriter auditLogWriter;
  private final Map<ChannelAuthenticationMode, Provider<CredentialVerifier>> verifierProviders;
  private final ServiceEndpointAuthPolicy defaultPolicy;

  /**
   * Guice-injected constructor receiving the per-mode {@link CredentialVerifier} provider map
   * bound by {@code HttpServerSecurityModule}.
   *
   * @param cConf cluster configuration
   * @param metricsCollectionService metrics collection service
   * @param auditLogWriter audit log writer
   * @param verifierProviders map of {@link ChannelAuthenticationMode} to verifier providers
   */
  @Inject
  public CommonNettyHttpServiceFactory(CConfiguration cConf,
      MetricsCollectionService metricsCollectionService,
      AuditLogWriter auditLogWriter,
      Map<ChannelAuthenticationMode, Provider<CredentialVerifier>> verifierProviders) {
    this.cConf = Objects.requireNonNull(cConf, "cConf");
    this.metricsCollectionService = Objects.requireNonNull(metricsCollectionService,
        "metricsCollectionService");
    this.auditLogWriter = auditLogWriter;
    this.verifierProviders = Collections.unmodifiableMap(
        Objects.requireNonNull(verifierProviders, "verifierProviders"));
    this.defaultPolicy = new ServiceEndpointAuthPolicy();
  }

  /**
   * Creates a {@link CommonNettyHttpServiceBuilder} with a mandatory
   * {@link ChannelAuthenticationMode} and the default prefix-aware endpoint policy (anonymous
   * health routes such as {@code /ping} are supplied by {@code @EndpointAuth} annotations on
   * mounted handlers).
   *
   * @param serviceName name of the HTTP service
   * @param mode mandatory channel authentication mode
   * @return configured {@link CommonNettyHttpServiceBuilder}
   */
  public CommonNettyHttpServiceBuilder builder(String serviceName,
      ChannelAuthenticationMode mode) {
    return builder(serviceName, mode, defaultPolicy, null);
  }

  /**
   * Creates a {@link CommonNettyHttpServiceBuilder} with an explicit
   * {@link ChannelAuthenticationMode} and server-specific {@link ServiceEndpointAuthPolicy}.
   *
   * @param serviceName name of the HTTP service
   * @param mode mandatory channel authentication mode
   * @param policy server endpoint authorization policy
   * @return configured {@link CommonNettyHttpServiceBuilder}
   */
  public CommonNettyHttpServiceBuilder builder(String serviceName,
      ChannelAuthenticationMode mode, ServiceEndpointAuthPolicy policy) {
    return builder(serviceName, mode, policy, null);
  }

  /**
   * Creates a {@link CommonNettyHttpServiceBuilder} with an explicit
   * {@link ChannelAuthenticationMode}, {@link ServiceEndpointAuthPolicy}, and an optional
   * per-server {@link CredentialVerifier} override (for example, {@code PerRunTokenVerifier}
   * carrying a per-submission Spark secret).
   *
   * @param serviceName name of the HTTP service
   * @param mode mandatory channel authentication mode
   * @param policy server endpoint authorization policy
   * @param verifierOverride optional server-specific verifier override
   * @return configured {@link CommonNettyHttpServiceBuilder}
   */
  public CommonNettyHttpServiceBuilder builder(String serviceName,
      ChannelAuthenticationMode mode, ServiceEndpointAuthPolicy policy,
      @Nullable CredentialVerifier verifierOverride) {
    Objects.requireNonNull(serviceName, "serviceName");
    Objects.requireNonNull(mode, "mode");
    Objects.requireNonNull(policy, "policy");

    CredentialVerifier verifier = resolveVerifier(serviceName, mode, verifierOverride);
    return new CommonNettyHttpServiceBuilder(cConf, serviceName, metricsCollectionService,
        mode, policy, verifier, auditLogWriter);
  }

  /**
   * Creates a {@link CommonNettyHttpServiceBuilder} configured for
   * {@link ChannelAuthenticationMode#PER_RUN_TOKEN} using the supplied per-submission secret.
   *
   * @param serviceName name of the HTTP service
   * @param runtimeToken optional per-submission shared secret
   * @return configured {@link CommonNettyHttpServiceBuilder}
   */
  public CommonNettyHttpServiceBuilder perRunTokenBuilder(String serviceName,
      @Nullable String runtimeToken) {
    String trimmed = runtimeToken == null ? null : runtimeToken.trim();
    CredentialVerifier verifier = (trimmed != null && !trimmed.isEmpty())
        ? new PerRunTokenVerifier(trimmed) : null;
    return builder(serviceName, ChannelAuthenticationMode.PER_RUN_TOKEN, defaultPolicy, verifier);
  }

  /**
   * Resolves the {@link CredentialVerifier} for {@code mode}, failing fast when security or
   * internal auth is enabled and no verifier is bound for the requested mode.
   */
  @Nullable
  private CredentialVerifier resolveVerifier(String serviceName, ChannelAuthenticationMode mode,
      @Nullable CredentialVerifier verifierOverride) {
    if (verifierOverride != null) {
      return verifierOverride;
    }
    Provider<CredentialVerifier> provider = verifierProviders.get(mode);
    if (provider != null) {
      return provider.get();
    }
    if (cConf.getBoolean(Constants.Security.ENABLED)
        || cConf.getBoolean(Constants.Security.INTERNAL_AUTH_ENABLED)) {
      throw new IllegalStateException(
          "No CredentialVerifier bound for ChannelAuthenticationMode " + mode
              + " on service '" + serviceName + "'");
    }
    return null;
  }
}
