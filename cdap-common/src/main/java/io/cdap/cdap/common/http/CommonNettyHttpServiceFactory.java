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
import com.google.inject.name.Named;
import io.cdap.cdap.api.auditlogging.AuditLogWriter;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.encryption.AeadCipher;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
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
  @Nullable
  private final AeadCipher userEncryptionAeadCipher;
  private final Map<ChannelAuthenticationMode, Provider<CredentialVerifier>> verifierProviders;
  private final ServiceEndpointAuthPolicy defaultPolicy;

  /**
   * Guice-injected constructor receiving the per-mode {@link CredentialVerifier} provider map
   * bound by {@code HttpServerSecurityModule}.
   *
   * @param cConf cluster configuration
   * @param metricsCollectionService metrics collection service
   * @param auditLogWriter audit log writer
   * @param userEncryptionAeadCipher user credential AEAD cipher
   * @param verifierProviders map of {@link ChannelAuthenticationMode} to verifier providers
   */
  @Inject
  public CommonNettyHttpServiceFactory(CConfiguration cConf,
      MetricsCollectionService metricsCollectionService,
      AuditLogWriter auditLogWriter,
      @Named(UserCredentialAeadEncryptionModule.USER_CREDENTIAL_ENCRYPTION)
      AeadCipher userEncryptionAeadCipher,
      Map<ChannelAuthenticationMode, Provider<CredentialVerifier>> verifierProviders) {
    this.cConf = Objects.requireNonNull(cConf, "cConf");
    this.metricsCollectionService = Objects.requireNonNull(metricsCollectionService,
        "metricsCollectionService");
    this.auditLogWriter = auditLogWriter;
    this.userEncryptionAeadCipher = userEncryptionAeadCipher;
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
        mode, policy, verifier, auditLogWriter, userEncryptionAeadCipher);
  }

  /**
   * Creates a {@link CommonNettyHttpServiceBuilder} configured for
   * {@link ChannelAuthenticationMode#PER_RUN_TOKEN} using the supplied per-submission secret.
   *
   * <p>When a non-empty {@code runtimeToken} is provided, resolved-handler authentication is
   * enabled immediately so {@link PerRunTokenVerifier} validates bare per-run secrets instead of
   * falling through to legacy {@link AuthenticationChannelHandler} (which rejects bare secrets
   * lacking a {@code "<type> <value>"} prefix). Once resolved-handler authentication becomes
   * unconditional for all services, the explicit toggle here is removed.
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
    CommonNettyHttpServiceBuilder builder = builder(serviceName,
        ChannelAuthenticationMode.PER_RUN_TOKEN, defaultPolicy, verifier);
    if (verifier != null) {
      // Enable resolved-handler authentication for PER_RUN_TOKEN servers right away so bare
      // per-submission secrets are validated by PerRunTokenVerifier rather than rejected by legacy
      // AuthenticationChannelHandler before the global pipeline switchover.
      builder.setResolvedHandlerAuthEnabled(true);
    }
    return builder;
  }

  /**
   * Resolves the {@link CredentialVerifier} for {@code mode}, failing fast when security is
   * enabled and no verifier is bound for the requested mode.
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
    if (cConf.getBoolean(Constants.Security.ENABLED)) {
      throw new IllegalStateException(
          "No CredentialVerifier bound for ChannelAuthenticationMode " + mode
              + " on service '" + serviceName + "'");
    }
    return null;
  }
}
