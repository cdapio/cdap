/*
 * Copyright © 2014-2026 Cask Data, Inc.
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

import io.cdap.cdap.api.auditlogging.AuditLogWriter;
import io.cdap.cdap.api.feature.FeatureFlagsProvider;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.common.HttpExceptionHandler;
import io.cdap.cdap.common.auditlogging.AuditLogSetterHook;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.encryption.AeadCipher;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.EncryptionExemptionHook;
import io.cdap.cdap.common.feature.DefaultFeatureFlagsProvider;
import io.cdap.cdap.common.metrics.MetricsReporterHook;
import io.cdap.cdap.common.security.auth.ChannelAuthenticationMode;
import io.cdap.cdap.common.security.auth.CredentialVerifier;
import io.cdap.cdap.common.security.auth.EndpointAuthAnnotationScanner;
import io.cdap.cdap.common.security.auth.EndpointAuthPolicyFragment;
import io.cdap.cdap.common.security.auth.RequestAuthenticator;
import io.cdap.cdap.common.security.auth.ServiceEndpointAuthPolicy;
import io.cdap.cdap.features.Feature;
import io.cdap.http.ChannelPipelineModifier;
import io.cdap.http.HandlerHook;
import io.cdap.http.HttpHandler;
import io.cdap.http.NettyHttpService;
import io.netty.channel.ChannelPipeline;
import io.netty.util.concurrent.EventExecutor;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import javax.annotation.Nullable;

/**
 * Provides a {@link NettyHttpService.Builder} preconfigured with CDAP's mandatory security
 * pipeline, anti-pipelining request guard, metrics, and audit hooks.
 */
public class CommonNettyHttpServiceBuilder extends NettyHttpService.Builder {

  public static final String AUTHENTICATOR_NAME = "authenticator";

  private final CConfiguration cConf;
  private final ChannelAuthenticationMode authenticationMode;
  @Nullable
  private final CredentialVerifier credentialVerifier;
  private final ServiceEndpointAuthPolicy endpointAuthPolicy;
  private final MetricsCollectionService metricsCollectionService;
  private final boolean auditLoggingEnabled;
  @Nullable
  private final AuditLogWriter auditLogWriter;
  @Nullable
  private final AeadCipher userEncryptionAeadCipher;
  @Nullable
  private final CredentialCipherService credentialCipherService;

  private boolean resolvedHandlerAuthEnabled;
  @Nullable
  private String configuredHost;
  @Nullable
  private Iterable<? extends HandlerHook> configuredHooks;
  private final List<HttpHandler> configuredHandlers = new ArrayList<>();
  @Nullable
  private ChannelPipelineModifier pipelineModifier;
  @Nullable
  private ChannelPipelineModifier additionalModifier;

  /**
   * Creates a {@link CommonNettyHttpServiceBuilder} with an explicit
   * {@link ChannelAuthenticationMode}, {@link ServiceEndpointAuthPolicy}, and
   * {@link CredentialVerifier}.
   */
  public CommonNettyHttpServiceBuilder(CConfiguration cConf, String serviceName,
      MetricsCollectionService metricsCollectionService,
      ChannelAuthenticationMode authenticationMode,
      ServiceEndpointAuthPolicy endpointAuthPolicy,
      @Nullable CredentialVerifier credentialVerifier,
      @Nullable AuditLogWriter auditLogWriter,
      @Nullable AeadCipher userEncryptionAeadCipher) {
    this(cConf, serviceName, metricsCollectionService, authenticationMode, endpointAuthPolicy,
        credentialVerifier, auditLogWriter, userEncryptionAeadCipher, null);
  }

  /**
   * Package-private constructor accepting {@link CredentialCipherService} for Phase 2 dual-accept.
   */
  CommonNettyHttpServiceBuilder(CConfiguration cConf, String serviceName,
      MetricsCollectionService metricsCollectionService,
      ChannelAuthenticationMode authenticationMode,
      ServiceEndpointAuthPolicy endpointAuthPolicy,
      @Nullable CredentialVerifier credentialVerifier,
      @Nullable AuditLogWriter auditLogWriter,
      @Nullable AeadCipher userEncryptionAeadCipher,
      @Nullable CredentialCipherService credentialCipherService) {
    super(serviceName);
    this.cConf = Objects.requireNonNull(cConf, "cConf");
    this.metricsCollectionService = Objects.requireNonNull(metricsCollectionService,
        "metricsCollectionService");
    this.authenticationMode = Objects.requireNonNull(authenticationMode, "authenticationMode");
    this.endpointAuthPolicy = Objects.requireNonNull(endpointAuthPolicy, "endpointAuthPolicy");
    this.credentialVerifier = credentialVerifier;
    this.auditLogWriter = auditLogWriter;
    this.userEncryptionAeadCipher = userEncryptionAeadCipher;
    this.credentialCipherService = credentialCipherService;

    FeatureFlagsProvider featureFlagsProvider = new DefaultFeatureFlagsProvider(cConf);
    this.auditLoggingEnabled = Feature.DATAPLANE_AUDIT_LOGGING.isEnabled(featureFlagsProvider);
    this.resolvedHandlerAuthEnabled = false;

    this.setExceptionHandler(new HttpExceptionHandler());
    this.configuredHooks = Collections.unmodifiableList(Arrays.asList(
        new MetricsReporterHook(cConf, metricsCollectionService, serviceName),
        new AuditLogSetterHook(cConf, serviceName)));
  }

  /**
   * Legacy constructor retained strictly during Phase 1-2 test migration before removal in Phase 4.
   *
   * @param cConf cluster configuration
   * @param serviceName service name
   * @param metricsCollectionService metrics service
   * @param workerDecryptionEnabled whether worker decryption was enabled
   * @param auditLogWriter audit log writer
   * @param userEncryptionAeadCipher AEAD cipher
   */
  public CommonNettyHttpServiceBuilder(CConfiguration cConf, String serviceName,
      MetricsCollectionService metricsCollectionService, boolean workerDecryptionEnabled,
      @Nullable AuditLogWriter auditLogWriter, @Nullable AeadCipher userEncryptionAeadCipher) {
    this(cConf, serviceName, metricsCollectionService,
        workerDecryptionEnabled ? ChannelAuthenticationMode.STRICT
            : ChannelAuthenticationMode.LOOPBACK_LOCAL,
        new ServiceEndpointAuthPolicy(),
        null, auditLogWriter, userEncryptionAeadCipher);
  }

  /**
   * Enables the 3-stage resolved-handler authentication pipeline
   * ({@link RequestGuardChannelHandler} + {@link AuthenticationHandlerHook} +
   * {@link SecurityContextChannelHandler} + {@link AuditLogChannelHandler}).
   *
   * @param enabled {@code true} to activate resolved-handler authentication
   * @return this builder
   */
  public CommonNettyHttpServiceBuilder setResolvedHandlerAuthEnabled(boolean enabled) {
    this.resolvedHandlerAuthEnabled = enabled;
    return this;
  }

  /**
   * Returns the {@link ChannelAuthenticationMode} configured on this builder.
   *
   * @return channel authentication mode
   */
  public ChannelAuthenticationMode getAuthenticationMode() {
    return authenticationMode;
  }

  @Override
  public NettyHttpService.Builder setHost(String host) {
    this.configuredHost = host;
    return super.setHost(host);
  }

  @Override
  public NettyHttpService.Builder setHttpHandlers(Iterable<? extends HttpHandler> handlers) {
    Objects.requireNonNull(handlers, "handlers");
    List<HttpHandler> validated = new ArrayList<>();
    for (HttpHandler handler : handlers) {
      validated.add(Objects.requireNonNull(handler, "handler"));
    }
    this.configuredHandlers.clear();
    this.configuredHandlers.addAll(validated);
    return super.setHttpHandlers(validated);
  }

  @Override
  public NettyHttpService.Builder setHandlerHooks(Iterable<? extends HandlerHook> handlerHooks) {
    this.configuredHooks = handlerHooks;
    return this;
  }

  /**
   * Sets an additional pipeline modifier while preserving the mandatory security pipeline.
   */
  @Override
  public NettyHttpService.Builder setChannelPipelineModifier(
      ChannelPipelineModifier additionalPipelineModifier) {
    additionalModifier = additionalPipelineModifier;
    return this;
  }

  /**
   * Replaces the default pipeline modifier. Retained only until Phase 4 cleanup.
   *
   * @param channelPipelineModifier custom pipeline modifier
   * @return this builder
   */
  public NettyHttpService.Builder replaceDefaultChannelPipelineModifier(
      ChannelPipelineModifier channelPipelineModifier) {
    pipelineModifier = channelPipelineModifier;
    return this;
  }

  /**
   * Appends an additional pipeline modifier after the mandatory security pipeline.
   *
   * @param additionalPipelineModifier modifier to append
   * @return this builder
   */
  public NettyHttpService.Builder addChannelPipelineModifier(
      ChannelPipelineModifier additionalPipelineModifier) {
    additionalModifier = combine(additionalModifier, additionalPipelineModifier);
    return this;
  }

  @Override
  public NettyHttpService build() {
    boolean securityEnabled = cConf.getBoolean(Constants.Security.ENABLED);
    boolean internalAuthEnabled = cConf.getBoolean(Constants.Security.INTERNAL_AUTH_ENABLED);
    if ((securityEnabled || internalAuthEnabled) && credentialVerifier != null) {
      credentialVerifier.validateBindAddress(configuredHost);
    }

    boolean useResolvedAuth = ((resolvedHandlerAuthEnabled && securityEnabled)
        || internalAuthEnabled) && credentialVerifier != null;

    // Install mandatory pre-router RequestGuardChannelHandler and executor security handler.
    ChannelPipelineModifier securityModifier = pipelineModifier != null
        ? pipelineModifier
        : buildSecurityPipelineModifier(securityEnabled, useResolvedAuth);

    ChannelPipelineModifier combined = combine(securityModifier, additionalModifier);
    if (combined != null) {
      super.setChannelPipelineModifier(combined);
    }

    List<HandlerHook> finalHooks = new ArrayList<>();
    if (useResolvedAuth) {
      ServiceEndpointAuthPolicy effectivePolicy = resolveEffectivePolicy();
      RequestAuthenticator authenticator = new RequestAuthenticator(
          credentialVerifier, effectivePolicy, metricsCollectionService);
      finalHooks.add(new AuthenticationHandlerHook(authenticator));
    } else {
      finalHooks.add(new EncryptionExemptionHook());
    }
    if (configuredHooks != null) {
      for (HandlerHook hook : configuredHooks) {
        finalHooks.add(hook);
      }
    }
    super.setHandlerHooks(Collections.unmodifiableList(finalHooks));
    return super.build();
  }

  /**
   * Composes the effective {@link ServiceEndpointAuthPolicy} by scanning {@code @EndpointAuth}
   * annotations on CDAP-loaded handlers (skipped in {@code USER_PROGRAM_SERVICE} mode) and
   * overlaying any server-supplied explicit or dynamic rules.
   */
  private ServiceEndpointAuthPolicy resolveEffectivePolicy() {
    if (authenticationMode == ChannelAuthenticationMode.USER_PROGRAM_SERVICE
        || configuredHandlers.isEmpty()) {
      return endpointAuthPolicy;
    }
    EndpointAuthPolicyFragment scanned =
        new EndpointAuthAnnotationScanner().scanHandlers(configuredHandlers);
    return endpointAuthPolicy.mergeWithAnnotations(scanned);
  }

  /**
   * Constructs the mandatory Netty pipeline modifier installing Stage 1
   * ({@link RequestGuardChannelHandler} before {@code "router"}) and Stage 3
   * ({@link SecurityContextChannelHandler} + {@link AuditLogChannelHandler}, or legacy
   * {@link AuthenticationChannelHandler} prior to Phase 3 switchover).
   */
  private ChannelPipelineModifier buildSecurityPipelineModifier(boolean securityEnabled,
      boolean useResolvedAuth) {
    boolean workerDecryptionEnabled = authenticationMode == ChannelAuthenticationMode.STRICT
        || authenticationMode == ChannelAuthenticationMode.PROXY_PASSTHROUGH;
    return new ChannelPipelineModifier() {
      @Override
      public void modify(ChannelPipeline pipeline) {
        if (pipeline.context("codec") != null) {
          pipeline.addAfter("codec", RequestGuardChannelHandler.HANDLER_NAME,
              new RequestGuardChannelHandler(metricsCollectionService));
        } else if (pipeline.context("router") != null) {
          pipeline.addBefore("router", RequestGuardChannelHandler.HANDLER_NAME,
              new RequestGuardChannelHandler(metricsCollectionService));
        }
        if (!securityEnabled && !useResolvedAuth) {
          return;
        }
        EventExecutor executor = pipeline.context("dispatcher").executor();
        if (useResolvedAuth) {
          pipeline.addBefore(executor, "dispatcher", SecurityContextChannelHandler.HANDLER_NAME,
              new SecurityContextChannelHandler(metricsCollectionService));
          pipeline.addBefore(executor, "dispatcher", AuditLogChannelHandler.HANDLER_NAME,
              new AuditLogChannelHandler(auditLoggingEnabled, auditLogWriter));
        } else {
          pipeline.addBefore(executor, "dispatcher", AUTHENTICATOR_NAME,
              new AuthenticationChannelHandler(
                  cConf.getBoolean(Constants.Security.INTERNAL_AUTH_ENABLED),
                  auditLoggingEnabled, workerDecryptionEnabled,
                  auditLogWriter, userEncryptionAeadCipher, credentialCipherService));
        }
      }
    };
  }

  /**
   * Composes two optional {@link ChannelPipelineModifier}s sequentially.
   */
  @Nullable
  private ChannelPipelineModifier combine(@Nullable ChannelPipelineModifier existing,
      @Nullable ChannelPipelineModifier additional) {
    if (existing == null) {
      return additional;
    }
    if (additional == null) {
      return existing;
    }
    return new ChannelPipelineModifier() {
      @Override
      public void modify(ChannelPipeline pipeline) {
        existing.modify(pipeline);
        additional.modify(pipeline);
      }
    };
  }
}
