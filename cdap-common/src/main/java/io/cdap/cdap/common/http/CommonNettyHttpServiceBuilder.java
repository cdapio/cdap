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
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandler;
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
 * pipeline ({@link RequestGuardChannelHandler}, {@link AuthenticationHandlerHook},
 * {@link SecurityContextChannelHandler}, and {@link AuditLogChannelHandler}), metrics, and audit
 * hooks.
 */
public class CommonNettyHttpServiceBuilder extends NettyHttpService.Builder {

  private static final String CODEC_HANDLER_NAME = "codec";
  private static final String ROUTER_HANDLER_NAME = "router";
  private static final String DISPATCHER_HANDLER_NAME = "dispatcher";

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
  private String configuredHost;
  @Nullable
  private Iterable<? extends HandlerHook> configuredHooks;
  private final List<HttpHandler> configuredHandlers = new ArrayList<>();
  @Nullable
  private ChannelPipelineModifier additionalModifier;

  /**
   * Creates a {@link CommonNettyHttpServiceBuilder} with an explicit
   * {@link ChannelAuthenticationMode}, {@link ServiceEndpointAuthPolicy}, and
   * {@link CredentialVerifier}.
   *
   * @param cConf cluster configuration
   * @param serviceName name of the HTTP service
   * @param metricsCollectionService metrics collection service
   * @param authenticationMode mandatory channel authentication mode
   * @param endpointAuthPolicy resolved-handler endpoint authorization policy
   * @param credentialVerifier mode-specific credential verifier (mandatory when security or
   *     internal auth is enabled)
   * @param auditLogWriter optional audit log writer
   */
  public CommonNettyHttpServiceBuilder(CConfiguration cConf, String serviceName,
      MetricsCollectionService metricsCollectionService,
      ChannelAuthenticationMode authenticationMode,
      ServiceEndpointAuthPolicy endpointAuthPolicy,
      @Nullable CredentialVerifier credentialVerifier,
      @Nullable AuditLogWriter auditLogWriter) {
    super(serviceName);
    this.cConf = Objects.requireNonNull(cConf, "cConf");
    this.metricsCollectionService = Objects.requireNonNull(metricsCollectionService,
        "metricsCollectionService");
    this.authenticationMode = Objects.requireNonNull(authenticationMode, "authenticationMode");
    this.endpointAuthPolicy = Objects.requireNonNull(endpointAuthPolicy, "endpointAuthPolicy");
    this.credentialVerifier = credentialVerifier;
    this.auditLogWriter = auditLogWriter;

    FeatureFlagsProvider featureFlagsProvider = new DefaultFeatureFlagsProvider(cConf);
    this.auditLoggingEnabled = Feature.DATAPLANE_AUDIT_LOGGING.isEnabled(featureFlagsProvider);

    this.setExceptionHandler(new HttpExceptionHandler());
    this.configuredHooks = Collections.unmodifiableList(Arrays.asList(
        new MetricsReporterHook(cConf, metricsCollectionService, serviceName),
        new AuditLogSetterHook(cConf, serviceName)));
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
   * Appends an additional pipeline modifier after the mandatory security pipeline.
   *
   * @param additionalPipelineModifier modifier to append
   * @return this builder
   */
  public NettyHttpService.Builder addChannelPipelineModifier(
      ChannelPipelineModifier additionalPipelineModifier) {
    Objects.requireNonNull(additionalPipelineModifier, "additionalPipelineModifier");
    additionalModifier = additionalModifier == null
        ? additionalPipelineModifier
        : combine(additionalModifier, additionalPipelineModifier);
    return this;
  }

  @Override
  public NettyHttpService build() {
    boolean securityEnabled = cConf.getBoolean(Constants.Security.ENABLED);
    boolean internalAuthEnabled = cConf.getBoolean(Constants.Security.INTERNAL_AUTH_ENABLED);
    boolean enforceAuth = securityEnabled || internalAuthEnabled;
    if (enforceAuth) {
      if (credentialVerifier == null) {
        throw new IllegalStateException(
            "CredentialVerifier is mandatory for service in mode " + authenticationMode
                + " when security or internal auth is enabled");
      }
      credentialVerifier.validateBindAddress(configuredHost);
    }

    ChannelPipelineModifier securityModifier = buildSecurityPipelineModifier(enforceAuth);
    super.setChannelPipelineModifier(
        composeWithPostInvariants(securityModifier, additionalModifier, enforceAuth));

    List<HandlerHook> finalHooks = new ArrayList<>();
    if (enforceAuth) {
      ServiceEndpointAuthPolicy effectivePolicy = resolveEffectivePolicy();
      RequestAuthenticator authenticator = new RequestAuthenticator(
          credentialVerifier, effectivePolicy, metricsCollectionService);
      finalHooks.add(new AuthenticationHandlerHook(authenticator));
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
   * Constructs the mandatory Netty pipeline modifier installing {@link RequestGuardChannelHandler}
   * on the I/O event loop and, when authentication is active, moving {@code "router"} onto
   * {@code dispatcher}'s exact worker executor wrapped in {@link WorkerRoutingChannelHandler} and
   * replacing {@code "dispatcher"} with {@link SecurityContextChannelHandler} delegating
   * synchronously to {@link AuditLogChannelHandler} and {@code HttpDispatcher}.
   */
  private ChannelPipelineModifier buildSecurityPipelineModifier(boolean enforceAuth) {
    return new ChannelPipelineModifier() {
      @Override
      public void modify(ChannelPipeline pipeline) {
        if (pipeline.context(CODEC_HANDLER_NAME) != null) {
          pipeline.addAfter(CODEC_HANDLER_NAME, RequestGuardChannelHandler.HANDLER_NAME,
              new RequestGuardChannelHandler(metricsCollectionService));
        } else if (pipeline.context(ROUTER_HANDLER_NAME) != null) {
          pipeline.addBefore(ROUTER_HANDLER_NAME, RequestGuardChannelHandler.HANDLER_NAME,
              new RequestGuardChannelHandler(metricsCollectionService));
        } else {
          throw new IllegalStateException(
              "Cannot install " + RequestGuardChannelHandler.HANDLER_NAME
                  + ": Netty pipeline is missing both '" + CODEC_HANDLER_NAME + "' and '"
                  + ROUTER_HANDLER_NAME + "' stages");
        }
        if (!enforceAuth) {
          return;
        }
        ChannelHandlerContext dispatcherCtx = pipeline.context(DISPATCHER_HANDLER_NAME);
        if (dispatcherCtx == null) {
          throw new IllegalStateException(
              "Cannot install SecurityContextChannelHandler: Netty pipeline is missing '"
                  + DISPATCHER_HANDLER_NAME + "' stage");
        }
        if (pipeline.context(ROUTER_HANDLER_NAME) == null) {
          throw new IllegalStateException(
              "Cannot install WorkerRoutingChannelHandler: Netty pipeline is missing '"
                  + ROUTER_HANDLER_NAME + "' stage");
        }
        EventExecutor dispatcherExecutor = dispatcherCtx.executor();
        // Reuse dispatcher's exact per-channel EventExecutor (e.g. NonStickyOrderedEventExecutor)
        // rather than dispatcherExecutor.parent() (which is an unordered thread pool) so router
        // and dispatcher preserve strict FIFO keep-alive ordering.
        EventExecutor workerExecutor =
            dispatcherExecutor == null || dispatcherExecutor == pipeline.channel().eventLoop()
                ? null
                : dispatcherExecutor;
        ChannelHandler routerHandler = pipeline.remove(ROUTER_HANDLER_NAME);
        if (!(routerHandler instanceof ChannelInboundHandler)) {
          throw new IllegalStateException(
              "Expected ChannelInboundHandler for '" + ROUTER_HANDLER_NAME + "', got "
                  + routerHandler.getClass().getName());
        }
        pipeline.addBefore(workerExecutor, DISPATCHER_HANDLER_NAME, ROUTER_HANDLER_NAME,
            new WorkerRoutingChannelHandler((ChannelInboundHandler) routerHandler));
        ChannelHandler dispatcherHandler = dispatcherCtx.handler();
        if (!(dispatcherHandler instanceof ChannelInboundHandler)) {
          throw new IllegalStateException(
              "Expected ChannelInboundHandler for '" + DISPATCHER_HANDLER_NAME + "', got "
                  + dispatcherHandler.getClass().getName());
        }
        // Wrap HttpDispatcher directly inside SecurityContextChannelHandler ->
        // AuditLogChannelHandler so thread-local caller contexts and audit log capture run
        // synchronously on the exact worker thread executing the handler even under
        // NonStickyOrderedEventExecutor (whose inEventLoop() returns false).
        AuditLogChannelHandler auditHandler = new AuditLogChannelHandler(
            auditLoggingEnabled, auditLogWriter, (ChannelInboundHandler) dispatcherHandler);
        pipeline.replace(DISPATCHER_HANDLER_NAME, DISPATCHER_HANDLER_NAME,
            new SecurityContextChannelHandler(metricsCollectionService, auditHandler));
      }
    };
  }

  /**
   * Composes the mandatory security pipeline modifier with an optional service-supplied modifier
   * and verifies afterwards that the additional modifier did not remove or replace any required
   * security stage.
   */
  private ChannelPipelineModifier composeWithPostInvariants(ChannelPipelineModifier base,
      @Nullable ChannelPipelineModifier additional, boolean enforceAuth) {
    Objects.requireNonNull(base, "base");
    if (additional == null) {
      return base;
    }
    return new ChannelPipelineModifier() {
      @Override
      public void modify(ChannelPipeline pipeline) {
        base.modify(pipeline);
        additional.modify(pipeline);
        if (!(pipeline.get(RequestGuardChannelHandler.HANDLER_NAME)
            instanceof RequestGuardChannelHandler)) {
          throw new IllegalStateException(
              "Additional ChannelPipelineModifier removed or replaced mandatory "
                  + RequestGuardChannelHandler.HANDLER_NAME);
        }
        if (enforceAuth) {
          if (!(pipeline.get(ROUTER_HANDLER_NAME) instanceof WorkerRoutingChannelHandler)) {
            throw new IllegalStateException(
                "Additional ChannelPipelineModifier removed or replaced mandatory "
                    + "WorkerRoutingChannelHandler at '" + ROUTER_HANDLER_NAME + "'");
          }
          if (!(pipeline.get(DISPATCHER_HANDLER_NAME) instanceof SecurityContextChannelHandler)) {
            throw new IllegalStateException(
                "Additional ChannelPipelineModifier removed or replaced mandatory "
                    + "SecurityContextChannelHandler at '" + DISPATCHER_HANDLER_NAME + "'");
          }
        }
      }
    };
  }

  /**
   * Composes a mandatory base {@link ChannelPipelineModifier} with an optional additional modifier
   * sequentially.
   */
  private ChannelPipelineModifier combine(ChannelPipelineModifier base,
      @Nullable ChannelPipelineModifier additional) {
    Objects.requireNonNull(base, "base");
    if (additional == null) {
      return base;
    }
    return new ChannelPipelineModifier() {
      @Override
      public void modify(ChannelPipeline pipeline) {
        base.modify(pipeline);
        additional.modify(pipeline);
      }
    };
  }
}
