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

package io.cdap.cdap.security.guice;

import com.google.inject.AbstractModule;
import com.google.inject.Inject;
import com.google.inject.Provider;
import com.google.inject.Scopes;
import com.google.inject.multibindings.MapBinder;
import com.google.inject.name.Names;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.http.DefaultCallerIdentityAccessor;
import io.cdap.cdap.common.http.DefaultInternalSystemContextRunner;
import io.cdap.cdap.common.security.auth.AllowAllInternalCallAuthorizer;
import io.cdap.cdap.common.security.auth.CallerIdentityAccessor;
import io.cdap.cdap.common.security.auth.ChannelAuthenticationMode;
import io.cdap.cdap.common.security.auth.CredentialVerifier;
import io.cdap.cdap.common.security.auth.DefaultInternalCallAuthorizer;
import io.cdap.cdap.common.security.auth.DispatchSignatureVerifier;
import io.cdap.cdap.common.security.auth.ImpersonationCredentialIssuer;
import io.cdap.cdap.common.security.auth.InternalCallAuthorizer;
import io.cdap.cdap.common.security.auth.InternalSystemContextRunner;
import io.cdap.cdap.common.security.auth.LoopbackLocalVerifier;
import io.cdap.cdap.common.security.auth.NoOpDispatchSignatureVerifier;
import io.cdap.cdap.common.security.auth.PerRunTokenVerifier;
import io.cdap.cdap.common.security.auth.TaskDelegationTokenIssuer;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.common.security.auth.UntrustedWorkerDispatchVerifier;
import io.cdap.cdap.common.security.auth.UserProgramServiceVerifier;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.auth.verifier.DefaultImpersonationCredentialIssuer;
import io.cdap.cdap.security.auth.verifier.DefaultTaskDelegationTokenIssuer;
import io.cdap.cdap.security.auth.verifier.PassthroughCredentialVerifier;
import io.cdap.cdap.security.auth.verifier.SecurityStartupValidator;
import io.cdap.cdap.security.auth.verifier.StrictCredentialVerifier;
import io.cdap.cdap.security.impersonation.SecurityUtil;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Objects;
import javax.annotation.Nullable;

/**
 * Dedicated Guice module binding the per-mode {@link CredentialVerifier} {@link MapBinder},
 * {@link InternalCallAuthorizer}, {@link CallerIdentityAccessor}, and related HTTP security
 * collaborators.
 *
 * <p>Installed explicitly only by injectors that construct HTTP servers (kept out of
 * {@code AuthenticationContextModules.getMasterModule()} so non-server injectors such as
 * {@code MasterEnvironmentMain} and {@code StorageMain} remain free of HTTP/AEAD dependencies).
 */
public final class HttpServerSecurityModule extends AbstractModule {

  /**
   * Selects the injector security profile determining which {@link ChannelAuthenticationMode}
   * verifiers and default service modes are bound.
   */
  public enum Profile {
    /**
     * Master/system services, Standalone, TestBase, SystemWorker, and ArtifactLocalizer sidecar
     * (holds {@code TokenManager} and {@code CredentialCipherService}).
     */
    STRICT,

    /**
     * Secret-less untrusted worker containers ({@code TaskWorker}, {@code SparkContainerDriverLauncher})
     * with no {@code TokenManager} dependency.
     */
    WORKER,

    /**
     * In-process or containerized preview runner hosting loopback-local dataset servers.
     */
    PREVIEW_RUNNER,

    /**
     * Isolated remote runtime ({@code DefaultRuntimeJob} / user program containers) hosting
     * {@code PER_RUN_TOKEN} local TMS or {@code USER_PROGRAM_SERVICE} servers.
     */
    ISOLATED_RUNTIME
  }

  private final Profile profile;

  /**
   * Creates an {@link HttpServerSecurityModule} for the specified security {@link Profile}.
   *
   * @param profile security profile
   */
  public HttpServerSecurityModule(Profile profile) {
    this.profile = Objects.requireNonNull(profile, "profile");
  }

  @Override
  protected void configure() {
    bind(TokenClaimsCodec.class).in(Scopes.SINGLETON);
    bind(CallerIdentityAccessor.class).to(DefaultCallerIdentityAccessor.class).in(Scopes.SINGLETON);
    bind(InternalSystemContextRunner.class).to(DefaultInternalSystemContextRunner.class)
        .in(Scopes.SINGLETON);
    bind(DispatchSignatureVerifier.class).to(NoOpDispatchSignatureVerifier.class)
        .in(Scopes.SINGLETON);

    MapBinder<ChannelAuthenticationMode, CredentialVerifier> verifierBinder =
        MapBinder.newMapBinder(binder(), ChannelAuthenticationMode.class, CredentialVerifier.class);

    verifierBinder.addBinding(ChannelAuthenticationMode.LOOPBACK_LOCAL)
        .to(LoopbackLocalVerifier.class).in(Scopes.SINGLETON);
    verifierBinder.addBinding(ChannelAuthenticationMode.USER_PROGRAM_SERVICE)
        .to(UserProgramServiceVerifier.class).in(Scopes.SINGLETON);

    switch (profile) {
      case STRICT:
        bind(CredentialVerifier.class)
            .annotatedWith(Names.named(StrictCredentialVerifier.BINDING_NAME))
            .to(StrictCredentialVerifier.class)
            .in(Scopes.SINGLETON);
        verifierBinder.addBinding(ChannelAuthenticationMode.STRICT)
            .to(StrictCredentialVerifier.class).in(Scopes.SINGLETON);
        verifierBinder.addBinding(ChannelAuthenticationMode.PROXY_PASSTHROUGH)
            .to(PassthroughCredentialVerifier.class).in(Scopes.SINGLETON);
        verifierBinder.addBinding(ChannelAuthenticationMode.UNTRUSTED_WORKER_DISPATCH)
            .to(UntrustedWorkerDispatchVerifier.class).in(Scopes.SINGLETON);
        verifierBinder.addBinding(ChannelAuthenticationMode.PER_RUN_TOKEN)
            .toProvider(PerRunTokenVerifierProvider.class);

        bind(ChannelAuthenticationMode.class)
            .annotatedWith(Names.named(Constants.Service.DATASET_MANAGER))
            .toInstance(ChannelAuthenticationMode.STRICT);
        bind(ChannelAuthenticationMode.class)
            .annotatedWith(Names.named(Constants.Service.DATASET_EXECUTOR))
            .toInstance(ChannelAuthenticationMode.STRICT);
        bind(ChannelAuthenticationMode.class)
            .annotatedWith(Names.named(Constants.Service.MESSAGING_SERVICE))
            .toInstance(ChannelAuthenticationMode.STRICT);

        bind(InternalCallAuthorizer.class)
            .to(DefaultInternalCallAuthorizer.class).in(Scopes.SINGLETON);
        bind(TaskDelegationTokenIssuer.class)
            .to(DefaultTaskDelegationTokenIssuer.class).in(Scopes.SINGLETON);
        bind(ImpersonationCredentialIssuer.class)
            .to(DefaultImpersonationCredentialIssuer.class).in(Scopes.SINGLETON);
        bind(SecurityStartupValidator.class).in(Scopes.SINGLETON);
        break;

      case WORKER:
        verifierBinder.addBinding(ChannelAuthenticationMode.UNTRUSTED_WORKER_DISPATCH)
            .to(UntrustedWorkerDispatchVerifier.class).in(Scopes.SINGLETON);
        verifierBinder.addBinding(ChannelAuthenticationMode.PER_RUN_TOKEN)
            .toProvider(PerRunTokenVerifierProvider.class);
        bind(InternalCallAuthorizer.class)
            .to(AllowAllInternalCallAuthorizer.class).in(Scopes.SINGLETON);
        bind(ImpersonationCredentialIssuer.class)
            .to(UnsupportedImpersonationCredentialIssuer.class).in(Scopes.SINGLETON);
        break;

      case PREVIEW_RUNNER:
        verifierBinder.addBinding(ChannelAuthenticationMode.UNTRUSTED_WORKER_DISPATCH)
            .to(UntrustedWorkerDispatchVerifier.class).in(Scopes.SINGLETON);
        bind(ChannelAuthenticationMode.class)
            .annotatedWith(Names.named(Constants.Service.DATASET_MANAGER))
            .toInstance(ChannelAuthenticationMode.LOOPBACK_LOCAL);
        bind(ChannelAuthenticationMode.class)
            .annotatedWith(Names.named(Constants.Service.DATASET_EXECUTOR))
            .toInstance(ChannelAuthenticationMode.LOOPBACK_LOCAL);
        bind(ChannelAuthenticationMode.class)
            .annotatedWith(Names.named(Constants.Service.MESSAGING_SERVICE))
            .toInstance(ChannelAuthenticationMode.LOOPBACK_LOCAL);
        bind(InternalCallAuthorizer.class)
            .to(AllowAllInternalCallAuthorizer.class).in(Scopes.SINGLETON);
        bind(ImpersonationCredentialIssuer.class)
            .to(UnsupportedImpersonationCredentialIssuer.class).in(Scopes.SINGLETON);
        break;

      case ISOLATED_RUNTIME:
        verifierBinder.addBinding(ChannelAuthenticationMode.PER_RUN_TOKEN)
            .toProvider(PerRunTokenVerifierProvider.class);
        bind(ChannelAuthenticationMode.class)
            .annotatedWith(Names.named(Constants.Service.DATASET_MANAGER))
            .toInstance(ChannelAuthenticationMode.LOOPBACK_LOCAL);
        bind(ChannelAuthenticationMode.class)
            .annotatedWith(Names.named(Constants.Service.DATASET_EXECUTOR))
            .toInstance(ChannelAuthenticationMode.LOOPBACK_LOCAL);
        bind(ChannelAuthenticationMode.class)
            .annotatedWith(Names.named(Constants.Service.MESSAGING_SERVICE))
            .toInstance(ChannelAuthenticationMode.PER_RUN_TOKEN);
        bind(InternalCallAuthorizer.class)
            .to(AllowAllInternalCallAuthorizer.class).in(Scopes.SINGLETON);
        bind(ImpersonationCredentialIssuer.class)
            .to(UnsupportedImpersonationCredentialIssuer.class).in(Scopes.SINGLETON);
        break;

      default:
        throw new IllegalStateException("Unsupported HttpServerSecurityModule profile: " + profile);
    }
  }

  /**
   * Explicit Guice {@link Provider} constructing a {@link PerRunTokenVerifier} by checking
   * {@code security.authentication.spark.runtime.token}, the run's localized
   * {@code cdap.runtime.token} file, and {@code security.authentication.runtime.token} in order.
   */
  private static final class PerRunTokenVerifierProvider implements Provider<CredentialVerifier> {

    private final CConfiguration cConf;

    @Inject
    PerRunTokenVerifierProvider(CConfiguration cConf) {
      this.cConf = cConf;
    }

    @Override
    @Nullable
    public CredentialVerifier get() {
      String token = loadRuntimeToken();
      if (token == null || token.trim().isEmpty()) {
        if (cConf.getBoolean(Constants.Security.ENABLED)
            || cConf.getBoolean(Constants.Security.INTERNAL_AUTH_ENABLED)) {
          throw new IllegalStateException(
              "PER_RUN_TOKEN server requires a non-empty runtime token when security or internal "
                  + "auth is enabled");
        }
        return null;
      }
      return new PerRunTokenVerifier(token);
    }

    /**
     * Reads the per-run or per-submission secret from disk or {@link CConfiguration}.
     */
    private String loadRuntimeToken() {
      String sparkToken = cConf.getTrimmed(Constants.Security.Authentication.SPARK_RUNTIME_TOKEN);
      if (sparkToken != null && !sparkToken.isEmpty()) {
        return sparkToken;
      }
      Path tokenFile = Paths.get(Constants.Security.Authentication.RUNTIME_TOKEN_FILE);
      if (Files.exists(tokenFile)) {
        try {
          return new String(Files.readAllBytes(tokenFile), StandardCharsets.UTF_8);
        } catch (IOException e) {
          throw new IllegalStateException("Failed to read runtime token file", e);
        }
      }
      return cConf.getTrimmed(Constants.Security.Authentication.RUNTIME_TOKEN);
    }
  }

  /**
   * {@link ImpersonationCredentialIssuer} for non-master profiles ({@link Profile#WORKER},
   * {@link Profile#PREVIEW_RUNNER}, {@link Profile#ISOLATED_RUNTIME}) that hold no master signing
   * keys: fails closed with {@link UnauthorizedException} when internal auth is enabled, and
   * returns {@code null} when internal auth is disabled.
   */
  private static final class UnsupportedImpersonationCredentialIssuer
      implements ImpersonationCredentialIssuer {

    private final boolean internalAuthEnabled;

    @Inject
    UnsupportedImpersonationCredentialIssuer(CConfiguration cConf) {
      this.internalAuthEnabled = SecurityUtil.isInternalAuthEnabled(cConf);
    }

    @Override
    @Nullable
    public Credential issueImpersonationCredential(
        String impersonatedUser) throws UnauthorizedException {
      if (internalAuthEnabled) {
        throw new UnauthorizedException(
            "Cross-user impersonation is not supported in this runtime profile");
      }
      return null;
    }
  }
}
