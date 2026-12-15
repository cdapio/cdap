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

package io.cdap.cdap.master.upgrade;

import com.google.common.base.Supplier;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.Module;
import com.google.inject.TypeLiteral;
import io.cdap.cdap.client.config.ClientConfig;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.guice.ZkClientModule;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.auth.context.SystemInternalTokenIssuer;
import io.cdap.cdap.security.authentication.client.AccessToken;
import io.cdap.cdap.security.guice.CoreSecurityModule;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.impersonation.SecurityUtil;
import java.io.IOException;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.apache.twill.zookeeper.ZKClientService;

/**
 * Configures authentication headers on {@link ClientConfig.Builder} for master upgrade jobs
 * ({@link UpgradeJobMain} and {@link PostUpgradeJobMain}).
 *
 * <p>When internal authentication is enabled in {@code PROXY} mode, starts a {@link TokenManager}
 * (backed by the cluster master signing key) and installs an auto-refreshing short-lived
 * {@code CDAP-Internal} {@link AccessToken} supplier on {@link ClientConfig.Builder}. Callers
 * should close this authenticator once upgrade HTTP operations finish.
 */
final class UpgradeClientAuthenticator implements AutoCloseable {

  static final long DEFAULT_UPGRADE_TOKEN_TTL_MS = TimeUnit.MINUTES.toMillis(5);
  private static final long MAX_REFRESH_MARGIN_MS = TimeUnit.SECONDS.toMillis(60);

  private final CConfiguration cConf;
  private final long tokenTtlMs;
  private final Clock clock;
  @Nullable
  private ZKClientService zkClientService;
  @Nullable
  private TokenManager tokenManager;

  /**
   * Creates an {@link UpgradeClientAuthenticator} using the default short-lived token TTL.
   *
   * @param cConf cluster configuration
   */
  UpgradeClientAuthenticator(CConfiguration cConf) {
    this(cConf, DEFAULT_UPGRADE_TOKEN_TTL_MS, Clock.systemUTC());
  }

  /**
   * Creates an {@link UpgradeClientAuthenticator} with an explicit positive token TTL and clock.
   *
   * @param cConf cluster configuration
   * @param tokenTtlMs positive lifetime in milliseconds for each minted {@code INTERNAL} token
   * @param clock time source for refresh boundary checks
   */
  UpgradeClientAuthenticator(CConfiguration cConf, long tokenTtlMs, Clock clock) {
    this.cConf = Objects.requireNonNull(cConf, "cConf");
    if (tokenTtlMs <= 0L) {
      throw new IllegalArgumentException("Upgrade token TTL must be positive: " + tokenTtlMs);
    }
    this.tokenTtlMs = tokenTtlMs;
    this.clock = Objects.requireNonNull(clock, "clock");
  }

  /**
   * Applies proxy identity and, when internal authentication is enabled, an auto-refreshing
   * short-lived {@code CDAP-Internal} token supplier to the given {@link ClientConfig.Builder}.
   *
   * @param clientConfigBuilder builder to configure
   * @throws IOException if initializing the token issuer or minting the initial token fails
   */
  void configureAuthentication(ClientConfig.Builder clientConfigBuilder) throws IOException {
    Objects.requireNonNull(clientConfigBuilder, "clientConfigBuilder");
    if (!SecurityUtil.isProxySecurity(cConf)) {
      return;
    }

    String userId = UpgradeUserIDProvider.getUserID();
    String proxyUserHeader =
        cConf.getTrimmed(Constants.Security.Authentication.PROXY_USER_ID_HEADER);
    if (proxyUserHeader != null && !proxyUserHeader.isEmpty()) {
      clientConfigBuilder.addAdditionalHeader(proxyUserHeader, userId);
    } else if (!SecurityUtil.isInternalAuthEnabled(cConf)) {
      throw new RuntimeException("Invalid proxy user ID header");
    }

    if (SecurityUtil.isInternalAuthEnabled(cConf)) {
      SystemInternalTokenIssuer tokenIssuer = startTokenIssuer();
      RefreshingInternalTokenSupplier supplier = new RefreshingInternalTokenSupplier(
          tokenIssuer, userId, tokenTtlMs, clock);
      // Eagerly mint once during setup so key/signing misconfigurations fail fast.
      supplier.get();
      clientConfigBuilder.setAccessToken(supplier);
    }
  }

  /**
   * Stops the backing {@link TokenManager} and optional {@link ZKClientService} started by
   * {@link #configureAuthentication(ClientConfig.Builder)}.
   */
  @Override
  public void close() {
    TokenManager manager = this.tokenManager;
    this.tokenManager = null;
    ZKClientService zk = this.zkClientService;
    this.zkClientService = null;
    try {
      if (manager != null) {
        Services.stopAndWait(manager);
      }
    } finally {
      if (zk != null) {
        Services.stopAndWait(zk);
      }
    }
  }

  /**
   * Initializes and starts the signing {@link TokenManager} (and {@link ZKClientService} if
   * required by the configured {@link CoreSecurityModule}).
   */
  private SystemInternalTokenIssuer startTokenIssuer() {
    CoreSecurityModule coreSecurityModule = CoreSecurityRuntimeModule.getDistributedModule(cConf);
    List<Module> modules = new ArrayList<>(4);
    modules.add(new ConfigModule(cConf));
    modules.add(new IOModule());
    modules.add(coreSecurityModule);
    if (coreSecurityModule.requiresZKClient()) {
      modules.add(new ZkClientModule());
    }
    Injector injector = Guice.createInjector(modules);
    ZKClientService zk = coreSecurityModule.requiresZKClient()
        ? injector.getInstance(ZKClientService.class) : null;
    TokenManager manager = injector.getInstance(TokenManager.class);
    Codec<io.cdap.cdap.security.auth.AccessToken> accessTokenCodec = injector.getInstance(
        Key.get(new TypeLiteral<Codec<io.cdap.cdap.security.auth.AccessToken>>() {
        }));
    boolean started = false;
    try {
      if (zk != null) {
        Services.startAndWait(zk);
        this.zkClientService = zk;
      }
      Services.startAndWait(manager);
      this.tokenManager = manager;
      started = true;
      return new SystemInternalTokenIssuer(cConf, accessTokenCodec, manager);
    } finally {
      if (!started) {
        close();
      }
    }
  }

  /**
   * Thread-safe supplier caching a short-lived signed {@code CDAP-Internal} token and refreshing
   * it prior to expiration.
   */
  private static final class RefreshingInternalTokenSupplier implements Supplier<AccessToken> {

    private final SystemInternalTokenIssuer tokenIssuer;
    private final String userId;
    private final long tokenTtlMs;
    private final long refreshMarginMs;
    private final Clock clock;
    @Nullable
    private AccessToken cachedToken;
    private long refreshAtEpochMs;

    private RefreshingInternalTokenSupplier(SystemInternalTokenIssuer tokenIssuer,
        String userId, long tokenTtlMs, Clock clock) {
      this.tokenIssuer = tokenIssuer;
      this.userId = userId;
      this.tokenTtlMs = tokenTtlMs;
      this.refreshMarginMs = Math.max(1L, Math.min(tokenTtlMs / 5L, MAX_REFRESH_MARGIN_MS));
      this.clock = clock;
    }

    @Override
    public synchronized AccessToken get() {
      long nowMs = clock.millis();
      if (cachedToken == null || nowMs >= refreshAtEpochMs) {
        String encoded = tokenIssuer.encodeSignedToken(
            userId, UserIdentity.IdentifierType.INTERNAL, Collections.emptyList(), tokenTtlMs);
        long expiresInSec = Math.max(1L, TimeUnit.MILLISECONDS.toSeconds(tokenTtlMs));
        cachedToken = new AccessToken(
            encoded, expiresInSec, Credential.CredentialType.INTERNAL.getQualifiedName());
        long expiresAtMs = nowMs + tokenTtlMs;
        refreshAtEpochMs = Math.min(expiresAtMs - 1L, expiresAtMs - refreshMarginMs);
      }
      return cachedToken;
    }
  }
}
