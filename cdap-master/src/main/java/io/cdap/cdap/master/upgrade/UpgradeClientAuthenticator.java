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

import com.google.common.net.HttpHeaders;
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
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.guice.CoreSecurityModule;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.impersonation.SecurityUtil;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.twill.zookeeper.ZKClientService;

/**
 * Configures authentication headers on {@link ClientConfig.Builder} for master upgrade jobs
 * ({@link UpgradeJobMain} and {@link PostUpgradeJobMain}).
 *
 * <p>When internal authentication is enabled in {@code PROXY} mode, mints a short-lived signed
 * {@link UserIdentity.IdentifierType#INTERNAL} token via {@link TokenManager} (backed by the
 * mounted master secret keyfile) and attaches {@code Authorization: CDAP-Internal <token>} so
 * upgrade jobs authenticate cleanly via Router Path A without requiring IP allowlisting.
 */
final class UpgradeClientAuthenticator {

  private static final long DEFAULT_UPGRADE_TOKEN_TTL_MS = TimeUnit.DAYS.toMillis(7);

  private final CConfiguration cConf;

  /**
   * Creates an {@link UpgradeClientAuthenticator}.
   *
   * @param cConf cluster configuration
   */
  UpgradeClientAuthenticator(CConfiguration cConf) {
    this.cConf = cConf;
  }

  /**
   * Applies proxy identity and, when internal authentication is enabled, signed
   * {@code CDAP-Internal} authentication headers to the given {@link ClientConfig.Builder}.
   *
   * @param clientConfigBuilder builder to configure
   * @throws IOException if minting the signed internal token fails
   */
  void configureAuthentication(ClientConfig.Builder clientConfigBuilder) throws IOException {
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
      String encodedToken = mintSignedInternalToken(userId);
      clientConfigBuilder.addAdditionalHeader(
          HttpHeaders.AUTHORIZATION,
          Credential.CredentialType.INTERNAL.getQualifiedName() + " " + encodedToken);
    }
  }

  /**
   * Mints a signed {@link UserIdentity.IdentifierType#INTERNAL} token using the configured
   * {@link TokenManager} and cleanly stops the temporary manager after signing.
   *
   * @param userId OS/master user identity
   * @return Base64-encoded signed {@link AccessToken}
   * @throws IOException if token encoding fails
   */
  String mintSignedInternalToken(String userId) throws IOException {
    CoreSecurityModule coreSecurityModule = CoreSecurityRuntimeModule.getDistributedModule(cConf);
    List<Module> modules = new ArrayList<>(4);
    modules.add(new ConfigModule(cConf));
    modules.add(new IOModule());
    modules.add(coreSecurityModule);
    if (coreSecurityModule.requiresZKClient()) {
      modules.add(new ZkClientModule());
    }
    Injector injector = Guice.createInjector(modules);
    ZKClientService zkClientService = coreSecurityModule.requiresZKClient()
        ? injector.getInstance(ZKClientService.class) : null;
    TokenManager tokenManager = injector.getInstance(TokenManager.class);
    Codec<AccessToken> accessTokenCodec = injector.getInstance(
        Key.get(new TypeLiteral<Codec<AccessToken>>() {
        }));
    if (zkClientService != null) {
      Services.startAndWait(zkClientService);
    }
    try {
      Services.startAndWait(tokenManager);
      try {
        long ttlMs = cConf.getLong(
            Constants.Security.EXTENDED_TOKEN_EXPIRATION, DEFAULT_UPGRADE_TOKEN_TTL_MS);
        if (ttlMs <= 0L) {
          ttlMs = DEFAULT_UPGRADE_TOKEN_TTL_MS;
        }
        return signInternalToken(tokenManager, accessTokenCodec, userId,
            System.currentTimeMillis(), ttlMs);
      } finally {
        Services.stopAndWait(tokenManager);
      }
    } finally {
      if (zkClientService != null) {
        Services.stopAndWait(zkClientService);
      }
    }
  }

  /**
   * Signs and Base64-encodes an {@link UserIdentity.IdentifierType#INTERNAL} token using the
   * provided {@link TokenManager} and exposed {@link Codec}.
   */
  String signInternalToken(TokenManager tokenManager, Codec<AccessToken> accessTokenCodec,
      String userId, long issueTimeMs, long ttlMs) throws IOException {
    UserIdentity identity = new UserIdentity(userId, UserIdentity.IdentifierType.INTERNAL,
        Collections.emptyList(), issueTimeMs, issueTimeMs + ttlMs);
    AccessToken signed = tokenManager.signIdentifier(identity);
    return Base64.getEncoder().encodeToString(accessTokenCodec.encode(signed));
  }
}
