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

import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.TypeLiteral;
import io.cdap.cdap.client.config.ClientConfig;
import io.cdap.cdap.client.config.ConnectionConfig;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.authentication.client.AccessToken;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.tools.AuthenticationTool;
import java.io.File;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.Assert;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Unit tests for {@link UpgradeClientAuthenticator} short-lived refreshing {@code CDAP-Internal}
 * token issuance.
 */
public class UpgradeClientAuthenticatorTest {

  private static final String PROXY_HEADER = "X-Forwarded-User";

  @ClassRule
  public static final TemporaryFolder TEMP_FOLDER = new TemporaryFolder();

  @Test
  public void testProxyModeWithInternalAuthInstallsRefreshingShortLivedToken() throws Exception {
    CConfiguration cConf = createProxyConfig();

    Injector keyGenInjector = Guice.createInjector(
        new ConfigModule(cConf),
        new IOModule(),
        CoreSecurityRuntimeModule.getDistributedModule(cConf));
    TokenManager verifierManager = keyGenInjector.getInstance(TokenManager.class);
    Codec<io.cdap.cdap.security.auth.AccessToken> codec = keyGenInjector.getInstance(
        Key.get(new TypeLiteral<Codec<io.cdap.cdap.security.auth.AccessToken>>() {
        }));
    Services.startAndWait(verifierManager);
    try (UpgradeClientAuthenticator authenticator = new UpgradeClientAuthenticator(cConf)) {
      ClientConfig.Builder builder = ClientConfig.builder()
          .setConnectionConfig(ConnectionConfig.builder()
              .setHostname("localhost").setPort(11015).setSSLEnabled(false).build());
      authenticator.configureAuthentication(builder);
      ClientConfig config = builder.build();

      Map<String, String> headers = config.getAdditionalHeaders();
      Assert.assertEquals(UpgradeUserIDProvider.getUserID(), headers.get(PROXY_HEADER));

      AccessToken clientToken = config.getAccessToken();
      Assert.assertNotNull("Expected dynamic CDAP-Internal access token", clientToken);
      Assert.assertEquals(Credential.CredentialType.INTERNAL.getQualifiedName(),
          clientToken.getTokenType());

      io.cdap.cdap.security.auth.AccessToken decoded = codec.decode(
          Base64.getDecoder().decode(clientToken.getValue()));
      verifierManager.validateSecret(decoded);
      Assert.assertEquals(UserIdentity.IdentifierType.INTERNAL,
          decoded.getIdentifier().getIdentifierType());
      Assert.assertEquals(UpgradeUserIDProvider.getUserID(),
          decoded.getIdentifier().getUsername());
      long ttlMs = decoded.getIdentifier().getExpireTimestamp()
          - decoded.getIdentifier().getIssueTimestamp();
      Assert.assertEquals("Upgrade token TTL should be short-lived 5-minute default",
          UpgradeClientAuthenticator.DEFAULT_UPGRADE_TOKEN_TTL_MS, ttlMs);
    } finally {
      Services.stopAndWait(verifierManager);
    }
  }

  @Test
  public void testTokenRefreshesWhenClockAdvancesPastRefreshMargin() throws Exception {
    CConfiguration cConf = createProxyConfig();
    AtomicLong nowMs = new AtomicLong(System.currentTimeMillis());
    Clock mutableClock = new Clock() {
      @Override
      public ZoneId getZone() {
        return ZoneId.of("UTC");
      }

      @Override
      public Clock withZone(ZoneId zone) {
        return this;
      }

      @Override
      public Instant instant() {
        return Instant.ofEpochMilli(nowMs.get());
      }
    };

    try (UpgradeClientAuthenticator authenticator =
        new UpgradeClientAuthenticator(cConf, 10_000L, mutableClock)) {
      ClientConfig.Builder builder = ClientConfig.builder();
      authenticator.configureAuthentication(builder);
      ClientConfig config = builder.build();

      AccessToken first = config.getAccessToken();
      Assert.assertSame("Cached token should be reused prior to refresh margin",
          first, config.getAccessToken());

      // Advance past the 80% refresh threshold (8,000ms for a 10,000ms TTL).
      nowMs.addAndGet(8_500L);
      AccessToken refreshed = config.getAccessToken();
      Assert.assertNotSame("Token should refresh once past refresh margin", first, refreshed);
    }
  }

  @Test(expected = IllegalArgumentException.class)
  public void testNonPositiveTtlRejected() {
    new UpgradeClientAuthenticator(CConfiguration.create(), 0L, Clock.systemUTC());
  }

  private CConfiguration createProxyConfig() throws Exception {
    File keyDir = TEMP_FOLDER.newFolder();
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.set(Constants.Security.Authentication.MODE, "PROXY");
    cConf.set(Constants.Security.Authentication.PROXY_USER_ID_HEADER, PROXY_HEADER);
    cConf.unset(Constants.Zookeeper.QUORUM);
    File keyFile = new File(keyDir, "keyfile");
    cConf.set(Constants.Security.CFG_FILE_BASED_KEYFILE_PATH, keyFile.getAbsolutePath());
    new AuthenticationTool().generateKeyFile(cConf, keyFile.toPath());
    return cConf;
  }
}
