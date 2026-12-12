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
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.tools.AuthenticationTool;
import java.io.File;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.Assert;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Unit tests for {@link UpgradeClientAuthenticator} signed {@code CDAP-Internal} token minting.
 */
public class UpgradeClientAuthenticatorTest {

  @ClassRule
  public static final TemporaryFolder TEMP_FOLDER = new TemporaryFolder();

  @Test
  public void testProxyModeWithInternalAuthAttachesSignedInternalToken() throws Exception {
    File keyDir = TEMP_FOLDER.newFolder();
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.set(Constants.Security.Authentication.MODE, "PROXY");
    cConf.set(Constants.Security.Authentication.PROXY_USER_ID_HEADER, "X-Inverting-Proxy-User-ID");
    cConf.unset(Constants.Zookeeper.QUORUM);
    File keyFile = new File(keyDir, "keyfile");
    cConf.set(Constants.Security.CFG_FILE_BASED_KEYFILE_PATH, keyFile.getAbsolutePath());
    new AuthenticationTool().generateKeyFile(cConf, keyFile.toPath());

    Injector keyGenInjector = Guice.createInjector(
        new ConfigModule(cConf),
        new IOModule(),
        CoreSecurityRuntimeModule.getDistributedModule(cConf));
    TokenManager verifierManager = keyGenInjector.getInstance(TokenManager.class);
    Codec<AccessToken> codec = keyGenInjector.getInstance(
        Key.get(new TypeLiteral<Codec<AccessToken>>() {
        }));
    Services.startAndWait(verifierManager);
    try {
      ClientConfig.Builder builder = ClientConfig.builder()
          .setConnectionConfig(ConnectionConfig.builder()
              .setHostname("localhost").setPort(11015).setSSLEnabled(false).build());
      new UpgradeClientAuthenticator(cConf).configureAuthentication(builder);
      ClientConfig config = builder.build();

      Map<String, String> headers = config.getAdditionalHeaders();
      String authHeader = headers.get(HttpHeaders.AUTHORIZATION);
      Assert.assertNotNull("Expected Authorization header", authHeader);
      String prefix = Credential.CredentialType.INTERNAL.getQualifiedName() + " ";
      Assert.assertTrue("Expected CDAP-Internal prefix", authHeader.startsWith(prefix));

      AccessToken decoded = codec.decode(
          Base64.getDecoder().decode(authHeader.substring(prefix.length())));
      verifierManager.validateSecret(decoded);
      Assert.assertEquals(UserIdentity.IdentifierType.INTERNAL,
          decoded.getIdentifier().getIdentifierType());
      Assert.assertEquals(UpgradeUserIDProvider.getUserID(),
          decoded.getIdentifier().getUsername());
      Assert.assertEquals(UpgradeUserIDProvider.getUserID(),
          headers.get("X-Inverting-Proxy-User-ID"));
      long ttlMs = decoded.getIdentifier().getExpireTimestamp()
          - decoded.getIdentifier().getIssueTimestamp();
      Assert.assertTrue("Upgrade token TTL should default to extended 7-day TTL",
          ttlMs >= TimeUnit.DAYS.toMillis(7));
    } finally {
      Services.stopAndWait(verifierManager);
    }
  }
}
