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

package io.cdap.cdap.security.auth.verifier;

import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.name.Names;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.encryption.AeadCipher;
import io.cdap.cdap.common.encryption.AeadCredentialCipherService;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.DisabledCredentialCipherService;
import io.cdap.cdap.common.encryption.FakeAeadCipher;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.security.auth.AuthenticationMode;
import org.apache.hadoop.conf.Configuration;
import org.junit.Assert;
import org.junit.Test;

/**
 * Verifies Phase 4 secure defaults in {@code cdap-default.xml} and fail-fast invariants enforced
 * by {@link SecurityStartupValidator}.
 */
public class SecurityDefaultsAndStartupValidatorTest {

  /**
   * Asserts every hardened default key in {@code cdap-default.xml} matches the settled b/556681082
   * configuration contract.
   */
  @Test
  public void testCdapDefaultXmlSecureDefaults() {
    CConfiguration cConf = CConfiguration.create();

    Assert.assertFalse("security.enabled defaults to false",
        cConf.getBoolean(Constants.Security.ENABLED));
    Assert.assertFalse("security.internal.auth.enabled tracks security.enabled (false)",
        cConf.getBoolean(Constants.Security.INTERNAL_AUTH_ENABLED));
    cConf.setBoolean(Constants.Security.ENABLED, true);
    Assert.assertTrue("security.internal.auth.enabled resolves to true when security.enabled=true",
        cConf.getBoolean(Constants.Security.INTERNAL_AUTH_ENABLED));

    Assert.assertTrue(cConf.getBoolean(Constants.Security.Authentication.PROPAGATE_USER_CREDENTIAL));
    Assert.assertFalse(cConf.getBoolean(Constants.Twill.Security.WORKER_MOUNT_SECRET));
    Assert.assertFalse("task.worker.pool.enable preserves OSS default (false)",
        cConf.getBoolean(Constants.TaskWorker.POOL_ENABLE));
    Assert.assertEquals("preview.runner.container.count preserves OSS default (0)",
        0, cConf.getInt(Constants.Preview.CONTAINER_COUNT));
    Assert.assertEquals(1, cConf.getInt(Constants.Preview.MAX_ACTIVE_PREVIEWS_PER_POD));
    Assert.assertFalse("user.program.launch.disabled preserves OSS default (false)",
        cConf.getBoolean(Constants.AppFabric.USER_PROGRAM_LAUNCH_DISABLED));

    String proxyHeader = cConf.get(Constants.Security.Authentication.PROXY_USER_ID_HEADER);
    Assert.assertTrue("proxy.user.identity.header must default to empty/unset",
        proxyHeader == null || proxyHeader.isEmpty());
    Assert.assertFalse(
        cConf.getBoolean(Constants.Security.Authentication.PROXY_REQUIRE_CREDENTIAL));

    Assert.assertNull("Legacy runtime identity compatibility flag must be removed",
        cConf.get("security.runtime.identity.compatibility.enabled"));

    String taskTopics = cConf.get(Constants.SystemWorker.TASK_MESSAGING_TOPICS);
    String previewTopics = cConf.get(Constants.SystemWorker.PREVIEW_MESSAGING_TOPICS);
    String legacyTopics = cConf.get(Constants.SystemWorker.MESSAGING_TOPICS);
    String runtimeTopics = cConf.get(Constants.RuntimeMonitor.TOPICS_CONFIGS);
    Assert.assertNotNull(taskTopics);
    Assert.assertNotNull(previewTopics);
    Assert.assertFalse("Task worker topics must exclude audit",
        taskTopics.toLowerCase().contains("audit"));
    Assert.assertFalse("Preview runner topics must exclude audit",
        previewTopics.toLowerCase().contains("audit"));
    Assert.assertFalse("Legacy worker topics must exclude audit",
        legacyTopics.toLowerCase().contains("audit"));
    Assert.assertTrue("Runtime monitor topics must retain dataset audit.topic",
        runtimeTopics.contains("audit.topic"));
    Assert.assertFalse("Runtime monitor topics must exclude control-plane auditlog.event.topic",
        runtimeTopics.toLowerCase().contains("auditlog"));
  }

  /**
   * Verifies {@link SecurityStartupValidator} fails fast on every violated security invariant when
   * {@code security.enabled=true}, and passes cleanly on a properly secured configuration.
   */
  @Test
  public void testStartupValidatorFailFastInvariants() throws Exception {
    FakeAeadCipher cipher = new FakeAeadCipher();
    cipher.initialize();
    CConfiguration cipherConf = CConfiguration.create();
    cipherConf.set(Constants.Security.Encryption.USER_CREDENTIAL_ENCRYPTION_CIPHER_NAME,
        "TEST_CIPHER");
    SConfiguration sConf = SConfiguration.create();
    sConf.setBoolean(Constants.Security.Authentication.USER_CREDENTIAL_ENCRYPTION_ENABLED, true);
    Injector cipherInjector = Guice.createInjector(
        new ConfigModule(cipherConf, new Configuration(), sConf),
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(AeadCipher.class)
                .annotatedWith(Names.named(
                    UserCredentialAeadEncryptionModule.USER_CREDENTIAL_ENCRYPTION))
                .toInstance(cipher);
            bind(CredentialCipherService.class).to(AeadCredentialCipherService.class);
          }
        });
    CredentialCipherService enabledCipher =
        cipherInjector.getInstance(CredentialCipherService.class);
    CredentialCipherService disabledCipher = new DisabledCredentialCipherService();

    // Baseline secure distributed K8s PROXY config passes both master & router validation.
    CConfiguration validProxy = CConfiguration.create();
    validProxy.setBoolean(Constants.Security.ENABLED, true);
    validProxy.setBoolean(Constants.TaskWorker.POOL_ENABLE, true);
    validProxy.setInt(Constants.Preview.CONTAINER_COUNT, 1);
    validProxy.setBoolean(Constants.AppFabric.USER_PROGRAM_LAUNCH_DISABLED, true);
    validProxy.set(Constants.Security.Authentication.MODE, AuthenticationMode.PROXY.name());
    validProxy.set(Constants.Security.Authentication.PROXY_USER_ID_HEADER,
        "X-Inverting-Proxy-User-ID");
    SecurityStartupValidator okValidator = new SecurityStartupValidator(validProxy, enabledCipher);
    okValidator.validateMasterServiceStartup(true);
    okValidator.validateRouterStartup();

    // Non-K8s (YARN) distributed mode allows OSS defaults for worker pool, preview, and
    // native-profile user program launch while still enforcing worker.mount.secret=false.
    CConfiguration validYarn = CConfiguration.copy(validProxy);
    validYarn.setBoolean(Constants.TaskWorker.POOL_ENABLE, false);
    validYarn.setInt(Constants.Preview.CONTAINER_COUNT, 0);
    validYarn.setBoolean(Constants.AppFabric.USER_PROGRAM_LAUNCH_DISABLED, false);
    new SecurityStartupValidator(validYarn, enabledCipher)
        .validateMasterServiceStartup(true, false);

    CConfiguration yarnSecretMounted = CConfiguration.copy(validYarn);
    yarnSecretMounted.setBoolean(Constants.Twill.Security.WORKER_MOUNT_SECRET, true);
    assertThrowsIllegalState(() ->
        new SecurityStartupValidator(yarnSecretMounted, enabledCipher)
            .validateMasterServiceStartup(true, false));

    // Misconfigured internal auth enabled while security is disabled must fail fast.
    CConfiguration internalAuthWithoutSecurity = CConfiguration.create();
    internalAuthWithoutSecurity.setBoolean(Constants.Security.ENABLED, false);
    internalAuthWithoutSecurity.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    assertThrowsIllegalState(() ->
        new SecurityStartupValidator(internalAuthWithoutSecurity, disabledCipher)
            .validateMasterServiceStartup(false));
    assertThrowsIllegalState(() ->
        new SecurityStartupValidator(internalAuthWithoutSecurity, disabledCipher)
            .validateRouterStartup());

    // Disabled AEAD cipher fails fast in BOTH PROXY and MANAGED modes.
    assertThrowsIllegalState(() ->
        new SecurityStartupValidator(validProxy, disabledCipher).validateMasterServiceStartup(true));
    CConfiguration managed = CConfiguration.copy(validProxy);
    managed.set(Constants.Security.Authentication.MODE, AuthenticationMode.MANAGED.name());
    assertThrowsIllegalState(() ->
        new SecurityStartupValidator(managed, disabledCipher).validateRouterStartup());

    // Internal auth disabled fails fast.
    CConfiguration noInternalAuth = CConfiguration.copy(validProxy);
    noInternalAuth.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, false);
    assertThrowsIllegalState(() ->
        new SecurityStartupValidator(noInternalAuth, enabledCipher)
            .validateMasterServiceStartup(true));

    // Credential propagation disabled fails fast.
    CConfiguration noPropagate = CConfiguration.copy(validProxy);
    noPropagate.setBoolean(Constants.Security.Authentication.PROPAGATE_USER_CREDENTIAL, false);
    assertThrowsIllegalState(() ->
        new SecurityStartupValidator(noPropagate, enabledCipher)
            .validateMasterServiceStartup(true));

    // Distributed isolation violations fail fast.
    CConfiguration mountSecret = CConfiguration.copy(validProxy);
    mountSecret.setBoolean(Constants.Twill.Security.WORKER_MOUNT_SECRET, true);
    assertThrowsIllegalState(() ->
        new SecurityStartupValidator(mountSecret, enabledCipher)
            .validateMasterServiceStartup(true));

    CConfiguration noWorkerPool = CConfiguration.copy(validProxy);
    noWorkerPool.setBoolean(Constants.TaskWorker.POOL_ENABLE, false);
    assertThrowsIllegalState(() ->
        new SecurityStartupValidator(noWorkerPool, enabledCipher)
            .validateMasterServiceStartup(true));

    CConfiguration inProcessPreview = CConfiguration.copy(validProxy);
    inProcessPreview.setInt(Constants.Preview.CONTAINER_COUNT, 0);
    assertThrowsIllegalState(() ->
        new SecurityStartupValidator(inProcessPreview, enabledCipher)
            .validateMasterServiceStartup(true));

    CConfiguration nativeLaunchAllowed = CConfiguration.copy(validProxy);
    nativeLaunchAllowed.setBoolean(Constants.AppFabric.USER_PROGRAM_LAUNCH_DISABLED, false);
    assertThrowsIllegalState(() ->
        new SecurityStartupValidator(nativeLaunchAllowed, enabledCipher)
            .validateMasterServiceStartup(true));

    // Router PROXY header empty or colliding with internal security headers fails fast.
    CConfiguration emptyHeader = CConfiguration.copy(validProxy);
    emptyHeader.set(Constants.Security.Authentication.PROXY_USER_ID_HEADER, "");
    assertThrowsIllegalState(() ->
        new SecurityStartupValidator(emptyHeader, enabledCipher).validateRouterStartup());

    CConfiguration collidingHeader = CConfiguration.copy(validProxy);
    collidingHeader.set(Constants.Security.Authentication.PROXY_USER_ID_HEADER,
        Constants.Security.Headers.USER_ID);
    assertThrowsIllegalState(() ->
        new SecurityStartupValidator(collidingHeader, enabledCipher).validateRouterStartup());
  }

  private static void assertThrowsIllegalState(Runnable action) {
    try {
      action.run();
      Assert.fail("Expected IllegalStateException");
    } catch (IllegalStateException expected) {
      // expected
    }
  }
}
