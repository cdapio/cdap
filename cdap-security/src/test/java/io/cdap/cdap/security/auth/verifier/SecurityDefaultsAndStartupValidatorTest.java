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
import com.google.inject.name.Names;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.encryption.AeadCipher;
import io.cdap.cdap.common.encryption.AeadCredentialCipherService;
import io.cdap.cdap.common.encryption.AesGcmTestAeadCipher;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.DisabledCredentialCipherService;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.security.auth.AuthenticationMode;
import io.cdap.cdap.security.spi.encryption.CipherOperationException;
import org.apache.hadoop.conf.Configuration;
import org.junit.Assert;
import org.junit.Test;

/**
 * Verifies hardened defaults in {@code cdap-default.xml} and fail-fast startup invariants enforced
 * by {@link SecurityStartupValidator}.
 */
public class SecurityDefaultsAndStartupValidatorTest {

  /**
   * Asserts every hardened default key in {@code cdap-default.xml} matches the security
   * configuration contract and removed legacy properties are absent.
   */
  @Test
  public void testCdapDefaultXmlSecureDefaults() {
    CConfiguration cConf = CConfiguration.create();

    Assert.assertFalse("security.enabled defaults to false",
        cConf.getBoolean(Constants.Security.ENABLED));
    Assert.assertFalse("security.internal.auth.enabled tracks security.enabled (false)",
        cConf.getBoolean(Constants.Security.INTERNAL_AUTH_ENABLED));
    Assert.assertFalse("app.program.runtime.token.validation.enabled tracks internal auth (false)",
        cConf.getBoolean(Constants.RuntimeMonitor.RUNTIME_TOKEN_VALIDATION_ENABLED));
    cConf.setBoolean(Constants.Security.ENABLED, true);
    Assert.assertTrue("security.internal.auth.enabled resolves to true when security.enabled=true",
        cConf.getBoolean(Constants.Security.INTERNAL_AUTH_ENABLED));
    Assert.assertTrue("app.program.runtime.token.validation.enabled resolves to true when enabled",
        cConf.getBoolean(Constants.RuntimeMonitor.RUNTIME_TOKEN_VALIDATION_ENABLED));

    Assert.assertTrue(cConf.getBoolean(Constants.Security.Authentication.PROPAGATE_USER_CREDENTIAL));
    Assert.assertFalse(cConf.getBoolean(Constants.Twill.Security.WORKER_MOUNT_SECRET));
    Assert.assertFalse("task.worker.pool.enable preserves OSS default (false)",
        cConf.getBoolean(Constants.TaskWorker.POOL_ENABLE));
    Assert.assertEquals("preview.runner.container.count preserves OSS default (0)",
        0, cConf.getInt(Constants.Preview.CONTAINER_COUNT));
    Assert.assertEquals("preview.runner.max.active.previews.per.pod aligns with preview.poller.count",
        cConf.getInt(Constants.Preview.POLLER_COUNT),
        cConf.getInt(Constants.Preview.MAX_ACTIVE_PREVIEWS_PER_POD));
    Assert.assertEquals(900, cConf.getInt(Constants.Preview.RUNNER_LEASE_TIMEOUT_SECONDS));
    Assert.assertFalse("user.program.launch.disabled preserves OSS default (false)",
        cConf.getBoolean(Constants.AppFabric.USER_PROGRAM_LAUNCH_DISABLED));

    String proxyHeader = cConf.get(Constants.Security.Authentication.PROXY_USER_ID_HEADER);
    Assert.assertTrue("proxy.user.identity.header must default to empty/unset",
        proxyHeader == null || proxyHeader.isEmpty());
    Assert.assertFalse(
        cConf.getBoolean(Constants.Security.Authentication.PROXY_REQUIRE_CREDENTIAL));

    Assert.assertNull("Legacy runtime identity compatibility flag must be removed",
        cConf.get("security.runtime.identity.compatibility.enabled"));
    Assert.assertNull("Dead legacy system.worker.messaging.topics must be removed",
        cConf.get("system.worker.messaging.topics"));
    Assert.assertNull("Dead legacy app.program.runtime.monitor.audit.log.enabled must be removed",
        cConf.get("app.program.runtime.monitor.audit.log.enabled"));

    String taskTopics = cConf.get(Constants.SystemWorker.TASK_MESSAGING_TOPICS);
    String previewTopics = cConf.get(Constants.SystemWorker.PREVIEW_MESSAGING_TOPICS);
    String runtimeTopics = cConf.get(Constants.RuntimeMonitor.TOPICS_CONFIGS);
    Assert.assertNotNull(taskTopics);
    Assert.assertNotNull(previewTopics);
    Assert.assertNotNull(runtimeTopics);
    Assert.assertFalse("Task worker topics must exclude audit",
        taskTopics.toLowerCase().contains("audit"));
    Assert.assertFalse("Preview runner topics must exclude audit",
        previewTopics.toLowerCase().contains("audit"));
    Assert.assertTrue("Runtime monitor topics must retain dataset audit.topic",
        runtimeTopics.contains("audit.topic"));
    Assert.assertFalse("Runtime monitor topics must exclude control-plane auditlog.event.topic",
        runtimeTopics.toLowerCase().contains("auditlog"));
  }

  /**
   * Verifies {@link SecurityStartupValidator} fails fast on every violated security invariant when
   * {@code security.enabled=true}, including AEAD cipher self-test failure, and passes cleanly on
   * properly secured Kubernetes and YARN configurations.
   */
  @Test
  public void testStartupValidatorFailFastInvariants() {
    CredentialCipherService enabledCipher = createCipherService(new AesGcmTestAeadCipher());
    CredentialCipherService disabledCipher = new DisabledCredentialCipherService();
    CredentialCipherService brokenSelfTestCipher = createCipherService(new AeadCipher() {
      @Override
      public byte[] encrypt(byte[] plainData, byte[] associatedData)
          throws CipherOperationException {
        throw new CipherOperationException("Simulated KMS outage during startup self-test");
      }

      @Override
      public byte[] decrypt(byte[] cipherData, byte[] associatedData)
          throws CipherOperationException {
        throw new CipherOperationException("Simulated KMS outage during startup self-test");
      }
    });

    // Baseline secure distributed Kubernetes PROXY config passes both master and router validation.
    CConfiguration validProxy = CConfiguration.create();
    validProxy.setBoolean(Constants.Security.ENABLED, true);
    validProxy.setBoolean(Constants.TaskWorker.POOL_ENABLE, true);
    validProxy.setInt(Constants.Preview.CONTAINER_COUNT, 1);
    validProxy.setBoolean(Constants.AppFabric.USER_PROGRAM_LAUNCH_DISABLED, true);
    validProxy.set(Constants.Security.Authentication.MODE, AuthenticationMode.PROXY.name());
    validProxy.set(Constants.Security.Authentication.PROXY_USER_ID_HEADER, "X-Forwarded-User");
    SecurityStartupValidator okValidator = new SecurityStartupValidator(validProxy, enabledCipher);
    okValidator.validateMasterServiceStartup(true);
    okValidator.validateRouterStartup();

    // Non-Kubernetes (YARN) distributed mode keeps worker pool, preview, and native-profile
    // program launch optional while still enforcing worker.mount.secret=false.
    CConfiguration validYarn = CConfiguration.copy(validProxy);
    validYarn.setBoolean(Constants.TaskWorker.POOL_ENABLE, false);
    validYarn.setInt(Constants.Preview.CONTAINER_COUNT, 0);
    validYarn.setBoolean(Constants.AppFabric.USER_PROGRAM_LAUNCH_DISABLED, false);
    new SecurityStartupValidator(validYarn, enabledCipher)
        .validateMasterServiceStartup(true, false);

    CConfiguration yarnSecretMounted = CConfiguration.copy(validYarn);
    yarnSecretMounted.setBoolean(Constants.Twill.Security.WORKER_MOUNT_SECRET, true);
    assertThrowsIllegalState(Constants.Twill.Security.WORKER_MOUNT_SECRET, () ->
        new SecurityStartupValidator(yarnSecretMounted, enabledCipher)
            .validateMasterServiceStartup(true, false));

    // Misconfigured internal auth enabled while security is disabled must fail fast.
    CConfiguration internalAuthWithoutSecurity = CConfiguration.create();
    internalAuthWithoutSecurity.setBoolean(Constants.Security.ENABLED, false);
    internalAuthWithoutSecurity.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    assertThrowsIllegalState(Constants.Security.INTERNAL_AUTH_ENABLED, () ->
        new SecurityStartupValidator(internalAuthWithoutSecurity, disabledCipher)
            .validateMasterServiceStartup(false));
    assertThrowsIllegalState(Constants.Security.INTERNAL_AUTH_ENABLED, () ->
        new SecurityStartupValidator(internalAuthWithoutSecurity, disabledCipher)
            .validateRouterStartup());

    // Disabled AEAD cipher fails fast in both PROXY and MANAGED modes.
    assertThrowsIllegalState("AEAD cipher", () ->
        new SecurityStartupValidator(validProxy, disabledCipher)
            .validateMasterServiceStartup(true));
    CConfiguration managed = CConfiguration.copy(validProxy);
    managed.set(Constants.Security.Authentication.MODE, AuthenticationMode.MANAGED.name());
    assertThrowsIllegalState("AEAD cipher", () ->
        new SecurityStartupValidator(managed, disabledCipher).validateRouterStartup());

    // Failing eager AEAD self-test fails fast on both master and router startup.
    assertThrowsIllegalState("self-test failed", () ->
        new SecurityStartupValidator(validProxy, brokenSelfTestCipher)
            .validateMasterServiceStartup(true));
    assertThrowsIllegalState("self-test failed", () ->
        new SecurityStartupValidator(validProxy, brokenSelfTestCipher).validateRouterStartup());

    // Internal auth disabled fails fast.
    CConfiguration noInternalAuth = CConfiguration.copy(validProxy);
    noInternalAuth.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, false);
    assertThrowsIllegalState(Constants.Security.INTERNAL_AUTH_ENABLED, () ->
        new SecurityStartupValidator(noInternalAuth, enabledCipher)
            .validateMasterServiceStartup(true));

    // Credential propagation disabled fails fast.
    CConfiguration noPropagate = CConfiguration.copy(validProxy);
    noPropagate.setBoolean(Constants.Security.Authentication.PROPAGATE_USER_CREDENTIAL, false);
    assertThrowsIllegalState(Constants.Security.Authentication.PROPAGATE_USER_CREDENTIAL, () ->
        new SecurityStartupValidator(noPropagate, enabledCipher)
            .validateMasterServiceStartup(true));

    // Distributed Kubernetes isolation violations fail fast.
    CConfiguration mountSecret = CConfiguration.copy(validProxy);
    mountSecret.setBoolean(Constants.Twill.Security.WORKER_MOUNT_SECRET, true);
    assertThrowsIllegalState(Constants.Twill.Security.WORKER_MOUNT_SECRET, () ->
        new SecurityStartupValidator(mountSecret, enabledCipher)
            .validateMasterServiceStartup(true));

    CConfiguration noWorkerPool = CConfiguration.copy(validProxy);
    noWorkerPool.setBoolean(Constants.TaskWorker.POOL_ENABLE, false);
    assertThrowsIllegalState(Constants.TaskWorker.POOL_ENABLE, () ->
        new SecurityStartupValidator(noWorkerPool, enabledCipher)
            .validateMasterServiceStartup(true));

    CConfiguration inProcessPreview = CConfiguration.copy(validProxy);
    inProcessPreview.setInt(Constants.Preview.CONTAINER_COUNT, 0);
    assertThrowsIllegalState(Constants.Preview.CONTAINER_COUNT, () ->
        new SecurityStartupValidator(inProcessPreview, enabledCipher)
            .validateMasterServiceStartup(true));

    CConfiguration nativeLaunchAllowed = CConfiguration.copy(validProxy);
    nativeLaunchAllowed.setBoolean(Constants.AppFabric.USER_PROGRAM_LAUNCH_DISABLED, false);
    assertThrowsIllegalState(Constants.AppFabric.USER_PROGRAM_LAUNCH_DISABLED, () ->
        new SecurityStartupValidator(nativeLaunchAllowed, enabledCipher)
            .validateMasterServiceStartup(true));

    // Router PROXY header empty or colliding with internal security headers fails fast.
    CConfiguration emptyHeader = CConfiguration.copy(validProxy);
    emptyHeader.set(Constants.Security.Authentication.PROXY_USER_ID_HEADER, "");
    assertThrowsIllegalState(Constants.Security.Authentication.PROXY_USER_ID_HEADER, () ->
        new SecurityStartupValidator(emptyHeader, enabledCipher).validateRouterStartup());

    for (String reserved : Constants.Security.Headers.RESERVED_INTERNAL_HEADERS) {
      CConfiguration collidingHeader = CConfiguration.copy(validProxy);
      collidingHeader.set(Constants.Security.Authentication.PROXY_USER_ID_HEADER, reserved);
      assertThrowsIllegalState("collide", () ->
          new SecurityStartupValidator(collidingHeader, enabledCipher).validateRouterStartup());
    }
  }

  private static CredentialCipherService createCipherService(AeadCipher cipher) {
    CConfiguration cipherConf = CConfiguration.create();
    cipherConf.set(Constants.Security.Encryption.USER_CREDENTIAL_ENCRYPTION_CIPHER_NAME,
        "TEST_AES_GCM");
    SConfiguration sConf = SConfiguration.create();
    sConf.setBoolean(Constants.Security.Authentication.USER_CREDENTIAL_ENCRYPTION_ENABLED, true);
    return Guice.createInjector(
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
        }).getInstance(CredentialCipherService.class);
  }

  private static void assertThrowsIllegalState(String expectedMessageSubstring, Runnable action) {
    try {
      action.run();
      Assert.fail("Expected IllegalStateException containing '" + expectedMessageSubstring + "'");
    } catch (IllegalStateException expected) {
      Assert.assertNotNull("Expected non-null IllegalStateException message",
          expected.getMessage());
      Assert.assertTrue("Expected message containing '" + expectedMessageSubstring
              + "', got: " + expected.getMessage(),
          expected.getMessage().contains(expectedMessageSubstring));
    }
  }
}
