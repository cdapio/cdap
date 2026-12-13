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

package io.cdap.cdap.common.encryption;

import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants.Security.Encryption;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.spi.encryption.CipherException;
import io.cdap.cdap.security.spi.encryption.CipherOperationException;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicReference;
import javax.crypto.Cipher;
import javax.crypto.KeyGenerator;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Unit tests for {@link AeadCredentialCipherService} covering user-bound encrypted external
 * credentials with authenticated TTL, delimiter-injection resistance, {@code w1:} worker envelope
 * binding/expiry, fail-closed behavior when disabled, and eager startup self-testing.
 */
public class AeadCredentialCipherServiceTest {

  private FakeAeadCipher cipher;
  private MutableClock clock;
  private AeadCredentialCipherService service;

  @Before
  public void setUp() throws Exception {
    cipher = new FakeAeadCipher();
    cipher.initialize();
    clock = new MutableClock(Instant.ofEpochMilli(1_700_000_000_000L));
    service = new AeadCredentialCipherService(cipher, true, clock);
  }

  /**
   * Verifies that user-bound external credential wrapping round-trips for the same user, enforces
   * its authenticated TTL, and rejects cross-user replay, case changes, whitespace mutations, and
   * non-positive TTLs.
   */
  @Test
  public void testExternalCredentialUserBindingTtlAndCrossUserReplayRejection() throws Exception {
    Credential encrypted = service.wrapExternalCredential("alice", "oauth-token-123", 30_000L);
    Assert.assertEquals(Credential.CredentialType.EXTERNAL_ENCRYPTED, encrypted.getType());
    Assert.assertFalse(service.isWorkerWrappedValue(encrypted.getValue()));

    Credential unwrapped = service.unwrapExternalCredential("alice", encrypted);
    Assert.assertEquals(Credential.CredentialType.EXTERNAL, unwrapped.getType());
    Assert.assertEquals("oauth-token-123", unwrapped.getValue());

    assertCipherFailure(() -> service.unwrapExternalCredential("bob", encrypted));
    assertCipherFailure(() -> service.unwrapExternalCredential("Alice", encrypted));
    assertCipherFailure(() -> service.unwrapExternalCredential("alice ", encrypted));
    assertCipherFailure(() -> service.unwrapExternalCredential(" alice", encrypted));
    assertCipherFailure(() -> service.wrapExternalCredential("alice", "oauth-token-123", 0L));
    assertCipherFailure(() -> service.wrapExternalCredential("alice", "oauth-token-123", -1L));

    // Advancing clock past TTL must fail closed.
    clock.set(Instant.ofEpochMilli(clock.millis() + 30_001L));
    assertCipherFailure(() -> service.unwrapExternalCredential("alice", encrypted));
  }

  /**
   * Verifies length-prefixed AD prevents delimiter collisions on usernames containing pipes/colons
   * or non-ASCII UTF-8 characters.
   */
  @Test
  public void testDelimiterAndUtf8AssociatedDataIsolation() throws Exception {
    Credential pipeUser = service.wrapExternalCredential("alice|bob", "tok-1");
    Credential prefixedUser = service.wrapExternalCredential("9:alice|bob", "tok-2");
    Credential utf8User = service.wrapExternalCredential("user-\u00e9-\u4e2d", "tok-3");

    Assert.assertEquals("tok-1",
        service.unwrapExternalCredential("alice|bob", pipeUser).getValue());
    Assert.assertEquals("tok-2",
        service.unwrapExternalCredential("9:alice|bob", prefixedUser).getValue());
    Assert.assertEquals("tok-3",
        service.unwrapExternalCredential("user-\u00e9-\u4e2d", utf8User).getValue());

    assertCipherFailure(() -> service.unwrapExternalCredential("alice", pipeUser));
    assertCipherFailure(() -> service.unwrapExternalCredential("alice|bob", prefixedUser));
  }

  /**
   * Verifies that {@code w1:} worker envelopes bind role scope, verbatim userId, namespace,
   * taskId, and expiry, re-wrap inner encrypted external credentials to match the worker envelope
   * expiry, and reject tampering, cross-user replay, and double-wrapping.
   */
  @Test
  public void testWorkerEnvelopeWrapUnwrapAndExpiry() throws Exception {
    Credential encryptedUser = service.wrapExternalCredential("alice", "secret-bearer", 10_000L);
    WorkerWrapContext ctx = new WorkerWrapContext("ns1", "task-42", clock.millis() + 60_000L);

    WrappedWorkerCredential wrapped = service.wrapForWorker(
        WorkerScope.TASK_WORKER, "alice", encryptedUser, ctx);
    Assert.assertEquals(Credential.CredentialType.EXTERNAL_ENCRYPTED, wrapped.getWireType());
    Assert.assertTrue(wrapped.getWireValue().startsWith("w1:TW:"));
    Assert.assertTrue(service.isWorkerWrappedValue(wrapped.getWireValue()));

    // Direct external credential unwrap must refuse w1: worker envelopes.
    assertCipherFailure(() -> service.unwrapExternalCredential(
        "alice", new Credential(wrapped.getWireValue(), Credential.CredentialType.EXTERNAL_ENCRYPTED)));

    // Double-wrapping an already worker-wrapped credential must be rejected.
    assertCipherFailure(() -> service.wrapForWorker(
        WorkerScope.PREVIEW_RUNNER, "alice",
        new Credential(wrapped.getWireValue(), Credential.CredentialType.EXTERNAL_ENCRYPTED), ctx));

    // Advance past the original 10s edge TTL (still within 60s worker envelope TTL): both outer
    // w1: envelope and re-wrapped inner EXTERNAL_ENCRYPTED credential remain valid.
    clock.set(Instant.ofEpochMilli(clock.millis() + 30_000L));
    UnwrappedWorkerCredential unwrapped = service.unwrapForWorker("alice", wrapped.getWireValue());
    Assert.assertEquals(WorkerScope.TASK_WORKER, unwrapped.getWorkerScope());
    Assert.assertEquals("ns1", unwrapped.getNamespace());
    Assert.assertEquals("task-42", unwrapped.getTaskId());
    Assert.assertEquals(Credential.CredentialType.EXTERNAL_ENCRYPTED,
        unwrapped.getInnerCredential().getType());
    Assert.assertEquals("secret-bearer",
        service.unwrapExternalCredential("alice", unwrapped.getInnerCredential()).getValue());

    // Role code tamper from w1:TW: to w1:PR: must fail AEAD AD verification.
    String tamperedRole = "w1:PR:" + wrapped.getWireValue().substring("w1:TW:".length());
    assertCipherFailure(() -> service.unwrapForWorker("alice", tamperedRole));

    // Cross-user replay must fail AEAD AD verification.
    assertCipherFailure(() -> service.unwrapForWorker("bob", wrapped.getWireValue()));

    // Advancing clock past the 60s expiry must fail closed for both outer and inner credentials.
    clock.set(Instant.ofEpochMilli(clock.millis() + 30_001L));
    assertCipherFailure(() -> service.unwrapForWorker("alice", wrapped.getWireValue()));
    assertCipherFailure(() -> service.unwrapExternalCredential("alice",
        unwrapped.getInnerCredential()));
  }

  /**
   * Verifies fail-closed behavior when encryption is disabled and eager self-test rejection of
   * {@link NoOpAeadCipher} and ciphers that ignore associated data.
   */
  @Test
  public void testFailClosedWhenDisabledAndSelfTestEnforcement() throws Exception {
    service.verifySelfTest();

    AeadCredentialCipherService disabled = new AeadCredentialCipherService(cipher, false, clock);
    Assert.assertFalse(disabled.isEncryptionEnabled());
    assertCipherFailure(disabled::verifySelfTest);
    assertCipherFailure(() -> disabled.wrapExternalCredential("alice", "tok"));
    assertCipherFailure(() -> disabled.wrapForWorker(WorkerScope.TASK_WORKER, "alice",
        new Credential("tok", Credential.CredentialType.INTERNAL),
        new WorkerWrapContext("ns1", "t1", clock.millis() + 10_000L)));

    AeadCredentialCipherService noOp = new AeadCredentialCipherService(
        new NoOpAeadCipher(), true, clock);
    assertCipherFailure(noOp::verifySelfTest);

    // Cipher that transforms bytes but ignores associated data must also fail self-test.
    AeadCipher adIgnoringCipher = new AeadCipher() {
      @Override
      public byte[] encrypt(byte[] plainData, byte[] associatedData) {
        byte[] out = new byte[plainData.length];
        for (int i = 0; i < plainData.length; i++) {
          out[i] = (byte) (plainData[i] ^ 0x5A);
        }
        return out;
      }

      @Override
      public byte[] decrypt(byte[] cipherData, byte[] associatedData) {
        return encrypt(cipherData, associatedData);
      }
    };
    AeadCredentialCipherService brokenAd = new AeadCredentialCipherService(
        adIgnoringCipher, true, clock);
    assertCipherFailure(brokenAd::verifySelfTest);
  }

  /**
   * Verifies control characters in {@code userId} are rejected.
   */
  @Test
  public void testControlCharactersInUserIdRejected() {
    assertCipherFailure(() -> service.wrapExternalCredential("alice\r\nbob", "tok"));
    assertCipherFailure(() -> service.wrapExternalCredential("alice\0", "tok"));
    assertCipherFailure(() -> service.wrapExternalCredential("", "tok"));
  }

  /**
   * Verifies that {@code cConf.getTrimmed} resolves whitespace-padded cipher names consistently
   * for both active ciphers and {@code NONE}.
   */
  @Test
  public void testResolveEncryptionEnabledTrimsConfiguredCipherName() {
    SConfiguration sConf = SConfiguration.create();
    CConfiguration cConf = CConfiguration.create();

    cConf.set(Encryption.USER_CREDENTIAL_ENCRYPTION_CIPHER_NAME, "  TINK  ");
    Assert.assertTrue(new AeadCredentialCipherService(cConf, sConf, cipher).isEncryptionEnabled());

    cConf.set(Encryption.USER_CREDENTIAL_ENCRYPTION_CIPHER_NAME, "  NONE  ");
    Assert.assertFalse(new AeadCredentialCipherService(cConf, sConf, cipher).isEncryptionEnabled());

    cConf.set(Encryption.USER_CREDENTIAL_ENCRYPTION_CIPHER_NAME, "   ");
    Assert.assertFalse(new AeadCredentialCipherService(cConf, sConf, cipher).isEncryptionEnabled());
  }

  /**
   * Verifies real AES-256-GCM AEAD interoperability (real GCM tag + associated data) for self-test,
   * encrypted external credential wrap/unwrap, and {@code w1:} worker envelopes.
   */
  @Test
  public void testRealAesGcmAeadInteroperability() throws Exception {
    KeyGenerator keyGen = KeyGenerator.getInstance("AES");
    keyGen.init(256);
    SecretKey key = keyGen.generateKey();
    SecureRandom random = new SecureRandom();

    AeadCipher aesGcm = new AeadCipher() {
      @Override
      public byte[] encrypt(byte[] plainData, byte[] associatedData)
          throws CipherOperationException {
        try {
          byte[] iv = new byte[12];
          random.nextBytes(iv);
          Cipher gcm = Cipher.getInstance("AES/GCM/NoPadding");
          gcm.init(Cipher.ENCRYPT_MODE, key, new GCMParameterSpec(128, iv));
          gcm.updateAAD(associatedData);
          byte[] ct = gcm.doFinal(plainData);
          byte[] out = new byte[iv.length + ct.length];
          System.arraycopy(iv, 0, out, 0, iv.length);
          System.arraycopy(ct, 0, out, iv.length, ct.length);
          return out;
        } catch (Exception e) {
          throw new CipherOperationException("AES-GCM encrypt failed", e);
        }
      }

      @Override
      public byte[] decrypt(byte[] cipherData, byte[] associatedData)
          throws CipherOperationException {
        try {
          byte[] iv = new byte[12];
          System.arraycopy(cipherData, 0, iv, 0, 12);
          Cipher gcm = Cipher.getInstance("AES/GCM/NoPadding");
          gcm.init(Cipher.DECRYPT_MODE, key, new GCMParameterSpec(128, iv));
          gcm.updateAAD(associatedData);
          return gcm.doFinal(cipherData, 12, cipherData.length - 12);
        } catch (Exception e) {
          throw new CipherOperationException("AES-GCM decrypt failed", e);
        }
      }
    };

    AeadCredentialCipherService gcmService = new AeadCredentialCipherService(aesGcm, true, clock);
    gcmService.verifySelfTest();

    Credential encryptedUser = gcmService.wrapExternalCredential("alice", "real-gcm-token");
    Assert.assertEquals("real-gcm-token",
        gcmService.unwrapExternalCredential("alice", encryptedUser).getValue());
    assertCipherFailure(() -> gcmService.unwrapExternalCredential("bob", encryptedUser));

    WrappedWorkerCredential workerEnvelope = gcmService.wrapForWorker(
        WorkerScope.PREVIEW_RUNNER, "alice", encryptedUser,
        new WorkerWrapContext("default", "prev-1", clock.millis() + 30_000L));
    UnwrappedWorkerCredential unwrapped = gcmService.unwrapForWorker(
        "alice", workerEnvelope.getWireValue());
    Assert.assertEquals(WorkerScope.PREVIEW_RUNNER, unwrapped.getWorkerScope());
    Assert.assertEquals(Credential.CredentialType.EXTERNAL_ENCRYPTED,
        unwrapped.getInnerCredential().getType());
    Assert.assertEquals("real-gcm-token",
        gcmService.unwrapExternalCredential("alice", unwrapped.getInnerCredential()).getValue());
  }

  private void assertCipherFailure(ThrowingRunnable action) {
    try {
      action.run();
      Assert.fail("Expected CipherException");
    } catch (CipherException expected) {
      Assert.assertTrue(expected instanceof CipherOperationException
          || expected.getMessage() != null);
    }
  }

  private interface ThrowingRunnable {
    void run() throws CipherException;
  }

  private static final class MutableClock extends Clock {
    private final AtomicReference<Instant> current;

    private MutableClock(Instant initial) {
      this.current = new AtomicReference<>(initial);
    }

    private void set(Instant instant) {
      current.set(instant);
    }

    @Override
    public ZoneOffset getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return this;
    }

    @Override
    public Instant instant() {
      return current.get();
    }
  }
}
