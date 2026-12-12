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

package io.cdap.cdap.master.environment.k8s;

import io.cdap.cdap.security.spi.encryption.AeadCipherContext;
import io.cdap.cdap.security.spi.encryption.AeadCipherCryptor;
import io.cdap.cdap.security.spi.encryption.CipherOperationException;
import java.security.SecureRandom;
import java.util.Arrays;
import javax.crypto.Cipher;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;

/**
 * Test-only AES-256-GCM {@link AeadCipherCryptor} loaded via {@link java.util.ServiceLoader} by
 * K8s {@link MasterServiceMainTestBase} security-enabled suites so all in-JVM service mains share a
 * real AEAD key during startup validation and credential encryption.
 */
public final class TestAesGcmCipherCryptor implements AeadCipherCryptor {

  public static final String NAME = "test-aes-gcm";

  // Deterministic 256-bit test-only key shared across in-JVM service mains in MasterServiceMainTestBase.
  private static final SecretKey TEST_KEY = new SecretKeySpec(new byte[] {
      0x10, 0x21, 0x32, 0x43, 0x54, 0x65, 0x76, (byte) 0x87,
      (byte) 0x98, (byte) 0xA9, (byte) 0xBA, (byte) 0xCB, (byte) 0xDC, (byte) 0xED, (byte) 0xFE, 0x0F,
      0x1A, 0x2B, 0x3C, 0x4D, 0x5E, 0x6F, 0x70, (byte) 0x81,
      (byte) 0x92, (byte) 0xA3, (byte) 0xB4, (byte) 0xC5, (byte) 0xD6, (byte) 0xE7, (byte) 0xF8, 0x09
  }, "AES");

  private final SecureRandom secureRandom = new SecureRandom();

  @Override
  public String getName() {
    return NAME;
  }

  @Override
  public void initialize(AeadCipherContext context) {
    // No external configuration required for the in-JVM test cipher.
  }

  @Override
  public byte[] encrypt(byte[] plainData, byte[] associatedData) throws CipherOperationException {
    try {
      byte[] iv = new byte[12];
      secureRandom.nextBytes(iv);
      Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
      cipher.init(Cipher.ENCRYPT_MODE, TEST_KEY, new GCMParameterSpec(128, iv));
      if (associatedData != null) {
        cipher.updateAAD(associatedData);
      }
      byte[] ciphertext = cipher.doFinal(plainData);
      byte[] output = new byte[iv.length + ciphertext.length];
      System.arraycopy(iv, 0, output, 0, iv.length);
      System.arraycopy(ciphertext, 0, output, iv.length, ciphertext.length);
      return output;
    } catch (Exception e) {
      throw new CipherOperationException("Test AES-GCM encryption failed", e);
    }
  }

  @Override
  public byte[] decrypt(byte[] cipherData, byte[] associatedData) throws CipherOperationException {
    try {
      if (cipherData == null || cipherData.length <= 12) {
        throw new CipherOperationException("Ciphertext too short");
      }
      byte[] iv = Arrays.copyOfRange(cipherData, 0, 12);
      byte[] ciphertext = Arrays.copyOfRange(cipherData, 12, cipherData.length);
      Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
      cipher.init(Cipher.DECRYPT_MODE, TEST_KEY, new GCMParameterSpec(128, iv));
      if (associatedData != null) {
        cipher.updateAAD(associatedData);
      }
      return cipher.doFinal(ciphertext);
    } catch (CipherOperationException e) {
      throw e;
    } catch (Exception e) {
      throw new CipherOperationException("Test AES-GCM decryption failed", e);
    }
  }
}
