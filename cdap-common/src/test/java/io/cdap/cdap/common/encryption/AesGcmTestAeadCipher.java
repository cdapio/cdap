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

import io.cdap.cdap.security.spi.encryption.CipherOperationException;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Arrays;
import javax.crypto.Cipher;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;

/**
 * Compact in-memory AES-256-GCM {@link AeadCipher} for unit and integration tests.
 *
 * <p>Unlike {@link FakeAeadCipher}, which JSON-encodes byte arrays and expands nested envelopes
 * past Netty's HTTP header size limit, this cipher produces standard compact
 * {@code iv || ciphertext || tag} output suitable for multi-layer HTTP header tests.
 */
public final class AesGcmTestAeadCipher implements AeadCipher {

  private static final int IV_BYTES = 12;
  private static final int TAG_BITS = 128;

  private final SecretKey key;
  private final SecureRandom random = new SecureRandom();

  /**
   * Creates an {@link AesGcmTestAeadCipher} with a freshly generated random 256-bit key.
   */
  public AesGcmTestAeadCipher() {
    byte[] rawKey = new byte[32];
    random.nextBytes(rawKey);
    this.key = new SecretKeySpec(rawKey, "AES");
  }

  /**
   * Creates an {@link AesGcmTestAeadCipher} with the supplied 256-bit key bytes.
   *
   * @param rawKey 32-byte AES-256 key
   */
  public AesGcmTestAeadCipher(byte[] rawKey) {
    if (rawKey == null || rawKey.length != 32) {
      throw new IllegalArgumentException("AES-256 key must be 32 bytes");
    }
    this.key = new SecretKeySpec(rawKey, "AES");
  }

  @Override
  public byte[] encrypt(byte[] plainData, byte[] associatedData) throws CipherOperationException {
    try {
      byte[] iv = new byte[IV_BYTES];
      random.nextBytes(iv);
      Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
      cipher.init(Cipher.ENCRYPT_MODE, key, new GCMParameterSpec(TAG_BITS, iv));
      if (associatedData != null && associatedData.length > 0) {
        cipher.updateAAD(associatedData);
      }
      byte[] encrypted = cipher.doFinal(plainData);
      byte[] out = new byte[IV_BYTES + encrypted.length];
      System.arraycopy(iv, 0, out, 0, IV_BYTES);
      System.arraycopy(encrypted, 0, out, IV_BYTES, encrypted.length);
      return out;
    } catch (GeneralSecurityException e) {
      throw new CipherOperationException("Failed to encrypt test data", e);
    }
  }

  @Override
  public byte[] decrypt(byte[] cipherData, byte[] associatedData) throws CipherOperationException {
    if (cipherData == null || cipherData.length < IV_BYTES + TAG_BITS / 8) {
      throw new CipherOperationException("Ciphertext too short");
    }
    try {
      byte[] iv = Arrays.copyOfRange(cipherData, 0, IV_BYTES);
      Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
      cipher.init(Cipher.DECRYPT_MODE, key, new GCMParameterSpec(TAG_BITS, iv));
      if (associatedData != null && associatedData.length > 0) {
        cipher.updateAAD(associatedData);
      }
      return cipher.doFinal(cipherData, IV_BYTES, cipherData.length - IV_BYTES);
    } catch (GeneralSecurityException e) {
      throw new CipherOperationException("Failed to decrypt test data", e);
    }
  }
}
