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

import io.cdap.cdap.common.encryption.AesGcmTestAeadCipher;
import io.cdap.cdap.security.spi.encryption.AeadCipherContext;
import io.cdap.cdap.security.spi.encryption.AeadCipherCryptor;
import io.cdap.cdap.security.spi.encryption.CipherException;
import io.cdap.cdap.security.spi.encryption.CipherInitializationException;
import io.cdap.cdap.security.spi.encryption.CipherOperationException;

/**
 * In-memory AES-256-GCM {@link AeadCipherCryptor} registered via ServiceLoader for
 * {@link MasterServiceMainTestBase} when {@code security.enabled=true}. Delegates directly to
 * {@link AesGcmTestAeadCipher} with a process-wide deterministic test key so all in-process K8s
 * test services share one AEAD key without duplicating cipher code.
 */
public final class TestAesGcmCipherCryptor implements AeadCipherCryptor {

  public static final String NAME = "test-aes-gcm";

  private static final byte[] SHARED_TEST_KEY = new byte[] {
      0x10, 0x21, 0x32, 0x43, 0x54, 0x65, 0x76, 0x07,
      0x18, 0x29, 0x3A, 0x4B, 0x5C, 0x6D, 0x7E, 0x0F,
      0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x08,
      0x19, 0x2A, 0x3B, 0x4C, 0x5D, 0x6E, 0x7F, 0x01
  };

  private static final AesGcmTestAeadCipher SHARED_CIPHER =
      new AesGcmTestAeadCipher(SHARED_TEST_KEY);

  @Override
  public String getName() {
    return NAME;
  }

  @Override
  public void initialize(AeadCipherContext context) throws CipherInitializationException {
    // Shared deterministic test key is initialized statically.
  }

  @Override
  public byte[] encrypt(byte[] plainData, byte[] associatedData) throws CipherOperationException {
    try {
      return SHARED_CIPHER.encrypt(plainData, associatedData);
    } catch (CipherException e) {
      throw new CipherOperationException("Failed to encrypt test data", e);
    }
  }

  @Override
  public byte[] decrypt(byte[] cipherData, byte[] associatedData) throws CipherOperationException {
    try {
      return SHARED_CIPHER.decrypt(cipherData, associatedData);
    } catch (CipherException e) {
      throw new CipherOperationException("Failed to decrypt test data", e);
    }
  }
}
