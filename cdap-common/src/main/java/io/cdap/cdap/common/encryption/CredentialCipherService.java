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

import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.spi.encryption.CipherException;

/**
 * Unified AEAD credential wrapping and unwrapping service enforcing verbatim UTF-8 user-bound
 * associated data for encrypted external user credentials and expiry/namespace/task-bound
 * {@code w1:} envelopes for worker-wrapped credentials.
 */
public interface CredentialCipherService {

  /**
   * Wire prefix identifying a version-1 worker-wrapped credential envelope.
   */
  String WORKER_ENVELOPE_PREFIX = "w1:";

  /**
   * Returns {@code true} when user credential AEAD encryption is configured and active according to
   * the unified {@code SConfiguration} and {@code CConfiguration} rule.
   *
   * @return {@code true} if encryption is enabled
   */
  boolean isEncryptionEnabled();

  /**
   * Performs an eager encrypt/decrypt round-trip and wrong-AD rejection self-test to verify the
   * underlying AEAD cipher initializes and enforces integrity at startup.
   *
   * @throws CipherException if encryption is disabled or the cipher fails its self-test
   */
  void verifySelfTest() throws CipherException;

  /**
   * Default TTL for user-bound encrypted external credentials when a caller does not specify an
   * explicit TTL (5 minutes).
   */
  long DEFAULT_EXTERNAL_CREDENTIAL_TTL_MS = 5L * 60L * 1000L;

  /**
   * Encrypts a plaintext external bearer token into a user-bound, expiry-bound
   * {@code EXTERNAL_ENCRYPTED} {@link Credential} using {@link #DEFAULT_EXTERNAL_CREDENTIAL_TTL_MS}
   * and the verbatim UTF-8 bytes of {@code userId} as associated data.
   *
   * @param userId verbatim authenticated user ID
   * @param rawToken plaintext external bearer token
   * @return user-bound encrypted {@link Credential}
   * @throws CipherException if encryption is disabled, inputs are invalid, or encryption fails
   */
  default Credential wrapExternalCredential(String userId, String rawToken)
      throws CipherException {
    return wrapExternalCredential(userId, rawToken, DEFAULT_EXTERNAL_CREDENTIAL_TTL_MS);
  }

  /**
   * Encrypts a plaintext external bearer token into a user-bound, expiry-bound
   * {@code EXTERNAL_ENCRYPTED} {@link Credential} bound to the verbatim UTF-8 bytes of
   * {@code userId} and valid for {@code ttlMs} milliseconds.
   *
   * @param userId verbatim authenticated user ID
   * @param rawToken plaintext external bearer token
   * @param ttlMs positive validity duration in milliseconds
   * @return user-bound encrypted {@link Credential}
   * @throws CipherException if encryption is disabled, inputs are invalid, or encryption fails
   */
  Credential wrapExternalCredential(String userId, String rawToken, long ttlMs)
      throws CipherException;

  /**
   * Decrypts a user-bound {@code EXTERNAL_ENCRYPTED} {@link Credential}, verifying that its AEAD
   * associated data matches the verbatim UTF-8 bytes of {@code userId} and that the authenticated
   * expiry timestamp has not elapsed. Rejects {@code w1:} worker-wrapped values.
   *
   * @param userId verbatim authenticated user ID
   * @param encrypted user-bound encrypted credential
   * @return decrypted {@link Credential} with type {@link Credential.CredentialType#EXTERNAL}
   * @throws CipherException if encryption is disabled, credential type/format is invalid, the
   *     credential has expired, or AEAD verification fails
   */
  Credential unwrapExternalCredential(String userId, Credential encrypted) throws CipherException;

  /**
   * Wraps an inner user or delegation credential (encrypted external credential, managed token, or
   * task delegation token) into a {@code w1:<role>:<base64>} envelope bound to {@code scope},
   * verbatim {@code userId}, and the expiry/namespace/task metadata in {@code context}.
   *
   * <p>Always fails closed (throws {@link CipherException}) when {@link #isEncryptionEnabled()} is
   * {@code false}.
   *
   * @param scope target untrusted worker role
   * @param userId verbatim user ID or {@code "task-delegation"}
   * @param inner inner credential to protect
   * @param context expiry, namespace, and task binding metadata
   * @return dedicated {@link WrappedWorkerCredential} value object
   * @throws CipherException if encryption is disabled, inputs are invalid, or encryption fails
   */
  WrappedWorkerCredential wrapForWorker(WorkerScope scope, String userId, Credential inner,
      WorkerWrapContext context) throws CipherException;

  /**
   * Unwraps and verifies a {@code w1:<role>:<base64>} worker envelope, checking AEAD integrity
   * against {@code userId} and ensuring the envelope has not expired.
   *
   * <p>Always fails closed (throws {@link CipherException}) when {@link #isEncryptionEnabled()} is
   * {@code false}.
   *
   * @param userId verbatim user ID or {@code "task-delegation"}
   * @param wrappedValue wire value beginning with {@code "w1:"}
   * @return verified {@link UnwrappedWorkerCredential} carrying the inner credential
   * @throws CipherException if encryption is disabled, the envelope is malformed/expired, or AEAD
   *     verification fails
   */
  UnwrappedWorkerCredential unwrapForWorker(String userId, String wrappedValue)
      throws CipherException;

  /**
   * Returns {@code true} if {@code credentialValue} carries the {@code w1:} worker envelope prefix.
   *
   * @param credentialValue raw credential value string
   * @return {@code true} if {@code w1:} prefixed
   */
  boolean isWorkerWrappedValue(String credentialValue);
}
