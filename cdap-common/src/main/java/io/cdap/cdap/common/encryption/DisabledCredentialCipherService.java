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

import com.google.inject.Inject;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.spi.encryption.CipherException;
import javax.annotation.Nullable;

/**
 * Fail-closed {@link CredentialCipherService} implementation for isolated/user program containers
 * that hold no encryption keys.
 */
public final class DisabledCredentialCipherService implements CredentialCipherService {

  /**
   * Creates a disabled, fail-closed {@link CredentialCipherService}.
   */
  @Inject
  public DisabledCredentialCipherService() {
  }

  @Override
  public boolean isEncryptionEnabled() {
    return false;
  }

  @Override
  public void verifySelfTest() throws CipherException {
    throw new CipherException("Credential encryption is disabled in this container.");
  }

  @Override
  public Credential wrapExternalCredential(String userId, String rawToken) throws CipherException {
    throw new CipherException("Credential encryption is disabled in this container.");
  }

  @Override
  public Credential unwrapExternalCredential(String userId, Credential encrypted)
      throws CipherException {
    throw new CipherException("Credential encryption is disabled in this container.");
  }

  @Override
  public WrappedWorkerCredential wrapForWorker(WorkerScope scope, String userId, Credential inner,
      WorkerWrapContext context) throws CipherException {
    throw new CipherException("Worker credential wrapping is disabled in this container.");
  }

  @Override
  public UnwrappedWorkerCredential unwrapForWorker(String userId, String wrappedValue)
      throws CipherException {
    throw new CipherException("Worker credential unwrapping is disabled in this container.");
  }

  @Override
  public boolean isWorkerWrappedValue(@Nullable String credentialValue) {
    return credentialValue != null && credentialValue.startsWith("w1:");
  }
}
