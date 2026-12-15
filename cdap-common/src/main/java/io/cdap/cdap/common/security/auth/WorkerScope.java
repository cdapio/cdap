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

package io.cdap.cdap.common.security.auth;

import io.cdap.cdap.common.encryption.CredentialCipherService;
import java.util.Objects;
import java.util.Optional;

/**
 * Identifies the untrusted worker role for which a {@code w1:} credential envelope was wrapped.
 */
public enum WorkerScope {
  /**
   * Credential wrapped for execution inside a TaskWorker container.
   */
  TASK_WORKER("TW"),

  /**
   * Credential wrapped for execution inside a PreviewRunner container.
   */
  PREVIEW_RUNNER("PR");

  private final String wireCode;

  WorkerScope(String wireCode) {
    this.wireCode = wireCode;
  }

  /**
   * Returns the compact wire identifier embedded in the {@code w1:<role>:<ciphertext>} envelope and
   * its AEAD associated data.
   *
   * @return short wire code ({@code "TW"} or {@code "PR"})
   */
  public String getWireCode() {
    return wireCode;
  }

  /**
   * Returns the versioned wire envelope prefix for this scope ({@code "w1:TW:"} or
   * {@code "w1:PR:"}).
   *
   * @return wire envelope prefix
   */
  public String getWireEnvelopePrefix() {
    return CredentialCipherService.WORKER_ENVELOPE_PREFIX + wireCode + ":";
  }

  /**
   * Resolves a {@link WorkerScope} from its compact wire code.
   *
   * @param code wire code extracted from a {@code w1:} envelope
   * @return matching {@link WorkerScope}, or empty if unrecognized
   */
  public static Optional<WorkerScope> fromWireCode(String code) {
    Objects.requireNonNull(code, "code");
    for (WorkerScope scope : values()) {
      if (scope.wireCode.equals(code)) {
        return Optional.of(scope);
      }
    }
    return Optional.empty();
  }
}
