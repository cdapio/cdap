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
import java.util.Objects;

/**
 * Dedicated value object representing a Layer-2 {@code w1:} worker-wrapped credential so wrapped
 * envelopes cannot be accidentally confused with Layer-1 {@link Credential} instances.
 */
public final class WrappedWorkerCredential {

  private final Credential.CredentialType wireType;
  private final String wireValue;
  private final WorkerScope workerScope;

  /**
   * Creates a {@link WrappedWorkerCredential}.
   *
   * @param wireType wire {@link Credential.CredentialType} carried in {@code X-CDAP-Runtime-Token}
   * @param wireValue {@code w1:<role>:<base64>} envelope value
   * @param workerScope target worker scope
   */
  WrappedWorkerCredential(Credential.CredentialType wireType, String wireValue,
      WorkerScope workerScope) {
    this.wireType = Objects.requireNonNull(wireType, "wireType");
    this.wireValue = Objects.requireNonNull(wireValue, "wireValue");
    this.workerScope = Objects.requireNonNull(workerScope, "workerScope");
  }

  /**
   * Returns the wire {@link Credential.CredentialType} (unchanged public {@code cdap-proto} enum).
   *
   * @return wire credential type
   */
  public Credential.CredentialType getWireType() {
    return wireType;
  }

  /**
   * Returns the {@code w1:<role>:<base64>} wire value.
   *
   * @return wire value string
   */
  public String getWireValue() {
    return wireValue;
  }

  /**
   * Returns the worker scope this credential was wrapped for.
   *
   * @return worker scope
   */
  public WorkerScope getWorkerScope() {
    return workerScope;
  }

  /**
   * Converts this wrapped value into a wire {@link Credential} suitable for serialization on
   * outbound worker dispatch requests or preview requests.
   *
   * @return wire {@link Credential}
   */
  public Credential toWireCredential() {
    return new Credential(wireValue, wireType);
  }

  /**
   * Formats this credential as a {@code X-CDAP-Runtime-Token} header value
   * ({@code "<qualifiedName> <wireValue>"}).
   *
   * @return formatted header value
   */
  public String toHeaderValue() {
    return wireType.getQualifiedName() + " " + wireValue;
  }
}
