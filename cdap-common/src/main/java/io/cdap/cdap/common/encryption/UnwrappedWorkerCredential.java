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
 * Immutable result of unwrapping and verifying a Layer-2 {@code w1:} worker credential envelope.
 */
public final class UnwrappedWorkerCredential {

  private final WorkerScope workerScope;
  private final Credential innerCredential;
  private final long expiryEpochMs;
  private final String namespace;
  private final String taskId;

  /**
   * Creates an {@link UnwrappedWorkerCredential}.
   *
   * @param workerScope verified worker scope from the envelope header and AEAD AD
   * @param innerCredential inner Layer-1 credential (ciphertext or signed token)
   * @param expiryEpochMs verified expiry timestamp in epoch milliseconds
   * @param namespace bound namespace from the envelope payload
   * @param taskId bound task/poller ID from the envelope payload
   */
  UnwrappedWorkerCredential(WorkerScope workerScope, Credential innerCredential,
      long expiryEpochMs, String namespace, String taskId) {
    this.workerScope = Objects.requireNonNull(workerScope, "workerScope");
    this.innerCredential = Objects.requireNonNull(innerCredential, "innerCredential");
    this.expiryEpochMs = expiryEpochMs;
    this.namespace = Objects.requireNonNull(namespace, "namespace");
    this.taskId = Objects.requireNonNull(taskId, "taskId");
  }

  /**
   * Returns the verified worker scope.
   *
   * @return worker scope
   */
  public WorkerScope getWorkerScope() {
    return workerScope;
  }

  /**
   * Returns the inner Layer-1 credential (remains encrypted for {@code EXTERNAL_ENCRYPTED}).
   *
   * @return inner Layer-1 credential
   */
  public Credential getInnerCredential() {
    return innerCredential;
  }

  /**
   * Returns the envelope expiration timestamp in epoch milliseconds.
   *
   * @return expiry timestamp (ms)
   */
  public long getExpiryEpochMs() {
    return expiryEpochMs;
  }

  /**
   * Returns the bound target namespace.
   *
   * @return namespace
   */
  public String getNamespace() {
    return namespace;
  }

  /**
   * Returns the bound task or preview identifier.
   *
   * @return task ID
   */
  public String getTaskId() {
    return taskId;
  }
}
