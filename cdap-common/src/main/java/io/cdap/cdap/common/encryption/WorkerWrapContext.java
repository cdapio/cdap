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

import java.util.Objects;

/**
 * Immutable context metadata bound inside a Layer-2 {@code w1:} worker credential envelope.
 */
public final class WorkerWrapContext {

  private final String namespace;
  private final String taskId;
  private final long expiryEpochMs;

  /**
   * Creates a {@link WorkerWrapContext}.
   *
   * @param namespace bound target namespace
   * @param taskId unique task or preview poller execution identifier
   * @param expiryEpochMs envelope expiration timestamp in epoch milliseconds
   */
  public WorkerWrapContext(String namespace, String taskId, long expiryEpochMs) {
    this.namespace = requireNonEmpty(namespace, "namespace");
    this.taskId = requireNonEmpty(taskId, "taskId");
    if (expiryEpochMs <= 0L) {
      throw new IllegalArgumentException("expiryEpochMs must be positive");
    }
    this.expiryEpochMs = expiryEpochMs;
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
   * Returns the bound task or preview run identifier.
   *
   * @return task ID
   */
  public String getTaskId() {
    return taskId;
  }

  /**
   * Returns the expiration timestamp in epoch milliseconds.
   *
   * @return expiry timestamp (ms)
   */
  public long getExpiryEpochMs() {
    return expiryEpochMs;
  }

  /**
   * Validates that a required string field is non-null and non-empty.
   */
  private String requireNonEmpty(String value, String name) {
    Objects.requireNonNull(value, name);
    if (value.isEmpty()) {
      throw new IllegalArgumentException(name + " must not be empty");
    }
    return value;
  }
}
