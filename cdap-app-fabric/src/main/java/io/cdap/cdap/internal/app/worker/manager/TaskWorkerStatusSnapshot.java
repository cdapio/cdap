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

package io.cdap.cdap.internal.app.worker.manager;

import java.util.Optional;
import javax.annotation.Nullable;

/**
 * Immutable snapshot of a task worker's lease and routing state. {@link TaskWorkerStatus} swaps in
 * a new instance through CAS on every change.
 */
public final class TaskWorkerStatusSnapshot {
  @Nullable
  private final String leasedNamespace;
  public final int inflightRequests;
  /** Clock timestamp in nanos of the last state change, used to pick idle workers to steal. */
  public final long lastActivityTime;
  /** Failed connects or TERMINATING responses since the last successful connect. */
  public final int failures;
  /** Clock timestamp in nanos until which the worker is skipped, if {@code failures > 0}. */
  public final long unavailableUntil;
  /** Whether {@link #rejectedUntil} is set, since {@code 0L} is a valid nanoTime deadline. */
  private final boolean hasRejectionDeadline;
  /** Clock timestamp in nanos until which the worker is skipped after a 429. */
  private final long rejectedUntil;
  /** Whether the cooldown lets {@link #leasedNamespace} through, as the worker is not full. */
  public final boolean cooldownExemptsHolder;

  private TaskWorkerStatusSnapshot(@Nullable String leasedNamespace, int inflightRequests,
      long lastActivityTime, int failures, long unavailableUntil, boolean hasRejectionDeadline,
      long rejectedUntil, boolean cooldownExemptsHolder) {
    this.leasedNamespace = leasedNamespace;
    this.inflightRequests = inflightRequests;
    this.lastActivityTime = lastActivityTime;
    this.failures = failures;
    this.unavailableUntil = unavailableUntil;
    this.hasRejectionDeadline = hasRejectionDeadline;
    this.rejectedUntil = rejectedUntil;
    this.cooldownExemptsHolder = cooldownExemptsHolder;
  }

  public static TaskWorkerStatusSnapshot initial(@Nullable String leasedNamespace, int inflightRequests,
      long nowNanos) {
    return new TaskWorkerStatusSnapshot(leasedNamespace, inflightRequests, nowNanos, 0, 0L, false,
        0L, false);
  }

  /** Returns the namespace the worker is leased to, or empty if it has never been leased. */
  public Optional<String> getLeasedNamespace() {
    return Optional.ofNullable(leasedNamespace);
  }

  /** Returns whether the worker is leased to {@code namespace}. */
  public boolean isLeasedTo(String namespace) {
    return namespace.equals(leasedNamespace);
  }

  /** Returns a copy with a new in-flight count and the same lease, backoff and cooldown. */
  public TaskWorkerStatusSnapshot withInflightRequests(int inflightRequests,
      long lastActivityTime) {
    return withLease(leasedNamespace, inflightRequests, lastActivityTime);
  }

  /** Returns a copy with new lease fields and the same backoff and rejection cooldown. */
  public TaskWorkerStatusSnapshot withLease(@Nullable String leasedNamespace, int inflightRequests,
      long lastActivityTime) {
    return new TaskWorkerStatusSnapshot(leasedNamespace, inflightRequests, lastActivityTime,
        failures, unavailableUntil, hasRejectionDeadline, rejectedUntil, cooldownExemptsHolder);
  }

  public TaskWorkerStatusSnapshot withBackoff(@Nullable String leasedNamespace, int inflightRequests,
      long lastActivityTime, int failures, long unavailableUntil) {
    return new TaskWorkerStatusSnapshot(leasedNamespace, inflightRequests, lastActivityTime,
        failures, unavailableUntil, hasRejectionDeadline, rejectedUntil, cooldownExemptsHolder);
  }

  public TaskWorkerStatusSnapshot withoutBackoff() {
    return new TaskWorkerStatusSnapshot(leasedNamespace, inflightRequests, lastActivityTime, 0, 0L,
        hasRejectionDeadline, rejectedUntil, cooldownExemptsHolder);
  }

  public TaskWorkerStatusSnapshot withRejection(@Nullable String leasedNamespace, int inflightRequests,
      long lastActivityTime, long rejectedUntil, boolean cooldownExemptsHolder) {
    return new TaskWorkerStatusSnapshot(leasedNamespace, inflightRequests, lastActivityTime,
        failures, unavailableUntil, true, rejectedUntil, cooldownExemptsHolder);
  }

  public boolean isBackingOffAt(long nowNanos) {
    return failures > 0 && nowNanos - unavailableUntil < 0;
  }

  /** Returns whether the rejection cooldown hides the worker from {@code namespace}. */
  public boolean isCoolingDownFor(@Nullable String namespace, long nowNanos) {
    if (!hasRejectionDeadline || nowNanos - rejectedUntil >= 0) {
      return false;
    }
    return !cooldownExemptsHolder || namespace == null || !namespace.equals(leasedNamespace);
  }

  /**
   * Returns whether {@code namespace} can be routed to the worker at {@code nowNanos}. A
   * {@code null} namespace asks whether any namespace can.
   */
  public boolean isAvailableFor(@Nullable String namespace, long nowNanos) {
    return !isBackingOffAt(nowNanos) && !isCoolingDownFor(namespace, nowNanos);
  }
}
