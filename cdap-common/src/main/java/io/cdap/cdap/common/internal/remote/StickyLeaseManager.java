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

package io.cdap.cdap.common.internal.remote;

import io.cdap.cdap.proto.id.NamespaceId;
import java.util.function.BooleanSupplier;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Pins a task worker to one namespace while it has running tasks, provisioning the namespace's
 * credential on the first task and wiping it after the last.
 *
 * <p>Credential calls go over the network, so they never run while holding this manager's lock.
 * Each operation reserves what it needs under the lock, makes the call without it, then takes
 * the lock again to complete or undo that reservation. While the worker is {@code PROVISIONING}
 * or {@code WIPING}, other tasks are rejected instead of waiting.
 */
public class StickyLeaseManager {

  private static final Logger LOG = LoggerFactory.getLogger(StickyLeaseManager.class);

  private enum State {
    IDLE,
    PROVISIONING,
    ACTIVE,
    WIPING
  }

  private final int maxConcurrentTasks;
  private final NamespaceCredentialContext credentialContext;
  private final BooleanSupplier isTerminating;

  /** Current lifecycle state of the worker's lease. Guarded by {@code this}. */
  private State state = State.IDLE;

  /** The namespace this worker last served; may be set while idle. Guarded by {@code this}. */
  @Nullable
  private NamespaceId currentLease;

  /** The namespace currently running tasks on this worker, or null when idle. */
  @Nullable
  private volatile NamespaceId activeLease;

  /** Number of tasks running on this worker. Guarded by {@code this}. */
  private int activeTaskCount;

  /**
   * Constructs a lease manager.
   *
   * @param maxConcurrentTasks the most tasks this worker runs at once for its leased namespace
   * @param credentialContext the worker's namespaced credential
   * @param isTerminating returns true once the worker is draining for restart and must admit no
   *     new tasks; checked under the lock on every admission
   */
  public StickyLeaseManager(int maxConcurrentTasks,
      NamespaceCredentialContext credentialContext, BooleanSupplier isTerminating) {
    this.maxConcurrentTasks = maxConcurrentTasks;
    this.credentialContext = credentialContext;
    this.isTerminating = isTerminating;
  }

  /**
   * Admits a task, provisioning the namespace's credential if the worker was idle or refreshing
   * the caller's auth context if the lease is already active. Each successful call must be paired
   * with exactly one {@link #releaseTask}.
   *
   * @return {@link AdmissionStatus#SUCCESS} if the task may run, otherwise the rejection reason
   * @throws RuntimeException if provisioning or refreshing fails; no state is leaked
   */
  public AdmissionStatus admitTask(NamespaceId namespace) {
    Runnable credentialUpdate;
    synchronized (this) {
      AdmissionStatus status = evaluateAdmission(namespace);
      if (status != AdmissionStatus.SUCCESS) {
        return status;
      }
      if (state == State.IDLE) {
        state = State.PROVISIONING;
        credentialUpdate = () -> provisionLease(namespace);
      } else {
        // Reserve the slot before refreshing outside the lock so a concurrent releaseTask()
        // cannot drop activeTaskCount to zero and wipe the lease out from under refresh().
        activeTaskCount++;
        credentialUpdate = () -> refreshActiveLease(namespace);
      }
    }

    credentialUpdate.run();
    return AdmissionStatus.SUCCESS;
  }

  /** Provisions the credential for an idle worker, then makes the lease active. */
  private void provisionLease(NamespaceId namespace) {
    try {
      credentialContext.provision(namespace);
    } catch (Throwable t) {
      abortProvisioning();
      throw t;
    }

    activateLease(namespace);
  }

  /** Returns the worker to idle after a failed provision, keeping the last served namespace. */
  private synchronized void abortProvisioning() {
    state = State.IDLE;
  }

  /** Hands the lease to {@code namespace} with its first running task. */
  private synchronized void activateLease(NamespaceId namespace) {
    if (currentLease != null && !currentLease.equals(namespace)) {
      LOG.debug("Task worker lease moved from namespace {} to {} while idle.",
          currentLease.getNamespace(), namespace.getNamespace());
    }
    currentLease = namespace;
    activeLease = namespace;
    activeTaskCount = 1;
    state = State.ACTIVE;
  }

  /** Refreshes the caller's auth context on an active lease, giving the slot back on failure. */
  private void refreshActiveLease(NamespaceId namespace) {
    try {
      credentialContext.refresh(namespace);
    } catch (Throwable t) {
      try {
        releaseTask(namespace);
      } catch (Throwable releaseFailure) {
        // Keep the refresh failure as the error the caller sees.
        t.addSuppressed(releaseFailure);
      }
      throw t;
    }
  }

  /**
   * Releases a task, wiping the credential if it was the last one. Unmatched releases are logged
   * and ignored rather than corrupting the count.
   */
  public void releaseTask(NamespaceId namespace) {
    if (!releaseSlot(namespace)) {
      return;
    }
    try {
      credentialContext.wipe();
    } finally {
      finishWiping();
    }
  }

  /** Gives back one task slot. Returns true if it was the last, so the caller must wipe. */
  private synchronized boolean releaseSlot(NamespaceId namespace) {
    if (currentLease == null || !currentLease.equals(namespace)) {
      LOG.warn("Ignoring task completion for namespace {}: worker lease is held by {}.",
          namespace.getNamespace(), currentLease == null ? "none" : currentLease.getNamespace());
      return false;
    }
    if (activeTaskCount == 0) {
      LOG.warn("Ignoring task completion for namespace {}: no tasks are active.",
          namespace.getNamespace());
      return false;
    }
    activeTaskCount--;
    if (activeTaskCount > 0) {
      return false;
    }
    activeLease = null;
    state = State.WIPING;
    return true;
  }

  /** Returns the worker to idle once the credential wipe has finished or failed. */
  private synchronized void finishWiping() {
    state = State.IDLE;
  }

  /** Returns the namespace running tasks on this worker, or null when idle or never leased. */
  @Nullable
  public NamespaceId getActiveLease() {
    return activeLease;
  }

  /**
   * Decides whether a task may be admitted, without changing state. Mirrors the task worker
   * manager's lease rules (TaskWorkerStatus in app-fabric). Must be called while holding
   * {@code this}.
   */
  private AdmissionStatus evaluateAdmission(NamespaceId namespace) {
    if (isTerminating.getAsBoolean()) {
      return AdmissionStatus.REJECTED_TERMINATING;
    }
    if (maxConcurrentTasks <= 0) {
      return AdmissionStatus.REJECTED_MAX_CONCURRENCY;
    }
    switch (state) {
      case IDLE:
        // The lease, if any, is only a routing hint and is surrendered on demand.
        return AdmissionStatus.SUCCESS;
      case PROVISIONING:
      case WIPING:
        return AdmissionStatus.REJECTED_MAX_CONCURRENCY;
      case ACTIVE:
        if (!namespace.equals(currentLease)) {
          // Busy with another namespace; two namespaces must never share a JVM.
          return AdmissionStatus.REJECTED_MISMATCH;
        }
        return activeTaskCount < maxConcurrentTasks
            ? AdmissionStatus.SUCCESS : AdmissionStatus.REJECTED_MAX_CONCURRENCY;
      default:
        throw new IllegalStateException("Unknown lease state " + state);
    }
  }

  /**
   * Outcome of an attempt to admit a task onto this worker.
   */
  public enum AdmissionStatus {
    /**
     * The task may run.
     */
    SUCCESS,

    /**
     * The worker is busy running user code for a different namespace.
     */
    REJECTED_MISMATCH,

    /**
     * The worker is busy transitioning or already at its concurrency limit.
     */
    REJECTED_MAX_CONCURRENCY,

    /**
     * The worker is draining for restart and will not admit new tasks.
     */
    REJECTED_TERMINATING
  }
}
