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
import java.io.IOException;
import javax.annotation.Nullable;

/**
 * The single namespaced credential a task worker runs as. {@link LeaseManager} decides when the
 * credential is set, refreshed and cleared; an implementation carries that out, which keeps the
 * calls to the metadata sidecar out of the class that holds the lease lock.
 */
public interface NamespaceCredentialContext {

  /**
   * Makes the worker authenticate as the given namespace. Called exclusively while the lease
   * manager is transitioning from idle to active, outside the lease manager's monitor.
   *
   * @throws IOException if setting up the credential fails; the task must then not run
   */
  void initialize(NamespaceId namespace) throws IOException;

  /**
   * Makes the worker authenticate as the given namespace for a specific task ID. Defaults to
   * {@link #initialize(NamespaceId)}.
   *
   * @param namespace target namespace
   * @param taskId optional task identifier matching the caller's {@code X-CDAP-Task-Id}
   * @throws IOException if setting up the credential fails; the task must then not run
   */
  default void initialize(NamespaceId namespace, @Nullable String taskId) throws IOException {
    initialize(namespace);
  }

  /**
   * Refreshes the caller's authentication context for an already-leased namespace without clearing
   * cached namespace tokens. Called outside the lease manager's monitor when a task joins an
   * active lease.
   *
   * @throws IOException if refreshing fails; the task must then not run
   */
  void refresh(NamespaceId namespace) throws IOException;

  /**
   * Refreshes the caller's authentication context for an already-leased namespace and specific
   * task ID. Defaults to {@link #refresh(NamespaceId)}.
   *
   * @param namespace target namespace
   * @param taskId optional task identifier matching the caller's {@code X-CDAP-Task-Id}
   * @throws IOException if refreshing fails; the task must then not run
   */
  default void refresh(NamespaceId namespace, @Nullable String taskId) throws IOException {
    refresh(namespace);
  }

  /**
   * Removes the credential. Called exclusively while the lease manager is transitioning from
   * active to idle, outside the lease manager's monitor. Must not throw; an implementation that
   * can't clear must stop the worker from taking more work.
   */
  void clear();
}
