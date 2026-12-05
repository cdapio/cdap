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

import java.util.Optional;
import javax.annotation.Nullable;

/**
 * Optional task-scoped delegation metadata passed to {@link RemoteTaskExecutor} when dispatching
 * tasks that require a read-only {@code TASK_DELEGATION} token (for example, a single exact Git
 * PAT secure key name for source-control tasks).
 */
public final class TaskDelegationSpec {

  private static final TaskDelegationSpec EMPTY = new TaskDelegationSpec(null, null, null);

  @Nullable
  private final String namespace;
  @Nullable
  private final String allowedSecureKey;
  @Nullable
  private final String onBehalfOfUser;

  private TaskDelegationSpec(@Nullable String namespace, @Nullable String allowedSecureKey,
      @Nullable String onBehalfOfUser) {
    this.namespace = namespace;
    this.allowedSecureKey = allowedSecureKey;
    this.onBehalfOfUser = onBehalfOfUser;
  }

  /**
   * Returns an empty {@link TaskDelegationSpec} with no explicit overrides.
   *
   * @return empty delegation spec
   */
  public static TaskDelegationSpec empty() {
    return EMPTY;
  }

  /**
   * Creates a {@link TaskDelegationSpec} for a namespace and optional single secure key name.
   *
   * @param namespace optional explicit target namespace
   * @param allowedSecureKey optional single exact secure key name permitted for this task
   * @param onBehalfOfUser optional originating user identifier
   * @return immutable delegation spec
   */
  public static TaskDelegationSpec of(@Nullable String namespace,
      @Nullable String allowedSecureKey, @Nullable String onBehalfOfUser) {
    return new TaskDelegationSpec(namespace, allowedSecureKey, onBehalfOfUser);
  }

  /**
   * Returns the optional namespace override.
   *
   * @return optional namespace
   */
  public Optional<String> getNamespace() {
    return Optional.ofNullable(namespace);
  }

  /**
   * Returns the optional exact secure key name allowed for this task.
   *
   * @return optional secure key name
   */
  public Optional<String> getAllowedSecureKey() {
    return Optional.ofNullable(allowedSecureKey);
  }

  /**
   * Returns the optional originating user identifier for audit correlation.
   *
   * @return optional user identifier
   */
  public Optional<String> getOnBehalfOfUser() {
    return Optional.ofNullable(onBehalfOfUser);
  }
}
