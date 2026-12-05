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

import io.cdap.cdap.proto.security.Credential;
import java.io.IOException;
import javax.annotation.Nullable;

/**
 * Issues short-lived, read-only {@code TASK_DELEGATION} credentials scoped to a specific task
 * execution, target namespace, and optional single secure key name (for Git PAT tasks).
 */
public interface TaskDelegationTokenIssuer {

  /**
   * Mints a short-lived signed {@code TASK_DELEGATION} credential.
   *
   * @param taskId unique task execution identifier
   * @param namespace target namespace bound into the token
   * @param onBehalfOfUser optional originating user identifier for audit correlation
   * @param allowedSecureKey optional exact secure key name allowed for this task
   * @param ttlMs token time-to-live in milliseconds
   * @return signed {@code INTERNAL} wire credential carrying a {@code TASK_DELEGATION} token
   * @throws IOException if token signing fails
   */
  Credential mintTaskDelegationToken(String taskId, String namespace,
      @Nullable String onBehalfOfUser, @Nullable String allowedSecureKey, long ttlMs)
      throws IOException;

  /**
   * Mints a short-lived signed {@code TASK_DISPATCH} caller-attestation credential carried in
   * {@code X-CDAP-Worker-Client-Token} to authenticate system-service task dispatch calls to
   * {@code TaskWorker}. Unlike raw {@code INTERNAL} tokens, {@code TASK_DISPATCH} tokens are
   * rejected on all control-plane endpoints.
   *
   * @param taskId unique task execution identifier
   * @param ttlMs token time-to-live in milliseconds
   * @return signed {@code INTERNAL} wire credential carrying a {@code TASK_DISPATCH} token
   * @throws IOException if token signing fails
   */
  Credential mintTaskDispatchToken(String taskId, long ttlMs) throws IOException;
}
