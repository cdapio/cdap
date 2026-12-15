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
 * execution, target namespace, and optional single secure key name, as well as operation-scoped
 * {@code TASK_DISPATCH} caller-attestation credentials for TaskWorker {@code /run} and
 * {@code /token} endpoints.
 */
public interface TaskDelegationTokenIssuer {

  /**
   * Mints a short-lived signed {@code TASK_DELEGATION} credential.
   *
   * @param taskId unique task execution identifier
   * @param namespace target namespace bound into the token
   * @param onBehalfOfUser optional originating user identifier for audit correlation
   * @param allowedSecureKey optional exact secure key name allowed for this task
   * @param ttlMs positive token time-to-live in milliseconds
   * @return signed {@code INTERNAL} wire credential carrying a {@code TASK_DELEGATION} token
   * @throws IOException if token signing fails
   */
  Credential mintTaskDelegationToken(String taskId, String namespace,
      @Nullable String onBehalfOfUser, @Nullable String allowedSecureKey, long ttlMs)
      throws IOException;

  /**
   * Mints a short-lived signed {@code TASK_DISPATCH} caller-attestation credential scoped
   * exclusively to {@code POST /v3Internal/worker/run} for the specified {@code taskId} and
   * {@code namespace}. Rejected on all control-plane endpoints and on
   * {@code GET /v3Internal/worker/token}.
   *
   * @param taskId unique task execution identifier bound into the token
   * @param namespace target namespace bound into the token
   * @param ttlMs positive token time-to-live in milliseconds
   * @return signed {@code INTERNAL} wire credential carrying a run-scoped {@code TASK_DISPATCH}
   *     token
   * @throws IOException if token signing fails
   */
  Credential mintTaskDispatchToken(String taskId, String namespace, long ttlMs) throws IOException;

  /**
   * Mints a short-lived signed {@code TASK_DISPATCH} caller-attestation credential scoped
   * exclusively to {@code GET /v3Internal/worker/token} for the specified {@code requestId}.
   * Rejected on all control-plane endpoints, on {@code POST /v3Internal/worker/run}, and on
   * {@code TaskWorkerManager}.
   *
   * @param requestId unique token-fetch request identifier bound into the token
   * @param ttlMs positive token time-to-live in milliseconds
   * @return signed {@code INTERNAL} wire credential carrying a token-endpoint-scoped
   *     {@code TASK_DISPATCH} token
   * @throws IOException if token signing fails
   */
  Credential mintWorkerTokenDispatchToken(String requestId, long ttlMs) throws IOException;
}
