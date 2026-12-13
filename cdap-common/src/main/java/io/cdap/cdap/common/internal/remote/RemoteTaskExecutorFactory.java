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

import io.cdap.common.http.HttpRequestConfig;

/**
 * Injectable factory for creating properly authenticated {@link RemoteTaskExecutor} instances
 * backed by {@link io.cdap.cdap.common.encryption.CredentialCipherService} and
 * {@link io.cdap.cdap.common.security.auth.TaskDelegationTokenIssuer}.
 */
public interface RemoteTaskExecutorFactory {

  /**
   * Creates a {@link RemoteTaskExecutor} for the given worker type using default HTTP timeouts.
   *
   * @param workerType target worker pool type
   * @return configured {@link RemoteTaskExecutor}
   */
  RemoteTaskExecutor create(RemoteTaskExecutor.Type workerType);

  /**
   * Creates a {@link RemoteTaskExecutor} for the given worker type and HTTP request configuration.
   *
   * @param workerType target worker pool type
   * @param httpRequestConfig HTTP timeout and SSL verification settings
   * @return configured {@link RemoteTaskExecutor}
   */
  RemoteTaskExecutor create(RemoteTaskExecutor.Type workerType,
      HttpRequestConfig httpRequestConfig);
}
