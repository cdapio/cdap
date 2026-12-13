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

import com.google.inject.Inject;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.proto.security.Credential;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import javax.annotation.Nullable;

/**
 * Lazily supplies {@code X-CDAP-Worker-Client-Token} headers carrying short-lived,
 * token-endpoint-scoped ({@code op:token}) {@code TASK_DISPATCH} caller-attestation tokens for
 * system-service requests to the TaskWorker {@code /v3Internal/worker/token} endpoint.
 *
 * <p>Tokens are minted lazily on each {@link #get()} invocation so extensions initialized before
 * {@code TokenManager} starts can refresh credentials once startup completes, and so hourly OAuth
 * token refreshes always present a fresh, unexpired dispatch token.
 */
public final class TaskWorkerClientAuthHeaders implements Supplier<Map<String, String>> {

  private static final long MAX_TASK_DISPATCH_TTL_MS = TimeUnit.MINUTES.toMillis(15);

  private final boolean internalAuthEnabled;
  private final long tokenTtlMs;
  @Nullable
  private volatile TaskDelegationTokenIssuer taskDelegationTokenIssuer;

  /**
   * Creates a {@link TaskWorkerClientAuthHeaders} backed by {@code cConf}.
   *
   * @param cConf cluster configuration
   */
  @Inject
  public TaskWorkerClientAuthHeaders(CConfiguration cConf) {
    Objects.requireNonNull(cConf, "cConf");
    this.internalAuthEnabled = cConf.getBoolean(Constants.Security.INTERNAL_AUTH_ENABLED);
    long configuredTtl = cConf.getLong(
        Constants.Security.Authentication.TASK_DISPATCH_TOKEN_TTL_MS,
        Constants.Security.Authentication.DEFAULT_TASK_DISPATCH_TOKEN_TTL_MS);
    if (configuredTtl <= 0L || configuredTtl > MAX_TASK_DISPATCH_TTL_MS) {
      throw new IllegalArgumentException(
          Constants.Security.Authentication.TASK_DISPATCH_TOKEN_TTL_MS
              + " must be in (0, " + MAX_TASK_DISPATCH_TTL_MS + "] ms: " + configuredTtl);
    }
    this.tokenTtlMs = configuredTtl;
  }

  /**
   * Optionally injects {@link TaskDelegationTokenIssuer} when available in the current Guice
   * injector (present on master/system services, absent on secret-less worker containers).
   *
   * @param taskDelegationTokenIssuer issuer for short-lived {@code TASK_DISPATCH} tokens
   */
  @Inject(optional = true)
  public void setTaskDelegationTokenIssuer(
      @Nullable TaskDelegationTokenIssuer taskDelegationTokenIssuer) {
    this.taskDelegationTokenIssuer = taskDelegationTokenIssuer;
  }

  /**
   * Returns {@code true} if this process can supply authentication headers for TaskWorker token
   * requests (either internal authentication is disabled or a {@link TaskDelegationTokenIssuer} is
   * bound).
   *
   * @return {@code true} when TaskWorker token calls are supported in this process
   */
  public boolean isAvailable() {
    return !internalAuthEnabled || taskDelegationTokenIssuer != null;
  }

  @Override
  public Map<String, String> get() {
    if (!internalAuthEnabled) {
      return Collections.emptyMap();
    }
    TaskDelegationTokenIssuer issuer = this.taskDelegationTokenIssuer;
    if (issuer == null) {
      throw new IllegalStateException(
          "TaskDelegationTokenIssuer is required to request tokens from TaskWorker "
              + "when internal authentication is enabled");
    }
    try {
      Credential dispatchCred = issuer.mintWorkerTokenDispatchToken(
          "worker-token-" + UUID.randomUUID(), tokenTtlMs);
      String headerValue = dispatchCred.getType().getQualifiedName() + " "
          + dispatchCred.getValue();
      return Collections.singletonMap(Constants.Security.Headers.WORKER_CLIENT_TOKEN, headerValue);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to mint TaskWorker client authentication token", e);
    }
  }
}
