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

import com.google.inject.Inject;
import com.google.inject.name.Named;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.http.DefaultCallerIdentityAccessor;
import io.cdap.cdap.common.http.DefaultHttpRequestConfig;
import io.cdap.cdap.common.security.auth.CallerIdentityAccessor;
import io.cdap.cdap.common.security.auth.TaskDelegationTokenIssuer;
import io.cdap.common.http.HttpRequestConfig;
import java.util.Objects;
import javax.annotation.Nullable;

/**
 * Default Guice-backed {@link RemoteTaskExecutorFactory} wiring {@link CredentialCipherService},
 * optional {@link TaskDelegationTokenIssuer}, and {@code SYSTEM} authentication for
 * {@link RemoteTaskExecutor.Type#SYSTEM_WORKER}.
 */
public final class DefaultRemoteTaskExecutorFactory implements RemoteTaskExecutorFactory {

  private final CConfiguration cConf;
  private final MetricsCollectionService metricsCollectionService;
  private final RemoteClientFactory remoteClientFactory;
  private final CredentialCipherService cipherService;
  @Nullable
  private volatile TaskDelegationTokenIssuer taskDelegationTokenIssuer;
  @Nullable
  private volatile InternalAuthenticator systemAuthenticator;
  private volatile CallerIdentityAccessor callerIdentityAccessor =
      new DefaultCallerIdentityAccessor();

  /**
   * Creates a {@link DefaultRemoteTaskExecutorFactory}.
   *
   * @param cConf cluster configuration
   * @param metricsCollectionService metrics collection service
   * @param remoteClientFactory remote client factory
   * @param cipherService unified credential AEAD service
   */
  @Inject
  public DefaultRemoteTaskExecutorFactory(CConfiguration cConf,
      MetricsCollectionService metricsCollectionService,
      RemoteClientFactory remoteClientFactory,
      CredentialCipherService cipherService) {
    this.cConf = Objects.requireNonNull(cConf, "cConf");
    this.metricsCollectionService = Objects.requireNonNull(metricsCollectionService,
        "metricsCollectionService");
    this.remoteClientFactory = Objects.requireNonNull(remoteClientFactory, "remoteClientFactory");
    this.cipherService = Objects.requireNonNull(cipherService, "cipherService");
  }

  /**
   * Optionally injects {@link TaskDelegationTokenIssuer} when available in the injector.
   *
   * @param taskDelegationTokenIssuer issuer for short-lived read-only delegation tokens
   */
  @Inject(optional = true)
  public void setTaskDelegationTokenIssuer(
      @Nullable TaskDelegationTokenIssuer taskDelegationTokenIssuer) {
    this.taskDelegationTokenIssuer = taskDelegationTokenIssuer;
  }

  /**
   * Optionally injects the {@code SYSTEM} {@link InternalAuthenticator} for
   * {@link RemoteTaskExecutor.Type#SYSTEM_WORKER} calls.
   *
   * @param systemAuthenticator control-plane system authenticator
   */
  @Inject(optional = true)
  public void setSystemAuthenticator(
      @Named(Constants.Security.Authentication.SYSTEM_INTERNAL_AUTHENTICATOR)
      @Nullable InternalAuthenticator systemAuthenticator) {
    this.systemAuthenticator = systemAuthenticator;
  }

  /**
   * Optionally injects {@link CallerIdentityAccessor} for verifying HTTP request-thread caller
   * tiers before minting {@code TASK_DELEGATION} credentials.
   *
   * @param callerIdentityAccessor request-thread caller identity accessor
   */
  @Inject(optional = true)
  public void setCallerIdentityAccessor(@Nullable CallerIdentityAccessor callerIdentityAccessor) {
    if (callerIdentityAccessor != null) {
      this.callerIdentityAccessor = callerIdentityAccessor;
    }
  }

  @Override
  public RemoteTaskExecutor create(RemoteTaskExecutor.Type workerType) {
    return create(workerType, new DefaultHttpRequestConfig(false));
  }

  @Override
  public RemoteTaskExecutor create(RemoteTaskExecutor.Type workerType,
      HttpRequestConfig httpRequestConfig) {
    return new RemoteTaskExecutor(cConf, metricsCollectionService, remoteClientFactory,
        workerType, httpRequestConfig, cipherService, taskDelegationTokenIssuer,
        systemAuthenticator, callerIdentityAccessor);
  }
}
