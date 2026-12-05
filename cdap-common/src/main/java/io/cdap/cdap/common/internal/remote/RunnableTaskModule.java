/*
 * Copyright © 2021-2023 Cask Data, Inc.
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

import com.google.inject.AbstractModule;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.common.security.auth.FailingWorkerRoleTokenSupplier;
import io.cdap.cdap.common.security.auth.WorkerRoleTokenSupplier;
import javax.annotation.Nullable;
import org.apache.twill.discovery.DiscoveryService;
import org.apache.twill.discovery.DiscoveryServiceClient;

/**
 * Module for Runnable tasks.
 */
public class RunnableTaskModule extends AbstractModule {

  private final DiscoveryService discoveryService;
  private final DiscoveryServiceClient discoveryServiceClient;
  private final MetricsCollectionService metricsCollectionService;
  private final boolean bindRoleTokenSupplier;
  @Nullable
  private final WorkerRoleTokenSupplier workerRoleTokenSupplier;

  /**
   * Creates a {@link RunnableTaskModule} for child task injectors that bind their own
   * {@link WorkerRoleTokenSupplier} via {@code AuthenticationContextModules.getMasterWorkerModule}.
   *
   * @param discoveryService discovery service
   * @param discoveryServiceClient discovery service client
   * @param metricsCollectionService metrics collection service
   */
  public RunnableTaskModule(DiscoveryService discoveryService,
      DiscoveryServiceClient discoveryServiceClient,
      MetricsCollectionService metricsCollectionService) {
    this.discoveryService = discoveryService;
    this.discoveryServiceClient = discoveryServiceClient;
    this.metricsCollectionService = metricsCollectionService;
    this.bindRoleTokenSupplier = false;
    this.workerRoleTokenSupplier = null;
  }

  /**
   * Creates a {@link RunnableTaskModule} for {@link RunnableTaskLauncher}, sharing the parent pod's
   * singleton {@link WorkerRoleTokenSupplier} (or binding {@link FailingWorkerRoleTokenSupplier}
   * when none is present) with constructed task instances.
   *
   * @param discoveryService discovery service
   * @param discoveryServiceClient discovery service client
   * @param metricsCollectionService metrics collection service
   * @param workerRoleTokenSupplier optional singleton worker role token supplier
   */
  public RunnableTaskModule(DiscoveryService discoveryService,
      DiscoveryServiceClient discoveryServiceClient,
      MetricsCollectionService metricsCollectionService,
      @Nullable WorkerRoleTokenSupplier workerRoleTokenSupplier) {
    this.discoveryService = discoveryService;
    this.discoveryServiceClient = discoveryServiceClient;
    this.metricsCollectionService = metricsCollectionService;
    this.bindRoleTokenSupplier = true;
    this.workerRoleTokenSupplier = workerRoleTokenSupplier;
  }

  @Override
  protected void configure() {
    bind(DiscoveryService.class).toInstance(discoveryService);
    bind(DiscoveryServiceClient.class).toInstance(discoveryServiceClient);
    bind(MetricsCollectionService.class).toInstance(metricsCollectionService);
    if (bindRoleTokenSupplier) {
      if (workerRoleTokenSupplier != null) {
        bind(WorkerRoleTokenSupplier.class).toInstance(workerRoleTokenSupplier);
      } else {
        bind(WorkerRoleTokenSupplier.class).to(FailingWorkerRoleTokenSupplier.class);
      }
    }
  }
}
