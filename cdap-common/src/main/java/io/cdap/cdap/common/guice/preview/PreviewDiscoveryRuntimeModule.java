/*
 * Copyright © 2016 Cask Data, Inc.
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
package io.cdap.cdap.common.guice.preview;

import com.google.inject.AbstractModule;
import com.google.inject.Scopes;
import com.google.inject.TypeLiteral;
import com.google.inject.name.Names;
import io.cdap.cdap.common.discovery.preview.PreviewDiscoveryService;
import java.util.Collections;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import org.apache.twill.discovery.DiscoveryService;
import org.apache.twill.discovery.DiscoveryServiceClient;

/**
 * Provides Guice bindings for DiscoveryService and DiscoveryServiceClient for preview mode.
 */
public class PreviewDiscoveryRuntimeModule extends AbstractModule {

  public static final String ACTUAL_DISCOVERY_CLIENT = "actualDiscoveryClient";
  public static final String LOCAL_ONLY_SERVICES = "previewLocalOnlyServices";

  private final DiscoveryServiceClient actualDiscoveryClient;
  private final Set<String> localOnlyServices;

  /**
   * Creates a {@link PreviewDiscoveryRuntimeModule} delegating non-local lookups to
   * {@code actualDiscoveryClient}.
   *
   * @param actualDiscoveryClient shared discovery client for non-local services
   */
  public PreviewDiscoveryRuntimeModule(DiscoveryServiceClient actualDiscoveryClient) {
    this(actualDiscoveryClient, Collections.emptySet());
  }

  /**
   * Creates a {@link PreviewDiscoveryRuntimeModule} pinning {@code localOnlyServices} strictly to
   * the in-memory preview discovery service so they never fall back to
   * {@code actualDiscoveryClient}.
   *
   * @param actualDiscoveryClient shared discovery client for non-local services
   * @param localOnlyServices service names always resolved via the in-memory preview discovery
   */
  public PreviewDiscoveryRuntimeModule(DiscoveryServiceClient actualDiscoveryClient,
      Set<String> localOnlyServices) {
    this.actualDiscoveryClient = actualDiscoveryClient;
    Objects.requireNonNull(localOnlyServices, "localOnlyServices must not be null");
    Set<String> copied = new HashSet<>(localOnlyServices.size());
    for (String service : localOnlyServices) {
      if (service == null || service.isEmpty()) {
        throw new IllegalArgumentException(
            "localOnlyServices must not contain null or empty service names");
      }
      copied.add(service);
    }
    this.localOnlyServices = copied.isEmpty()
        ? Collections.emptySet()
        : Collections.unmodifiableSet(copied);
  }

  @Override
  protected void configure() {
    bind(DiscoveryServiceClient.class).annotatedWith(
        Names.named(ACTUAL_DISCOVERY_CLIENT)).toInstance(actualDiscoveryClient);
    bind(new TypeLiteral<Set<String>>() {
    }).annotatedWith(Names.named(LOCAL_ONLY_SERVICES)).toInstance(localOnlyServices);
    bind(DiscoveryService.class).to(PreviewDiscoveryService.class);
    bind(DiscoveryServiceClient.class).to(PreviewDiscoveryService.class);
    bind(PreviewDiscoveryService.class).in(Scopes.SINGLETON);
  }
}
