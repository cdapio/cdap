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

import com.google.inject.Guice;
import com.google.inject.Injector;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.discovery.URIScheme;
import io.cdap.cdap.common.guice.preview.PreviewDiscoveryRuntimeModule;
import io.cdap.cdap.common.http.DefaultHttpRequestConfig;
import io.cdap.cdap.common.service.ServiceDiscoverable;
import io.cdap.cdap.proto.ProgramType;
import java.net.InetSocketAddress;
import java.net.URL;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import org.apache.twill.discovery.Discoverable;
import org.apache.twill.discovery.DiscoveryService;
import org.apache.twill.discovery.DiscoveryServiceClient;
import org.apache.twill.discovery.InMemoryDiscoveryService;
import org.junit.Assert;
import org.junit.Test;

/**
 * Unit tests for {@link RemoteClientFactory} direct-service internal-router bypass and
 * {@link PreviewDiscoveryRuntimeModule} local-only service isolation.
 */
public class RemoteClientFactoryTest {

  @Test
  public void testDirectServicesBypassInternalRouterWhileOtherServicesRouteThroughIt() {
    InMemoryDiscoveryService discovery = new InMemoryDiscoveryService();
    discovery.register(URIScheme.HTTP.createDiscoverable(
        Constants.Service.INTERNAL_ROUTER, new InetSocketAddress("127.0.0.1", 11099)));
    discovery.register(URIScheme.HTTP.createDiscoverable(
        Constants.Service.DATASET_MANAGER, new InetSocketAddress("127.0.0.1", 11081)));
    discovery.register(URIScheme.HTTP.createDiscoverable(
        Constants.Service.DATASET_EXECUTOR, new InetSocketAddress("127.0.0.1", 11082)));
    discovery.register(URIScheme.HTTP.createDiscoverable(
        Constants.Service.APP_FABRIC_HTTP, new InetSocketAddress("127.0.0.1", 11083)));

    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.InternalRouter.SERVER_ENABLED, true);
    cConf.setBoolean(Constants.InternalRouter.CLIENT_ENABLED, true);

    Set<String> mutableDirectServices = new HashSet<>(Arrays.asList(
        Constants.Service.DATASET_MANAGER,
        Constants.Service.DATASET_EXECUTOR));
    RemoteClientFactory factory = new RemoteClientFactory(
        discovery, new NoOpInternalAuthenticator(), new NoOpRemoteAuthenticator(),
        cConf, mutableDirectServices);
    // Mutating the caller's set after construction must not affect factory routing.
    mutableDirectServices.clear();
    mutableDirectServices.add(Constants.Service.APP_FABRIC_HTTP);

    URL datasetUrl = factory.createRemoteClient(
        Constants.Service.DATASET_MANAGER, new DefaultHttpRequestConfig(false),
        Constants.Gateway.API_VERSION_3).resolve("namespaces/default/data/datasets/ds1");
    Assert.assertEquals(11081, datasetUrl.getPort());
    Assert.assertEquals("/v3/namespaces/default/data/datasets/ds1", datasetUrl.getPath());

    URL executorUrl = factory.createRemoteClient(
        Constants.Service.DATASET_EXECUTOR, new DefaultHttpRequestConfig(false),
        Constants.Gateway.API_VERSION_3, new NoOpInternalAuthenticator())
        .resolve("namespaces/default/data/datasets/ds1/admin/create");
    Assert.assertEquals(11082, executorUrl.getPort());
    Assert.assertEquals("/v3/namespaces/default/data/datasets/ds1/admin/create",
        executorUrl.getPath());

    URL appFabricUrl = factory.createRemoteClient(
        Constants.Service.APP_FABRIC_HTTP, new DefaultHttpRequestConfig(false),
        Constants.Gateway.API_VERSION_3).resolve("namespaces/default/apps");
    Assert.assertEquals(11099, appFabricUrl.getPort());
    Assert.assertEquals("/v3Internal/router/services/appfabric/v3/namespaces/default/apps",
        appFabricUrl.getPath());

    String studioService = ServiceDiscoverable.getName(
        "system", "pipeline", ProgramType.SERVICE, "studio");
    URL studioUrl = factory.createRemoteClient(
        studioService, new DefaultHttpRequestConfig(false), "/methods/v1")
        .resolve("contexts/default/connections");
    Assert.assertEquals(11099, studioUrl.getPort());
    Assert.assertEquals(
        "/v3Internal/router/services/" + studioService
            + "/methods/v1/contexts/default/connections",
        studioUrl.getPath());
  }

  @Test
  public void testDirectServicesConstructorStillValidatesInternalRouterServerEnabled() {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.InternalRouter.CLIENT_ENABLED, true);
    cConf.setBoolean(Constants.InternalRouter.SERVER_ENABLED, false);

    try {
      new RemoteClientFactory(new InMemoryDiscoveryService(), new NoOpInternalAuthenticator(),
          new NoOpRemoteAuthenticator(), cConf,
          Collections.singleton(Constants.Service.DATASET_MANAGER));
      Assert.fail("Expected IllegalStateException when internal router server is disabled");
    } catch (IllegalStateException expected) {
      // expected
    }
  }

  @Test
  public void testDirectServicesRejectsNullOrEmptyServiceName() {
    Set<String> invalidServices = new HashSet<>(Collections.singletonList(""));
    try {
      new RemoteClientFactory(new InMemoryDiscoveryService(), new NoOpInternalAuthenticator(),
          new NoOpRemoteAuthenticator(), "", true, invalidServices);
      Assert.fail("Expected IllegalArgumentException for empty direct service name");
    } catch (IllegalArgumentException expected) {
      // expected
    }
  }

  @Test
  public void testPreviewDiscoveryLocalOnlyServicesNeverFallBackToActualDiscovery() {
    InMemoryDiscoveryService actualDiscovery = new InMemoryDiscoveryService();
    actualDiscovery.register(URIScheme.HTTP.createDiscoverable(
        Constants.Service.DATASET_MANAGER, new InetSocketAddress("127.0.0.1", 12001)));
    actualDiscovery.register(URIScheme.HTTP.createDiscoverable(
        Constants.Service.DATASET_EXECUTOR, new InetSocketAddress("127.0.0.1", 12002)));
    actualDiscovery.register(URIScheme.HTTP.createDiscoverable(
        Constants.Service.INTERNAL_ROUTER, new InetSocketAddress("127.0.0.1", 12099)));

    Set<String> localOnly = new HashSet<>(Arrays.asList(
        Constants.Service.DATASET_MANAGER,
        Constants.Service.DATASET_EXECUTOR));
    Injector injector = Guice.createInjector(
        new PreviewDiscoveryRuntimeModule(actualDiscovery, localOnly));
    DiscoveryService previewDiscovery = injector.getInstance(DiscoveryService.class);
    DiscoveryServiceClient previewDiscoveryClient =
        injector.getInstance(DiscoveryServiceClient.class);

    // Before local registration, local-only services must NOT fall back to actualDiscovery.
    Assert.assertFalse(
        previewDiscoveryClient.discover(Constants.Service.DATASET_MANAGER).iterator().hasNext());
    Assert.assertFalse(
        previewDiscoveryClient.discover(Constants.Service.DATASET_EXECUTOR).iterator().hasNext());

    // Shared services still resolve from actualDiscovery.
    Discoverable router =
        previewDiscoveryClient.discover(Constants.Service.INTERNAL_ROUTER).iterator().next();
    Assert.assertEquals(12099, router.getSocketAddress().getPort());

    // After local registration, local-only services resolve to their local loopback endpoints.
    previewDiscovery.register(URIScheme.HTTP.createDiscoverable(
        Constants.Service.DATASET_MANAGER, new InetSocketAddress("127.0.0.1", 13001)));
    Discoverable localDataset =
        previewDiscoveryClient.discover(Constants.Service.DATASET_MANAGER).iterator().next();
    Assert.assertEquals(13001, localDataset.getSocketAddress().getPort());
  }
}
