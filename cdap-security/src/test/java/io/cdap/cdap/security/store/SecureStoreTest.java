/*
 * Copyright © 2016-2019 Cask Data, Inc.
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

package io.cdap.cdap.security.store;


import com.google.common.collect.ImmutableMap;
import com.google.gson.Gson;
import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Scopes;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.api.security.store.SecureStore;
import io.cdap.cdap.api.security.store.SecureStoreInfo;
import io.cdap.cdap.api.security.store.SecureStoreManager;
import io.cdap.cdap.api.security.store.SecureStoreMetadata;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.encryption.AeadCipher;
import io.cdap.cdap.common.encryption.NoOpAeadCipher;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.http.CommonNettyHttpServiceBuilder;
import io.cdap.cdap.common.http.DefaultCallerIdentityAccessor;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.common.namespace.InMemoryNamespaceAdmin;
import io.cdap.cdap.common.namespace.NamespaceAdmin;
import io.cdap.cdap.common.namespace.NamespaceQueryAdmin;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.ChannelAuthenticationMode;
import io.cdap.cdap.common.security.auth.EndpointAuthAnnotationScanner;
import io.cdap.cdap.common.security.auth.EndpointAuthRule;
import io.cdap.cdap.common.security.auth.HandlerKey;
import io.cdap.cdap.common.security.auth.ServiceEndpointAuthPolicy;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.internal.guava.reflect.TypeToken;
import io.cdap.cdap.proto.NamespaceMeta;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.security.SecureKeyCreateRequest;
import io.cdap.cdap.security.auth.context.AuthenticationContextModules;
import io.cdap.cdap.security.auth.context.AuthenticationTestContext;
import io.cdap.cdap.security.auth.verifier.VerifiedPrincipalResolverModule;
import io.cdap.cdap.security.authorization.AuthorizationTestModule;
import io.cdap.cdap.security.guice.SecureStoreServerModule;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.NoOpAccessController;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpRequests;
import io.cdap.common.http.HttpResponse;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.handler.codec.http.DefaultHttpRequest;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpVersion;
import java.lang.reflect.Type;
import java.net.InetSocketAddress;
import java.net.MalformedURLException;
import java.net.URL;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.hadoop.conf.Configuration;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Mockito;

public class SecureStoreTest {

  @ClassRule
  public static final TemporaryFolder TEMP_FOLDER = new TemporaryFolder();

  private static final Gson GSON = new Gson();
  private static final Type LIST_TYPE = new TypeToken<List<SecureStoreMetadata>>() { }.getType();
  private static final String KEY = "key1";
  private static final String DESCRIPTION = "This is Key1";
  private static final String DATA = "Secret1";
  private static final Map<String, String> PROPERTIES = ImmutableMap.of("Prop1", "Val1", "Prop2", "Val2");
  private static final String KEY2 = "key2";
  private static final String DESCRIPTION2 = "This is Key2";
  private static final String DATA2 = "Secret2";
  private static final Map<String, String> PROPERTIES2 = ImmutableMap.of("Prop1", "Val1", "Prop2", "Val2");

  private static NettyHttpService httpServer;

  @BeforeClass
  public static void beforeClass() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, TEMP_FOLDER.newFolder().getAbsolutePath());
    cConf.set(Constants.Security.Store.PROVIDER, "file");

    SConfiguration sConf = SConfiguration.create();
    sConf.set(Constants.Security.Store.FILE_PASSWORD, "secret");

    Injector injector = Guice.createInjector(
      new ConfigModule(cConf, new Configuration(), sConf),
      new SecureStoreServerModule(),
      new AuthorizationTestModule(),
      new VerifiedPrincipalResolverModule(),
      new AuthenticationContextModules().getNoOpModule(),
      new AbstractModule() {
        @Override
        protected void configure() {
          bind(AccessEnforcer.class).to(NoOpAccessController.class);
          bind(NamespaceAdmin.class).to(InMemoryNamespaceAdmin.class).in(Scopes.SINGLETON);
          bind(NamespaceQueryAdmin.class).to(NamespaceAdmin.class);
          bind(MetricsCollectionService.class).to(NoOpMetricsCollectionService.class);
          bind(AeadCipher.class).to(NoOpAeadCipher.class);
        }
      }
    );

    injector.getInstance(NamespaceAdmin.class).create(NamespaceMeta.DEFAULT);


    SecureStoreService secureStoreService = injector.getInstance(SecureStoreService.class);
    SecureStoreService mockService = Mockito.spy(secureStoreService);
    Mockito.doReturn(new SecureStoreInfo(EnumSet.of(SecureStoreInfo.Capability.SECRET_LEASING))).when(mockService)
        .getStoreInfo();
    Mockito.doReturn(true).when(mockService).acquireLease(Mockito.anyString(), Mockito.anyString(), Mockito.anyLong(),
        Mockito.anyString());
    Mockito.doReturn(true).when(mockService).releaseLease(Mockito.anyString(), Mockito.anyString(),
        Mockito.anyString());

    httpServer = new CommonNettyHttpServiceBuilder(injector.getInstance(CConfiguration.class),
        "SecureStore", new NoOpMetricsCollectionService(), ChannelAuthenticationMode.STRICT,
        new ServiceEndpointAuthPolicy(), null, auditLogContexts -> {})
      .setHttpHandlers(Arrays.asList(
          new SecureStoreHandler(mockService, mockService, new DefaultCallerIdentityAccessor()),
          new SecureStoreInternalHandler(mockService, mockService,
              new NoOpAccessController(), new AuthenticationTestContext())))
      .build();

    httpServer.start();
  }

  @AfterClass
  public static void afterClass() throws Exception {
    httpServer.stop();
  }



  @Test
  public void testLeaseAndStoreInfo() throws Exception {
    // getStoreInfo
    HttpResponse response = HttpRequests.execute(HttpRequest.get(getUrl(
      Constants.Gateway.INTERNAL_API_VERSION_3 + "/namespaces/default/securekeys/storeInfo")).build());
    Assert.assertEquals(200, response.getResponseCode());
    SecureStoreInfo info = GSON.fromJson(response.getResponseBodyAsString(), SecureStoreInfo.class);
    Assert.assertNotNull(info);
    Assert.assertTrue(info.getCapabilities().contains(SecureStoreInfo.Capability.SECRET_LEASING));

    // acquireLease
    response = HttpRequests.execute(HttpRequest.post(getUrl(
      Constants.Gateway.INTERNAL_API_VERSION_3
      + "/namespaces/default/securekeys/key1/acquireLease?timeoutMs=1000&leaseHolder=test")).build());
    Assert.assertEquals(200, response.getResponseCode());
    Assert.assertEquals("true", response.getResponseBodyAsString());

    // releaseLease
    response = HttpRequests.execute(HttpRequest.post(getUrl(
      Constants.Gateway.INTERNAL_API_VERSION_3
      + "/namespaces/default/securekeys/key1/releaseLease?leaseHolder=test")).build());
    Assert.assertEquals(200, response.getResponseCode());
    Assert.assertEquals("true", response.getResponseBodyAsString());
  }


  private URL getUrl(String path) throws MalformedURLException {
    if (!path.startsWith("/")) {
      path = "/" + path;
    }
    InetSocketAddress addr = httpServer.getBindAddress();
    return new URL(String.format("http://%s:%d%s", addr.getHostName(), addr.getPort(), path));
  }


  @Test
  public void testCreate() throws Exception {
    SecureKeyCreateRequest secureKeyCreateRequest = new SecureKeyCreateRequest(DESCRIPTION, DATA,
                                                                               PROPERTIES);
    HttpResponse response = create(KEY, secureKeyCreateRequest);
    Assert.assertEquals(200, response.getResponseCode());

    response = get(KEY);
    Assert.assertEquals(200, response.getResponseCode());
    Assert.assertEquals(DATA, response.getResponseBodyAsString());

    response = delete(KEY);
    Assert.assertEquals(200, response.getResponseCode());
  }

  @Test
  public void testCreateWithTTL() throws Exception {
    SecureKeyCreateRequest secureKeyCreateRequest = new SecureKeyCreateRequest(DESCRIPTION, DATA,
                                                                               PROPERTIES, 3600L);
    HttpResponse response = create("key_with_ttl", secureKeyCreateRequest);
    Assert.assertEquals(200, response.getResponseCode());

    response = get("key_with_ttl");
    Assert.assertEquals(200, response.getResponseCode());
    Assert.assertEquals(DATA, response.getResponseBodyAsString());

    response = delete("key_with_ttl");
    Assert.assertEquals(200, response.getResponseCode());
  }

  @Test
  public void testList() throws Exception {
    // Test empty list
    HttpResponse response = list();
    Assert.assertEquals(200, response.getResponseCode());
    List<SecureStoreMetadata> keys = GSON.fromJson(response.getResponseBodyAsString(), LIST_TYPE);
    Assert.assertTrue(keys.isEmpty());

    // One element
    SecureKeyCreateRequest secureKeyCreateRequest = new SecureKeyCreateRequest(DESCRIPTION, DATA, PROPERTIES);
    response = create(KEY, secureKeyCreateRequest);
    Assert.assertEquals(200, response.getResponseCode());
    response = list();
    Assert.assertEquals(200, response.getResponseCode());
    keys = GSON.fromJson(response.getResponseBodyAsString(), LIST_TYPE);
    Assert.assertEquals(1, keys.size());
    Assert.assertEquals(DESCRIPTION, keys.get(0).getDescription());

    // Two elements
    secureKeyCreateRequest = new SecureKeyCreateRequest(DESCRIPTION2, DATA2, PROPERTIES2);
    response = create(KEY2, secureKeyCreateRequest);
    Assert.assertEquals(200, response.getResponseCode());
    response = list();
    Assert.assertEquals(200, response.getResponseCode());
    keys = GSON.fromJson(response.getResponseBodyAsString(), LIST_TYPE);
    Assert.assertEquals(2, keys.size());
    keys.sort(Comparator.comparing(SecureStoreMetadata::getName));
    Assert.assertEquals(DESCRIPTION, keys.get(0).getDescription());
    Assert.assertEquals(DESCRIPTION2, keys.get(1).getDescription());


    // After deleting an element
    response = delete(KEY);
    Assert.assertEquals(200, response.getResponseCode());
    response = list();
    Assert.assertEquals(200, response.getResponseCode());
    keys = GSON.fromJson(response.getResponseBodyAsString(), LIST_TYPE);
    Assert.assertEquals(1, keys.size());
    Assert.assertEquals(DESCRIPTION2, keys.get(0).getDescription());
  }

  @Test
  public void testWorkerAndRuntimeCallersDeniedSystemNamespaceAndTaskDelegationDeniedList()
      throws Exception {
    SecureStore mockStore = Mockito.mock(SecureStore.class);
    SecureStoreManager mockMgr = Mockito.mock(SecureStoreManager.class);
    io.netty.handler.codec.http.HttpRequest req =
        new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/");

    VerifiedCaller[] deniedOnSystem = new VerifiedCaller[] {
        new VerifiedCaller.Builder(CallerTrustTier.RUNTIME, "runtime")
            .setBoundRunId(new NamespaceId("ns1").app("a").spark("s").run("r1")).build(),
        new VerifiedCaller.Builder(CallerTrustTier.TASK_DELEGATION, "task-delegation")
            .setBoundNamespace("ns1").setTaskId("t1").setAllowedSecureKey("k1")
            .setDelegatedViaWorker(WorkerScope.TASK_WORKER).build(),
        new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
            .setBoundNamespace("ns1").setDelegatedViaWorker(WorkerScope.TASK_WORKER).build(),
        new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
            .setBoundNamespace("ns1").setDelegatedViaWorker(WorkerScope.PREVIEW_RUNNER).build()
    };

    for (VerifiedCaller caller : deniedOnSystem) {
      SecureStoreHandler handler = new SecureStoreHandler(mockStore, mockMgr,
          () -> Optional.of(caller));
      try {
        handler.get(req, Mockito.mock(HttpResponder.class), "system", "oauth-secret");
        Assert.fail("Expected UnauthorizedException on system get for " + caller.getTrustTier());
      } catch (UnauthorizedException expected) {
        // expected
      }
      try {
        handler.getMetadata(req, Mockito.mock(HttpResponder.class), "system", "oauth-secret");
        Assert.fail("Expected UnauthorizedException on system getMetadata for "
            + caller.getTrustTier());
      } catch (UnauthorizedException expected) {
        // expected
      }
      try {
        handler.list(req, Mockito.mock(HttpResponder.class), "system");
        Assert.fail("Expected UnauthorizedException on system list for " + caller.getTrustTier());
      } catch (UnauthorizedException expected) {
        // expected
      }
    }

    // Verify @EndpointAuth scanned rule for list excludes TASK_DELEGATION and allowSystemNamespace=false
    ServiceEndpointAuthPolicy policy = new ServiceEndpointAuthPolicy().mergeWithAnnotations(
        new EndpointAuthAnnotationScanner().scanHandlers(Collections.singletonList(
            new SecureStoreHandler(mockStore, mockMgr, new DefaultCallerIdentityAccessor()))));
    EndpointAuthRule listRule = policy.resolve(
        new HandlerKey(SecureStoreHandler.class, "list", "GET"),
        "/v3/namespaces/ns1/securekeys");
    Assert.assertFalse("SecureStoreHandler#list must not set allowSystemNamespace",
        listRule.isAllowSystemNamespace());
    VerifiedCaller taskDelegation = new VerifiedCaller.Builder(
        CallerTrustTier.TASK_DELEGATION, "task-delegation")
        .setBoundNamespace("ns1").setTaskId("t1").setAllowedSecureKey("k1")
        .setDelegatedViaWorker(WorkerScope.TASK_WORKER).build();
    Assert.assertFalse("SecureStoreHandler#list must deny TASK_DELEGATION",
        listRule.isAllowed(taskDelegation));
  }

  public HttpResponse create(String key, SecureKeyCreateRequest keyCreateRequest) throws Exception {
    return HttpRequests.execute(HttpRequest.put(getUrl("/v3/namespaces/default/securekeys/" + key))
                                  .withBody(GSON.toJson(keyCreateRequest)).build());
  }

  public HttpResponse get(String key) throws Exception {
    return HttpRequests.execute(HttpRequest.get(getUrl("/v3/namespaces/default/securekeys/" + key)).build());
  }

  public HttpResponse delete(String key) throws Exception {
    return HttpRequests.execute(HttpRequest.delete(getUrl("/v3/namespaces/default/securekeys/" + key)).build());
  }

  public HttpResponse list() throws Exception {
    return HttpRequests.execute(HttpRequest.get(getUrl("/v3/namespaces/default/securekeys")).build());
  }
}
