/*
 *
 * Copyright © 2016-2021 Cask Data, Inc.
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

package io.cdap.cdap.gateway.router;

import com.google.common.net.InetAddresses;
import com.google.common.util.concurrent.AbstractIdleService;
import com.google.gson.Gson;
import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.name.Names;
import com.google.inject.util.Modules;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.encryption.AeadCipher;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.FakeAeadCipher;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.InMemoryDiscoveryModule;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.internal.guava.reflect.TypeToken;
import io.cdap.cdap.internal.guice.AppFabricTestModule;
import io.cdap.cdap.security.auth.AuthenticationMode;
import io.cdap.cdap.security.auth.TokenValidator;
import io.cdap.cdap.security.auth.UserIdentityExtractor;
import io.cdap.cdap.security.guice.ExternalAuthenticationModule;
import io.cdap.cdap.security.server.GrantAccessToken;
import java.io.IOException;
import java.io.InputStreamReader;
import java.lang.reflect.Type;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.http.HttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.impl.client.DefaultHttpClient;
import org.apache.twill.discovery.DiscoveryService;
import org.apache.twill.discovery.DiscoveryServiceClient;
import org.apache.twill.discovery.InMemoryDiscoveryService;
import org.junit.Assert;
import org.junit.Test;

public class AuthServerAnnounceTest {

  private static final String HOSTNAME = "127.0.0.1";
  private static final int CONNECTION_IDLE_TIMEOUT_SECS = 2;
  private static final DiscoveryService DISCOVERY_SERVICE = new InMemoryDiscoveryService();
  private static final String ANNOUNCE_URLS = "https://vip.cask.co:80,http://vip.cask.co:1000";
  private static final Gson GSON = new Gson();
  private static final Type TYPE = new TypeToken<Map<String, List<String>>>() {
  }.getType();

  @Test
  public void testEmptyAnnounceAddressURLsConfig() throws Exception {
    HttpRouterService routerService = new AuthServerAnnounceTest.HttpRouterService(HOSTNAME,
        DISCOVERY_SERVICE);
    routerService.startUp();
    try {
      Assert.assertEquals(Collections.EMPTY_LIST, getAuthURI(routerService));
    } finally {
      routerService.shutDown();
    }
  }

  @Test
  public void testAnnounceURLsConfig() throws Exception {
    HttpRouterService routerService = new AuthServerAnnounceTest.HttpRouterService(HOSTNAME,
        DISCOVERY_SERVICE);
    routerService.cConf.set(Constants.Security.AUTH_SERVER_ANNOUNCE_URLS, ANNOUNCE_URLS);
    routerService.startUp();
    try {
      List<String> expected = Stream.of(ANNOUNCE_URLS.split(","))
          .map(url -> String.format("%s/%s", url, GrantAccessToken.Paths.GET_TOKEN))
          .collect(Collectors.toList());
      Assert.assertEquals(expected, getAuthURI(routerService));
    } finally {
      routerService.shutDown();
    }
  }

  private List<String> getAuthURI(HttpRouterService routerService)
      throws IOException, URISyntaxException {
    DefaultHttpClient client = new DefaultHttpClient();
    String url = resolveURI("/v3/apps", routerService);
    HttpGet get = new HttpGet(url);
    HttpResponse response = client.execute(get);
    Map<String, List<String>> responseMap =
        GSON.fromJson(new InputStreamReader(response.getEntity().getContent()), TYPE);
    return responseMap.get("auth_uri");
  }

  private String resolveURI(String path, HttpRouterService routerService)
      throws URISyntaxException {
    InetSocketAddress address = routerService.getRouterAddress();
    return new URI(String.format("%s://%s:%d", "http", address.getHostName(),
        address.getPort())).resolve(path).toASCIIString();
  }

  private static class HttpRouterService extends AbstractIdleService {

    private final String hostname;
    private final DiscoveryService discoveryService;
    private CConfiguration cConf = CConfiguration.create();
    private NettyRouter router;

    private HttpRouterService(String hostname, DiscoveryService discoveryService) {
      this.hostname = hostname;
      this.discoveryService = discoveryService;
    }

    @Override
    protected void startUp() throws Exception {
      SConfiguration sConfiguration = SConfiguration.create();
      cConf.set(Constants.Security.Encryption.USER_CREDENTIAL_ENCRYPTION_CIPHER_NAME, "TEST");
      FakeAeadCipher cipher = new FakeAeadCipher();
      cipher.initialize();
      Injector injector = Guice.createInjector(
          Modules.override(
              new ExternalAuthenticationModule(),
              new InMemoryDiscoveryModule(),
              new AppFabricTestModule(cConf)).with(new AbstractModule() {
                @Override
                protected void configure() {
                  bind(AeadCipher.class)
                      .annotatedWith(
                          Names.named(UserCredentialAeadEncryptionModule.USER_CREDENTIAL_ENCRYPTION))
                      .toInstance(cipher);
                }
              }));
      DiscoveryServiceClient discoveryServiceClient = injector
          .getInstance(DiscoveryServiceClient.class);
      CredentialCipherService cipherService = injector.getInstance(CredentialCipherService.class);
      TokenValidator validator = new MissingTokenValidator();
      UserIdentityExtractor userIdentityExtractor = new MockAccessTokenIdentityExtractor(validator);
      cConf.set(Constants.Router.ADDRESS, hostname);
      cConf.setInt(Constants.Router.ROUTER_PORT, 0);
      cConf.setInt(Constants.Router.CONNECTION_TIMEOUT_SECS, CONNECTION_IDLE_TIMEOUT_SECS);
      cConf.setBoolean(Constants.Security.ENABLED, true);
      cConf.setEnum(Constants.Security.Authentication.MODE, AuthenticationMode.MANAGED);

      router =
          new NettyRouter(cConf, sConfiguration, InetAddresses.forString(hostname),
              new RouterServiceLookup(cConf, (DiscoveryServiceClient) discoveryService,
                  new RouterPathLookup()),
              validator, userIdentityExtractor, discoveryServiceClient, cipherService, null, null);
      Services.startAndWait(router);
    }

    @Override
    protected void shutDown() {
      Services.stopAndWait(router);
    }

    InetSocketAddress getRouterAddress() {
      return router.getBoundAddress().orElseThrow(IllegalArgumentException::new);
    }
  }

}
