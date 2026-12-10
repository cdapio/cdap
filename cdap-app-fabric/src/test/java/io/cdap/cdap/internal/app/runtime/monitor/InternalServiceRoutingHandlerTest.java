/*
 * Copyright © 2023 Cask Data, Inc.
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

package io.cdap.cdap.internal.app.runtime.monitor;

import com.google.common.base.Strings;
import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.ProvisionException;
import com.google.inject.name.Names;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.Constants.InternalRouter;
import io.cdap.cdap.common.conf.Constants.Security.Encryption;
import io.cdap.cdap.common.conf.Constants.Service;
import io.cdap.cdap.common.discovery.URIScheme;
import io.cdap.cdap.common.encryption.AeadCipher;
import io.cdap.cdap.common.encryption.guice.LazyDelegateAeadCipher;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.InMemoryDiscoveryModule;
import io.cdap.cdap.common.guice.LocalLocationModule;
import io.cdap.cdap.common.guice.NoOpAuditLogModule;
import io.cdap.cdap.common.http.CommonNettyHttpServiceFactory;
import io.cdap.cdap.common.http.DefaultHttpRequestConfig;
import io.cdap.cdap.common.internal.remote.InternalAuthenticator;
import io.cdap.cdap.common.internal.remote.NoOpInternalAuthenticator;
import io.cdap.cdap.common.internal.remote.NoOpRemoteAuthenticator;
import io.cdap.cdap.common.internal.remote.RemoteClient;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.gateway.handlers.PingHandler;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Credential.CredentialType;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.authenticator.RemoteAuthenticator;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.cdap.security.spi.encryption.AeadCipherContext;
import io.cdap.cdap.security.spi.encryption.AeadCipherCryptor;
import io.cdap.cdap.security.spi.encryption.CipherException;
import io.cdap.common.http.HttpMethod;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpResponse;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import javax.ws.rs.GET;
import javax.ws.rs.Path;
import org.apache.twill.common.Cancellable;
import org.apache.twill.discovery.DiscoveryService;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Unit tests for the {@link InternalServiceRoutingHandler}.
 */
public class InternalServiceRoutingHandlerTest {

  @ClassRule
  public static final TemporaryFolder TEMP_FOLDER = new TemporaryFolder();

  private static final String MOCK_SERVICE = "mock";

  private Injector injector;
  private InternalRouterService internalRouterService;
  private NettyHttpService mockService;
  private Cancellable mockServiceCancellable;
  private CConfiguration cConf;

  @Before
  public void beforeTest() throws Exception {
    cConf = CConfiguration.create();
    cConf.set(Constants.CFG_LOCAL_DATA_DIR,
        TEMP_FOLDER.newFolder().getAbsolutePath());

    injector = Guice.createInjector(
        new ConfigModule(cConf),
        new LocalLocationModule(),
        new InMemoryDiscoveryModule(),
        new NoOpAuditLogModule(),
        new UserCredentialAeadEncryptionModule(),
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(MetricsCollectionService.class).to(
                NoOpMetricsCollectionService.class);
            bind(InternalAuthenticator.class).to(
                NoOpInternalAuthenticator.class);
            bind(RemoteAuthenticator.class).to(NoOpRemoteAuthenticator.class);
          }
        }
    );

    internalRouterService = injector.getInstance(InternalRouterService.class);
    Services.startAndWait(internalRouterService);

    mockService = NettyHttpService.builder(MOCK_SERVICE)
        .setHost(InetAddress.getLocalHost().getCanonicalHostName())
        .setHttpHandlers(new PingHandler(), new MockServiceHandler())
        .build();

    mockService.start();
    mockServiceCancellable = injector.getInstance(DiscoveryService.class)
        .register(URIScheme.createDiscoverable(MOCK_SERVICE, mockService));
  }

  @After
  public void afterTest() throws Exception {
    mockServiceCancellable.cancel();
    mockService.stop();
    Services.stopAndWait(internalRouterService);
  }

  @Test
  public void testGetAndDelete() throws IOException, UnauthorizedException {
    RemoteClient remoteClient = injector.getInstance(RemoteClientFactory.class)
        .createRemoteClient(
            Constants.Service.INTERNAL_ROUTER,
            DefaultHttpRequestConfig.DEFAULT,
            Constants.Gateway.INTERNAL_API_VERSION_3 + "/router");

    for (HttpMethod method : EnumSet.of(HttpMethod.GET, HttpMethod.DELETE)) {
      for (int status : Arrays.asList(200, 400, 404, 501)) {
        HttpRequest request = remoteClient.requestBuilder(method,
                String.format("services/%s/mock/%s/%d",
                    MOCK_SERVICE, method.name().toLowerCase(), status))
            .build();

        HttpResponse response = remoteClient.execute(request);
        Assert.assertEquals(status, response.getResponseCode());
      }
    }
  }

  @Test
  public void testPutAndPost() throws IOException, UnauthorizedException {
    RemoteClient remoteClient = injector.getInstance(RemoteClientFactory.class)
        .createRemoteClient(
            Service.INTERNAL_ROUTER,
            DefaultHttpRequestConfig.DEFAULT,
            Constants.Gateway.INTERNAL_API_VERSION_3 + "/router");
    String largeContent = Strings.repeat("Testing", 32768);

    for (String content : Arrays.asList("", "Small content", largeContent)) {
      for (HttpMethod method : EnumSet.of(HttpMethod.PUT, HttpMethod.POST)) {
        for (int status : Arrays.asList(200, 400, 404, 501)) {
          HttpRequest request =
              remoteClient.requestBuilder(method,
                      String.format("services/%s/mock/%s/%d",
                          MOCK_SERVICE, method.name().toLowerCase(), status))
                  .withBody(content)
                  .build();

          HttpResponse response = remoteClient.execute(request);
          Assert.assertEquals(status, response.getResponseCode());
          Assert.assertEquals(content, response.getResponseBodyAsString(
              StandardCharsets.UTF_8));
        }
      }
    }
  }

  @Test
  public void testProxyClientCreation() throws IOException {
    // Enable routing through the internal router in cConf.
    cConf.setBoolean(InternalRouter.CLIENT_ENABLED, true);
    cConf.setBoolean(InternalRouter.SERVER_ENABLED, true);

    HttpMethod method = HttpMethod.GET;
    int status = 200;
    RemoteClient remoteClient = injector.getInstance(RemoteClientFactory.class)
        .createRemoteClient(MOCK_SERVICE,
            DefaultHttpRequestConfig.DEFAULT, "");
    HttpRequest request = remoteClient.requestBuilder(method,
            String.format("mock/%s/%d", method.name().toLowerCase(), status))
        .build();

    // Find the actual URL that will be used to send requests.
    URL url = remoteClient.resolve("mock");
    HttpResponse response = remoteClient.execute(request);

    Assert.assertEquals(url.getPath(), "/v3Internal/router/services/mock/mock");
    Assert.assertEquals(status, response.getResponseCode());
  }

  @Test(expected = ProvisionException.class)
  public void testServerDisabled() throws IOException, UnauthorizedException {
    // Enable routing through the internal router in cConf.
    cConf.setBoolean(InternalRouter.CLIENT_ENABLED, true);
    // Disable the server.
    cConf.setBoolean(InternalRouter.SERVER_ENABLED, false);

    injector.getInstance(RemoteClientFactory.class)
        .createRemoteClient(MOCK_SERVICE,
            DefaultHttpRequestConfig.DEFAULT, "");
  }


  @Test
  public void testUrlEncodedGetQueryParam()
      throws IOException, UnauthorizedException {
    RemoteClient remoteClient = injector.getInstance(RemoteClientFactory.class)
        .createRemoteClient(
            Constants.Service.INTERNAL_ROUTER,
            DefaultHttpRequestConfig.DEFAULT,
            Constants.Gateway.INTERNAL_API_VERSION_3 + "/router");
    // We add a %20d at the end of the URL to ensure it that the router
    // handles URL encoded string correctly.
    HttpMethod method = HttpMethod.GET;
    HttpRequest request = remoteClient.requestBuilder(method,
            String.format("services/%s/mock/%s/%d", MOCK_SERVICE,
                method.name().toLowerCase(), 200) + "?queryParam=abc%20d")
        .build();

    HttpResponse response = remoteClient.execute(request);
    Assert.assertTrue(response.getResponseBodyAsString().contains("abc d"));
  }

  @Test
  public void testWorkerEncryptedCredentialDelegation() throws Exception {
    CConfiguration secureConf = CConfiguration.create();
    secureConf.set(Constants.CFG_LOCAL_DATA_DIR, TEMP_FOLDER.newFolder().getAbsolutePath());
    secureConf.setBoolean(Constants.Security.ENABLED, true);
    secureConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    secureConf.setBoolean(InternalRouter.CLIENT_ENABLED, true);
    secureConf.setBoolean(InternalRouter.SERVER_ENABLED, true);
    secureConf.setInt(InternalRouter.BIND_PORT, 0);

    AeadCipher workerCipher = new LazyDelegateAeadCipher(
        new TaggingAeadCipherCryptor(), Collections.emptyMap(), Collections.emptyMap()) { };

    Injector secureInjector = Guice.createInjector(
        new ConfigModule(secureConf),
        new LocalLocationModule(),
        new InMemoryDiscoveryModule(),
        new NoOpAuditLogModule(),
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(MetricsCollectionService.class).to(NoOpMetricsCollectionService.class);
            bind(InternalAuthenticator.class).to(NoOpInternalAuthenticator.class);
            bind(RemoteAuthenticator.class).to(NoOpRemoteAuthenticator.class);
            bind(AeadCipher.class)
                .annotatedWith(Names.named(UserCredentialAeadEncryptionModule.USER_CREDENTIAL_ENCRYPTION))
                .toInstance(workerCipher);
          }
        }
    );

    InternalRouterService secureRouter = secureInjector.getInstance(InternalRouterService.class);
    Services.startAndWait(secureRouter);

    NettyHttpService downstreamAppFabric = secureInjector
        .getInstance(CommonNettyHttpServiceFactory.class)
        .builder(Service.APP_FABRIC_HTTP)
        .setHost(InetAddress.getLocalHost().getCanonicalHostName())
        .setHttpHandlers(new WorkerCredentialEchoHandler())
        .build();
    downstreamAppFabric.start();
    Cancellable downstreamCancellable = secureInjector.getInstance(DiscoveryService.class)
        .register(URIScheme.createDiscoverable(Service.APP_FABRIC_HTTP, downstreamAppFabric));

    try {
      RemoteClient client = secureInjector.getInstance(RemoteClientFactory.class)
          .createRemoteClient(Service.APP_FABRIC_HTTP, DefaultHttpRequestConfig.DEFAULT, "");

      final String rawToken = "user-secret-token";
      final String taskWorkerToken = workerCipher.encryptToBase64(
          rawToken.getBytes(StandardCharsets.UTF_8),
          Encryption.TASK_WORKER_ENCRYPTION_ASSOCIATED_DATA.getBytes(StandardCharsets.UTF_8));
      final String previewRunnerToken = workerCipher.encryptToBase64(
          rawToken.getBytes(StandardCharsets.UTF_8),
          Encryption.PREVIEW_RUNNER_ENCRYPTION_ASSOCIATED_DATA.getBytes(StandardCharsets.UTF_8));

      final String artifactDownloadPath =
          "v3Internal/namespaces/default/artifacts/cdap-data-pipeline/versions/"
              + "6.12.0-SNAPSHOT/download?scope=SYSTEM";
      final String secureKeyPath = "v3/namespaces/default/securekeys/my-key";
      final String artifactVersionsPath = "v3Internal/namespaces/system/artifacts/cdap-data-pipeline/versions";
      final String nonExemptAppsPath = "v3/namespaces/default/apps";

      // Verify requests route through InternalRouterService.
      Assert.assertEquals(
          "/v3Internal/router/services/appfabric/" + artifactDownloadPath,
          client.resolve(artifactDownloadPath).getFile());

      // TASK_WORKER: ANY_WORKER and TASK_WORKER-only endpoints succeed with decrypted credential.
      HttpResponse response = executeWithCredential(client, artifactDownloadPath, taskWorkerToken);
      Assert.assertEquals(HttpURLConnection.HTTP_OK, response.getResponseCode());
      Assert.assertEquals(rawToken, response.getResponseBodyAsString(StandardCharsets.UTF_8));

      response = executeWithCredential(client, secureKeyPath, taskWorkerToken);
      Assert.assertEquals(HttpURLConnection.HTTP_OK, response.getResponseCode());
      Assert.assertEquals(rawToken, response.getResponseBodyAsString(StandardCharsets.UTF_8));

      // TASK_WORKER: PREVIEW_RUNNER-only and non-exempt endpoints are still rejected downstream.
      response = executeWithCredential(client, artifactVersionsPath, taskWorkerToken);
      Assert.assertEquals(HttpURLConnection.HTTP_UNAUTHORIZED, response.getResponseCode());

      response = executeWithCredential(client, nonExemptAppsPath, taskWorkerToken);
      Assert.assertEquals(HttpURLConnection.HTTP_UNAUTHORIZED, response.getResponseCode());

      // PREVIEW_RUNNER: ANY_WORKER and PREVIEW_RUNNER-only endpoints succeed with decrypted credential.
      response = executeWithCredential(client, artifactDownloadPath, previewRunnerToken);
      Assert.assertEquals(HttpURLConnection.HTTP_OK, response.getResponseCode());
      Assert.assertEquals(rawToken, response.getResponseBodyAsString(StandardCharsets.UTF_8));

      response = executeWithCredential(client, artifactVersionsPath, previewRunnerToken);
      Assert.assertEquals(HttpURLConnection.HTTP_OK, response.getResponseCode());
      Assert.assertEquals(rawToken, response.getResponseBodyAsString(StandardCharsets.UTF_8));

      // PREVIEW_RUNNER: TASK_WORKER-only and non-exempt endpoints are still rejected downstream.
      response = executeWithCredential(client, secureKeyPath, previewRunnerToken);
      Assert.assertEquals(HttpURLConnection.HTTP_UNAUTHORIZED, response.getResponseCode());

      response = executeWithCredential(client, nonExemptAppsPath, previewRunnerToken);
      Assert.assertEquals(HttpURLConnection.HTTP_UNAUTHORIZED, response.getResponseCode());

      // Unencrypted non-worker credential continues to pass through to non-exempt endpoints.
      response = executeWithCredential(client, nonExemptAppsPath, rawToken);
      Assert.assertEquals(HttpURLConnection.HTTP_OK, response.getResponseCode());
      Assert.assertEquals(rawToken, response.getResponseBodyAsString(StandardCharsets.UTF_8));
    } finally {
      downstreamCancellable.cancel();
      downstreamAppFabric.stop();
      Services.stopAndWait(secureRouter);
    }
  }

  private HttpResponse executeWithCredential(RemoteClient client, String path,
      String credentialValue) throws IOException {
    HttpRequest request = client.requestBuilder(HttpMethod.GET, path)
        .addHeader(Constants.Security.Headers.USER_ID, "test-user")
        .addHeader(Constants.Security.Headers.RUNTIME_TOKEN,
            CredentialType.INTERNAL.getQualifiedName() + " " + credentialValue)
        .build();
    return client.execute(request);
  }

  /**
   * Downstream handler exposing endpoints with different {@link io.cdap.cdap.common.encryption.WorkerDecryptionScope}
   * exemptions and echoing the decrypted credential from {@link SecurityRequestContext}.
   */
  public static final class WorkerCredentialEchoHandler extends AbstractHttpHandler {

    @GET
    @Path("/v3Internal/namespaces/{namespace-id}/artifacts/{artifact-name}/versions/{artifact-version}/download")
    public void downloadArtifact(io.netty.handler.codec.http.HttpRequest request, HttpResponder responder) {
      echoCredential(responder);
    }

    @GET
    @Path("/v3/namespaces/{namespace-id}/securekeys/{key-name}")
    public void getSecureKey(io.netty.handler.codec.http.HttpRequest request, HttpResponder responder) {
      echoCredential(responder);
    }

    @GET
    @Path("/v3Internal/namespaces/{namespace-id}/artifacts/{artifact-name}/versions")
    public void listArtifactVersions(io.netty.handler.codec.http.HttpRequest request, HttpResponder responder) {
      echoCredential(responder);
    }

    @GET
    @Path("/v3/namespaces/{namespace-id}/apps")
    public void listApps(io.netty.handler.codec.http.HttpRequest request, HttpResponder responder) {
      echoCredential(responder);
    }

    private void echoCredential(HttpResponder responder) {
      Credential credential = SecurityRequestContext.getUserCredential();
      responder.sendString(HttpResponseStatus.OK, credential == null ? "" : credential.getValue());
    }
  }

  /**
   * Deterministic test {@link AeadCipherCryptor} that tags ciphertexts with their associated data.
   */
  private static final class TaggingAeadCipherCryptor implements AeadCipherCryptor {

    private static final String DELIMITER = "|";

    @Override
    public String getName() {
      return "tagging-test-cipher";
    }

    @Override
    public void initialize(AeadCipherContext context) {
      // no-op
    }

    @Override
    public byte[] encrypt(byte[] plainData, byte[] associatedData) {
      String ad = new String(associatedData, StandardCharsets.UTF_8);
      String plain = new String(plainData, StandardCharsets.UTF_8);
      return (ad + DELIMITER + plain).getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public byte[] decrypt(byte[] cipherData, byte[] associatedData) throws CipherException {
      String expectedPrefix = new String(associatedData, StandardCharsets.UTF_8) + DELIMITER;
      String decoded = new String(cipherData, StandardCharsets.UTF_8);
      if (!decoded.startsWith(expectedPrefix)) {
        throw new CipherException("Associated data mismatch");
      }
      return decoded.substring(expectedPrefix.length()).getBytes(StandardCharsets.UTF_8);
    }
  }
}
