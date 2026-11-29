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

package io.cdap.cdap.data2.datafabric.dataset.service.executor;

import com.google.common.collect.ImmutableSet;
import com.google.gson.Gson;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.name.Names;
import io.cdap.cdap.api.dataset.DatasetProperties;
import io.cdap.cdap.api.dataset.DatasetSpecification;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.discovery.EndpointStrategy;
import io.cdap.cdap.common.discovery.RandomEndpointStrategy;
import io.cdap.cdap.common.discovery.URIScheme;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.guice.InMemoryDiscoveryModule;
import io.cdap.cdap.common.guice.RemoteAuthenticatorModules;
import io.cdap.cdap.common.http.CommonNettyHttpServiceFactory;
import io.cdap.cdap.common.http.DefaultHttpRequestConfig;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.common.utils.Networks;
import io.cdap.cdap.data2.metadata.system.SystemMetadata;
import io.cdap.cdap.proto.DatasetTypeMeta;
import io.cdap.cdap.proto.id.DatasetId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.AccessTokenCodec;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.auth.context.AuthenticationContextModules;
import io.cdap.cdap.security.authorization.AuthorizationEnforcementModule;
import io.cdap.cdap.security.authorization.AuthorizationTestModule;
import io.cdap.cdap.security.authorization.DefaultAccessEnforcer;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.AuditLogContext;
import io.cdap.cdap.security.spi.authorization.NoOpAccessController;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpRequests;
import io.cdap.common.http.HttpResponse;
import io.cdap.http.HttpHandler;
import java.io.IOException;
import java.net.URL;
import java.util.Base64;
import java.util.Collections;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.apache.twill.discovery.Discoverable;
import org.apache.twill.discovery.DiscoveryService;
import org.apache.twill.discovery.DiscoveryServiceClient;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

/**
 * Security unit tests for {@link DatasetAdminOpHTTPHandler} and {@link RemoteDatasetOpExecutor}.
 */
public class DatasetAdminOpHTTPHandlerAuthTest {

  private static final Gson GSON = new Gson();
  private static final NamespaceId NAMESPACE = new NamespaceId("testns");
  private static final DatasetId DATASET_ID = NAMESPACE.dataset("testds");
  private static final String[] ALL_OPS = {"exists", "create", "update", "drop", "truncate", "upgrade"};

  private CConfiguration cConf;
  private TokenManager tokenManager;
  private AccessTokenCodec accessTokenCodec;
  private DatasetAdminService datasetAdminService;
  private DatasetOpExecutorService opExecutorService;
  private EndpointStrategy endpointStrategy;
  private AuthenticationContext authenticationContext;
  private RemoteClientFactory remoteClientFactory;
  private CommonNettyHttpServiceFactory httpServiceFactory;
  private DiscoveryService discoveryService;

  @Before
  public void setUp() throws Exception {
    SecurityRequestContext.reset();

    cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.set(Constants.Dataset.Executor.ADDRESS, "localhost");
    cConf.setInt(Constants.Dataset.Executor.PORT, Networks.getRandomPort());

    Injector injector = Guice.createInjector(
        new ConfigModule(cConf),
        new IOModule(),
        new InMemoryDiscoveryModule(),
        RemoteAuthenticatorModules.getNoOpModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new AuthenticationContextModules().getMasterModule(),
        new AuthorizationTestModule(),
        new AuthorizationEnforcementModule().getMasterModule(),
        binder -> binder.bind(io.cdap.cdap.api.metrics.MetricsCollectionService.class)
            .to(NoOpMetricsCollectionService.class));

    tokenManager = injector.getInstance(TokenManager.class);
    Services.startAndWait(tokenManager);

    accessTokenCodec = injector.getInstance(AccessTokenCodec.class);
    authenticationContext = injector.getInstance(AuthenticationContext.class);
    remoteClientFactory = injector.getInstance(RemoteClientFactory.class);
    httpServiceFactory = injector.getInstance(CommonNettyHttpServiceFactory.class);
    discoveryService = injector.getInstance(DiscoveryService.class);
    DiscoveryServiceClient discoveryClient = injector.getInstance(DiscoveryServiceClient.class);

    AccessEnforcer internalAccessEnforcer = injector.getInstance(
        Key.get(AccessEnforcer.class, Names.named(DefaultAccessEnforcer.INTERNAL_ACCESS_ENFORCER)));

    datasetAdminService = Mockito.mock(DatasetAdminService.class);
    DatasetSpecification spec = DatasetSpecification.builder(DATASET_ID.getDataset(), "table").build();
    DatasetCreationResponse creationResponse = new DatasetCreationResponse(spec, SystemMetadata.EMPTY);
    Mockito.when(datasetAdminService.exists(Mockito.any(DatasetId.class))).thenReturn(true);
    Mockito.when(datasetAdminService.createOrUpdate(
        Mockito.any(DatasetId.class), Mockito.any(DatasetTypeMeta.class),
        Mockito.any(DatasetProperties.class), Mockito.any()))
        .thenReturn(creationResponse);

    Set<HttpHandler> handlers = ImmutableSet.of(
        new DatasetAdminOpHTTPHandler(datasetAdminService, authenticationContext,
            internalAccessEnforcer, accessTokenCodec));
    opExecutorService = new DatasetOpExecutorService(
        cConf, SConfiguration.create(), discoveryService, httpServiceFactory, handlers);
    Services.startAndWait(opExecutorService);

    endpointStrategy = new RandomEndpointStrategy(
        () -> discoveryClient.discover(Constants.Service.DATASET_EXECUTOR));
  }

  @After
  public void tearDown() {
    SecurityRequestContext.reset();
    if (opExecutorService != null) {
      Services.stopAndWait(opExecutorService);
    }
    if (tokenManager != null) {
      Services.stopAndWait(tokenManager);
    }
  }

  @Test
  public void testValidSystemTokenAllowedOnAllOps() throws Exception {
    String systemToken = mintInternalToken("cdap");
    for (String op : ALL_OPS) {
      HttpResponse response = callOp(op, "cdap",
          Credential.CredentialType.INTERNAL.getQualifiedName() + " " + systemToken);
      Assert.assertEquals("Expected 200 for valid system token on " + op, 200, response.getResponseCode());
    }
  }

  @Test
  public void testSpoofedUserIdWithoutTokenRejectedOnAllOps() throws Exception {
    for (String op : ALL_OPS) {
      HttpResponse response = callOp(op, "admin", null);
      Assert.assertEquals("Expected 403 for spoofed CDAP-UserId without token on " + op,
          403, response.getResponseCode());
    }
    Mockito.verifyNoInteractions(datasetAdminService);
  }

  @Test
  public void testExternalTokenRejectedOnAllOps() throws Exception {
    for (String op : ALL_OPS) {
      HttpResponse response = callOp(op, "alice",
          Credential.CredentialType.EXTERNAL.getQualifiedName() + " fake-oauth-jwt");
      Assert.assertEquals("Expected 403 for external token on " + op,
          403, response.getResponseCode());
    }
    Mockito.verifyNoInteractions(datasetAdminService);
  }

  @Test
  public void testProgramRunRuntimeIdentityTokenRejectedOnAllOps() throws Exception {
    String runtimeToken = mintInternalToken(Constants.Security.Authentication.RUNTIME_IDENTITY);
    for (String op : ALL_OPS) {
      HttpResponse response = callOp(op, Constants.Security.Authentication.RUNTIME_IDENTITY,
          Credential.CredentialType.INTERNAL.getQualifiedName() + " " + runtimeToken);
      Assert.assertEquals("Expected 403 for RUNTIME_IDENTITY token on " + op,
          403, response.getResponseCode());
    }
    Mockito.verifyNoInteractions(datasetAdminService);
  }

  @Test
  public void testTamperedInternalTokenRejectedOnAllOps() throws Exception {
    for (String op : ALL_OPS) {
      HttpResponse response = callOp(op, "cdap",
          Credential.CredentialType.INTERNAL.getQualifiedName() + " dGFtcGVyZWQ=");
      Assert.assertEquals("Expected 403 for tampered internal token on " + op,
          403, response.getResponseCode());
    }
    Mockito.verifyNoInteractions(datasetAdminService);
  }

  @Test
  public void testRemoteDatasetOpExecutorSwitchesToSystemIdentityAndRestoresContext() throws Exception {
    RemoteDatasetOpExecutor executor = new RemoteDatasetOpExecutor(
        cConf, authenticationContext, remoteClientFactory);

    Credential endUserCred = new Credential("end-user-oauth-token", Credential.CredentialType.EXTERNAL_BEARER);
    AuditLogContext auditCtx = Mockito.mock(AuditLogContext.class);
    Mockito.when(auditCtx.isAuditLoggingRequired()).thenReturn(true);

    SecurityRequestContext.setUserId("alice@example.com");
    SecurityRequestContext.setUserCredential(endUserCred);
    SecurityRequestContext.setUserIp("10.0.0.42");
    SecurityRequestContext.enqueueAuditLogContext(auditCtx);

    Assert.assertTrue(executor.exists(DATASET_ID));

    Assert.assertEquals("alice@example.com", SecurityRequestContext.getUserId());
    Assert.assertEquals(endUserCred, SecurityRequestContext.getUserCredential());
    Assert.assertEquals("10.0.0.42", SecurityRequestContext.getUserIp());
    Assert.assertEquals(1, SecurityRequestContext.getAuditLogQueue().size());

    // Also verify context is restored on failure
    Mockito.when(datasetAdminService.exists(DATASET_ID)).thenThrow(new RuntimeException("boom"));
    try {
      executor.exists(DATASET_ID);
      Assert.fail("Expected exception from failing DatasetAdminService");
    } catch (Exception expected) {
      // expected
    }
    Assert.assertEquals("alice@example.com", SecurityRequestContext.getUserId());
    Assert.assertEquals(endUserCred, SecurityRequestContext.getUserCredential());
    Assert.assertEquals("10.0.0.42", SecurityRequestContext.getUserIp());
    Assert.assertEquals(1, SecurityRequestContext.getAuditLogQueue().size());
  }

  @Test
  public void testInternalAuthDisabledAllowsExternalCredentialWithoutDecodingError() throws Exception {
    Services.stopAndWait(opExecutorService);
    opExecutorService = null;

    CConfiguration noInternalAuthConf = CConfiguration.create();
    noInternalAuthConf.setBoolean(Constants.Security.ENABLED, true);
    noInternalAuthConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, false);
    noInternalAuthConf.set(Constants.Dataset.Executor.ADDRESS, "localhost");
    noInternalAuthConf.setInt(Constants.Dataset.Executor.PORT, Networks.getRandomPort());

    Set<HttpHandler> handlers = ImmutableSet.of(
        new DatasetAdminOpHTTPHandler(datasetAdminService, authenticationContext,
            new NoOpAccessController(), accessTokenCodec));
    opExecutorService = new DatasetOpExecutorService(
        noInternalAuthConf, SConfiguration.create(), discoveryService, httpServiceFactory, handlers);
    Services.startAndWait(opExecutorService);

    HttpResponse response = callOp("exists", "alice",
        Credential.CredentialType.EXTERNAL.getQualifiedName() + " non-base64.jwt.token");
    Assert.assertEquals(200, response.getResponseCode());
  }

  private String mintInternalToken(String username) throws IOException {
    long now = System.currentTimeMillis();
    UserIdentity identity = new UserIdentity(username, UserIdentity.IdentifierType.INTERNAL,
        Collections.emptyList(), now, now + TimeUnit.MINUTES.toMillis(5));
    AccessToken token = tokenManager.signIdentifier(identity);
    return Base64.getEncoder().encodeToString(accessTokenCodec.encode(token));
  }

  private HttpResponse callOp(String op, @Nullable String userId, @Nullable String runtimeToken)
      throws IOException {
    Discoverable discoverable = endpointStrategy.pick(5, TimeUnit.SECONDS);
    Assert.assertNotNull("DATASET_EXECUTOR not discovered", discoverable);
    String path = String.format("/namespaces/%s/data/datasets/%s/admin/%s",
        DATASET_ID.getNamespace(), DATASET_ID.getDataset(), op);
    URL url = URIScheme.createURI(discoverable, "%s%s", Constants.Gateway.API_VERSION_3_TOKEN, path).toURL();
    HttpRequest.Builder builder = HttpRequest.post(url);
    if (userId != null) {
      builder.addHeader(Constants.Security.Headers.USER_ID, userId);
    }
    if (runtimeToken != null) {
      builder.addHeader(Constants.Security.Headers.RUNTIME_TOKEN, runtimeToken);
    }
    String body = buildBody(op);
    if (body != null) {
      builder.withBody(body);
    }
    return HttpRequests.execute(builder.build(), new DefaultHttpRequestConfig(false));
  }

  @Nullable
  private String buildBody(String op) {
    DatasetTypeMeta typeMeta = new DatasetTypeMeta("table", Collections.emptyList());
    DatasetSpecification spec = DatasetSpecification.builder(DATASET_ID.getDataset(), "table").build();
    switch (op) {
      case "create":
        return GSON.toJson(new InternalDatasetCreationParams(typeMeta, DatasetProperties.EMPTY));
      case "update":
        return GSON.toJson(new InternalDatasetUpdateParams(typeMeta, spec, DatasetProperties.EMPTY));
      case "drop":
        return GSON.toJson(new InternalDatasetDropParams(typeMeta, spec));
      default:
        return null;
    }
  }
}
