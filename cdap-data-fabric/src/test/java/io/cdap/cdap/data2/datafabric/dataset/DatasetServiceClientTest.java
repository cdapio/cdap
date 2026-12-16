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

package io.cdap.cdap.data2.datafabric.dataset;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpServer;
import io.cdap.cdap.api.dataset.DatasetProperties;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.internal.remote.InternalAuthenticator;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.security.auth.CallerIdentityAccessor;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.authorization.AuthorizationUtil;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.twill.discovery.Discoverable;
import org.apache.twill.discovery.InMemoryDiscoveryService;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Unit tests for {@link DatasetServiceClient} authenticator selection and impersonation header
 * propagation under internal authentication.
 */
public class DatasetServiceClientTest {

  private static final String AUTH_SOURCE_HEADER = "X-Test-Auth-Source";
  private static final String AUTH_DEFAULT = "default-remote-client";
  private static final String AUTH_SYSTEM = "system-internal-client";

  private static HttpServer server;
  private static InMemoryDiscoveryService discoveryService;
  private static final AtomicReference<Headers> LAST_HEADERS = new AtomicReference<>();

  private String masterUser;
  private CConfiguration cConf;
  private AtomicInteger defaultAuthCalls;
  private AtomicInteger systemAuthCalls;
  private RemoteClientFactory remoteClientFactory;
  private InternalAuthenticator systemInternalAuthenticator;

  @BeforeClass
  public static void startServer() throws Exception {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/", exchange -> {
      Headers captured = new Headers();
      exchange.getRequestHeaders().forEach(captured::put);
      LAST_HEADERS.set(captured);
      byte[] body = "{}".getBytes(StandardCharsets.UTF_8);
      exchange.sendResponseHeaders(200, body.length);
      exchange.getResponseBody().write(body);
      exchange.close();
    });
    server.start();

    discoveryService = new InMemoryDiscoveryService();
    discoveryService.register(new Discoverable(Constants.Service.DATASET_MANAGER,
        server.getAddress()));
  }

  @AfterClass
  public static void stopServer() {
    if (server != null) {
      server.stop(0);
    }
  }

  @Before
  public void setUp() throws Exception {
    SecurityRequestContext.reset();
    LAST_HEADERS.set(null);
    masterUser = UserGroupInformation.getLoginUser().getShortUserName();

    cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.setBoolean(Constants.Security.Authorization.ENABLED, true);

    defaultAuthCalls = new AtomicInteger();
    systemAuthCalls = new AtomicInteger();

    InternalAuthenticator defaultAuthenticator = setter -> {
      defaultAuthCalls.incrementAndGet();
      setter.accept(AUTH_SOURCE_HEADER, AUTH_DEFAULT);
    };
    systemInternalAuthenticator = setter -> {
      systemAuthCalls.incrementAndGet();
      setter.accept(AUTH_SOURCE_HEADER, AUTH_SYSTEM);
    };
    remoteClientFactory = new RemoteClientFactory(discoveryService, defaultAuthenticator);
  }

  @After
  public void tearDown() {
    SecurityRequestContext.reset();
  }

  private DatasetServiceClient createClient(NamespaceId namespaceId,
      @Nullable InternalAuthenticator sysAuthenticator,
      @Nullable VerifiedCaller verifiedCaller) {
    CallerIdentityAccessor accessor = new CallerIdentityAccessor() {
      @Override
      public Optional<VerifiedCaller> getVerifiedCaller() {
        return Optional.ofNullable(verifiedCaller);
      }

      @Override
      public boolean isRequestThread() {
        return verifiedCaller != null;
      }
    };
    return new DatasetServiceClient(namespaceId, cConf, remoteClientFactory, sysAuthenticator,
        accessor);
  }

  @Test
  public void testBackgroundMasterAuthorizeAsSelfInSystemNamespaceUsesSystemWithoutImpersonation()
      throws Exception {
    DatasetServiceClient client = createClient(NamespaceId.SYSTEM, systemInternalAuthenticator,
        null);

    AuthorizationUtil.authorizeAs(masterUser, () -> {
      client.addInstance("sysds", "fileSet", DatasetProperties.EMPTY);
      return null;
    });

    Assert.assertEquals(1, systemAuthCalls.get());
    Assert.assertEquals(0, defaultAuthCalls.get());
    Headers headers = LAST_HEADERS.get();
    Assert.assertNotNull(headers);
    Assert.assertEquals(AUTH_SYSTEM, headers.getFirst(AUTH_SOURCE_HEADER));
    Assert.assertNull(
        "Background master self-call must not emit X-CDAP-Impersonation-User",
        headers.getFirst(Constants.Security.Headers.IMPERSONATION_USER));
  }

  @Test
  public void testBackgroundMasterAuthorizeAsSelfIgnoresKerberosPrincipalWhenKerberosDisabled()
      throws Exception {
    cConf.setBoolean(Constants.Security.KERBEROS_ENABLED, false);
    cConf.set(Constants.Security.CFG_CDAP_MASTER_KRB_PRINCIPAL, "master-principal");
    DatasetServiceClient client = createClient(NamespaceId.SYSTEM, systemInternalAuthenticator,
        null);

    AuthorizationUtil.authorizeAs(masterUser, () -> {
      client.addInstance("sysds", "fileSet", DatasetProperties.EMPTY);
      return null;
    });

    Assert.assertEquals(1, systemAuthCalls.get());
    Assert.assertEquals(0, defaultAuthCalls.get());
    Headers headers = LAST_HEADERS.get();
    Assert.assertNotNull(headers);
    Assert.assertEquals(AUTH_SYSTEM, headers.getFirst(AUTH_SOURCE_HEADER));
    Assert.assertNull(
        "Master self-call must ignore cdap.master.kerberos.principal when Kerberos is disabled",
        headers.getFirst(Constants.Security.Headers.IMPERSONATION_USER));
  }

  @Test
  public void testBackgroundMasterAuthorizeAsSelfInUserNamespaceUsesSystemWithoutImpersonation()
      throws Exception {
    DatasetServiceClient client = createClient(NamespaceId.DEFAULT, systemInternalAuthenticator,
        null);

    AuthorizationUtil.authorizeAs(masterUser, () -> {
      client.addInstance("userds", "fileSet", DatasetProperties.EMPTY);
      return null;
    });

    Assert.assertEquals(1, systemAuthCalls.get());
    Assert.assertEquals(0, defaultAuthCalls.get());
    Headers headers = LAST_HEADERS.get();
    Assert.assertNotNull(headers);
    Assert.assertEquals(AUTH_SYSTEM, headers.getFirst(AUTH_SOURCE_HEADER));
    Assert.assertNull(
        "Master self-call inside authorizeAs must not emit X-CDAP-Impersonation-User",
        headers.getFirst(Constants.Security.Headers.IMPERSONATION_USER));
  }

  @Test
  public void testVerifiedSystemHttpCallerAuthorizeAsSelfUsesSystemWithoutImpersonation()
      throws Exception {
    VerifiedCaller systemCaller = new VerifiedCaller.Builder(CallerTrustTier.SYSTEM, masterUser)
        .setCredential(new Credential("sys-tok", Credential.CredentialType.INTERNAL))
        .build();
    DatasetServiceClient client = createClient(NamespaceId.SYSTEM, systemInternalAuthenticator,
        systemCaller);

    AuthorizationUtil.authorizeAs(masterUser, () -> {
      client.addInstance("sysds", "fileSet", DatasetProperties.EMPTY);
      return null;
    });

    Assert.assertEquals(1, systemAuthCalls.get());
    Assert.assertEquals(0, defaultAuthCalls.get());
    Headers headers = LAST_HEADERS.get();
    Assert.assertNotNull(headers);
    Assert.assertEquals(AUTH_SYSTEM, headers.getFirst(AUTH_SOURCE_HEADER));
    Assert.assertNull(headers.getFirst(Constants.Security.Headers.IMPERSONATION_USER));
  }

  @Test
  public void testBackgroundMasterAuthorizeAsDistinctUserEmitsImpersonationHeader()
      throws Exception {
    DatasetServiceClient client = createClient(NamespaceId.DEFAULT, systemInternalAuthenticator,
        null);

    AuthorizationUtil.authorizeAs("alice", () -> {
      client.addInstance("alicedataset", "fileSet", DatasetProperties.EMPTY);
      return null;
    });

    Assert.assertEquals(1, systemAuthCalls.get());
    Assert.assertEquals(0, defaultAuthCalls.get());
    Headers headers = LAST_HEADERS.get();
    Assert.assertNotNull(headers);
    Assert.assertEquals(AUTH_SYSTEM, headers.getFirst(AUTH_SOURCE_HEADER));
    Assert.assertEquals("alice", headers.getFirst(Constants.Security.Headers.IMPERSONATION_USER));
  }

  @Test
  public void testExternalUserAuthorizeAsMasterUserDoesNotEscalateToUnimpersonatedSystem()
      throws Exception {
    VerifiedCaller externalCaller =
        new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
            .setCredential(new Credential("ext-tok", Credential.CredentialType.EXTERNAL_ENCRYPTED))
            .build();
    DatasetServiceClient client = createClient(NamespaceId.SYSTEM, systemInternalAuthenticator,
        externalCaller);

    AuthorizationUtil.authorizeAs(masterUser, () -> {
      client.addInstance("sysds", "fileSet", DatasetProperties.EMPTY);
      return null;
    });

    Assert.assertEquals(1, systemAuthCalls.get());
    Assert.assertEquals(0, defaultAuthCalls.get());
    Headers headers = LAST_HEADERS.get();
    Assert.assertNotNull(headers);
    Assert.assertEquals(
        "External caller authorizing as master user must still emit X-CDAP-Impersonation-User",
        masterUser, headers.getFirst(Constants.Security.Headers.IMPERSONATION_USER));
  }

  @Test
  public void testExternalUserNamedLikeMasterDoesNotEscalateOnSystemNamespace() throws Exception {
    Credential externalCred =
        new Credential("ext-tok", Credential.CredentialType.EXTERNAL_ENCRYPTED);
    VerifiedCaller externalCaller =
        new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, masterUser)
            .setCredential(externalCred)
            .build();
    DatasetServiceClient client = createClient(NamespaceId.SYSTEM, systemInternalAuthenticator,
        externalCaller);

    SecurityRequestContext.setUserId(masterUser);
    SecurityRequestContext.setUserCredential(externalCred);
    client.addInstance("sysds", "fileSet", DatasetProperties.EMPTY);

    Assert.assertEquals(0, systemAuthCalls.get());
    Assert.assertEquals(1, defaultAuthCalls.get());
    Headers headers = LAST_HEADERS.get();
    Assert.assertNotNull(headers);
    Assert.assertEquals(AUTH_DEFAULT, headers.getFirst(AUTH_SOURCE_HEADER));
    Assert.assertNull(headers.getFirst(Constants.Security.Headers.IMPERSONATION_USER));
  }

  @Test
  public void testExternalUserNamedLikeMasterAuthorizeAsSelfEmitsImpersonationHeader()
      throws Exception {
    VerifiedCaller externalCaller =
        new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, masterUser)
            .setCredential(new Credential("ext-tok", Credential.CredentialType.EXTERNAL_ENCRYPTED))
            .build();
    DatasetServiceClient client = createClient(NamespaceId.SYSTEM, systemInternalAuthenticator,
        externalCaller);

    AuthorizationUtil.authorizeAs(masterUser, () -> {
      client.addInstance("sysds", "fileSet", DatasetProperties.EMPTY);
      return null;
    });

    Assert.assertEquals(1, systemAuthCalls.get());
    Assert.assertEquals(0, defaultAuthCalls.get());
    Headers headers = LAST_HEADERS.get();
    Assert.assertNotNull(headers);
    Assert.assertEquals(masterUser, headers.getFirst(Constants.Security.Headers.IMPERSONATION_USER));
  }

  @Test
  public void testRuntimeCallerInSystemNamespaceDoesNotUseSystemAuthenticator() throws Exception {
    Credential runtimeCred = new Credential("rt-tok", Credential.CredentialType.INTERNAL);
    VerifiedCaller runtimeCaller =
        new VerifiedCaller.Builder(CallerTrustTier.RUNTIME, "runtime")
            .setCredential(runtimeCred)
            .build();
    DatasetServiceClient client = createClient(NamespaceId.SYSTEM, systemInternalAuthenticator,
        runtimeCaller);

    SecurityRequestContext.setUserId("runtime");
    SecurityRequestContext.setUserCredential(runtimeCred);
    client.getInstance("sysds");

    Assert.assertEquals(0, systemAuthCalls.get());
    Assert.assertEquals(1, defaultAuthCalls.get());
    Headers headers = LAST_HEADERS.get();
    Assert.assertNotNull(headers);
    Assert.assertEquals(AUTH_DEFAULT, headers.getFirst(AUTH_SOURCE_HEADER));
    Assert.assertNull(headers.getFirst(Constants.Security.Headers.IMPERSONATION_USER));
  }

  @Test
  public void testNonMasterInjectorWithoutSystemAuthenticatorAlwaysUsesDefaultClient()
      throws Exception {
    DatasetServiceClient client = createClient(NamespaceId.SYSTEM, null, null);

    AuthorizationUtil.authorizeAs(masterUser, () -> {
      client.addInstance("sysds", "fileSet", DatasetProperties.EMPTY);
      return null;
    });

    Assert.assertEquals(0, systemAuthCalls.get());
    Assert.assertEquals(1, defaultAuthCalls.get());
    Headers headers = LAST_HEADERS.get();
    Assert.assertNotNull(headers);
    Assert.assertEquals(AUTH_DEFAULT, headers.getFirst(AUTH_SOURCE_HEADER));
    Assert.assertNull(headers.getFirst(Constants.Security.Headers.IMPERSONATION_USER));
  }
}
