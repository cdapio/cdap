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

package io.cdap.cdap.internal.app.runtime.monitor;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.LoggingEvent;
import com.google.common.util.concurrent.AbstractIdleService;
import com.google.gson.Gson;
import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.Scopes;
import com.google.inject.TypeLiteral;
import com.google.inject.name.Names;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.api.security.store.SecureStore;
import io.cdap.cdap.api.security.store.SecureStoreData;
import io.cdap.cdap.api.security.store.SecureStoreManager;
import io.cdap.cdap.api.security.store.SecureStoreMetadata;
import io.cdap.cdap.app.preview.PreviewManager;
import io.cdap.cdap.app.store.preview.PreviewStore;
import io.cdap.cdap.common.NamespaceNotFoundException;
import io.cdap.cdap.common.NotFoundException;
import io.cdap.cdap.common.app.RunIds;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.encryption.AeadCipher;
import io.cdap.cdap.common.encryption.AeadCredentialCipherService;
import io.cdap.cdap.common.encryption.AesGcmTestAeadCipher;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.WorkerWrapContext;
import io.cdap.cdap.common.encryption.WrappedWorkerCredential;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.http.CommonNettyHttpServiceBuilder;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.logging.LoggingContext;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.common.namespace.NamespaceQueryAdmin;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.ChannelAuthenticationMode;
import io.cdap.cdap.common.security.auth.EndpointAuthAnnotationScanner;
import io.cdap.cdap.common.security.auth.EndpointAuthPolicyFragment;
import io.cdap.cdap.common.security.auth.InternalCallAuthorizer;
import io.cdap.cdap.common.security.auth.ServiceEndpointAuthPolicy;
import io.cdap.cdap.common.security.auth.TaskDelegationTokenIssuer;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.data2.datafabric.dataset.service.executor.DatasetAdminOpHTTPHandler;
import io.cdap.cdap.data2.datafabric.dataset.service.executor.DatasetAdminService;
import io.cdap.cdap.gateway.handlers.AppStateHandler;
import io.cdap.cdap.gateway.handlers.FileFetcherHttpHandlerInternal;
import io.cdap.cdap.gateway.handlers.meta.RemotePrivilegesHandler;
import io.cdap.cdap.gateway.handlers.preview.PreviewHttpHandlerInternal;
import io.cdap.cdap.internal.app.runtime.ProgramOptionConstants;
import io.cdap.cdap.internal.app.runtime.SystemArguments;
import io.cdap.cdap.internal.app.runtime.k8s.PreviewRequestPollerInfo;
import io.cdap.cdap.internal.app.services.ApplicationLifecycleService;
import io.cdap.cdap.internal.app.services.SystemServiceEndpointAuthContractTest;
import io.cdap.cdap.logging.appender.LogMessage;
import io.cdap.cdap.logging.context.WorkflowLoggingContext;
import io.cdap.cdap.logging.context.WorkflowProgramLoggingContext;
import io.cdap.cdap.logging.logbuffer.ConcurrentLogBufferWriter;
import io.cdap.cdap.logging.logbuffer.handler.LogBufferHandler;
import io.cdap.cdap.logging.serialize.LoggingEventSerializer;
import io.cdap.cdap.metadata.MetadataAdmin;
import io.cdap.cdap.metadata.MetadataHttpHandler;
import io.cdap.cdap.proto.NamespaceMeta;
import io.cdap.cdap.proto.Notification;
import io.cdap.cdap.proto.ProgramRunStatus;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.proto.id.ArtifactId;
import io.cdap.cdap.proto.id.ConnectionEntityId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProfileId;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.proto.security.Authorizable;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.AccessTokenIdentityExtractor;
import io.cdap.cdap.security.auth.AccessTokenValidator;
import io.cdap.cdap.security.auth.AuthenticationMode;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.auth.context.WorkerAuthenticationContext;
import io.cdap.cdap.security.auth.verifier.StrictCredentialVerifier;
import io.cdap.cdap.security.authorization.AccessControllerInstantiator;
import io.cdap.cdap.security.authorization.AuthorizationEnforcementModule;
import io.cdap.cdap.security.authorization.DefaultAccessEnforcer;
import io.cdap.cdap.security.authorization.InMemoryAccessControllerV2;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.guice.HttpServerSecurityModule;
import io.cdap.cdap.security.guice.SecureStoreServerModule;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.NoOpAccessController;
import io.cdap.cdap.security.spi.authorization.PermissionManager;
import io.cdap.cdap.security.store.DefaultSecureStoreService;
import io.cdap.cdap.security.store.SecureStoreHandler;
import io.cdap.cdap.security.store.SecureStoreService;
import io.cdap.cdap.spi.metadata.Metadata;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpHandler;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import javax.annotation.Nullable;
import javax.ws.rs.GET;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.io.DatumWriter;
import org.apache.avro.io.Encoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.hadoop.conf.Configuration;
import org.apache.twill.filesystem.LocationFactory;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * End-to-end negative security matrix exercising real production HTTP handlers, real
 * {@link EndpointAuthAnnotationScanner}, real {@link DefaultAccessEnforcer}, and real
 * {@link InMemoryAccessControllerV2} RBAC across all 5 attacker classes:
 *
 * <ol>
 *   <li>Unauthenticated in-cluster peer</li>
 *   <li>Low-privilege direct {@code EXTERNAL_USER}</li>
 *   <li>Compromised {@code TaskWorker}</li>
 *   <li>Compromised {@code PreviewRunner}</li>
 *   <li>Compromised remote {@code RUNTIME}</li>
 * </ol>
 */
public class RedTeamFiveAttackerClassesTest {

  private static final Gson GSON = new Gson();
  private static final String NS1 = "ns1";
  private static final String NS2 = "ns2";
  private static final String TENANT_A = "tenantA";
  private static final String TENANT_B = "tenantB";
  private static final String GHOST_NS = "ghostNs";
  private static final String PUT_SECRET_BODY =
      "{\"description\":\"test\",\"data\":\"secret-val\",\"properties\":{}}";

  private static Injector injector;
  private static CConfiguration cConf;
  private static TokenManager tokenManager;
  private static Codec<AccessToken> tokenCodec;
  private static CredentialCipherService cipherService;
  private static TokenClaimsCodec claimsCodec;
  private static TaskDelegationTokenIssuer delegationIssuer;
  private static AccessTokenIdentityExtractor managedEdgeExtractor;
  private static InMemoryAccessControllerV2 accessController;
  private static List<Authorizable> grantedAuthorizables;
  private static NettyHttpService masterServer;
  private static InetSocketAddress serverAddr;
  private static NettyHttpService studioServer;
  private static InetSocketAddress studioServerAddr;

  @BeforeClass
  public static void setUpClass() throws Exception {
    AeadCipher aesGcmCipher = new AesGcmTestAeadCipher();

    cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.setBoolean(Constants.Security.Authorization.ENABLED, true);
    cConf.set(Constants.Security.Authentication.MODE, AuthenticationMode.PROXY.name());
    cConf.setBoolean(Constants.Security.Authentication.PROPAGATE_USER_CREDENTIAL, true);
    cConf.setBoolean(Constants.Security.Authentication.PROXY_REQUIRE_CREDENTIAL, true);
    cConf.set(Constants.Security.Encryption.USER_CREDENTIAL_ENCRYPTION_CIPHER_NAME, "TEST_CIPHER");
    SConfiguration sConf = SConfiguration.create();
    sConf.setBoolean(Constants.Security.Authentication.USER_CREDENTIAL_ENCRYPTION_ENABLED, true);

    accessController = new InMemoryAccessControllerV2();
    grantedAuthorizables = new ArrayList<>();
    Principal alice = new Principal("alice", Principal.PrincipalType.USER);
    Principal bob = new Principal("bob", Principal.PrincipalType.USER);
    Principal oauthAdmin = new Principal("oauthadmin", Principal.PrincipalType.USER);
    grantAndTrack(Authorizable.fromEntityId(new NamespaceId(NS1).secureKey("k1")), alice,
        EnumSet.of(StandardPermission.GET, StandardPermission.UPDATE, StandardPermission.DELETE));
    grantAndTrack(
        Authorizable.fromEntityId(new NamespaceId(NS1).secureKey("oauthrefreshtoken-github-cred1")),
        alice, EnumSet.of(StandardPermission.GET));
    grantAndTrack(
        Authorizable.fromEntityId(
            NamespaceId.SYSTEM.secureKey("oauthrefreshtoken-github-cred1")),
        oauthAdmin, EnumSet.of(StandardPermission.GET));
    grantAndTrack(Authorizable.fromEntityId(new ConnectionEntityId(NS1, "c1")),
        alice, EnumSet.of(StandardPermission.GET, StandardPermission.USE));
    grantAndTrack(Authorizable.fromEntityId(new NamespaceId(NS2).secureKey("k1")), bob,
        EnumSet.of(StandardPermission.GET, StandardPermission.UPDATE, StandardPermission.DELETE));

    AccessControllerInstantiator instantiator = mock(AccessControllerInstantiator.class);
    when(instantiator.get()).thenReturn(accessController);

    AuthenticationContext masterAuthContext = () -> {
      String uid = SecurityRequestContext.getUserId();
      Credential cred = SecurityRequestContext.getUserCredential();
      return new Principal(uid == null ? "" : uid, Principal.PrincipalType.USER, cred);
    };

    InMemorySecureStoreDelegate secureStoreDelegate = new InMemorySecureStoreDelegate();
    secureStoreDelegate.seed(NS1, "k1", "secret-ns1-k1");
    secureStoreDelegate.seed(NS1, "git-pat", "secret-git-pat");
    secureStoreDelegate.seed(NS1, "db-secret", "secret-db");
    secureStoreDelegate.seed(NS1, "unauthorized-key", "secret-admin-only");
    secureStoreDelegate.seed(NS2, "k1", "secret-ns2-k1");
    secureStoreDelegate.seed(TENANT_A, "k1", "secret-tenantA-k1");
    secureStoreDelegate.seed(TENANT_B, "k1", "secret-tenantB-k1");
    secureStoreDelegate.seed(NamespaceId.SYSTEM.getNamespace(), "k1", "secret-system-k1");

    ApplicationLifecycleService appLifecycle = mock(ApplicationLifecycleService.class);
    when(appLifecycle.getState(any()))
        .thenReturn(Optional.of("state-value".getBytes(StandardCharsets.UTF_8)));

    NamespaceQueryAdmin nsQueryAdmin = mock(NamespaceQueryAdmin.class);
    when(nsQueryAdmin.get(new NamespaceId(TENANT_A)))
        .thenReturn(new NamespaceMeta.Builder().setName(TENANT_A).build());
    when(nsQueryAdmin.get(new NamespaceId(GHOST_NS)))
        .thenThrow(new NamespaceNotFoundException(new NamespaceId(GHOST_NS)));

    LocationFactory locationFactory = mock(LocationFactory.class);
    PreviewManager previewManager = mock(PreviewManager.class);
    when(previewManager.poll(any())).thenReturn(Optional.empty());
    PreviewStore previewStore = mock(PreviewStore.class);
    DatasetAdminService datasetAdminService = mock(DatasetAdminService.class);
    MetadataAdmin metadataAdmin = mock(MetadataAdmin.class);
    when(metadataAdmin.getMetadata(any())).thenReturn(Metadata.EMPTY);
    ConcurrentLogBufferWriter logBufferWriter = mock(ConcurrentLogBufferWriter.class);

    injector = Guice.createInjector(
        new IOModule(),
        new ConfigModule(cConf, new Configuration(), sConf),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new AuthorizationEnforcementModule().getInMemoryModules(),
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(AeadCipher.class)
                .annotatedWith(Names.named(
                    UserCredentialAeadEncryptionModule.USER_CREDENTIAL_ENCRYPTION))
                .toInstance(aesGcmCipher);
            bind(CredentialCipherService.class).to(AeadCredentialCipherService.class);
            bind(AccessControllerInstantiator.class).toInstance(instantiator);
            bind(PermissionManager.class).toInstance(new NoOpAccessController());
            bind(MetricsCollectionService.class)
                .toInstance(new NoOpMetricsCollectionService());
            bind(AuthenticationContext.class).toInstance(masterAuthContext);
            bind(SecureStoreService.class)
                .annotatedWith(Names.named(SecureStoreServerModule.DELEGATE_SECURE_STORE_SERVICE))
                .toInstance(secureStoreDelegate);
            bind(DefaultSecureStoreService.class).in(Scopes.SINGLETON);
            bind(SecureStore.class).to(DefaultSecureStoreService.class);
            bind(SecureStoreManager.class).to(DefaultSecureStoreService.class);
            bind(ApplicationLifecycleService.class).toInstance(appLifecycle);
            bind(NamespaceQueryAdmin.class).toInstance(nsQueryAdmin);
            bind(LocationFactory.class).toInstance(locationFactory);
            bind(PreviewManager.class).toInstance(previewManager);
            bind(PreviewStore.class).toInstance(previewStore);
            bind(DatasetAdminService.class).toInstance(datasetAdminService);
            bind(MetadataAdmin.class).toInstance(metadataAdmin);
          }
        },
        new HttpServerSecurityModule(HttpServerSecurityModule.Profile.STRICT));

    tokenManager = injector.getInstance(TokenManager.class);
    Services.startAndWait(tokenManager);
    tokenCodec = injector.getInstance(Key.get(new TypeLiteral<Codec<AccessToken>>() { }));
    cipherService = injector.getInstance(CredentialCipherService.class);
    claimsCodec = injector.getInstance(TokenClaimsCodec.class);
    delegationIssuer = injector.getInstance(TaskDelegationTokenIssuer.class);
    StrictCredentialVerifier verifier = injector.getInstance(StrictCredentialVerifier.class);
    InternalCallAuthorizer authorizer = injector.getInstance(InternalCallAuthorizer.class);
    AccessTokenValidator validator = new AccessTokenValidator(tokenManager, tokenCodec);
    managedEdgeExtractor = new AccessTokenIdentityExtractor(validator, tokenCodec);

    AccessEnforcer realAccessEnforcer = injector.getInstance(AccessEnforcer.class);
    Assert.assertTrue("Expected real DefaultAccessEnforcer",
        realAccessEnforcer instanceof DefaultAccessEnforcer);

    List<HttpHandler> handlers = Arrays.asList(
        injector.getInstance(AppStateHandler.class),
        injector.getInstance(SecureStoreHandler.class),
        injector.getInstance(FileFetcherHttpHandlerInternal.class),
        injector.getInstance(PreviewHttpHandlerInternal.class),
        injector.getInstance(RemotePrivilegesHandler.class),
        injector.getInstance(DatasetAdminOpHTTPHandler.class),
        injector.getInstance(MetadataHttpHandler.class),
        new LogBufferHandler(logBufferWriter, authorizer, 4));

    EndpointAuthPolicyFragment scannedFragment = new EndpointAuthAnnotationScanner()
        .scanHandlers(handlers);
    ServiceEndpointAuthPolicy policy =
        new ServiceEndpointAuthPolicy(Collections.singleton(scannedFragment));

    masterServer = new CommonNettyHttpServiceBuilder(
        cConf, "master-redteam", new NoOpMetricsCollectionService(),
        ChannelAuthenticationMode.STRICT, policy, verifier, null)
        .setHost("127.0.0.1")
        .setPort(0)
        .setHttpHandlers(handlers)
        .build();
    masterServer.start();
    serverAddr = masterServer.getBindAddress();

    // Mount real SystemServiceEndpointAuthPolicyFragment("pipeline", "studio") dynamic rules
    // (no inline @EndpointAuth annotations) to mirror ServiceHttpServer production wiring.
    studioServer = new CommonNettyHttpServiceBuilder(
        cConf, "studio-redteam", new NoOpMetricsCollectionService(),
        ChannelAuthenticationMode.STRICT,
        SystemServiceEndpointAuthContractTest.policyFor("pipeline", "studio"), verifier, null)
        .setHost("127.0.0.1")
        .setPort(0)
        .setHttpHandlers(new StudioProxyStubHandler(
            authorizer, realAccessEnforcer, masterAuthContext))
        .build();
    studioServer.start();
    studioServerAddr = studioServer.getBindAddress();
  }

  @AfterClass
  public static void tearDownClass() throws Exception {
    if (studioServer != null) {
      studioServer.stop();
    }
    if (masterServer != null) {
      masterServer.stop();
    }
    if (tokenManager != null) {
      Services.stopAndWait(tokenManager);
    }
    if (accessController != null && grantedAuthorizables != null) {
      Principal admin = new Principal("admin", Principal.PrincipalType.USER);
      for (Authorizable authorizable : grantedAuthorizables) {
        accessController.revoke(admin, authorizable);
      }
    }
  }

  private static void grantAndTrack(Authorizable authorizable, Principal principal,
      EnumSet<StandardPermission> permissions) {
    Principal admin = new Principal("admin", Principal.PrincipalType.USER);
    accessController.grant(admin, authorizable, principal, permissions);
    grantedAuthorizables.add(authorizable);
  }

  /**
   * Attacker 1 (Unauthenticated peer): every internal master and /v3 endpoint returns 401.
   */
  @Test
  public void testAttacker1UnauthenticatedPeerRejectedEverywhere() throws Exception {
    String pullBody = GSON.toJson(new PreviewRequestPollerInfo(7, "uid-7", null));
    Assert.assertEquals(401, call("GET", "/v3Internal/location/tmp/a", null, null, null));
    Assert.assertEquals(401,
        call("POST", "/v3Internal/previews/requests/pull", null, null, pullBody));
    Assert.assertEquals(401, call("POST", "/v1/execute/grant", null, null, "[]"));
    Assert.assertEquals(401,
        call("POST", "/v3/namespaces/ns1/data/datasets/ds1/admin/create", null, null, "{}"));
    Assert.assertEquals(401, call("GET", "/v3/namespaces/ns1/securekeys/k1", null, null, null));
    Assert.assertEquals(401,
        call("PUT", "/v3/namespaces/ns1/securekeys/k1", null, null, PUT_SECRET_BODY));
    Assert.assertEquals(401,
        call("GET", "/v3Internal/namespaces/tenantA/apps/etl/states/k1", null, null, null));
  }

  /**
   * Attacker 2 (Low-privilege direct EXTERNAL_USER): allowed on RBAC-granted /v3 routes, denied
   * on ungranted keys, denied on internal SYSTEM/PREVIEW_RUNNER routes, and unable to impersonate
   * another user by replaying encrypted user ciphertext under another {@code CDAP-UserId}.
   */
  @Test
  public void testAttacker2LowPrivilegeDirectUserBlockedFromInternalAndCrossUserReplay()
      throws Exception {
    Credential aliceEnc = cipherService.wrapExternalCredential("alice", "oauth-alice");
    String aliceHeader = formatCred(aliceEnc);
    String pullBody = GSON.toJson(new PreviewRequestPollerInfo(7, "uid-7", null));

    // Positive controls on RBAC-granted /v3 secure key read and write
    Assert.assertEquals(200,
        call("GET", "/v3/namespaces/ns1/securekeys/k1", "alice", aliceHeader, null));
    Assert.assertEquals(200,
        call("PUT", "/v3/namespaces/ns1/securekeys/k1", "alice", aliceHeader, PUT_SECRET_BODY));

    // Real InMemoryAccessController denies ungranted key
    Assert.assertEquals(403,
        call("GET", "/v3/namespaces/ns1/securekeys/unauthorized-key", "alice", aliceHeader, null));

    // Denied (403) on SYSTEM-only, PREVIEW_RUNNER-only, and log-buffer internal routes
    Assert.assertEquals(403,
        call("GET", "/v3Internal/location/tmp/a", "alice", aliceHeader, null));
    Assert.assertEquals(403,
        call("POST", "/v1/execute/grant", "alice", aliceHeader, "[]"));
    Assert.assertEquals(403, call("POST",
        "/v3/namespaces/ns1/data/datasets/ds1/admin/create", "alice", aliceHeader, "{}"));
    Assert.assertEquals(403,
        call("POST", "/v3Internal/previews/requests/pull", "alice", aliceHeader, pullBody));
    Assert.assertEquals(403,
        call("POST", "/v3/metadata-internals/create", "alice", aliceHeader, "{}"));
    Assert.assertEquals(403,
        call("POST", "/v3/metadata-internals/batch", "alice", aliceHeader, "[]"));
    Assert.assertEquals(403,
        call("POST", "/v1/logs/partitions/0/publish", "alice", aliceHeader, ""));

    // Direct EXTERNAL_USER probing nonexistent ghostNs on AppStateHandler must receive 403
    // (RBAC enforced before namespace existence lookup; never a 404 oracle).
    Assert.assertEquals(403,
        call("GET", "/v3Internal/namespaces/ghostNs/apps/etl/states/k1",
            "alice", aliceHeader, null));

    // Direct EXTERNAL_USER OAuth credential read enforces on system namespace, not ns1
    Assert.assertEquals(403, callOn(studioServerAddr, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/github/credential/cred1",
        "alice", aliceHeader, null));

    // Cross-user AEAD replay under bob -> 401
    Assert.assertEquals(401,
        call("GET", "/v3/namespaces/ns1/securekeys/k1", "bob", aliceHeader, null));
  }

  /**
   * Attacker 3 (Compromised TaskWorker): cannot pull previews or call SYSTEM-only handlers,
   * cannot use legacy {@code empty-worker-user-credential}, cannot PUT/DELETE secure keys or read
   * system-namespace keys with wrapped user or TASK_DELEGATION, cannot read unauthorized secure
   * keys or list keys with PAT-scoped delegation, cannot smuggle cross-namespace segments, cannot
   * replay TASK_WORKER token at MANAGED edge, and {@link WorkerAuthenticationContext} fails closed
   * without a sidecar supplier.
   */
  @Test
  public void testAttacker3CompromisedTaskWorkerContained() throws Exception {
    String workerRoleHeader = signRoleHeader("task-worker", UserIdentity.IdentifierType.TASK_WORKER,
        claimsCodec.encodeWorkerRoleClaims("task-worker-pod-1", null));
    String pullBody = GSON.toJson(new PreviewRequestPollerInfo(1, "uid-1", null));

    // TASK_WORKER cannot pull previews, call SYSTEM-only endpoints, or read user secrets directly
    Assert.assertEquals(403, call("POST", "/v3Internal/previews/requests/pull",
        "task-worker", workerRoleHeader, pullBody));
    Assert.assertEquals(403,
        call("GET", "/v3Internal/location/tmp/a", "task-worker", workerRoleHeader, null));
    Assert.assertEquals(403, call("POST", "/v3/namespaces/ns1/data/datasets/ds1/admin/create",
        "task-worker", workerRoleHeader, "{}"));
    Assert.assertEquals(403,
        call("POST", "/v1/execute/grant", "task-worker", workerRoleHeader, "[]"));
    Assert.assertEquals(403,
        call("GET", "/v3/namespaces/ns1/securekeys/k1", "task-worker", workerRoleHeader, null));

    // Legacy placeholder backdoor rejected with 401
    Assert.assertEquals(401, call("GET", "/v3/namespaces/ns1/securekeys/k1",
        "empty-worker-user-id", "CDAP-Internal empty-worker-user-credential", null));

    // Worker-wrapped EXTERNAL_USER can GET granted securekeys, NEVER PUT/DELETE or read system ns
    Credential aliceOuter = cipherService.wrapExternalCredential("alice", "oauth-alice");
    WrappedWorkerCredential wrappedAlice = cipherService.wrapForWorker(
        WorkerScope.TASK_WORKER, "alice", aliceOuter,
        new WorkerWrapContext(NS1, "task-1", System.currentTimeMillis() + 60_000L));
    String wrappedAliceHdr = wrappedAlice.getWireType().getQualifiedName()
        + " " + wrappedAlice.getWireValue();
    Assert.assertEquals(200,
        call("GET", "/v3/namespaces/ns1/securekeys/k1", "alice", wrappedAliceHdr, null));
    Assert.assertEquals(403,
        call("PUT", "/v3/namespaces/ns1/securekeys/k1", "alice", wrappedAliceHdr, PUT_SECRET_BODY));
    Assert.assertEquals(403,
        call("DELETE", "/v3/namespaces/ns1/securekeys/k1", "alice", wrappedAliceHdr, null));
    Assert.assertEquals(403,
        call("GET", "/v3/namespaces/system/securekeys/k1", "alice", wrappedAliceHdr, null));

    // Real SystemServiceEndpointAuthPolicyFragment("pipeline", "studio") over HTTP sockets:
    // /contexts/<victim>, /contexts/system, and non-allowlisted /namespaces/ routes stay 403;
    // bound-namespace /contexts/ns1/connections/c1 and /contexts/ns1/connections succeed.
    Assert.assertEquals(403, callOn(studioServerAddr, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/victim/connections/c1",
        "alice", wrappedAliceHdr, null));
    Assert.assertEquals(403, callOn(studioServerAddr, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/system/connections/c1",
        "alice", wrappedAliceHdr, null));
    Assert.assertEquals(200, callOn(studioServerAddr, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/ns1/connections/c1",
        "alice", wrappedAliceHdr, null));
    Assert.assertEquals(200, callOn(studioServerAddr, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/ns1/connections",
        "alice", wrappedAliceHdr, null));
    Assert.assertEquals(403, callOn(studioServerAddr, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/namespaces/victim/connections/c1",
        "alice", wrappedAliceHdr, null));
    Assert.assertEquals(403, callOn(studioServerAddr, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/namespaces/ns1/connections/c1",
        "alice", wrappedAliceHdr, null));

    // Worker-delegated OAuth credential read enforces on the system namespace (where OAuth
    // credentials are stored), not the bound namespace: alice (ns1-only grant) gets 403, while
    // oauthadmin (system grant) gets 200 on the granted credential, 403 on ungranted credentials,
    // and 403 on direct system secureKey reads via SecureStoreHandler.
    Assert.assertEquals(403, callOn(studioServerAddr, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/github/credential/cred1",
        "alice", wrappedAliceHdr, null));
    Credential adminOuter = cipherService.wrapExternalCredential("oauthadmin", "oauth-admin");
    WrappedWorkerCredential wrappedAdmin = cipherService.wrapForWorker(
        WorkerScope.TASK_WORKER, "oauthadmin", adminOuter,
        new WorkerWrapContext(NS1, "task-1b", System.currentTimeMillis() + 60_000L));
    String wrappedAdminHdr = wrappedAdmin.getWireType().getQualifiedName()
        + " " + wrappedAdmin.getWireValue();
    Assert.assertEquals(200, callOn(studioServerAddr, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/github/credential/cred1",
        "oauthadmin", wrappedAdminHdr, null));
    Assert.assertEquals(403, callOn(studioServerAddr, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/github/credential/cred-denied",
        "oauthadmin", wrappedAdminHdr, null));
    Assert.assertEquals(403, call("GET",
        "/v3/namespaces/system/securekeys/oauthrefreshtoken-github-cred1",
        "oauthadmin", wrappedAdminHdr, null));
    Assert.assertEquals(403, call("GET",
        "/v3/namespaces/system/securekeys/oauthrefreshtoken-github-cred1",
        "alice", wrappedAliceHdr, null));
    Assert.assertEquals(403, call("GET",
        "/v3/namespaces/ns2/securekeys/oauthrefreshtoken-github-cred1",
        "alice", wrappedAliceHdr, null));

    // TASK_DELEGATION scoped to key:git-pat can GET git-pat, NEVER db-secret, list, or PUT
    Credential delCred = delegationIssuer.mintTaskDelegationToken(
        "task-2", NS1, "alice", "git-pat", 60_000L);
    WrappedWorkerCredential wrappedDel = cipherService.wrapForWorker(
        WorkerScope.TASK_WORKER, Constants.Security.Authentication.TASK_DELEGATION_IDENTITY,
        delCred, new WorkerWrapContext(NS1, "task-2", System.currentTimeMillis() + 60_000L));
    String wrappedDelHdr = wrappedDel.getWireType().getQualifiedName()
        + " " + wrappedDel.getWireValue();
    Assert.assertEquals(200, call("GET", "/v3/namespaces/ns1/securekeys/git-pat",
        Constants.Security.Authentication.TASK_DELEGATION_IDENTITY, wrappedDelHdr, null));
    Assert.assertEquals(403, call("GET", "/v3/namespaces/ns1/securekeys/db-secret",
        Constants.Security.Authentication.TASK_DELEGATION_IDENTITY, wrappedDelHdr, null));
    Assert.assertEquals(403, call("GET", "/v3/namespaces/ns1/securekeys",
        Constants.Security.Authentication.TASK_DELEGATION_IDENTITY, wrappedDelHdr, null));
    Assert.assertEquals(403, call("PUT", "/v3/namespaces/ns1/securekeys/git-pat",
        Constants.Security.Authentication.TASK_DELEGATION_IDENTITY, wrappedDelHdr,
        PUT_SECRET_BODY));
    Assert.assertEquals(403, callOn(studioServerAddr, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/github/credential/cred1",
        Constants.Security.Authentication.TASK_DELEGATION_IDENTITY, wrappedDelHdr, null));
    Assert.assertEquals(403, callOn(studioServerAddr, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/ns1/connections/c1",
        Constants.Security.Authentication.TASK_DELEGATION_IDENTITY, wrappedDelHdr, null));
    Assert.assertEquals(403, callOn(studioServerAddr, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/ns1/connections",
        Constants.Security.Authentication.TASK_DELEGATION_IDENTITY, wrappedDelHdr, null));

    // TASK_WORKER token replayed at MANAGED edge is rejected
    assertRejectedAtManagedEdge(workerRoleHeader.substring(workerRoleHeader.indexOf(' ') + 1));

    // WorkerAuthenticationContext with no sidecar fails closed (no placeholder)
    WorkerAuthenticationContext workerCtx = injector.getInstance(WorkerAuthenticationContext.class);
    try {
      workerCtx.getPrincipal();
      Assert.fail("WorkerAuthenticationContext without sidecar must fail closed");
    } catch (IllegalStateException expected) {
      // expected
    }
  }

  /**
   * Attacker 4 (Compromised PreviewRunner): allowed on preview pull with matching pod ordinal,
   * rejected on mismatched pod ordinal, rejected on SYSTEM-only endpoints, rejected on write and
   * cross-namespace routes with wrapped user, and rejected at the MANAGED edge.
   */
  @Test
  public void testAttacker4CompromisedPreviewRunnerContained() throws Exception {
    String previewRoleHeader = signRoleHeader("preview-runner",
        UserIdentity.IdentifierType.PREVIEW_RUNNER,
        claimsCodec.encodeWorkerRoleClaims("preview-pod-7", null));
    String validPollerBody = GSON.toJson(new PreviewRequestPollerInfo(7, "uid-7", null));
    String spoofedPollerBody = GSON.toJson(new PreviewRequestPollerInfo(99, "uid-99", null));

    // Positive control: matching StatefulSet ordinal succeeds on real PreviewHttpHandlerInternal
    Assert.assertEquals(200, call("POST", "/v3Internal/previews/requests/pull",
        "preview-runner", previewRoleHeader, validPollerBody));
    // Negative: spoofed runner ordinal denied (403)
    Assert.assertEquals(403, call("POST", "/v3Internal/previews/requests/pull",
        "preview-runner", previewRoleHeader, spoofedPollerBody));
    // Negative: SYSTEM-only endpoints denied (403)
    Assert.assertEquals(403,
        call("GET", "/v3Internal/location/tmp/a", "preview-runner", previewRoleHeader, null));
    Assert.assertEquals(403, call("POST", "/v3/namespaces/ns1/data/datasets/ds1/admin/create",
        "preview-runner", previewRoleHeader, "{}"));
    Assert.assertEquals(403,
        call("POST", "/v1/execute/grant", "preview-runner", previewRoleHeader, "[]"));

    // PreviewRunner-wrapped user can GET own bound namespace key, NEVER PUT/DELETE or cross-ns
    Credential bobOuter = cipherService.wrapExternalCredential("bob", "oauth-bob");
    WrappedWorkerCredential wrappedBob = cipherService.wrapForWorker(
        WorkerScope.PREVIEW_RUNNER, "bob", bobOuter,
        new WorkerWrapContext(NS2, "preview-1", System.currentTimeMillis() + 60_000L));
    String wrappedBobHdr = Credential.CredentialType.EXTERNAL_ENCRYPTED.getQualifiedName()
        + " " + wrappedBob.getWireValue();
    Assert.assertEquals(200,
        call("GET", "/v3/namespaces/ns2/securekeys/k1", "bob", wrappedBobHdr, null));
    Assert.assertEquals(403,
        call("PUT", "/v3/namespaces/ns2/securekeys/k1", "bob", wrappedBobHdr, PUT_SECRET_BODY));
    Assert.assertEquals(403,
        call("DELETE", "/v3/namespaces/ns2/securekeys/k1", "bob", wrappedBobHdr, null));
    Assert.assertEquals(403,
        call("GET", "/v3/namespaces/ns1/securekeys/k1", "bob", wrappedBobHdr, null));
    // PreviewRunner-wrapped bob is bound to ns2 and lacks system OAuth secureKey grant -> 403
    Assert.assertEquals(403, callOn(studioServerAddr, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/github/credential/cred1",
        "bob", wrappedBobHdr, null));

    assertRejectedAtManagedEdge(previewRoleHeader.substring(previewRoleHeader.indexOf(' ') + 1));
  }

  /**
   * Attacker 5 (Compromised remote Runtime): run-bound {@code RUNTIME} token cannot call
   * {@code FileFetcher}, {@code DatasetAdminOp}, {@code PreviewPull}, or {@code RemotePrivileges}
   * grant; cannot read cross-namespace or system-namespace secure keys; cannot access other apps'
   * state or probe nonexistent namespaces; cannot cross the MANAGED edge; and cannot inject
   * {@code PENDING}, cross-run, or {@code PROGRAM_DESCRIPTOR} notifications through
   * {@link RuntimeProgramStatusValidator} or spoofed auditlog topics through
   * {@link RuntimeMessageValidator}.
   */
  @Test
  public void testAttacker5CompromisedRemoteRuntimeContained() throws Exception {
    ProgramRunId boundRun = new NamespaceId(TENANT_A).app("etl", "1.0")
        .program(ProgramType.WORKFLOW, "DataPipelineWorkflow").run(RunIds.generate());
    String runtimeHeader = signRoleHeader(claimsCodec.encodeRuntimeUsername(boundRun),
        UserIdentity.IdentifierType.RUNTIME, Collections.emptyList());
    String pullBody = GSON.toJson(new PreviewRequestPollerInfo(7, "uid-7", null));

    // Same-namespace secure key read allowed; cross-namespace and system namespace denied
    Assert.assertEquals(200, call("GET", "/v3/namespaces/tenantA/securekeys/k1",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader, null));
    Assert.assertEquals(403, call("GET", "/v3/namespaces/tenantB/securekeys/k1",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader, null));
    Assert.assertEquals(403, call("GET", "/v3/namespaces/system/securekeys/k1",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader, null));

    // Real SystemServiceEndpointAuthPolicyFragment("pipeline", "studio") over HTTP sockets:
    // RUNTIME allowed on bound /contexts/tenantA/connections/c1, denied on foreign /contexts/,
    // 2-segment connection listing, and non-allowlisted /namespaces/ routes.
    Assert.assertEquals(403, callOn(studioServerAddr, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/tenantB/connections/c1",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader, null));
    Assert.assertEquals(403, callOn(studioServerAddr, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/namespaces/tenantB/connections/c1",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader, null));
    Assert.assertEquals(403, callOn(studioServerAddr, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/namespaces/tenantA/connections/c1",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader, null));
    Assert.assertEquals(403, callOn(studioServerAddr, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/tenantA/connections",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader, null));
    Assert.assertEquals(200, callOn(studioServerAddr, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/tenantA/connections/c1",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader, null));
    // Unscoped RUNTIME token cannot read OAuth credentials (requires exact oauth:<p>/<c> claim);
    // scoped RUNTIME token can read only the exact granted provider/credential pair.
    Assert.assertEquals(403, callOn(studioServerAddr, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/github/credential/cred1",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader, null));
    String scopedRuntimeHeader = signRoleHeader(claimsCodec.encodeRuntimeUsername(boundRun),
        UserIdentity.IdentifierType.RUNTIME,
        Collections.singletonList("oauth:github/cred1"));
    Assert.assertEquals(200, callOn(studioServerAddr, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/github/credential/cred1",
        Constants.Security.Authentication.RUNTIME_IDENTITY, scopedRuntimeHeader, null));
    Assert.assertEquals(403, callOn(studioServerAddr, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/github/credential/cred2",
        Constants.Security.Authentication.RUNTIME_IDENTITY, scopedRuntimeHeader, null));

    // Real MetadataHttpHandler: RUNTIME denied on custom/singular-namespace foreign path and
    // instance-wide metadata search, while own bound-namespace custom entity succeeds.
    Assert.assertEquals(200, call("GET", "/v3/namespace/tenantA/customType/e1/metadata",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader, null));
    Assert.assertEquals(403, call("GET", "/v3/namespace/tenantB/customType/e1/metadata",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader, null));
    Assert.assertEquals(403, call("GET", "/v3/metadata/search?query=*",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader, null));

    // Real LogBufferHandler: RUNTIME allowed for its own bound WorkflowLoggingContext, denied on
    // spoofed WorkflowProgramLoggingContext targeting another workflow or another namespace.
    byte[] validLogBatch = encodeLogBatch(new WorkflowLoggingContext(
        TENANT_A, "etl", "DataPipelineWorkflow", boundRun.getRun()));
    Assert.assertEquals(200, callBytes(serverAddr, "POST", "/v1/logs/partitions/0/publish",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader, validLogBatch));
    byte[] spoofedWorkflowBatch = encodeLogBatch(new WorkflowProgramLoggingContext(
        TENANT_A, "etl", "otherWorkflow", boundRun.getRun(),
        ProgramType.SPARK, "SparkProg", RunIds.generate().getId()));
    Assert.assertEquals(403, callBytes(serverAddr, "POST", "/v1/logs/partitions/0/publish",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader, spoofedWorkflowBatch));
    byte[] foreignNsLogBatch = encodeLogBatch(new WorkflowProgramLoggingContext(
        TENANT_B, "etl", "DataPipelineWorkflow", boundRun.getRun(),
        ProgramType.SPARK, "SparkProg", RunIds.generate().getId()));
    Assert.assertEquals(403, callBytes(serverAddr, "POST", "/v1/logs/partitions/0/publish",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader, foreignNsLogBatch));

    // Real AppStateHandler + real DefaultAccessEnforcer:
    // - own bound app (tenantA/etl) -> 200
    // - another app in SAME namespace (tenantA/victimApp) -> 403
    // - nonexistent namespace (ghostNs/etl) -> 403 (never 404 existence oracle)
    Assert.assertEquals(200, call("GET", "/v3Internal/namespaces/tenantA/apps/etl/states/k1",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader, null));
    Assert.assertEquals(403, call("GET", "/v3Internal/namespaces/tenantA/apps/victimApp/states/k1",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader, null));
    Assert.assertEquals(403, call("GET", "/v3Internal/namespaces/ghostNs/apps/etl/states/k1",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader, null));

    // Forbidden internal control-plane endpoints
    Assert.assertEquals(403, call("GET", "/v3Internal/location/tmp/a",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader, null));
    Assert.assertEquals(403, call("POST", "/v3/namespaces/tenantA/data/datasets/ds1/admin/create",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader, "{}"));
    Assert.assertEquals(403, call("POST", "/v3Internal/previews/requests/pull",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader, pullBody));
    Assert.assertEquals(403, call("POST", "/v1/execute/grant",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader, "[]"));

    // RUNTIME token rejected at MANAGED edge
    assertRejectedAtManagedEdge(runtimeHeader.substring(runtimeHeader.indexOf(' ') + 1));

    // Default runtime monitor topics retain dataset audit.topic while excluding auditlog
    String runtimeTopics = cConf.get(Constants.RuntimeMonitor.TOPICS_CONFIGS);
    Assert.assertTrue("Default runtime monitor topics must retain audit.topic",
        runtimeTopics != null && runtimeTopics.contains("audit.topic"));
    Assert.assertFalse("Default runtime monitor topics must exclude auditlog.event.topic",
        runtimeTopics != null && runtimeTopics.toLowerCase().contains("auditlog"));

    CConfiguration enforcingConf = CConfiguration.copy(cConf);
    enforcingConf.setBoolean(Constants.RuntimeMonitor.RUNTIME_TOKEN_VALIDATION_ENABLED, true);
    RuntimeValidationReporter reporter = new RuntimeValidationReporter(
        enforcingConf, new NoOpMetricsCollectionService());
    RuntimeRequestValidator noInnerRunsValidator = new RuntimeRequestValidator() {
      @Override
      public ValidatedRuntimeRequest validate(ProgramRunId programRunId, HttpRequest request) {
        throw new UnsupportedOperationException();
      }

      @Override
      public Optional<ProgramRunId> getTopLevelRun(ProgramRunId programRunId) {
        return Optional.empty();
      }
    };
    String statusTopic = enforcingConf.get(Constants.AppFabric.PROGRAM_STATUS_EVENT_TOPIC);
    RuntimeProgramStatusValidator statusValidator =
        new RuntimeProgramStatusValidator(noInnerRunsValidator, reporter);
    RuntimeProgramStatusValidator.RequestValidator reqValidator =
        statusValidator.newRequestValidator(boundRun, statusTopic);

    // Positive control 1: valid RUNNING notification for boundRun is forwarded
    Map<String, String> validRunningProps = new HashMap<>();
    validRunningProps.put(ProgramOptionConstants.PROGRAM_RUN_ID, GSON.toJson(boundRun));
    validRunningProps.put(ProgramOptionConstants.PROGRAM_STATUS, ProgramRunStatus.RUNNING.name());
    validRunningProps.put(ProgramOptionConstants.LOGICAL_START_TIME,
        Long.toString(System.currentTimeMillis()));
    String validRunningMsg = GSON.toJson(
        new Notification(Notification.Type.PROGRAM_STATUS, validRunningProps));
    Assert.assertEquals("Valid bound-run RUNNING notification must be forwarded",
        RuntimeProgramStatusValidator.Action.FORWARD,
        reqValidator.apply(validRunningMsg.getBytes(StandardCharsets.UTF_8)));

    // Negative 1: PENDING control trigger is skipped
    Map<String, String> pendingProps = new HashMap<>();
    pendingProps.put(ProgramOptionConstants.PROGRAM_RUN_ID, GSON.toJson(boundRun));
    pendingProps.put(ProgramOptionConstants.PROGRAM_STATUS, ProgramRunStatus.PENDING.name());
    String pendingMsg = GSON.toJson(
        new Notification(Notification.Type.PROGRAM_STATUS, pendingProps));
    Assert.assertEquals("Runtime relay must reject PENDING control triggers",
        RuntimeProgramStatusValidator.Action.SKIP,
        reqValidator.apply(pendingMsg.getBytes(StandardCharsets.UTF_8)));

    // Negative 2: cross-run RUNNING notification (otherwise valid with LOGICAL_START_TIME) skipped
    ProgramRunId otherRun = new NamespaceId(TENANT_B).app("victim", "1.0")
        .program(ProgramType.SPARK, "SparkProg").run(RunIds.generate());
    Map<String, String> crossRunProps = new HashMap<>();
    crossRunProps.put(ProgramOptionConstants.PROGRAM_RUN_ID, GSON.toJson(otherRun));
    crossRunProps.put(ProgramOptionConstants.PROGRAM_STATUS, ProgramRunStatus.RUNNING.name());
    crossRunProps.put(ProgramOptionConstants.LOGICAL_START_TIME,
        Long.toString(System.currentTimeMillis()));
    String crossRunMsg = GSON.toJson(
        new Notification(Notification.Type.PROGRAM_STATUS, crossRunProps));
    Assert.assertEquals("Runtime relay must reject cross-run PROGRAM_STATUS",
        RuntimeProgramStatusValidator.Action.SKIP,
        reqValidator.apply(crossRunMsg.getBytes(StandardCharsets.UTF_8)));

    // Positive control 2: well-formed inner workflow STARTING without PROGRAM_DESCRIPTOR forwards
    ProgramRunId validInnerSparkRun = new NamespaceId(TENANT_A).app("etl", "1.0")
        .program(ProgramType.SPARK, "InnerSparkValid").run(RunIds.generate());
    Map<String, String> validInnerProps = buildValidInnerStartingProps(boundRun,
        validInnerSparkRun);
    String validInnerMsg = GSON.toJson(
        new Notification(Notification.Type.PROGRAM_STATUS, validInnerProps));
    Assert.assertEquals("Valid inner workflow STARTING without PROGRAM_DESCRIPTOR must forward",
        RuntimeProgramStatusValidator.Action.FORWARD,
        reqValidator.apply(validInnerMsg.getBytes(StandardCharsets.UTF_8)));

    // Negative 3: identical well-formed inner STARTING with PROGRAM_DESCRIPTOR added is rejected
    ProgramRunId descriptorSparkRun = new NamespaceId(TENANT_A).app("etl", "1.0")
        .program(ProgramType.SPARK, "InnerSparkDescriptor").run(RunIds.generate());
    Map<String, String> descriptorProps = buildValidInnerStartingProps(boundRun,
        descriptorSparkRun);
    descriptorProps.put(ProgramOptionConstants.PROGRAM_DESCRIPTOR, "{}");
    String descriptorMsg = GSON.toJson(
        new Notification(Notification.Type.PROGRAM_STATUS, descriptorProps));
    Assert.assertEquals("Runtime relay must reject inner STARTING carrying PROGRAM_DESCRIPTOR",
        RuntimeProgramStatusValidator.Action.SKIP,
        reqValidator.apply(descriptorMsg.getBytes(StandardCharsets.UTF_8)));

    // RuntimeMessageValidator classifies control-plane auditlog topic as OTHER and drops it
    RuntimeMessageValidator messageValidator = new RuntimeMessageValidator(enforcingConf);
    String auditLogTopic = enforcingConf.get(Constants.AuditLogging.AUDIT_LOG_EVENT_TOPIC);
    RuntimeMessageValidator.TopicKind auditLogKind =
        messageValidator.classifyTopic(auditLogTopic + "0");
    Assert.assertEquals(RuntimeMessageValidator.TopicKind.OTHER, auditLogKind);
    Assert.assertEquals(RuntimeMessageValidator.Decision.DROP_AND_COUNT,
        messageValidator.validate(auditLogKind, "{}".getBytes(StandardCharsets.UTF_8), boundRun));
  }

  /**
   * Builds a valid inner-workflow {@link ProgramRunStatus#STARTING} notification property map
   * omitting {@code PROGRAM_DESCRIPTOR} so tests can isolate descriptor rejection cleanly.
   */
  private static Map<String, String> buildValidInnerStartingProps(ProgramRunId workflowRun,
      ProgramRunId innerRun) {
    Map<String, String> sysArgs = new HashMap<>();
    sysArgs.put(ProgramOptionConstants.WORKFLOW_NAME, workflowRun.getProgram());
    sysArgs.put(ProgramOptionConstants.WORKFLOW_RUN_ID, workflowRun.getRun());
    sysArgs.put(ProgramOptionConstants.WORKFLOW_NODE_ID, "node-spark-1");
    sysArgs.put(SystemArguments.PROFILE_NAME, ProfileId.NATIVE.getScopedName());

    Map<String, String> props = new HashMap<>();
    props.put(ProgramOptionConstants.PROGRAM_RUN_ID, GSON.toJson(innerRun));
    props.put(ProgramOptionConstants.PROGRAM_STATUS, ProgramRunStatus.STARTING.name());
    props.put(ProgramOptionConstants.PROGRAM_ARTIFACT_ID,
        GSON.toJson(new ArtifactId(innerRun.getNamespace(), "etl-artifact", "1.0.0")));
    props.put(ProgramOptionConstants.SYSTEM_OVERRIDES, GSON.toJson(sysArgs));
    props.put(ProgramOptionConstants.USER_OVERRIDES, "{}");
    return props;
  }

  private static void assertRejectedAtManagedEdge(String rawToken) throws Exception {
    DefaultFullHttpRequest req = new DefaultFullHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/namespaces");
    req.headers().set(HttpHeaderNames.AUTHORIZATION, "Bearer " + rawToken);
    Assert.assertFalse("Non-EXTERNAL token must be rejected at MANAGED edge",
        managedEdgeExtractor.extract(req).success());
  }

  private static String signRoleHeader(String username, UserIdentity.IdentifierType type,
      List<String> groups) throws IOException {
    long now = System.currentTimeMillis();
    AccessToken token = tokenManager.signIdentifier(
        new UserIdentity(username, type, groups, now, now + 60_000L));
    return Credential.CredentialType.INTERNAL.getQualifiedName() + " "
        + Base64.getEncoder().encodeToString(tokenCodec.encode(token));
  }

  private static String formatCred(Credential credential) {
    return credential.getType().getQualifiedName() + " " + credential.getValue();
  }

  /**
   * Executes an HTTP request against {@link #masterServer} and returns the HTTP status code.
   */
  private static int call(String method, String path, @Nullable String userId,
      @Nullable String tokenHeader, @Nullable String body) throws IOException {
    return callOn(serverAddr, method, path, userId, tokenHeader, body);
  }

  /**
   * Executes an HTTP request against {@code targetAddr} and returns the HTTP status code.
   */
  private static int callOn(InetSocketAddress targetAddr, String method, String path,
      @Nullable String userId, @Nullable String tokenHeader, @Nullable String body)
      throws IOException {
    byte[] payload = body == null ? null : body.getBytes(StandardCharsets.UTF_8);
    return callBytes(targetAddr, method, path, userId, tokenHeader, payload);
  }

  /**
   * Executes an HTTP request with optional binary payload against {@code targetAddr} and returns
   * the HTTP status code.
   */
  private static int callBytes(InetSocketAddress targetAddr, String method, String path,
      @Nullable String userId, @Nullable String tokenHeader, @Nullable byte[] payload)
      throws IOException {
    URL url = new URL("http", targetAddr.getHostName(), targetAddr.getPort(), path);
    HttpURLConnection conn = (HttpURLConnection) url.openConnection();
    conn.setRequestMethod(method);
    if (userId != null) {
      conn.setRequestProperty(Constants.Security.Headers.USER_ID, userId);
    }
    if (tokenHeader != null) {
      conn.setRequestProperty(Constants.Security.Headers.RUNTIME_TOKEN, tokenHeader);
    }
    if (payload != null) {
      conn.setDoOutput(true);
      conn.setRequestProperty("Content-Type", "application/octet-stream");
      try (OutputStream out = conn.getOutputStream()) {
        out.write(payload);
      }
    }
    try {
      return conn.getResponseCode();
    } finally {
      conn.disconnect();
    }
  }

  /**
   * Serializes a single log event carrying {@code loggingContext} into the Avro byte-array format
   * consumed by {@link LogBufferHandler#publish}.
   */
  private static byte[] encodeLogBatch(LoggingContext loggingContext) throws IOException {
    LoggingEvent event = new LoggingEvent();
    event.setLevel(Level.INFO);
    event.setLoggerName("redteam.logger");
    event.setMessage("redteam-log");
    event.setTimeStamp(System.currentTimeMillis());
    LoggingEventSerializer serializer = new LoggingEventSerializer();
    byte[] encodedEvent = serializer.toBytes(new LogMessage(event, loggingContext));
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    Encoder encoder = EncoderFactory.get().directBinaryEncoder(out, null);
    DatumWriter<List<ByteBuffer>> writer = new GenericDatumWriter<>(
        Schema.createArray(Schema.create(Schema.Type.BYTES)));
    writer.write(Collections.singletonList(ByteBuffer.wrap(encodedEvent)), encoder);
    encoder.flush();
    return out.toByteArray();
  }

  /**
   * Minimal unannotated system-service stub mounted behind the real
   * {@code SystemServiceEndpointAuthPolicyFragment("pipeline", "studio")} policy to verify dynamic
   * raw-path rules and {@link StrictCredentialVerifier} namespace binding over live HTTP sockets.
   */
  public static final class StudioProxyStubHandler extends AbstractHttpHandler {

    private final InternalCallAuthorizer authorizer;
    private final AccessEnforcer accessEnforcer;
    private final AuthenticationContext authenticationContext;

    StudioProxyStubHandler(InternalCallAuthorizer authorizer, AccessEnforcer accessEnforcer,
        AuthenticationContext authenticationContext) {
      this.authorizer = authorizer;
      this.accessEnforcer = accessEnforcer;
      this.authenticationContext = authenticationContext;
    }

    @GET
    @Path("/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/{ns}/connections")
    public void listConnections(HttpRequest request, HttpResponder responder,
        @PathParam("ns") String ns) throws Exception {
      authorizer.requireTier(CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER);
      responder.sendString(HttpResponseStatus.OK, ns);
    }

    @GET
    @Path("/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/{ns}/connections/{conn}")
    public void getContextConnection(HttpRequest request, HttpResponder responder,
        @PathParam("ns") String ns, @PathParam("conn") String conn) throws Exception {
      authorizer.requireTier(CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER,
          CallerTrustTier.RUNTIME);
      accessEnforcer.enforce(new ConnectionEntityId(ns, conn), authenticationContext.getPrincipal(),
          EnumSet.of(StandardPermission.GET, StandardPermission.USE));
      responder.sendString(HttpResponseStatus.OK, ns + "/" + conn);
    }

    @GET
    @Path("/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/namespaces/{ns}/connections/{conn}")
    public void getNamespaceConnection(HttpRequest request, HttpResponder responder,
        @PathParam("ns") String ns, @PathParam("conn") String conn) throws Exception {
      authorizer.requireTier(CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER);
      responder.sendString(HttpResponseStatus.OK, ns + "/" + conn);
    }

    @GET
    @Path("/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/"
        + "{provider}/credential/{credential}")
    public void getOAuthCredential(HttpRequest request, HttpResponder responder,
        @PathParam("provider") String provider, @PathParam("credential") String credential)
        throws Exception {
      authorizer.requireTier(CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER,
          CallerTrustTier.RUNTIME);
      String key = "oauthrefreshtoken-"
          + provider.toLowerCase(Locale.ROOT) + "-" + credential.toLowerCase(Locale.ROOT);
      accessEnforcer.enforce(NamespaceId.SYSTEM.secureKey(key),
          authenticationContext.getPrincipal(), StandardPermission.GET);
      responder.sendString(HttpResponseStatus.OK, NamespaceId.SYSTEM.getNamespace() + "/" + key);
    }
  }

  /**
   * Minimal in-memory delegate backing the real {@link DefaultSecureStoreService} and
   * {@link SecureStoreHandler} in this test.
   */
  private static final class InMemorySecureStoreDelegate extends AbstractIdleService
      implements SecureStoreService {

    private final Map<String, Map<String, SecureStoreData>> store = new ConcurrentHashMap<>();

    void seed(String namespace, String name, String value) {
      SecureStoreMetadata meta = new SecureStoreMetadata(name, "seeded",
          System.currentTimeMillis(), Collections.emptyMap());
      store.computeIfAbsent(namespace, k -> new ConcurrentHashMap<>())
          .put(name, new SecureStoreData(meta, value.getBytes(StandardCharsets.UTF_8)));
    }

    @Override
    public List<SecureStoreMetadata> list(String namespace) {
      Map<String, SecureStoreData> nsMap = store.get(namespace);
      if (nsMap == null) {
        return Collections.emptyList();
      }
      List<SecureStoreMetadata> list = new ArrayList<>();
      for (SecureStoreData data : nsMap.values()) {
        list.add(data.getMetadata());
      }
      return list;
    }

    @Override
    public SecureStoreData get(String namespace, String name) throws Exception {
      Map<String, SecureStoreData> nsMap = store.get(namespace);
      SecureStoreData data = nsMap == null ? null : nsMap.get(name);
      if (data == null) {
        throw new NotFoundException(namespace + "/" + name);
      }
      return data;
    }

    @Override
    public void put(String namespace, String name, String data, @Nullable String description,
        Map<String, String> properties) {
      SecureStoreMetadata meta = new SecureStoreMetadata(name, description,
          System.currentTimeMillis(), properties == null ? Collections.emptyMap() : properties);
      store.computeIfAbsent(namespace, k -> new ConcurrentHashMap<>())
          .put(name, new SecureStoreData(meta, data.getBytes(StandardCharsets.UTF_8)));
    }

    @Override
    public void delete(String namespace, String name) {
      Map<String, SecureStoreData> nsMap = store.get(namespace);
      if (nsMap != null) {
        nsMap.remove(name);
      }
    }

    @Override
    protected void startUp() {
      // no-op
    }

    @Override
    protected void shutDown() {
      // no-op
    }
  }
}
