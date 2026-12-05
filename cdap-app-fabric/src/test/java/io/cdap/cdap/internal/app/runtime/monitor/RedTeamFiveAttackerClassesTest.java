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

import com.google.gson.Gson;
import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.TypeLiteral;
import com.google.inject.name.Names;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.common.app.RunIds;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.encryption.AeadCipher;
import io.cdap.cdap.common.encryption.AeadCredentialCipherService;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.WorkerWrapContext;
import io.cdap.cdap.common.encryption.WrappedWorkerCredential;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.http.CommonNettyHttpServiceBuilder;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.common.namespace.NamespaceQueryAdmin;
import io.cdap.cdap.common.security.auth.CallerIdentityAccessor;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.ChannelAuthenticationMode;
import io.cdap.cdap.common.security.auth.EndpointAuthPolicyFragment;
import io.cdap.cdap.common.security.auth.EndpointAuthRule;
import io.cdap.cdap.common.security.auth.InternalCallAuthorizer;
import io.cdap.cdap.common.security.auth.ServiceEndpointAuthPolicy;
import io.cdap.cdap.common.security.auth.TaskDelegationTokenIssuer;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.gateway.handlers.AppStateHandler;
import io.cdap.cdap.internal.app.runtime.ProgramOptionConstants;
import io.cdap.cdap.internal.app.services.ApplicationLifecycleService;
import io.cdap.cdap.proto.Notification;
import io.cdap.cdap.proto.ProgramRunStatus;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.AccessTokenIdentityExtractor;
import io.cdap.cdap.security.auth.AccessTokenValidator;
import io.cdap.cdap.security.auth.AuthenticationMode;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.auth.UserIdentityCodec;
import io.cdap.cdap.security.auth.context.AuthenticationContextModules;
import io.cdap.cdap.security.auth.context.WorkerAuthenticationContext;
import io.cdap.cdap.security.auth.verifier.StrictCredentialVerifier;
import io.cdap.cdap.security.auth.verifier.VerifiedPrincipalResolver;
import io.cdap.cdap.security.authorization.AccessControllerInstantiator;
import io.cdap.cdap.security.authorization.AuthorizationEnforcementModule;
import io.cdap.cdap.security.authorization.DefaultAccessEnforcer;
import io.cdap.cdap.security.authorization.InternalAccessEnforcer;
import io.cdap.cdap.security.authorization.SecurityMetricsService;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.guice.HttpServerSecurityModule;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.authorization.AccessControllerSpi;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.encryption.CipherOperationException;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import javax.crypto.Cipher;
import javax.crypto.KeyGenerator;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import javax.ws.rs.DELETE;
import javax.ws.rs.GET;
import javax.ws.rs.POST;
import javax.ws.rs.PUT;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import org.apache.hadoop.conf.Configuration;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * End-to-end red-team negative security matrix covering all 5 attacker classes defined in §7.2(5):
 *
 * <ol>
 *   <li>Unauthenticated in-cluster peer</li>
 *   <li>Low-privilege direct {@code EXTERNAL_USER}</li>
 *   <li>Compromised {@code TaskWorker}</li>
 *   <li>Compromised {@code PreviewRunner}</li>
 *   <li>Compromised Dataproc {@code RUNTIME}</li>
 * </ol>
 */
public class RedTeamFiveAttackerClassesTest {

  private static Injector injector;
  private static CConfiguration cConf;
  private static TokenManager tokenManager;
  private static Codec<AccessToken> tokenCodec;
  private static CredentialCipherService cipherService;
  private static TokenClaimsCodec claimsCodec;
  private static TaskDelegationTokenIssuer delegationIssuer;
  private static AccessTokenIdentityExtractor managedEdgeExtractor;
  private static NettyHttpService masterServer;
  private static InetSocketAddress serverAddr;

  @BeforeClass
  public static void setUpClass() throws Exception {
    AeadCipher aesGcmCipher = new AesGcmTestCipher();

    cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.set(Constants.Security.Authentication.MODE, AuthenticationMode.PROXY.name());
    cConf.setBoolean(Constants.Security.Authentication.PROPAGATE_USER_CREDENTIAL, true);
    cConf.setBoolean(Constants.Security.Authentication.PROXY_REQUIRE_CREDENTIAL, true);
    cConf.set(Constants.Security.Encryption.USER_CREDENTIAL_ENCRYPTION_CIPHER_NAME, "TEST_CIPHER");
    SConfiguration sConf = SConfiguration.create();
    sConf.setBoolean(Constants.Security.Authentication.USER_CREDENTIAL_ENCRYPTION_ENABLED, true);

    AccessControllerInstantiator instantiator =
        org.mockito.Mockito.mock(AccessControllerInstantiator.class);
    org.mockito.Mockito.when(instantiator.get())
        .thenReturn(org.mockito.Mockito.mock(AccessControllerSpi.class));
    AuthenticationContext masterAuthContext = () -> {
      String uid = SecurityRequestContext.getUserId();
      Credential cred =
          SecurityRequestContext.getUserCredential();
      return new Principal(
          uid == null ? "" : uid, Principal.PrincipalType.USER, cred);
    };

    injector = Guice.createInjector(
        new IOModule(),
        new ConfigModule(cConf, new Configuration(), sConf),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new AuthorizationEnforcementModule()
            .getInMemoryModules(),
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(AeadCipher.class)
                .annotatedWith(Names.named(
                    UserCredentialAeadEncryptionModule.USER_CREDENTIAL_ENCRYPTION))
                .toInstance(aesGcmCipher);
            bind(CredentialCipherService.class).to(AeadCredentialCipherService.class);
            bind(AccessControllerInstantiator.class).toInstance(instantiator);
            bind(MetricsCollectionService.class)
                .toInstance(new NoOpMetricsCollectionService());
            bind(AuthenticationContext.class).toInstance(masterAuthContext);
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
    managedEdgeExtractor = new AccessTokenIdentityExtractor(
        validator, tokenCodec,
        injector.getInstance(UserIdentityCodec.class));

    EndpointAuthRule previewPullRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.SYSTEM, CallerTrustTier.PREVIEW_RUNNER)
        .build();
    EndpointAuthRule secureReadRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER,
            CallerTrustTier.RUNTIME)
        .allowWorkerWrappedExternal(WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER)
        .allowWorkerWrappedTaskDelegation(WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER)
        .build();
    EndpointAuthRule appStateRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER,
            CallerTrustTier.RUNTIME)
        .build();
    EndpointAuthPolicyFragment fragment = new EndpointAuthPolicyFragment.Builder("redteam-master")
        .addRule(MasterTargetHandler.class, "pullPreview", "POST", previewPullRule)
        .addRule(MasterTargetHandler.class, "getSecureKey", "GET", secureReadRule)
        .addRule(MasterTargetHandler.class, "getStudioConnection", "GET", secureReadRule)
        .addRule(AppStateHandler.class, "getState", "GET", appStateRule)
        .build();
    ServiceEndpointAuthPolicy policy =
        new ServiceEndpointAuthPolicy(Collections.singleton(fragment));

    // Real Guice-wired DefaultAccessEnforcer (with internalAuthEnabled=true) + real AppStateHandler
    AccessEnforcer realAccessEnforcer =
        injector.getInstance(AccessEnforcer.class);
    Assert.assertTrue("Expected real DefaultAccessEnforcer",
        realAccessEnforcer instanceof DefaultAccessEnforcer);

    ApplicationLifecycleService appLifecycle =
        org.mockito.Mockito.mock(ApplicationLifecycleService.class);
    org.mockito.Mockito.when(appLifecycle.getState(org.mockito.Matchers.any()))
        .thenReturn(Optional.of("state-value".getBytes(
            StandardCharsets.UTF_8)));
    NamespaceQueryAdmin nsQueryAdmin = org.mockito.Mockito.mock(NamespaceQueryAdmin.class);
    org.mockito.Mockito.when(nsQueryAdmin.exists(new NamespaceId("tenantA"))).thenReturn(true);
    org.mockito.Mockito.when(nsQueryAdmin.exists(new NamespaceId("ghostNs"))).thenReturn(false);

    AppStateHandler realAppStateHandler = new AppStateHandler(
        appLifecycle, nsQueryAdmin, realAccessEnforcer, masterAuthContext,
        injector.getInstance(CallerIdentityAccessor.class));

    masterServer = new CommonNettyHttpServiceBuilder(
        cConf, "master-redteam", new NoOpMetricsCollectionService(),
        ChannelAuthenticationMode.STRICT, policy, verifier, null)
        .setHost("127.0.0.1")
        .setPort(0)
        .setHttpHandlers(new MasterTargetHandler(authorizer), realAppStateHandler)
        .build();
    masterServer.start();
    serverAddr = masterServer.getBindAddress();
  }

  @AfterClass
  public static void tearDownClass() throws Exception {
    if (masterServer != null) {
      masterServer.stop();
    }
    if (tokenManager != null) {
      Services.stopAndWait(tokenManager);
    }
  }

  /**
   * Attacker 1 (Unauthenticated peer): every internal master and /v3 endpoint returns 401.
   */
  @Test
  public void testAttacker1UnauthenticatedPeerRejectedEverywhere() throws Exception {
    Assert.assertEquals(401, call("GET", "/v3Internal/filefetcher/tmp/a", null, null));
    Assert.assertEquals(401, call("POST", "/v3Internal/previews/requests/pull", null, null));
    Assert.assertEquals(401, call("POST", "/v1/execute/grant", null, null));
    Assert.assertEquals(401, call("POST", "/v3Internal/dataset/admin/create", null, null));
    Assert.assertEquals(401, call("GET", "/v3/namespaces/ns1/securekeys/k1", null, null));
    Assert.assertEquals(401, call("PUT", "/v3/namespaces/ns1/securekeys/k1", null, null));
  }

  /**
   * Attacker 2 (Low-privilege direct EXTERNAL_USER): cannot call SYSTEM-only internal admin routes
   * and cannot impersonate another user by replaying Layer-1 AEAD ciphertext under another
   * {@code CDAP-UserId}.
   */
  @Test
  public void testAttacker2LowPrivilegeDirectUserBlockedFromInternalAndCrossUserReplay()
      throws Exception {
    Credential aliceEnc = cipherService.wrapExternalCredential("alice", "oauth-alice");
    String aliceHeader = formatCred(aliceEnc);

    // Allowed on /v3 read route
    Assert.assertEquals(200, call("GET", "/v3/namespaces/ns1/securekeys/k1", "alice", aliceHeader));
    // Denied (403) on SYSTEM-only internal routes
    Assert.assertEquals(403, call("GET", "/v3Internal/filefetcher/tmp/a", "alice", aliceHeader));
    Assert.assertEquals(403, call("POST", "/v1/execute/grant", "alice", aliceHeader));
    Assert.assertEquals(403,
        call("POST", "/v3Internal/dataset/admin/create", "alice", aliceHeader));
    Assert.assertEquals(403,
        call("POST", "/v3Internal/previews/requests/pull", "alice", aliceHeader));
    // Cross-user AEAD replay under bob -> 401
    Assert.assertEquals(401, call("GET", "/v3/namespaces/ns1/securekeys/k1", "bob", aliceHeader));
  }

  /**
   * Attacker 3 (Compromised TaskWorker): cannot pull previews, cannot use legacy
   * {@code empty-worker-user-credential}, cannot PUT/DELETE secure keys with wrapped user or
   * TASK_DELEGATION, cannot read unauthorized secure key with PAT-scoped delegation, cannot replay
   * TASK_WORKER token at MANAGED edge, and {@link WorkerAuthenticationContext} fails closed without
   * a sidecar supplier.
   */
  @Test
  public void testAttacker3CompromisedTaskWorkerContained() throws Exception {
    String workerRoleHeader = signRoleHeader("task-worker", UserIdentity.IdentifierType.TASK_WORKER,
        claimsCodec.encodeWorkerRoleClaims("task-worker-pod-1", null));

    // TASK_WORKER cannot pull previews or touch SYSTEM-only endpoints
    Assert.assertEquals(403,
        call("POST", "/v3Internal/previews/requests/pull", "task-worker", workerRoleHeader));
    Assert.assertEquals(403,
        call("GET", "/v3Internal/filefetcher/tmp/a", "task-worker", workerRoleHeader));
    Assert.assertEquals(403,
        call("POST", "/v3Internal/dataset/admin/create", "task-worker", workerRoleHeader));
    Assert.assertEquals(403,
        call("POST", "/v1/execute/grant", "task-worker", workerRoleHeader));

    // Legacy placeholder backdoor rejected with 401
    Assert.assertEquals(401, call("GET", "/v3/namespaces/ns1/securekeys/k1",
        "empty-worker-user-id", "CDAP-Internal empty-worker-user-credential"));

    // Worker-wrapped EXTERNAL_USER can GET securekeys, NEVER PUT/DELETE
    Credential aliceLayer1 = cipherService.wrapExternalCredential("alice", "oauth-alice");
    WrappedWorkerCredential wrappedAlice = cipherService.wrapForWorker(
        WorkerScope.TASK_WORKER, "alice", aliceLayer1,
        new WorkerWrapContext("ns1", "task-1", System.currentTimeMillis() + 60_000L));
    String wrappedAliceHdr = wrappedAlice.getWireType().getQualifiedName()
        + " " + wrappedAlice.getWireValue();
    Assert.assertEquals(200,
        call("GET", "/v3/namespaces/ns1/securekeys/k1", "alice", wrappedAliceHdr));
    Assert.assertEquals(403,
        call("PUT", "/v3/namespaces/ns1/securekeys/k1", "alice", wrappedAliceHdr));
    Assert.assertEquals(403,
        call("DELETE", "/v3/namespaces/ns1/securekeys/k1", "alice", wrappedAliceHdr));

    // Multi-/namespaces/ smuggling via system-app proxy prefix blocked (403)
    Assert.assertEquals(403, call("GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/namespaces/victim/connections/c1",
        "alice", wrappedAliceHdr));
    Assert.assertEquals(200, call("GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/namespaces/ns1/connections/c1",
        "alice", wrappedAliceHdr));

    // TASK_DELEGATION scoped to key:git-pat cannot read key:db-secret
    Credential delCred = delegationIssuer.mintTaskDelegationToken(
        "task-2", "ns1", "alice", "git-pat", 60_000L);
    WrappedWorkerCredential wrappedDel = cipherService.wrapForWorker(
        WorkerScope.TASK_WORKER, Constants.Security.Authentication.TASK_DELEGATION_IDENTITY,
        delCred, new WorkerWrapContext("ns1", "task-2", System.currentTimeMillis() + 60_000L));
    String wrappedDelHdr = wrappedDel.getWireType().getQualifiedName()
        + " " + wrappedDel.getWireValue();
    Assert.assertEquals(200, call("GET", "/v3/namespaces/ns1/securekeys/git-pat",
        Constants.Security.Authentication.TASK_DELEGATION_IDENTITY, wrappedDelHdr));
    Assert.assertEquals(403, call("GET", "/v3/namespaces/ns1/securekeys/db-secret",
        Constants.Security.Authentication.TASK_DELEGATION_IDENTITY, wrappedDelHdr));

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
   * Attacker 4 (Compromised PreviewRunner): allowed on preview pull with valid pod claim, but
   * rejected on SYSTEM-only endpoints, rejected on write routes with wrapped user, and rejected at
   * the MANAGED edge.
   */
  @Test
  public void testAttacker4CompromisedPreviewRunnerContained() throws Exception {
    String previewRoleHeader = signRoleHeader("preview-runner",
        UserIdentity.IdentifierType.PREVIEW_RUNNER,
        claimsCodec.encodeWorkerRoleClaims("preview-pod-7", null));

    Assert.assertEquals(200,
        call("POST", "/v3Internal/previews/requests/pull", "preview-runner", previewRoleHeader));
    Assert.assertEquals(403,
        call("GET", "/v3Internal/filefetcher/tmp/a", "preview-runner", previewRoleHeader));
    Assert.assertEquals(403,
        call("POST", "/v3Internal/dataset/admin/create", "preview-runner", previewRoleHeader));
    Assert.assertEquals(403,
        call("POST", "/v1/execute/grant", "preview-runner", previewRoleHeader));

    // PreviewRunner-wrapped credential cannot be replayed on TaskWorker-only or PUT routes
    Credential bobLayer1 = cipherService.wrapExternalCredential("bob", "oauth-bob");
    WrappedWorkerCredential wrappedBob = cipherService.wrapForWorker(
        WorkerScope.PREVIEW_RUNNER, "bob", bobLayer1,
        new WorkerWrapContext("ns2", "preview-1", System.currentTimeMillis() + 60_000L));
    String wrappedBobHdr = Credential.CredentialType.EXTERNAL_ENCRYPTED.getQualifiedName()
        + " " + wrappedBob.getWireValue();
    Assert.assertEquals(403,
        call("PUT", "/v3/namespaces/ns2/securekeys/k1", "bob", wrappedBobHdr));

    assertRejectedAtManagedEdge(previewRoleHeader.substring(previewRoleHeader.indexOf(' ') + 1));
  }

  /**
   * Attacker 5 (Compromised Dataproc Runtime): run-bound {@code RUNTIME} token cannot call
   * {@code FileFetcher}, {@code DatasetAdminOp}, {@code PreviewPull}, or {@code RemotePrivileges}
   * grant; cannot read cross-namespace secure keys; cannot cross the MANAGED edge; and cannot
   * inject {@code PROVISIONING}/{@code PENDING}, cross-run, or {@code PROGRAM_DESCRIPTOR}
   * notifications through {@link RuntimeProgramStatusValidator} or spoofed/auditlog topics
   * through {@link RuntimeMessageValidator}.
   */
  @Test
  public void testAttacker5CompromisedDataprocRuntimeContained() throws Exception {
    ProgramRunId boundRun = new NamespaceId("tenantA").app("etl", "1.0")
        .program(ProgramType.WORKFLOW, "DataPipelineWorkflow").run(RunIds.generate());
    String runtimeHeader = signRoleHeader(claimsCodec.encodeRuntimeUsername(boundRun),
        UserIdentity.IdentifierType.RUNTIME, Collections.emptyList());

    // Same-namespace secure key read allowed; cross-namespace denied!
    Assert.assertEquals(200, call("GET", "/v3/namespaces/tenantA/securekeys/k1",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader));
    Assert.assertEquals(403, call("GET", "/v3/namespaces/tenantB/securekeys/k1",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader));

    // Multi-/namespaces/ smuggling via system-app proxy prefix blocked (403)
    Assert.assertEquals(403, call("GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/namespaces/tenantB/connections/c1",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader));

    // Real AppStateHandler + real DefaultAccessEnforcer:
    // - own bound app (tenantA/etl) -> 200
    // - another app in SAME namespace (tenantA/victimApp) -> 403
    // - nonexistent namespace (ghostNs/etl) -> 403 (NOT 404 oracle!)
    Assert.assertEquals(200, call("GET", "/v3Internal/namespaces/tenantA/apps/etl/states/k1",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader));
    Assert.assertEquals(403, call("GET", "/v3Internal/namespaces/tenantA/apps/victimApp/states/k1",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader));
    Assert.assertEquals(403, call("GET", "/v3Internal/namespaces/ghostNs/apps/etl/states/k1",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader));

    // Forbidden internal control-plane endpoints
    Assert.assertEquals(403, call("GET", "/v3Internal/filefetcher/tmp/a",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader));
    Assert.assertEquals(403, call("POST", "/v3Internal/dataset/admin/create",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader));
    Assert.assertEquals(403, call("POST", "/v3Internal/previews/requests/pull",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader));
    Assert.assertEquals(403, call("POST", "/v1/execute/grant",
        Constants.Security.Authentication.RUNTIME_IDENTITY, runtimeHeader));

    // RUNTIME token rejected at MANAGED edge
    assertRejectedAtManagedEdge(runtimeHeader.substring(runtimeHeader.indexOf(' ') + 1));

    // Default runtime monitor topics retain dataset audit.topic (validated by
    // RuntimeMessageValidator#validateAudit) while excluding control-plane auditlog.event.topic
    String runtimeTopics = cConf.get(Constants.RuntimeMonitor.TOPICS_CONFIGS);
    Assert.assertTrue("Default runtime monitor topics must retain audit.topic",
        runtimeTopics != null && runtimeTopics.contains("audit.topic"));
    Assert.assertFalse("Default runtime monitor topics must exclude auditlog.event.topic",
        runtimeTopics != null && runtimeTopics.toLowerCase().contains("auditlog"));

    Gson gson = new Gson();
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

    Map<String, String> provProps = new HashMap<>();
    provProps.put(ProgramOptionConstants.PROGRAM_RUN_ID, gson.toJson(boundRun));
    provProps.put(ProgramOptionConstants.PROGRAM_STATUS, ProgramRunStatus.PENDING.name());
    String provMsg = gson.toJson(
        new Notification(Notification.Type.PROGRAM_STATUS, provProps));
    Assert.assertEquals("Runtime relay must reject PENDING/PROVISIONING control triggers",
        RuntimeProgramStatusValidator.Action.SKIP,
        reqValidator.apply(provMsg.getBytes(StandardCharsets.UTF_8)));

    ProgramRunId otherRun = new NamespaceId("tenantB").app("victim", "1.0")
        .program(ProgramType.SPARK, "SparkProg").run(RunIds.generate());
    Map<String, String> crossRunProps = new HashMap<>();
    crossRunProps.put(ProgramOptionConstants.PROGRAM_RUN_ID, gson.toJson(otherRun));
    crossRunProps.put(ProgramOptionConstants.PROGRAM_STATUS, ProgramRunStatus.RUNNING.name());
    String crossRunMsg = gson.toJson(
        new Notification(Notification.Type.PROGRAM_STATUS, crossRunProps));
    Assert.assertEquals("Runtime relay must reject cross-run PROGRAM_STATUS",
        RuntimeProgramStatusValidator.Action.SKIP,
        reqValidator.apply(crossRunMsg.getBytes(StandardCharsets.UTF_8)));

    // Relayed inner STARTING carrying PROGRAM_DESCRIPTOR must be dropped
    ProgramRunId innerSparkRun = new NamespaceId("tenantA").app("etl", "1.0")
        .program(ProgramType.SPARK, "InnerSpark").run(RunIds.generate());
    Map<String, String> descriptorProps = new HashMap<>();
    descriptorProps.put(ProgramOptionConstants.PROGRAM_RUN_ID, gson.toJson(innerSparkRun));
    descriptorProps.put(ProgramOptionConstants.PROGRAM_STATUS, ProgramRunStatus.STARTING.name());
    descriptorProps.put(ProgramOptionConstants.PROGRAM_DESCRIPTOR, "{}");
    String descriptorMsg = gson.toJson(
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

  private static int call(String method, String path, String userId, String tokenHeader)
      throws IOException {
    URL url = new URL("http", serverAddr.getHostName(), serverAddr.getPort(), path);
    HttpURLConnection conn = (HttpURLConnection) url.openConnection();
    conn.setRequestMethod(method);
    if (userId != null) {
      conn.setRequestProperty(Constants.Security.Headers.USER_ID, userId);
    }
    if (tokenHeader != null) {
      conn.setRequestProperty(Constants.Security.Headers.RUNTIME_TOKEN, tokenHeader);
    }
    try {
      return conn.getResponseCode();
    } finally {
      conn.disconnect();
    }
  }

  /**
   * Minimal master target handler wired with {@link InternalCallAuthorizer} to exercise all 5
   * attacker tiers end-to-end over real HTTP sockets.
   */
  public static final class MasterTargetHandler extends AbstractHttpHandler {

    private final InternalCallAuthorizer authorizer;

    MasterTargetHandler(InternalCallAuthorizer authorizer) {
      this.authorizer = authorizer;
    }

    @GET
    @Path("/v3Internal/filefetcher/**")
    public void fetchFile(HttpRequest request, HttpResponder responder) throws Exception {
      authorizer.requireTier(CallerTrustTier.SYSTEM);
      responder.sendString(HttpResponseStatus.OK, "file");
    }

    @POST
    @Path("/v3Internal/dataset/admin/create")
    public void datasetAdmin(HttpRequest request, HttpResponder responder) throws Exception {
      authorizer.requireTier(CallerTrustTier.SYSTEM);
      responder.sendString(HttpResponseStatus.OK, "admin-ok");
    }

    @POST
    @Path("/v1/execute/grant")
    public void grant(HttpRequest request, HttpResponder responder) throws Exception {
      authorizer.requireTier(CallerTrustTier.SYSTEM);
      responder.sendString(HttpResponseStatus.OK, "grant-ok");
    }

    @POST
    @Path("/v3Internal/previews/requests/pull")
    public void pullPreview(HttpRequest request, HttpResponder responder) throws Exception {
      authorizer.requireTier(CallerTrustTier.SYSTEM, CallerTrustTier.PREVIEW_RUNNER);
      responder.sendString(HttpResponseStatus.OK, "preview-ok");
    }

    @GET
    @Path("/v3/namespaces/{ns}/securekeys/{key}")
    public void getSecureKey(HttpRequest request, HttpResponder responder,
        @PathParam("ns") String ns, @PathParam("key") String key) throws Exception {
      VerifiedCaller caller = authorizer.requireTier(
          CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER,
          CallerTrustTier.TASK_DELEGATION, CallerTrustTier.RUNTIME);
      if (caller.getTrustTier() == CallerTrustTier.RUNTIME) {
        if (!caller.getBoundRunId().isPresent()
            || !ns.equals(caller.getBoundRunId().get().getNamespace())) {
          responder.sendStatus(HttpResponseStatus.FORBIDDEN);
          return;
        }
      } else if (caller.getTrustTier() == CallerTrustTier.TASK_DELEGATION) {
        if (!caller.getBoundNamespace().isPresent()
            || !ns.equals(caller.getBoundNamespace().get())
            || !caller.getAllowedSecureKey().isPresent()
            || !key.equals(caller.getAllowedSecureKey().get())) {
          responder.sendStatus(HttpResponseStatus.FORBIDDEN);
          return;
        }
      }
      responder.sendString(HttpResponseStatus.OK, "secret:" + ns + "/" + key);
    }

    @PUT
    @Path("/v3/namespaces/{ns}/securekeys/{key}")
    public void putSecureKey(HttpRequest request, HttpResponder responder) throws Exception {
      authorizer.requireTier(CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER);
      responder.sendString(HttpResponseStatus.OK, "put-ok");
    }

    @DELETE
    @Path("/v3/namespaces/{ns}/securekeys/{key}")
    public void deleteSecureKey(HttpRequest request, HttpResponder responder) throws Exception {
      authorizer.requireTier(CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER);
      responder.sendString(HttpResponseStatus.OK, "delete-ok");
    }

    @GET
    @Path("/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/namespaces/{ns}/connections/{conn}")
    public void getStudioConnection(HttpRequest request, HttpResponder responder,
        @PathParam("ns") String ns, @PathParam("conn") String conn) throws Exception {
      authorizer.requireTier(CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER,
          CallerTrustTier.TASK_DELEGATION, CallerTrustTier.RUNTIME);
      responder.sendString(HttpResponseStatus.OK, ns + "/" + conn);
    }
  }

  /**
   * Compact real AES-256-GCM {@link AeadCipher} for end-to-end Layer-1 + Layer-2 HTTP testing.
   */
  private static final class AesGcmTestCipher implements AeadCipher {

    private final SecretKey key;
    private final SecureRandom random = new SecureRandom();

    AesGcmTestCipher() throws Exception {
      KeyGenerator generator = KeyGenerator.getInstance("AES");
      generator.init(256);
      this.key = generator.generateKey();
    }

    @Override
    public byte[] encrypt(byte[] plainData, byte[] associatedData) throws CipherOperationException {
      try {
        byte[] iv = new byte[12];
        random.nextBytes(iv);
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(Cipher.ENCRYPT_MODE, key, new GCMParameterSpec(128, iv));
        if (associatedData != null) {
          cipher.updateAAD(associatedData);
        }
        byte[] cipherBytes = cipher.doFinal(plainData);
        byte[] out = new byte[iv.length + cipherBytes.length];
        System.arraycopy(iv, 0, out, 0, iv.length);
        System.arraycopy(cipherBytes, 0, out, iv.length, cipherBytes.length);
        return out;
      } catch (Exception e) {
        throw new CipherOperationException("AES-GCM encrypt failed", e);
      }
    }

    @Override
    public byte[] decrypt(byte[] cipherData, byte[] associatedData)
        throws CipherOperationException {
      try {
        if (cipherData.length < 13) {
          throw new CipherOperationException("Ciphertext too short");
        }
        byte[] iv = Arrays.copyOfRange(cipherData, 0, 12);
        byte[] body = Arrays.copyOfRange(cipherData, 12, cipherData.length);
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(Cipher.DECRYPT_MODE, key, new GCMParameterSpec(128, iv));
        if (associatedData != null) {
          cipher.updateAAD(associatedData);
        }
        return cipher.doFinal(body);
      } catch (CipherOperationException e) {
        throw e;
      } catch (Exception e) {
        throw new CipherOperationException("AES-GCM decrypt failed", e);
      }
    }
  }
}
