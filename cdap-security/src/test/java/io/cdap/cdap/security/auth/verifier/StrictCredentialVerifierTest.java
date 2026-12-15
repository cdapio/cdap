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

package io.cdap.cdap.security.auth.verifier;

import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.Provider;
import com.google.inject.TypeLiteral;
import com.google.inject.name.Names;
import io.cdap.cdap.common.app.RunIds;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.encryption.AeadCipher;
import io.cdap.cdap.common.encryption.AeadCredentialCipherService;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.DisabledCredentialCipherService;
import io.cdap.cdap.common.encryption.WorkerWrapContext;
import io.cdap.cdap.common.encryption.WrappedWorkerCredential;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.guice.InMemoryDiscoveryModule;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.security.auth.AuthenticationRequest;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.ChannelAuthenticationMode;
import io.cdap.cdap.common.security.auth.CredentialVerifier;
import io.cdap.cdap.common.security.auth.EndpointAuthRule;
import io.cdap.cdap.common.security.auth.LoopbackLocalVerifier;
import io.cdap.cdap.common.security.auth.PerRunTokenVerifier;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.common.security.auth.UntrustedWorkerDispatchVerifier;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.AuthenticationMode;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.guice.HttpServerSecurityModule;
import io.cdap.cdap.security.spi.authentication.UnauthenticatedException;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.cdap.security.spi.encryption.CipherOperationException;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import javax.crypto.Cipher;
import javax.crypto.KeyGenerator;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import org.apache.hadoop.conf.Configuration;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Unit tests for {@link StrictCredentialVerifier}, {@link PassthroughCredentialVerifier},
 * {@link DefaultVerifiedPrincipalResolver}, {@link SecurityStartupValidator},
 * {@link PerRunTokenVerifier}, {@link LoopbackLocalVerifier}, and
 * {@link UntrustedWorkerDispatchVerifier}.
 */
public class StrictCredentialVerifierTest {

  private Injector injector;
  private TokenManager tokenManager;
  private Codec<AccessToken> tokenCodec;
  private CredentialCipherService cipherService;
  private StrictCredentialVerifier verifier;
  private VerifiedPrincipalResolver principalResolver;
  private TokenClaimsCodec claimsCodec;

  @Before
  public void setUp() throws Exception {
    AeadCipher aesGcmCipher = new AesGcmTestCipher();

    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.setBoolean(Constants.Security.Authentication.PROPAGATE_USER_CREDENTIAL, true);
    cConf.set(Constants.Security.Authentication.MODE, AuthenticationMode.PROXY.name());
    cConf.setBoolean(Constants.Security.Authentication.PROXY_REQUIRE_CREDENTIAL, true);
    cConf.set(Constants.Security.Encryption.USER_CREDENTIAL_ENCRYPTION_CIPHER_NAME, "TEST_CIPHER");
    SConfiguration sConf = SConfiguration.create();
    sConf.setBoolean(Constants.Security.Authentication.USER_CREDENTIAL_ENCRYPTION_ENABLED, true);

    injector = Guice.createInjector(
        new IOModule(),
        new ConfigModule(cConf, new Configuration(), sConf),
        new InMemoryDiscoveryModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(AeadCipher.class)
                .annotatedWith(Names.named(
                    UserCredentialAeadEncryptionModule.USER_CREDENTIAL_ENCRYPTION))
                .toInstance(aesGcmCipher);
            bind(CredentialCipherService.class)
                .to(AeadCredentialCipherService.class);
          }
        },
        new HttpServerSecurityModule(HttpServerSecurityModule.Profile.STRICT),
        new VerifiedPrincipalResolverModule());

    tokenManager = injector.getInstance(TokenManager.class);
    Services.startAndWait(tokenManager);
    tokenCodec = injector.getInstance(Key.get(new TypeLiteral<Codec<AccessToken>>() { }));
    cipherService = injector.getInstance(CredentialCipherService.class);
    verifier = injector.getInstance(StrictCredentialVerifier.class);
    principalResolver = injector.getInstance(VerifiedPrincipalResolver.class);
    claimsCodec = injector.getInstance(TokenClaimsCodec.class);
  }

  @After
  public void tearDown() {
    if (tokenManager != null) {
      Services.stopAndWait(tokenManager);
    }
  }

  /**
   * Verifies that a valid {@code INTERNAL} token yields {@link CallerTrustTier#SYSTEM}, while a
   * legacy v2 {@code (INTERNAL, "runtime")} token is NEVER granted {@code SYSTEM} anywhere and is
   * only accepted on endpoints explicitly opting in.
   */
  @Test
  public void testSystemTokenAndLegacyRuntimeGuard() throws Exception {
    String sysToken = signAndEncode("cdap", UserIdentity.IdentifierType.INTERNAL,
        Collections.emptyList());
    EndpointAuthRule systemOnly = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.SYSTEM)
        .build();

    VerifiedCaller sysCaller = verifier.verify(
        buildReq("cdap", "CDAP-Internal " + sysToken), systemOnly);
    Assert.assertEquals(CallerTrustTier.SYSTEM, sysCaller.getTrustTier());
    Assert.assertEquals("cdap", sysCaller.getPrincipalName());

    // Mismatched CDAP-UserId must fail 401.
    assertUnauthenticated(() -> verifier.verify(
        buildReq("other-user", "CDAP-Internal " + sysToken), systemOnly));

    // Legacy (INTERNAL, "runtime") token MUST be rejected everywhere, even on runtime-token
    // identity derivation endpoints.
    String legacyRuntime = signAndEncode("runtime", UserIdentity.IdentifierType.INTERNAL,
        Collections.emptyList());
    assertUnauthenticated(() -> verifier.verify(
        buildReq("runtime", "CDAP-Internal " + legacyRuntime), systemOnly));

    EndpointAuthRule runtimeDerivationRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.RUNTIME)
        .enableRuntimeTokenIdentityDerivation()
        .build();
    assertUnauthenticated(() -> verifier.verify(
        new AuthenticationRequest.Builder("POST", "/v1/runtime/topics/t", "/v1/runtime/topics/t")
            .setRuntimeTokenHeader("CDAP-Internal " + legacyRuntime)
            .setRemoteAddress(new InetSocketAddress("127.0.0.1", 54321))
            .build(),
        runtimeDerivationRule));

    // Run-bound RUNTIME token is accepted on runtime-token identity derivation endpoints without
    // CDAP-UserId, and userIp MUST be derived from peer socket address (ignoring CDAP-UserIP).
    ProgramRunId boundRun = new NamespaceId("ns1").app("myApp").workflow("wf")
        .run(RunIds.generate().getId());
    String runtimeToken = signAndEncode(claimsCodec.encodeRuntimeUsername(boundRun),
        UserIdentity.IdentifierType.RUNTIME, Collections.emptyList());
    AuthenticationRequest runtimeReqWithSpoofedIp = new AuthenticationRequest.Builder(
        "POST", "/v1/runtime/topics/t", "/v1/runtime/topics/t")
        .setRuntimeTokenHeader("CDAP-Internal " + runtimeToken)
        .setUserIp("198.51.100.99")
        .setRemoteAddress(new InetSocketAddress("127.0.0.1", 54321))
        .build();
    VerifiedCaller runtimeCaller = verifier.verify(runtimeReqWithSpoofedIp, runtimeDerivationRule);
    Assert.assertEquals(CallerTrustTier.RUNTIME, runtimeCaller.getTrustTier());
    Assert.assertEquals(boundRun, runtimeCaller.getBoundRunId().orElse(null));
    Assert.assertEquals("Peer IP must be derived on runtime-token endpoints, ignoring CDAP-UserIP",
        "127.0.0.1", runtimeCaller.getUserIp().orElse(null));

    // Namespace-scoped PREVIEW_RUNNER token must preserve its ns: boundNamespace claim.
    EndpointAuthRule previewRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.PREVIEW_RUNNER)
        .build();
    String scopedPreviewTok = signAndEncode(
        Constants.Security.Authentication.PREVIEW_RUNNER_IDENTITY,
        UserIdentity.IdentifierType.PREVIEW_RUNNER,
        claimsCodec.encodeWorkerRoleClaims("pr-pod-1", "ns1"));
    VerifiedCaller previewCaller = verifier.verify(
        new AuthenticationRequest.Builder("GET", "/v3/namespaces/ns1/apps",
            "/v3/namespaces/ns1/apps")
            .setUserId(Constants.Security.Authentication.PREVIEW_RUNNER_IDENTITY)
            .setRuntimeTokenHeader("CDAP-Internal " + scopedPreviewTok)
            .build(),
        previewRule);
    Assert.assertEquals("ns1", previewCaller.getBoundNamespace().orElse(null));

    // VerifiedPrincipalResolver must also reject (INTERNAL, "runtime") as SYSTEM.
    Principal legacyPrincipal = new Principal("runtime", Principal.PrincipalType.USER,
        new Credential(legacyRuntime, Credential.CredentialType.INTERNAL));
    try {
      principalResolver.resolve(legacyPrincipal);
      Assert.fail("Expected UnauthorizedException for legacy runtime principal");
    } catch (UnauthorizedException expected) {
      // expected
    }
    // Direct user-bound EXTERNAL_ENCRYPTED must populate a stable credentialDigest for identical
    // bearer secrets across distinct ciphertexts and a distinct digest for different bearer secrets.
    EndpointAuthRule externalRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.EXTERNAL_USER)
        .build();
    Credential encA1 = cipherService.wrapExternalCredential("alice", "bearer-secret-A");
    Credential encA2 = cipherService.wrapExternalCredential("alice", "bearer-secret-A");
    Credential encB = cipherService.wrapExternalCredential("alice", "bearer-secret-B");
    VerifiedCaller cA1 = verifier.verify(
        buildReq("alice", "CDAP-External-Encrypted " + encA1.getValue()), externalRule);
    VerifiedCaller cA2 = verifier.verify(
        buildReq("alice", "CDAP-External-Encrypted " + encA2.getValue()), externalRule);
    VerifiedCaller cB = verifier.verify(
        buildReq("alice", "CDAP-External-Encrypted " + encB.getValue()), externalRule);
    Assert.assertTrue(cA1.getCredentialDigest().isPresent());
    Assert.assertEquals(cA1.getCredentialDigest(), cA2.getCredentialDigest());
    Assert.assertNotEquals(cA1.getCredentialDigest(), cB.getCredentialDigest());
  }

  /**
   * Verifies run-bound {@code RUNTIME}, sidecar {@code TASK_WORKER}, {@code PREVIEW_RUNNER},
   * wrapped {@code TASK_DELEGATION}, and direct/worker-wrapped {@code EXTERNAL_ENCRYPTED}
   * verification.
   */
  @Test
  public void testAllTrustTiersAndWorkerEnvelopeRules() throws Exception {
    // 1. Run-bound RUNTIME token
    ProgramRunId runId = new ProgramRunId(
        new ApplicationId("ns1", "app1", "1.0"), ProgramType.SPARK, "prog1",
        RunIds.generate().getId());
    String rtToken = signAndEncode(claimsCodec.encodeRuntimeUsername(runId),
        UserIdentity.IdentifierType.RUNTIME, Collections.emptyList());
    EndpointAuthRule runtimeRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.RUNTIME)
        .build();
    VerifiedCaller rtCaller = verifier.verify(
        buildReq("runtime", "CDAP-Internal " + rtToken), runtimeRule);
    Assert.assertEquals(CallerTrustTier.RUNTIME, rtCaller.getTrustTier());
    Assert.assertEquals(runId, rtCaller.getBoundRunId().orElse(null));

    // 2. TASK_WORKER token rejected on SYSTEM-only endpoint with 403 Forbidden.
    String twToken = signAndEncode("task-worker", UserIdentity.IdentifierType.TASK_WORKER,
        claimsCodec.encodeWorkerRoleClaims("pod-tw-1", "ns1"));
    EndpointAuthRule systemOnly = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.SYSTEM)
        .build();
    assertUnauthorized(() -> verifier.verify(
        buildReq("task-worker", "CDAP-Internal " + twToken), systemOnly));

    // 3. TASK_DELEGATION token rejected when unwrapped; accepted when wrapped in w1:TW on
    //    allowlisted endpoint only.
    String tdToken = signAndEncode("task-delegation", UserIdentity.IdentifierType.TASK_DELEGATION,
        claimsCodec.encodeTaskDelegationClaims("task-99", "ns1", "alice", "git-pat"));
    EndpointAuthRule tdRule = new EndpointAuthRule.Builder()
        .allowWorkerWrappedTaskDelegation(WorkerScope.TASK_WORKER)
        .build();
    assertUnauthenticated(() -> verifier.verify(
        buildReq("task-delegation", "CDAP-Internal " + tdToken), tdRule));

    WrappedWorkerCredential wrappedTd = cipherService.wrapForWorker(
        WorkerScope.TASK_WORKER, "task-delegation",
        new Credential(tdToken, Credential.CredentialType.INTERNAL),
        new WorkerWrapContext("ns1", "task-99", System.currentTimeMillis() + 60_000L));
    VerifiedCaller tdCaller = verifier.verify(
        buildReq("task-delegation", "CDAP-Internal " + wrappedTd.getWireValue()), tdRule);
    Assert.assertEquals(CallerTrustTier.TASK_DELEGATION, tdCaller.getTrustTier());
    Assert.assertEquals("ns1", tdCaller.getBoundNamespace().orElse(null));
    Assert.assertEquals("task-99", tdCaller.getTaskId().orElse(null));
    Assert.assertEquals("alice", tdCaller.getOnBehalfOfUser().orElse(null));
    Assert.assertEquals("git-pat", tdCaller.getAllowedSecureKey().orElse(null));
    Assert.assertTrue(tdCaller.isReadOnlyDelegation());

    // 4. Direct and worker-wrapped EXTERNAL_ENCRYPTED verification keeps the inner encrypted
    //    external credential on the caller and rejects cross-user replay.
    Credential encryptedExternal =
        cipherService.wrapExternalCredential("alice", "gcp-oauth-token");
    EndpointAuthRule directV3 = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.EXTERNAL_USER)
        .build();
    VerifiedCaller directUser = verifier.verify(
        buildReq("alice", "CDAP-External-Encrypted " + encryptedExternal.getValue()), directV3);
    Assert.assertEquals(CallerTrustTier.EXTERNAL_USER, directUser.getTrustTier());
    Assert.assertEquals(encryptedExternal.getType(), directUser.getCredential().get().getType());
    Assert.assertEquals(encryptedExternal.getValue(), directUser.getCredential().get().getValue());

    assertUnauthenticated(() -> verifier.verify(
        buildReq("bob", "CDAP-External-Encrypted " + encryptedExternal.getValue()), directV3));

    // Worker-wrapped EXTERNAL_ENCRYPTED rejected on direct-only /v3 rule (403) and accepted on
    // worker-allowlisted rule with inner encrypted external credential restored.
    WrappedWorkerCredential wrappedExt = cipherService.wrapForWorker(
        WorkerScope.TASK_WORKER, "alice", encryptedExternal,
        new WorkerWrapContext("ns1", "task-1", System.currentTimeMillis() + 60_000L));
    assertUnauthorized(() -> verifier.verify(
        buildReq("alice", "CDAP-External-Encrypted " + wrappedExt.getWireValue()), directV3));

    EndpointAuthRule workerExtRule = new EndpointAuthRule.Builder()
        .allowWorkerWrappedExternal(WorkerScope.TASK_WORKER)
        .build();
    VerifiedCaller delegatedUser = verifier.verify(
        buildReq("alice", "CDAP-External-Encrypted " + wrappedExt.getWireValue()), workerExtRule);
    Assert.assertEquals(CallerTrustTier.EXTERNAL_USER, delegatedUser.getTrustTier());
    Assert.assertEquals(WorkerScope.TASK_WORKER,
        delegatedUser.getDelegatedViaWorker().orElse(null));
    Assert.assertEquals(encryptedExternal.getType(), delegatedUser.getCredential().get().getType());
    Assert.assertEquals("gcp-oauth-token",
        cipherService.unwrapExternalCredential("alice", delegatedUser.getCredential().get())
            .getValue());

    // ResolvedPrincipal decrypts the encrypted external credential for authorization extension.
    Principal encryptedPrincipal =
        new Principal("alice", Principal.PrincipalType.USER, encryptedExternal);
    ResolvedPrincipal resolved = principalResolver.resolve(encryptedPrincipal);
    Assert.assertEquals(CallerTrustTier.EXTERNAL_USER, resolved.getVerifiedCaller().getTrustTier());
    Assert.assertEquals(Credential.CredentialType.EXTERNAL,
        resolved.getExtensionPrincipal().getFullCredential().getType());
    Assert.assertEquals("gcp-oauth-token",
        resolved.getExtensionPrincipal().getFullCredential().getValue());
  }

  /**
   * Verifies {@link SecurityStartupValidator} rejects missing proxy headers, colliding internal
   * headers, and insecure distributed worker settings.
   */
  @Test
  public void testSecurityStartupValidatorFailFast() {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.setBoolean(Constants.Security.Authentication.PROPAGATE_USER_CREDENTIAL, true);
    cConf.set(Constants.Security.Authentication.MODE, AuthenticationMode.PROXY.name());
    cConf.set(Constants.Security.Authentication.PROXY_USER_ID_HEADER, "X-Proxy-User");
    cConf.setBoolean(Constants.Twill.Security.WORKER_MOUNT_SECRET, false);
    cConf.setBoolean(Constants.TaskWorker.POOL_ENABLE, true);
    cConf.setInt(Constants.Preview.CONTAINER_COUNT, 1);
    cConf.setBoolean(Constants.AppFabric.USER_PROGRAM_LAUNCH_DISABLED, true);

    SecurityStartupValidator validator = new SecurityStartupValidator(cConf, cipherService);
    validator.validateMasterServiceStartup(true);
    validator.validateRouterStartup();

    // Colliding proxy header names (including Authorization, X-CDAP-Task-Id, Impersonation,
    // Worker-Client-Token) rejected.
    for (String reserved : new String[]{
        Constants.Security.Headers.USER_ID,
        "Authorization",
        Constants.Security.Headers.TASK_ID,
        Constants.Security.Headers.IMPERSONATION_USER,
        Constants.Security.Headers.WORKER_CLIENT_TOKEN}) {
      cConf.set(Constants.Security.Authentication.PROXY_USER_ID_HEADER, reserved);
      assertIllegalState(validator::validateRouterStartup);
    }
  }

  /**
   * Verifies {@link UserIdentity.IdentifierType#TASK_DISPATCH} caller-attestation tokens are
   * unconditionally rejected by {@link StrictCredentialVerifier} on all control-plane endpoints
   * so a compromised TaskWorker pod can never replay {@code X-CDAP-Worker-Client-Token} as a
   * {@code SYSTEM} credential.
   */
  @Test
  public void testTaskDispatchTokenRejectedOnControlPlaneEndpoints() throws Exception {
    String dispatchToken = signAndEncode("cdap", UserIdentity.IdentifierType.TASK_DISPATCH,
        Collections.emptyList());
    EndpointAuthRule allowAllTiers = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER,
            CallerTrustTier.RUNTIME, CallerTrustTier.TASK_WORKER,
            CallerTrustTier.PREVIEW_RUNNER, CallerTrustTier.TASK_DELEGATION)
        .build();
    assertUnauthenticated(() -> verifier.verify(
        buildReq("cdap", "CDAP-Internal " + dispatchToken), allowAllTiers));
  }

  /**
   * Verifies {@link StrictCredentialVerifier} inspects EVERY {@code /namespaces/} and
   * {@code /contexts/} segment in the URI (blocking system-app proxy prefix smuggling into another
   * tenant's namespace/context) for {@code RUNTIME}, {@code TASK_DELEGATION}, and worker-wrapped
   * credentials.
   */
  @Test
  public void testMultiNamespaceAndMultiContextSegmentsEnforced() throws Exception {
    ProgramRunId runId = new ProgramRunId(
        new ApplicationId("ns1", "app1", "1.0"), ProgramType.SPARK, "prog1",
        RunIds.generate().getId());
    String rtToken = signAndEncode(claimsCodec.encodeRuntimeUsername(runId),
        UserIdentity.IdentifierType.RUNTIME, Collections.emptyList());
    EndpointAuthRule allowAllRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.RUNTIME, CallerTrustTier.TASK_WORKER)
        .allowWorkerWrappedExternal(WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER)
        .allowWorkerWrappedTaskDelegation(WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER)
        .build();
    EndpointAuthRule allowSystemNsRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.RUNTIME, CallerTrustTier.TASK_WORKER)
        .allowWorkerWrappedExternal(WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER)
        .allowWorkerWrappedTaskDelegation(WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER)
        .allowSystemNamespace()
        .build();

    String smuggledNsPath =
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/namespaces/victim/connections/c1";
    String smuggledCtxPath =
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/victim/connections/c1";
    String systemCtxPath =
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/system/connections/c1";
    String systemSecureKeyPath = "/v3/namespaces/system/securekeys/oauth-secret";
    String validCtxPath =
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/ns1/connections/c1";
    String encodedSlashCtxRawPath =
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/ns1%2Fextra/connections/c1";
    String encodedSlashCtxNormPath =
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/ns1/extra/connections/c1";

    // Without allowSystemNamespace=true, /namespaces/system/... is denied for bound callers!
    assertUnauthorized(() -> verifier.verify(
        buildReqForPath(systemSecureKeyPath, "runtime", "CDAP-Internal " + rtToken),
        allowAllRule));

    // RUNTIME bound to ns1 with allowSystemNamespace=true: smuggled /namespaces/victim,
    // /contexts/victim, /contexts/system, and %2F-split contexts are rejected; valid ns1 ok.
    assertUnauthorized(() -> verifier.verify(
        buildReqForPath(smuggledNsPath, "runtime", "CDAP-Internal " + rtToken),
        allowSystemNsRule));
    assertUnauthorized(() -> verifier.verify(
        buildReqForPath(smuggledCtxPath, "runtime", "CDAP-Internal " + rtToken),
        allowSystemNsRule));
    assertUnauthorized(() -> verifier.verify(
        buildReqForPath(systemCtxPath, "runtime", "CDAP-Internal " + rtToken),
        allowSystemNsRule));
    assertUnauthorized(() -> verifier.verify(
        new AuthenticationRequest.Builder("GET", encodedSlashCtxRawPath, encodedSlashCtxNormPath)
            .setRawPath(encodedSlashCtxRawPath)
            .setUserId("runtime")
            .setRuntimeTokenHeader("CDAP-Internal " + rtToken)
            .build(),
        allowSystemNsRule));
    Assert.assertEquals(CallerTrustTier.RUNTIME, verifier.verify(
        buildReqForPath(validCtxPath, "runtime", "CDAP-Internal " + rtToken), allowSystemNsRule)
        .getTrustTier());

    // Worker-wrapped EXTERNAL_ENCRYPTED bound to ns1: /namespaces/system denied without opt-in,
    // /contexts/system always denied, smuggled victim segments rejected.
    Credential userEnc = cipherService.wrapExternalCredential("alice", "oauth-alice");
    WrappedWorkerCredential wrappedExt = cipherService.wrapForWorker(
        WorkerScope.TASK_WORKER, "alice", userEnc,
        new WorkerWrapContext("ns1", "task-1", System.currentTimeMillis() + 60_000L));
    String wrappedHdr = "CDAP-External-Encrypted " + wrappedExt.getWireValue();
    assertUnauthorized(() -> verifier.verify(
        buildReqForPath(systemSecureKeyPath, "alice", wrappedHdr), allowAllRule));
    assertUnauthorized(() -> verifier.verify(
        buildReqForPath(smuggledNsPath, "alice", wrappedHdr), allowSystemNsRule));
    assertUnauthorized(() -> verifier.verify(
        buildReqForPath(smuggledCtxPath, "alice", wrappedHdr), allowSystemNsRule));
    assertUnauthorized(() -> verifier.verify(
        buildReqForPath(systemCtxPath, "alice", wrappedHdr), allowSystemNsRule));
    Assert.assertEquals(CallerTrustTier.EXTERNAL_USER, verifier.verify(
        buildReqForPath(validCtxPath, "alice", wrappedHdr), allowSystemNsRule).getTrustTier());

    // Worker-wrapped TASK_DELEGATION bound to ns1: /namespaces/system denied without opt-in,
    // /contexts/system always denied, smuggled victim segments rejected.
    String tdToken = signAndEncode("task-delegation", UserIdentity.IdentifierType.TASK_DELEGATION,
        claimsCodec.encodeTaskDelegationClaims("task-9", "ns1", "alice", null));
    WrappedWorkerCredential wrappedTd = cipherService.wrapForWorker(
        WorkerScope.PREVIEW_RUNNER, "task-delegation",
        new Credential(tdToken, Credential.CredentialType.INTERNAL),
        new WorkerWrapContext("ns1", "task-9", System.currentTimeMillis() + 60_000L));
    String wrappedTdHdr = "CDAP-Internal " + wrappedTd.getWireValue();
    assertUnauthorized(() -> verifier.verify(
        buildReqForPath(systemSecureKeyPath, "task-delegation", wrappedTdHdr), allowAllRule));
    assertUnauthorized(() -> verifier.verify(
        buildReqForPath(smuggledNsPath, "task-delegation", wrappedTdHdr), allowSystemNsRule));
    assertUnauthorized(() -> verifier.verify(
        buildReqForPath(smuggledCtxPath, "task-delegation", wrappedTdHdr), allowSystemNsRule));
    assertUnauthorized(() -> verifier.verify(
        buildReqForPath(systemCtxPath, "task-delegation", wrappedTdHdr), allowSystemNsRule));
    Assert.assertEquals(CallerTrustTier.TASK_DELEGATION, verifier.verify(
        buildReqForPath(validCtxPath, "task-delegation", wrappedTdHdr), allowSystemNsRule)
        .getTrustTier());

    // Direct TASK_WORKER token carrying an ns: claim must also enforce bound-namespace containment
    String scopedWorkerToken = signAndEncode(
        Constants.Security.Authentication.TASK_WORKER_IDENTITY,
        UserIdentity.IdentifierType.TASK_WORKER,
        claimsCodec.encodeWorkerRoleClaims("pod-1", "ns1"));
    String scopedWorkerHdr = "CDAP-Internal " + scopedWorkerToken;
    assertUnauthorized(() -> verifier.verify(
        buildReqForPath(systemSecureKeyPath, Constants.Security.Authentication.TASK_WORKER_IDENTITY,
            scopedWorkerHdr), allowAllRule));
    assertUnauthorized(() -> verifier.verify(
        buildReqForPath(smuggledNsPath, Constants.Security.Authentication.TASK_WORKER_IDENTITY,
            scopedWorkerHdr), allowSystemNsRule));
    assertUnauthorized(() -> verifier.verify(
        buildReqForPath(smuggledCtxPath, Constants.Security.Authentication.TASK_WORKER_IDENTITY,
            scopedWorkerHdr), allowSystemNsRule));
    assertUnauthorized(() -> verifier.verify(
        buildReqForPath(systemCtxPath, Constants.Security.Authentication.TASK_WORKER_IDENTITY,
            scopedWorkerHdr), allowSystemNsRule));
    Assert.assertEquals(CallerTrustTier.TASK_WORKER, verifier.verify(
        buildReqForPath(validCtxPath, Constants.Security.Authentication.TASK_WORKER_IDENTITY,
            scopedWorkerHdr), allowSystemNsRule).getTrustTier());
  }

  /**
   * Verifies {@link PassthroughCredentialVerifier} honors the resolved {@link EndpointAuthRule},
   * allowing {@code PREVIEW_RUNNER}-wrapped {@code TASK_DELEGATION} while denying direct
   * {@code EXTERNAL_USER} when the rule forbids direct external callers.
   */
  @Test
  public void testPassthroughVerifierHonorsResolvedRule() throws Exception {
    PassthroughCredentialVerifier passthrough =
        injector.getInstance(PassthroughCredentialVerifier.class);
    EndpointAuthRule internalRouterRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.SYSTEM, CallerTrustTier.TASK_WORKER,
            CallerTrustTier.PREVIEW_RUNNER)
        .allowWorkerWrappedExternal(WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER)
        .allowWorkerWrappedTaskDelegation(WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER)
        .build();

    // Direct EXTERNAL_USER is DENIED when rule excludes direct EXTERNAL_USER
    Credential encryptedUser = cipherService.wrapExternalCredential("alice", "oauth-alice");
    assertUnauthorized(() -> passthrough.verify(
        buildReq("alice", "CDAP-External-Encrypted " + encryptedUser.getValue()),
        internalRouterRule));

    // PREVIEW_RUNNER-wrapped TASK_DELEGATION (w1:PR:) is ALLOWED and preserves wire credential
    String tdToken = signAndEncode("task-delegation", UserIdentity.IdentifierType.TASK_DELEGATION,
        claimsCodec.encodeTaskDelegationClaims("prev-1", "ns1", "alice", null));
    WrappedWorkerCredential wrappedTd = cipherService.wrapForWorker(
        WorkerScope.PREVIEW_RUNNER, "task-delegation",
        new Credential(tdToken, Credential.CredentialType.INTERNAL),
        new WorkerWrapContext("ns1", "prev-1", System.currentTimeMillis() + 60_000L));
    VerifiedCaller verified = passthrough.verify(
        buildReq("task-delegation", "CDAP-Internal " + wrappedTd.getWireValue()),
        internalRouterRule);
    Assert.assertEquals(CallerTrustTier.TASK_DELEGATION, verified.getTrustTier());
    Assert.assertEquals(wrappedTd.getWireValue(), verified.getCredential().get().getValue());
  }

  /**
   * Verifies {@link DefaultVerifiedPrincipalResolver} in {@code PROXY} mode with
   * {@code proxy.require.credential=false} and {@code internal.auth.enabled=true} STILL verifies
   * HMAC signatures on {@code EXTERNAL} tokens (rejecting forged tokens, accepting signed ones).
   */
  @Test
  public void testProxyModeWithoutRequireCredentialStillVerifiesSignedExternalToken()
      throws Exception {
    CConfiguration conf = CConfiguration.create();
    conf.setBoolean(Constants.Security.ENABLED, true);
    conf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    conf.set(Constants.Security.Authentication.MODE, AuthenticationMode.PROXY.name());
    conf.setBoolean(Constants.Security.Authentication.PROXY_REQUIRE_CREDENTIAL, false);

    DefaultVerifiedPrincipalResolver resolver = new DefaultVerifiedPrincipalResolver(
        conf, tokenManager, tokenCodec,
        new DisabledCredentialCipherService(), claimsCodec);

    // Forged EXTERNAL token must fail
    Principal forged = new Principal("alice", Principal.PrincipalType.USER,
        new Credential("forged-not-a-signed-token", Credential.CredentialType.EXTERNAL));
    assertUnauthorized(() -> resolver.resolve(forged));

    // Router-signed EXTERNAL token succeeds
    String signedExt = signAndEncode("alice", UserIdentity.IdentifierType.EXTERNAL,
        Collections.emptyList());
    Principal valid = new Principal("alice", Principal.PrincipalType.USER,
        new Credential(signedExt, Credential.CredentialType.EXTERNAL));
    ResolvedPrincipal resolved = resolver.resolve(valid);
    Assert.assertEquals(CallerTrustTier.EXTERNAL_USER, resolved.getVerifiedCaller().getTrustTier());
    Assert.assertEquals("alice", resolved.getVerifiedCaller().getPrincipalName());
  }

  /**
   * Verifies {@link PerRunTokenVerifier}, {@link LoopbackLocalVerifier} (including null and
   * non-InetSocketAddress fail-closed), {@link UntrustedWorkerDispatchVerifier}, and fail-fast
   * rejection of {@code EXTERNAL_BEARER} in {@code wrapForWorker}.
   */
  @Test
  public void testPerRunLoopbackUntrustedDispatchAndBearerWrapRejection() throws Exception {
    PerRunTokenVerifier perRun = new PerRunTokenVerifier("super-secret-256-bit-token");
    EndpointAuthRule sysRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.SYSTEM)
        .build();

    VerifiedCaller ok = perRun.verify(
        buildReq(null, "super-secret-256-bit-token"), sysRule);
    Assert.assertEquals(CallerTrustTier.SYSTEM, ok.getTrustTier());
    assertUnauthenticated(() -> perRun.verify(buildReq(null, "wrong-token"), sysRule));

    LoopbackLocalVerifier loopback = new LoopbackLocalVerifier();
    AuthenticationRequest loopbackReq = new AuthenticationRequest.Builder("GET", "/ping", "/ping")
        .setRemoteAddress(new InetSocketAddress("127.0.0.1", 54321))
        .build();
    Assert.assertEquals(CallerTrustTier.SYSTEM,
        loopback.verify(loopbackReq, sysRule).getTrustTier());

    AuthenticationRequest remoteReq = new AuthenticationRequest.Builder("GET", "/ping", "/ping")
        .setRemoteAddress(new InetSocketAddress("10.20.30.40", 54321))
        .build();
    assertUnauthenticated(() -> loopback.verify(remoteReq, sysRule));

    // Null or non-InetSocketAddress MUST fail closed (never allow!).
    AuthenticationRequest nullRemote = new AuthenticationRequest.Builder("GET", "/ping", "/ping")
        .build();
    assertUnauthenticated(() -> loopback.verify(nullRemote, sysRule));
    AuthenticationRequest nonInetRemote = new AuthenticationRequest.Builder("GET", "/ping", "/ping")
        .setRemoteAddress(new SocketAddress() { })
        .build();
    assertUnauthenticated(() -> loopback.verify(nonInetRemote, sysRule));

    // UntrustedWorkerDispatchVerifier enforces rule.isAllowed(caller) AND propagates X-CDAP-Task-Id
    CredentialVerifier dispatchVerifier = injector.getInstance(
        Key.get(new TypeLiteral<Map<ChannelAuthenticationMode,
            Provider<CredentialVerifier>>>() {
        })).get(ChannelAuthenticationMode.UNTRUSTED_WORKER_DISPATCH)
        .get();
    EndpointAuthRule workerRunRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.SYSTEM)
        .allowWorkerWrappedExternal(WorkerScope.TASK_WORKER)
        .build();
    AuthenticationRequest dispatchReq = new AuthenticationRequest.Builder(
        "POST", "/v3Internal/worker/run", "/v3Internal/worker/run")
        .setUserId("alice")
        .setRuntimeTokenHeader("CDAP-External-Encrypted w1:TW:opaque")
        .setHeaders(Collections.singletonMap(
            Constants.Security.Headers.TASK_ID, Collections.singletonList("task-42")))
        .build();
    VerifiedCaller dispatched = dispatchVerifier.verify(dispatchReq, workerRunRule);
    Assert.assertEquals("task-42", dispatched.getTaskId().orElse(null));
    Assert.assertEquals(WorkerScope.TASK_WORKER, dispatched.getDelegatedViaWorker().orElse(null));
    // SYSTEM-only rule rejects worker-wrapped caller on UntrustedWorkerDispatchVerifier too
    assertUnauthorized(() -> dispatchVerifier.verify(dispatchReq, sysRule));
    // Unwrapped CDAP-Internal must be rejected (never granted SYSTEM tier on untrusted workers)
    AuthenticationRequest unwrappedInternalReq = new AuthenticationRequest.Builder(
        "POST", "/v3Internal/worker/run", "/v3Internal/worker/run")
        .setUserId("cdap")
        .setRuntimeTokenHeader("CDAP-Internal fake-unwrapped-token")
        .build();
    assertUnauthenticated(() -> dispatchVerifier.verify(unwrappedInternalReq, workerRunRule));

    // wrapForWorker must reject EXTERNAL_BEARER fail-fast
    try {
      cipherService.wrapForWorker(WorkerScope.TASK_WORKER, "alice",
          new Credential("raw-bearer", Credential.CredentialType.EXTERNAL_BEARER),
          new WorkerWrapContext("ns1", "task-1", System.currentTimeMillis() + 60_000L));
      Assert.fail("Expected CipherOperationException for EXTERNAL_BEARER in wrapForWorker");
    } catch (CipherOperationException expected) {
      // expected
    }
  }

  @Test
  public void testRequireBoundApplicationOnSystemServiceCallbacks() throws Exception {
    ProgramRunId boundRun = new NamespaceId("ns1").app("appA").spark("sp1")
        .run(RunIds.generate().getId());
    String runtimeTok = signAndEncode(claimsCodec.encodeRuntimeUsername(boundRun),
        UserIdentity.IdentifierType.RUNTIME, Collections.emptyList());
    EndpointAuthRule deltaRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER,
            CallerTrustTier.RUNTIME)
        .allowSystemNamespace()
        .requireBoundApplication()
        .build();

    // Same namespace + same bound application (hosting /namespaces/system/apps/delta exempted) -> OK
    String sameAppPath = "/v3/namespaces/system/apps/delta/services/assessor/methods/v1/contexts"
        + "/ns1/apps/appA/generations/1/instances/0/offset";
    VerifiedCaller verified = verifier.verify(
        buildReqForPath(sameAppPath, "runtime", "CDAP-Internal " + runtimeTok), deltaRule);
    Assert.assertEquals(CallerTrustTier.RUNTIME, verified.getTrustTier());

    // Different application in same namespace -> 403
    String otherAppPath = "/v3/namespaces/system/apps/delta/services/assessor/methods/v1/contexts"
        + "/ns1/apps/appB/generations/1/instances/0/offset";
    assertUnauthorized(() -> verifier.verify(
        buildReqForPath(otherAppPath, "runtime", "CDAP-Internal " + runtimeTok), deltaRule));

    // Encoded slash smuggling in application segment -> 403
    String smuggledAppPath = "/v3/namespaces/system/apps/delta/services/assessor/methods/v1/contexts"
        + "/ns1/apps/appA%2FappB/generations/1/instances/0/offset";
    assertUnauthorized(() -> verifier.verify(
        new AuthenticationRequest.Builder("GET", smuggledAppPath,
            smuggledAppPath.replace("%2F", "/"))
            .setRawPath(smuggledAppPath)
            .setUserId("runtime")
            .setRuntimeTokenHeader("CDAP-Internal " + runtimeTok)
            .build(),
        deltaRule));

    // Missing target /apps/ segment after /methods/ -> 403 (fail closed)
    String noTargetAppPath = "/v3/namespaces/system/apps/delta/services/assessor/methods/v1/contexts"
        + "/ns1/offset";
    assertUnauthorized(() -> verifier.verify(
        buildReqForPath(noTargetAppPath, "runtime", "CDAP-Internal " + runtimeTok), deltaRule));
  }

  private AuthenticationRequest buildReq(String userId, String runtimeTokenHeader) {
    return buildReqForPath("/v3/test", userId, runtimeTokenHeader);
  }

  private AuthenticationRequest buildReqForPath(String path, String userId,
      String runtimeTokenHeader) {
    return new AuthenticationRequest.Builder("GET", path, path)
        .setUserId(userId)
        .setRuntimeTokenHeader(runtimeTokenHeader)
        .build();
  }

  /**
   * Compact real AES-256-GCM {@link AeadCipher} enforcing cryptographic AAD binding.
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
        byte[] ct = cipher.doFinal(plainData);
        byte[] out = new byte[iv.length + ct.length];
        System.arraycopy(iv, 0, out, 0, iv.length);
        System.arraycopy(ct, 0, out, iv.length, ct.length);
        return out;
      } catch (Exception e) {
        throw new CipherOperationException("AES-GCM encrypt failed", e);
      }
    }

    @Override
    public byte[] decrypt(byte[] cipherData, byte[] associatedData)
        throws CipherOperationException {
      try {
        if (cipherData == null || cipherData.length <= 12) {
          throw new CipherOperationException("Ciphertext too short");
        }
        byte[] iv = Arrays.copyOfRange(cipherData, 0, 12);
        byte[] ct = Arrays.copyOfRange(cipherData, 12, cipherData.length);
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(Cipher.DECRYPT_MODE, key, new GCMParameterSpec(128, iv));
        if (associatedData != null) {
          cipher.updateAAD(associatedData);
        }
        return cipher.doFinal(ct);
      } catch (CipherOperationException e) {
        throw e;
      } catch (Exception e) {
        throw new CipherOperationException("AES-GCM decrypt failed", e);
      }
    }
  }

  private String signAndEncode(String username, UserIdentity.IdentifierType type,
      List<String> groups) throws Exception {
    long now = System.currentTimeMillis();
    AccessToken token = tokenManager.signIdentifier(
        new UserIdentity(username, type, groups, now, now + 60_000L));
    return Base64.getEncoder().encodeToString(tokenCodec.encode(token));
  }

  private void assertUnauthenticated(ThrowingAction action) {
    try {
      action.run();
      Assert.fail("Expected UnauthenticatedException");
    } catch (UnauthenticatedException expected) {
      // expected
    } catch (Exception e) {
      Assert.fail("Expected UnauthenticatedException, got: " + e);
    }
  }

  private void assertUnauthorized(ThrowingAction action) {
    try {
      action.run();
      Assert.fail("Expected UnauthorizedException");
    } catch (UnauthorizedException expected) {
      // expected
    } catch (Exception e) {
      Assert.fail("Expected UnauthorizedException, got: " + e);
    }
  }

  private void assertIllegalState(Runnable action) {
    try {
      action.run();
      Assert.fail("Expected IllegalStateException");
    } catch (IllegalStateException expected) {
      // expected
    }
  }

  private interface ThrowingAction {
    void run() throws Exception;
  }
}
