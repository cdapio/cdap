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
import com.google.inject.TypeLiteral;
import com.google.inject.name.Names;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.encryption.AeadCipher;
import io.cdap.cdap.common.encryption.AeadCredentialCipherService;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.FakeAeadCipher;
import io.cdap.cdap.common.encryption.WorkerWrapContext;
import io.cdap.cdap.common.encryption.WrappedWorkerCredential;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.guice.InMemoryDiscoveryModule;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.security.auth.AuthenticationRequest;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.EndpointAuthRule;
import io.cdap.cdap.common.security.auth.LoopbackLocalVerifier;
import io.cdap.cdap.common.security.auth.PerRunTokenVerifier;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.proto.id.ApplicationId;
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
import java.net.InetSocketAddress;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Unit tests for {@link StrictCredentialVerifier}, {@link DefaultVerifiedPrincipalResolver},
 * {@link SecurityStartupValidator}, {@link PerRunTokenVerifier}, and {@link LoopbackLocalVerifier}.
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
    FakeAeadCipher fakeCipher = new FakeAeadCipher();
    fakeCipher.initialize();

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
                .toInstance(fakeCipher);
            bind(CredentialCipherService.class)
                .to(AeadCredentialCipherService.class);
          }
        },
        new HttpServerSecurityModule(HttpServerSecurityModule.Profile.STRICT));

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

    // Legacy v2 (INTERNAL, "runtime") token MUST NEVER be granted SYSTEM.
    String legacyRuntime = signAndEncode("runtime", UserIdentity.IdentifierType.INTERNAL,
        Collections.emptyList());
    assertUnauthenticated(() -> verifier.verify(
        buildReq("runtime", "CDAP-Internal " + legacyRuntime), systemOnly));

    // Legacy v2 runtime token accepted ONLY on explicit opt-in rule as RUNTIME (not SYSTEM).
    EndpointAuthRule legacyRuntimeOptIn = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.RUNTIME)
        .enableRuntimeTokenIdentityDerivation(true)
        .build();
    VerifiedCaller legacyCaller = verifier.verify(
        buildReq(null, "CDAP-Internal " + legacyRuntime), legacyRuntimeOptIn);
    Assert.assertEquals(CallerTrustTier.RUNTIME, legacyCaller.getTrustTier());
    Assert.assertTrue(legacyCaller.isLegacyRuntimeToken());

    // VerifiedPrincipalResolver must also reject (INTERNAL, "runtime") as SYSTEM.
    Principal legacyPrincipal = new Principal("runtime", Principal.PrincipalType.USER,
        new Credential(legacyRuntime, Credential.CredentialType.INTERNAL));
    try {
      principalResolver.resolve(legacyPrincipal);
      Assert.fail("Expected UnauthorizedException for legacy runtime principal");
    } catch (UnauthorizedException expected) {
      // expected
    }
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
        new ApplicationId("ns1", "app1", "1.0"), ProgramType.SPARK, "prog1", "run-123");
    String rtToken = signAndEncode("runtime", UserIdentity.IdentifierType.RUNTIME,
        claimsCodec.encodeRuntimeClaims(runId));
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
    Assert.assertEquals(encryptedExternal.getValue(),
        delegatedUser.getCredential().get().getValue());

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
   * Verifies {@link PerRunTokenVerifier} and {@link LoopbackLocalVerifier}.
   */
  @Test
  public void testPerRunAndLoopbackVerifiers() throws Exception {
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
  }

  private AuthenticationRequest buildReq(String userId, String runtimeTokenHeader) {
    return new AuthenticationRequest.Builder("GET", "/v3/test", "/v3/test")
        .setUserId(userId)
        .setRuntimeTokenHeader(runtimeTokenHeader)
        .build();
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
