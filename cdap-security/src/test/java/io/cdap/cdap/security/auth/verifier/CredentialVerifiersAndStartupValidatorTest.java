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
import com.google.inject.util.Modules;
import io.cdap.cdap.common.app.RunIds;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.encryption.AeadCipher;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.FakeAeadCipher;
import io.cdap.cdap.common.encryption.UnwrappedWorkerCredential;
import io.cdap.cdap.common.encryption.WorkerWrapContext;
import io.cdap.cdap.common.encryption.WrappedWorkerCredential;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.security.auth.AuthenticationRequest;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.EndpointAuthRule;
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
import io.cdap.cdap.security.spi.authentication.UnauthenticatedException;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.cdap.security.spi.encryption.CipherException;
import io.cdap.cdap.security.spi.encryption.CipherOperationException;
import java.io.IOException;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.conf.Configuration;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Unit tests for {@link StrictCredentialVerifier}, {@link PassthroughCredentialVerifier},
 * {@link DefaultVerifiedPrincipalResolver}, {@link ResolvedPrincipal}, and
 * {@link SecurityStartupValidator}.
 */
public class CredentialVerifiersAndStartupValidatorTest {

  private static final long TTL_MS = TimeUnit.MINUTES.toMillis(5);
  private static final ProgramRunId SAMPLE_RUN = new ProgramRunId(
      new ApplicationId("ns1", "app1", "1.0"), ProgramType.WORKFLOW, "wf1",
      RunIds.generate().getId());

  private CConfiguration cConf;
  private TokenManager tokenManager;
  private Codec<AccessToken> tokenCodec;
  private CredentialCipherService cipherService;
  private TokenClaimsCodec claimsCodec;

  @Before
  public void setUp() throws Exception {
    cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.setBoolean(Constants.Security.Authentication.PROPAGATE_USER_CREDENTIAL, true);
    cConf.set(Constants.Security.Authentication.MODE, AuthenticationMode.MANAGED.name());
    cConf.set(Constants.Security.Encryption.USER_CREDENTIAL_ENCRYPTION_CIPHER_NAME, "fake");

    FakeAeadCipher fakeCipher = new FakeAeadCipher();
    fakeCipher.initialize();

    SConfiguration sConf = SConfiguration.create();
    Injector injector = Guice.createInjector(
        new ConfigModule(cConf, new Configuration(), sConf),
        new IOModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        Modules.override(new UserCredentialAeadEncryptionModule()).with(new AbstractModule() {
          @Override
          protected void configure() {
            bind(AeadCipher.class)
                .annotatedWith(Names.named(UserCredentialAeadEncryptionModule.USER_CREDENTIAL_ENCRYPTION))
                .toInstance(fakeCipher);
          }
        }));
    tokenManager = injector.getInstance(TokenManager.class);
    Services.startAndWait(tokenManager);
    tokenCodec = injector.getInstance(Key.get(new TypeLiteral<Codec<AccessToken>>() { }));
    cipherService = injector.getInstance(CredentialCipherService.class);
    claimsCodec = new TokenClaimsCodec();
  }

  @After
  public void tearDown() {
    if (tokenManager != null) {
      Services.stopAndWait(tokenManager);
    }
  }

  @Test
  public void testStrictCredentialVerifierAllCallerTypesAndRejections() throws Exception {
    StrictCredentialVerifier verifier = new StrictCredentialVerifier(
        cConf, tokenManager, tokenCodec, cipherService, claimsCodec);

    EndpointAuthRule anonRule = new EndpointAuthRule.Builder().allowAnonymous().build();
    EndpointAuthRule sysRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.SYSTEM).build();
    EndpointAuthRule allDirectRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER,
            CallerTrustTier.RUNTIME, CallerTrustTier.TASK_WORKER, CallerTrustTier.PREVIEW_RUNNER)
        .allowWorkerWrappedExternal(WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER)
        .allowWorkerWrappedTaskDelegation(WorkerScope.TASK_WORKER)
        .build();

    // Missing header
    Assert.assertEquals(CallerTrustTier.ANONYMOUS,
        verifier.verify(req("/v3/ping", null, null), anonRule).getTrustTier());
    assertUnauthenticated(() -> verifier.verify(req("/v3/ping", null, null), sysRule));
    assertUnauthenticated(() -> verifier.verify(req("/v3/ping", "cdap", "malformed"), sysRule));
    assertUnauthenticated(
        () -> verifier.verify(req("/v3/ping", "cdap", "Unknown-Scheme tok"), sysRule));

    // SYSTEM INTERNAL token
    String sysTok = sign("cdap", UserIdentity.IdentifierType.INTERNAL, Collections.emptyList(), TTL_MS);
    VerifiedCaller sysCaller = verifier.verify(
        req("/v3Internal/op", "cdap", "CDAP-Internal " + sysTok), sysRule);
    Assert.assertEquals(CallerTrustTier.SYSTEM, sysCaller.getTrustTier());
    Assert.assertEquals("cdap", sysCaller.getPrincipalName());

    // Mismatched userId and expired token
    assertUnauthenticated(() -> verifier.verify(
        req("/v3Internal/op", "other", "CDAP-Internal " + sysTok), sysRule));
    String expiredTok = sign("cdap", UserIdentity.IdentifierType.INTERNAL,
        Collections.emptyList(), -TTL_MS);
    assertUnauthenticated(() -> verifier.verify(
        req("/v3Internal/op", "cdap", "CDAP-Internal " + expiredTok), sysRule));

    // Legacy ("runtime", INTERNAL) token rejected by default, allowed only with explicit opt-in
    String legacyRuntime = sign(Constants.Security.Authentication.RUNTIME_IDENTITY,
        UserIdentity.IdentifierType.INTERNAL, Collections.emptyList(), TTL_MS);
    assertUnauthenticated(() -> verifier.verify(
        req("/v3Internal/runtime/op", Constants.Security.Authentication.RUNTIME_IDENTITY,
            "CDAP-Internal " + legacyRuntime), allDirectRule));
    EndpointAuthRule legacyRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.RUNTIME)
        .enableRuntimeTokenIdentityDerivation(true)
        .build();
    VerifiedCaller legacyCaller = verifier.verify(
        req("/v3Internal/runtime/op", null, "CDAP-Internal " + legacyRuntime), legacyRule);
    Assert.assertEquals(CallerTrustTier.RUNTIME, legacyCaller.getTrustTier());
    Assert.assertTrue(legacyCaller.isLegacyRuntimeToken());

    // RUNTIME token with canonical JSON ProgramRunId username and OAuth claim
    String runtimeTok = sign(claimsCodec.encodeRuntimeUsername(SAMPLE_RUN),
        UserIdentity.IdentifierType.RUNTIME,
        claimsCodec.encodeRuntimeOAuthClaims("github", "cred1"), TTL_MS);
    VerifiedCaller rtCaller = verifier.verify(
        req("/v3/namespaces/ns1/apps", Constants.Security.Authentication.RUNTIME_IDENTITY,
            "CDAP-Internal " + runtimeTok), allDirectRule);
    Assert.assertEquals(CallerTrustTier.RUNTIME, rtCaller.getTrustTier());
    Assert.assertEquals(SAMPLE_RUN, rtCaller.getBoundRunId().orElse(null));
    Assert.assertEquals("github/cred1", rtCaller.getAllowedOAuthCredential().orElse(null));

    // RUNTIME token with malformed username rejected
    String badRtTok = sign("not-a-run-id",
        UserIdentity.IdentifierType.RUNTIME, Collections.emptyList(), TTL_MS);
    assertUnauthenticated(() -> verifier.verify(
        req("/v3/namespaces/ns1/apps", Constants.Security.Authentication.RUNTIME_IDENTITY,
            "CDAP-Internal " + badRtTok), allDirectRule));

    // TASK_WORKER and PREVIEW_RUNNER role tokens
    String twTok = sign(Constants.Security.Authentication.TASK_WORKER_IDENTITY,
        UserIdentity.IdentifierType.TASK_WORKER,
        claimsCodec.encodeWorkerRoleClaims("tw-pod-1", "ns1"), TTL_MS);
    VerifiedCaller twCaller = verifier.verify(
        req("/v3/namespaces/ns1/apps", Constants.Security.Authentication.TASK_WORKER_IDENTITY,
            "CDAP-Internal " + twTok), allDirectRule);
    Assert.assertEquals(CallerTrustTier.TASK_WORKER, twCaller.getTrustTier());
    Assert.assertEquals("tw-pod-1", twCaller.getPodId().orElse(null));
    Assert.assertEquals("ns1", twCaller.getBoundNamespace().orElse(null));

    String prTok = sign(Constants.Security.Authentication.PREVIEW_RUNNER_IDENTITY,
        UserIdentity.IdentifierType.PREVIEW_RUNNER,
        claimsCodec.encodeWorkerRoleClaims("pr-pod-1", null), TTL_MS);
    VerifiedCaller prCaller = verifier.verify(
        req("/v3/namespaces/system/apps", Constants.Security.Authentication.PREVIEW_RUNNER_IDENTITY,
            "CDAP-Internal " + prTok), allDirectRule);
    Assert.assertEquals(CallerTrustTier.PREVIEW_RUNNER, prCaller.getTrustTier());
    Assert.assertEquals("pr-pod-1", prCaller.getPodId().orElse(null));

    // Worker role token missing pod claim rejected
    String badTwTok = sign(Constants.Security.Authentication.TASK_WORKER_IDENTITY,
        UserIdentity.IdentifierType.TASK_WORKER, Collections.emptyList(), TTL_MS);
    assertUnauthenticated(() -> verifier.verify(
        req("/v3/namespaces/ns1/apps", Constants.Security.Authentication.TASK_WORKER_IDENTITY,
            "CDAP-Internal " + badTwTok), allDirectRule));

    // Direct encrypted user credential and worker-wrapped w1: EXTERNAL_ENCRYPTED
    Credential encAlice = cipherService.wrapExternalCredential("alice", "bearer-alice");
    VerifiedCaller directExt = verifier.verify(
        req("/v3/namespaces/ns1/apps", "alice",
            "CDAP-External-Encrypted " + encAlice.getValue()), allDirectRule);
    Assert.assertEquals(CallerTrustTier.EXTERNAL_USER, directExt.getTrustTier());
    Assert.assertFalse(directExt.isDelegatedViaWorker());

    // Cross-user replay rejected
    assertUnauthenticated(() -> verifier.verify(
        req("/v3/namespaces/ns1/apps", "bob",
            "CDAP-External-Encrypted " + encAlice.getValue()), allDirectRule));

    WrappedWorkerCredential wrappedExt = cipherService.wrapForWorker(
        WorkerScope.TASK_WORKER, "alice", encAlice,
        new WorkerWrapContext("ns1", "task-1", System.currentTimeMillis() + TTL_MS));
    VerifiedCaller wrappedExtCaller = verifier.verify(
        req("/v3/namespaces/ns1/apps", "alice", wrappedExt.toHeaderValue()), allDirectRule);
    Assert.assertEquals(CallerTrustTier.EXTERNAL_USER, wrappedExtCaller.getTrustTier());
    Assert.assertEquals(WorkerScope.TASK_WORKER,
        wrappedExtCaller.getDelegatedViaWorker().orElse(null));

    // Policy denial (403) when rule disallows worker-wrapped external
    assertUnauthorized(() -> verifier.verify(
        req("/v3/namespaces/ns1/apps", "alice", wrappedExt.toHeaderValue()), sysRule));

    // Worker-wrapped w1: TASK_DELEGATION
    String tdTok = sign(Constants.Security.Authentication.TASK_DELEGATION_IDENTITY,
        UserIdentity.IdentifierType.TASK_DELEGATION,
        claimsCodec.encodeTaskDelegationClaims("task-9", "ns1", "alice", "pat-key"), TTL_MS);
    WrappedWorkerCredential wrappedTd = cipherService.wrapForWorker(
        WorkerScope.TASK_WORKER,
        Constants.Security.Authentication.TASK_DELEGATION_IDENTITY,
        new Credential(tdTok, Credential.CredentialType.INTERNAL),
        new WorkerWrapContext("ns1", "task-9", System.currentTimeMillis() + TTL_MS));
    VerifiedCaller tdCaller = verifier.verify(
        req("/v3/namespaces/ns1/apps", Constants.Security.Authentication.TASK_DELEGATION_IDENTITY,
            wrappedTd.toHeaderValue()), allDirectRule);
    Assert.assertEquals(CallerTrustTier.TASK_DELEGATION, tdCaller.getTrustTier());
    Assert.assertEquals("task-9", tdCaller.getTaskId().orElse(null));
    Assert.assertEquals("pat-key", tdCaller.getAllowedSecureKey().orElse(null));
    Assert.assertTrue(tdCaller.isReadOnlyDelegation());

    // Direct CDAP-External HMAC token (MANAGED and PROXY bearer-less) and worker-wrapped HMAC
    String extHmac = sign("alice", UserIdentity.IdentifierType.EXTERNAL,
        Collections.emptyList(), TTL_MS);
    VerifiedCaller extHmacCaller = verifier.verify(
        req("/v3/namespaces/ns1/apps", "alice", "CDAP-External " + extHmac), allDirectRule);
    Assert.assertEquals(CallerTrustTier.EXTERNAL_USER, extHmacCaller.getTrustTier());

    WrappedWorkerCredential wrappedHmac = cipherService.wrapForWorker(
        WorkerScope.PREVIEW_RUNNER, "alice",
        new Credential(extHmac, Credential.CredentialType.EXTERNAL),
        new WorkerWrapContext("ns1", "prev-1", System.currentTimeMillis() + TTL_MS));
    VerifiedCaller wrappedHmacCaller = verifier.verify(
        req("/v3/namespaces/ns1/apps", "alice", wrappedHmac.toHeaderValue()), allDirectRule);
    Assert.assertEquals(WorkerScope.PREVIEW_RUNNER,
        wrappedHmacCaller.getDelegatedViaWorker().orElse(null));

    // PROXY mode with requireCredential=true rejects CDAP-External
    CConfiguration proxyReqConf = CConfiguration.copy(cConf);
    proxyReqConf.set(Constants.Security.Authentication.MODE, AuthenticationMode.PROXY.name());
    proxyReqConf.setBoolean(Constants.Security.Authentication.PROXY_REQUIRE_CREDENTIAL, true);
    StrictCredentialVerifier proxyReqVerifier = new StrictCredentialVerifier(
        proxyReqConf, tokenManager, tokenCodec, cipherService, claimsCodec);
    assertUnauthenticated(() -> proxyReqVerifier.verify(
        req("/v3/namespaces/ns1/apps", "alice", "CDAP-External " + extHmac), allDirectRule));

    // PassthroughCredentialVerifier preserves intact wire w1: wrapper and all verified fields
    PassthroughCredentialVerifier passthrough = new PassthroughCredentialVerifier(verifier);
    Assert.assertEquals(CallerTrustTier.ANONYMOUS,
        passthrough.verify(req("/v3/ping", null, null), anonRule).getTrustTier());
    VerifiedCaller forwarded = passthrough.verify(
        req("/v3/namespaces/ns1/apps", "alice", wrappedExt.toHeaderValue()), allDirectRule);
    Assert.assertEquals(wrappedExt.getWireValue(),
        forwarded.getCredential().orElse(null).getValue());

    PassthroughCredentialVerifier passthroughAllFields = new PassthroughCredentialVerifier(
        (request, rule) -> new VerifiedCaller.Builder(CallerTrustTier.RUNTIME, "runtime")
            .setCredential(new Credential("inner", Credential.CredentialType.INTERNAL))
            .setAllowedOAuthCredential("github/cred1")
            .setCredentialDigest("digest-123")
            .build());
    VerifiedCaller preserved = passthroughAllFields.verify(
        req("/v3/namespaces/ns1/apps", "runtime", wrappedExt.toHeaderValue()), allDirectRule);
    Assert.assertEquals(wrappedExt.getWireValue(),
        preserved.getCredential().orElse(null).getValue());
    Assert.assertEquals("github/cred1", preserved.getAllowedOAuthCredential().orElse(null));
    Assert.assertEquals("digest-123", preserved.getCredentialDigest().orElse(null));
  }

  @Test
  public void testDefaultVerifiedPrincipalResolver() throws Exception {
    DefaultVerifiedPrincipalResolver resolver = new DefaultVerifiedPrincipalResolver(
        cConf, tokenManager, tokenCodec, cipherService, claimsCodec);

    // Null/missing credential rejections
    assertUnauthorized(() -> resolver.resolve(null));
    assertUnauthorized(() -> resolver.resolve(new Principal("", Principal.PrincipalType.USER)));
    assertUnauthorized(() -> resolver.resolve(new Principal("alice", Principal.PrincipalType.USER)));

    // Rejects w1: worker-wrapped credential
    Credential encAlice = cipherService.wrapExternalCredential("alice", "secret-bearer");
    WrappedWorkerCredential wrapped = cipherService.wrapForWorker(
        WorkerScope.TASK_WORKER, "alice", encAlice,
        new WorkerWrapContext("ns1", "t1", System.currentTimeMillis() + TTL_MS));
    assertUnauthorized(() -> resolver.resolve(
        new Principal("alice", Principal.PrincipalType.USER, wrapped.toWireCredential())));

    // Resolves SYSTEM INTERNAL
    String sysTok = sign("cdap", UserIdentity.IdentifierType.INTERNAL, Collections.emptyList(), TTL_MS);
    ResolvedPrincipal sysRes = resolver.resolve(new Principal("cdap", Principal.PrincipalType.USER,
        new Credential(sysTok, Credential.CredentialType.INTERNAL)));
    Assert.assertEquals(CallerTrustTier.SYSTEM, sysRes.getVerifiedCaller().getTrustTier());

    // Rejects legacy ("runtime", INTERNAL) and mismatched name
    String legacyRuntime = sign(Constants.Security.Authentication.RUNTIME_IDENTITY,
        UserIdentity.IdentifierType.INTERNAL, Collections.emptyList(), TTL_MS);
    assertUnauthorized(() -> resolver.resolve(new Principal(
        Constants.Security.Authentication.RUNTIME_IDENTITY, Principal.PrincipalType.USER,
        new Credential(legacyRuntime, Credential.CredentialType.INTERNAL))));
    assertUnauthorized(() -> resolver.resolve(new Principal("wrong", Principal.PrincipalType.USER,
        new Credential(sysTok, Credential.CredentialType.INTERNAL))));

    // Resolves RUNTIME, TASK_DELEGATION, TASK_WORKER, PREVIEW_RUNNER
    String rtTok = sign(claimsCodec.encodeRuntimeUsername(SAMPLE_RUN),
        UserIdentity.IdentifierType.RUNTIME,
        claimsCodec.encodeRuntimeOAuthClaims("github", "cred1"), TTL_MS);
    ResolvedPrincipal rtRes = resolver.resolve(new Principal(
        Constants.Security.Authentication.RUNTIME_IDENTITY, Principal.PrincipalType.USER,
        new Credential(rtTok, Credential.CredentialType.INTERNAL)));
    Assert.assertEquals(CallerTrustTier.RUNTIME, rtRes.getVerifiedCaller().getTrustTier());
    Assert.assertEquals("github/cred1",
        rtRes.getVerifiedCaller().getAllowedOAuthCredential().orElse(null));

    String tdTok = sign(Constants.Security.Authentication.TASK_DELEGATION_IDENTITY,
        UserIdentity.IdentifierType.TASK_DELEGATION,
        claimsCodec.encodeTaskDelegationClaims("t1", "ns1", "alice", "k1"), TTL_MS);
    ResolvedPrincipal tdRes = resolver.resolve(new Principal(
        Constants.Security.Authentication.TASK_DELEGATION_IDENTITY, Principal.PrincipalType.USER,
        new Credential(tdTok, Credential.CredentialType.INTERNAL)));
    Assert.assertEquals(CallerTrustTier.TASK_DELEGATION, tdRes.getVerifiedCaller().getTrustTier());

    String twTok = sign(Constants.Security.Authentication.TASK_WORKER_IDENTITY,
        UserIdentity.IdentifierType.TASK_WORKER,
        claimsCodec.encodeWorkerRoleClaims("pod1", "ns1"), TTL_MS);
    Assert.assertEquals(CallerTrustTier.TASK_WORKER, resolver.resolve(new Principal(
        Constants.Security.Authentication.TASK_WORKER_IDENTITY, Principal.PrincipalType.USER,
        new Credential(twTok, Credential.CredentialType.INTERNAL)))
        .getVerifiedCaller().getTrustTier());

    String prTok = sign(Constants.Security.Authentication.PREVIEW_RUNNER_IDENTITY,
        UserIdentity.IdentifierType.PREVIEW_RUNNER,
        claimsCodec.encodeWorkerRoleClaims("pod2", null), TTL_MS);
    Assert.assertEquals(CallerTrustTier.PREVIEW_RUNNER, resolver.resolve(new Principal(
        Constants.Security.Authentication.PREVIEW_RUNNER_IDENTITY, Principal.PrincipalType.USER,
        new Credential(prTok, Credential.CredentialType.INTERNAL)))
        .getVerifiedCaller().getTrustTier());

    // Worker role tokens must enforce canonical username, subject name, and non-null podId
    String wrongUserTwTok = sign("spoofed-worker", UserIdentity.IdentifierType.TASK_WORKER,
        claimsCodec.encodeWorkerRoleClaims("pod1", "ns1"), TTL_MS);
    assertUnauthorized(() -> resolver.resolve(new Principal(
        Constants.Security.Authentication.TASK_WORKER_IDENTITY, Principal.PrincipalType.USER,
        new Credential(wrongUserTwTok, Credential.CredentialType.INTERNAL))));
    assertUnauthorized(() -> resolver.resolve(new Principal(
        "wrong-subject", Principal.PrincipalType.USER,
        new Credential(twTok, Credential.CredentialType.INTERNAL))));
    String missingPodTwTok = sign(Constants.Security.Authentication.TASK_WORKER_IDENTITY,
        UserIdentity.IdentifierType.TASK_WORKER, Collections.emptyList(), TTL_MS);
    assertUnauthorized(() -> resolver.resolve(new Principal(
        Constants.Security.Authentication.TASK_WORKER_IDENTITY, Principal.PrincipalType.USER,
        new Credential(missingPodTwTok, Credential.CredentialType.INTERNAL))));
    String missingPodPrTok = sign(Constants.Security.Authentication.PREVIEW_RUNNER_IDENTITY,
        UserIdentity.IdentifierType.PREVIEW_RUNNER, Collections.emptyList(), TTL_MS);
    assertUnauthorized(() -> resolver.resolve(new Principal(
        Constants.Security.Authentication.PREVIEW_RUNNER_IDENTITY, Principal.PrincipalType.USER,
        new Credential(missingPodPrTok, Credential.CredentialType.INTERNAL))));

    // Resolves EXTERNAL_ENCRYPTED and unwraps plaintext onto extensionPrincipal
    ResolvedPrincipal extEncRes = resolver.resolve(
        new Principal("alice", Principal.PrincipalType.USER, encAlice));
    Assert.assertEquals(CallerTrustTier.EXTERNAL_USER, extEncRes.getVerifiedCaller().getTrustTier());
    Assert.assertEquals("secret-bearer",
        extEncRes.getExtensionPrincipal().getFullCredential().getValue());
    try {
      resolver.resolve(new Principal("bob", Principal.PrincipalType.USER, encAlice));
      Assert.fail("Expected UnauthorizedException");
    } catch (UnauthorizedException expected) {
      Assert.assertEquals("Failed to verify encrypted user credential", expected.getMessage());
      Assert.assertNotNull(expected.getCause());
    }

    // Resolves HMAC EXTERNAL in MANAGED mode and rejects plaintext without leaking raw errors
    String extHmac = sign("alice", UserIdentity.IdentifierType.EXTERNAL,
        Collections.emptyList(), TTL_MS);
    ResolvedPrincipal extHmacRes = resolver.resolve(new Principal("alice",
        Principal.PrincipalType.USER, new Credential(extHmac, Credential.CredentialType.EXTERNAL)));
    Assert.assertEquals(CallerTrustTier.EXTERNAL_USER,
        extHmacRes.getVerifiedCaller().getTrustTier());
    try {
      resolver.resolve(new Principal("alice", Principal.PrincipalType.USER,
          new Credential("not-a-token", Credential.CredentialType.EXTERNAL)));
      Assert.fail("Expected UnauthorizedException");
    } catch (UnauthorizedException expected) {
      Assert.assertEquals("Invalid access token", expected.getMessage());
      Assert.assertNotNull(expected.getCause());
    }

    // PROXY mode with requireCredential=true rejects CDAP-External
    CConfiguration proxyReqConf = CConfiguration.copy(cConf);
    proxyReqConf.set(Constants.Security.Authentication.MODE, AuthenticationMode.PROXY.name());
    proxyReqConf.setBoolean(Constants.Security.Authentication.PROXY_REQUIRE_CREDENTIAL, true);
    DefaultVerifiedPrincipalResolver proxyReqResolver = new DefaultVerifiedPrincipalResolver(
        proxyReqConf, tokenManager, tokenCodec, cipherService, claimsCodec);
    assertUnauthorized(() -> proxyReqResolver.resolve(new Principal("alice",
        Principal.PrincipalType.USER, new Credential(extHmac, Credential.CredentialType.EXTERNAL))));

    // Disabled internalAuth + disabled encryption falls back when credential is missing
    CConfiguration disabledConf = CConfiguration.create();
    disabledConf.setBoolean(Constants.Security.ENABLED, false);
    disabledConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, false);
    CredentialCipherService disabledCipher = disabledCipherService(false);
    DefaultVerifiedPrincipalResolver disabledResolver = new DefaultVerifiedPrincipalResolver(
        disabledConf, tokenManager, tokenCodec, disabledCipher, claimsCodec);
    ResolvedPrincipal fallbackRes = disabledResolver.resolve(
        new Principal("alice", Principal.PrincipalType.USER));
    Assert.assertEquals(CallerTrustTier.EXTERNAL_USER,
        fallbackRes.getVerifiedCaller().getTrustTier());
  }

  @Test
  public void testSecurityStartupValidator() {
    // Security disabled
    CConfiguration offConf = CConfiguration.create();
    offConf.setBoolean(Constants.Security.ENABLED, false);
    offConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, false);
    new SecurityStartupValidator(offConf, disabledCipherService(false))
        .validateMasterServiceStartup(false);
    new SecurityStartupValidator(offConf, disabledCipherService(false)).validateRouterStartup();

    offConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    assertIllegalState(() -> new SecurityStartupValidator(offConf, disabledCipherService(false))
        .validateMasterServiceStartup(false));

    // Security enabled standalone failure cases
    CConfiguration noInternalAuth = CConfiguration.copy(cConf);
    noInternalAuth.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, false);
    assertIllegalState(() -> new SecurityStartupValidator(noInternalAuth, cipherService)
        .validateMasterServiceStartup(false));

    CConfiguration noPropagate = CConfiguration.copy(cConf);
    noPropagate.setBoolean(Constants.Security.Authentication.PROPAGATE_USER_CREDENTIAL, false);
    assertIllegalState(() -> new SecurityStartupValidator(noPropagate, cipherService)
        .validateMasterServiceStartup(false));

    assertIllegalState(() -> new SecurityStartupValidator(cConf, disabledCipherService(false))
        .validateMasterServiceStartup(false));
    assertIllegalState(() -> new SecurityStartupValidator(cConf, disabledCipherService(true))
        .validateMasterServiceStartup(false));

    // Valid standalone & MANAGED router
    new SecurityStartupValidator(cConf, cipherService).validateMasterServiceStartup(false);
    new SecurityStartupValidator(cConf, cipherService).validateRouterStartup();

    // Distributed checks
    CConfiguration distConf = CConfiguration.copy(cConf);
    distConf.setBoolean(Constants.Twill.Security.WORKER_MOUNT_SECRET, true);
    assertIllegalState(() -> new SecurityStartupValidator(distConf, cipherService)
        .validateMasterServiceStartup(true));

    distConf.setBoolean(Constants.Twill.Security.WORKER_MOUNT_SECRET, false);
    distConf.setBoolean(Constants.AppFabric.USER_PROGRAM_LAUNCH_DISABLED, false);
    // Non-K8s (YARN) distributed mode allows native-profile user program launch, while K8s rejects
    new SecurityStartupValidator(distConf, cipherService).validateMasterServiceStartup(true, false);
    assertIllegalState(() -> new SecurityStartupValidator(distConf, cipherService)
        .validateMasterServiceStartup(true));

    distConf.setBoolean(Constants.AppFabric.USER_PROGRAM_LAUNCH_DISABLED, true);
    distConf.setBoolean(Constants.TaskWorker.POOL_ENABLE, false);
    // Passes when K8s worker isolation is not enforced (YARN), fails when enforced (K8s)
    new SecurityStartupValidator(distConf, cipherService).validateMasterServiceStartup(true, false);
    assertIllegalState(() -> new SecurityStartupValidator(distConf, cipherService)
        .validateMasterServiceStartup(true, true));

    distConf.setBoolean(Constants.TaskWorker.POOL_ENABLE, true);
    distConf.setBoolean(Constants.Preview.ENABLED, true);
    distConf.setInt(Constants.Preview.CONTAINER_COUNT, 0);
    assertIllegalState(() -> new SecurityStartupValidator(distConf, cipherService)
        .validateMasterServiceStartup(true, true));

    distConf.setInt(Constants.Preview.CONTAINER_COUNT, 1);
    new SecurityStartupValidator(distConf, cipherService).validateMasterServiceStartup(true, true);

    // PROXY router checks
    CConfiguration proxyConf = CConfiguration.copy(cConf);
    proxyConf.set(Constants.Security.Authentication.MODE, AuthenticationMode.PROXY.name());
    proxyConf.set(Constants.Security.Authentication.PROXY_USER_ID_HEADER, "   ");
    assertIllegalState(() -> new SecurityStartupValidator(proxyConf, cipherService)
        .validateRouterStartup());

    proxyConf.set(Constants.Security.Authentication.PROXY_USER_ID_HEADER, "CDAP-UserId");
    assertIllegalState(() -> new SecurityStartupValidator(proxyConf, cipherService)
        .validateRouterStartup());

    proxyConf.set(Constants.Security.Authentication.PROXY_USER_ID_HEADER, "X-Forwarded-User");
    new SecurityStartupValidator(proxyConf, cipherService).validateRouterStartup();
  }

  /**
   * Builds a minimal {@link AuthenticationRequest} for {@link StrictCredentialVerifier} tests.
   */
  private AuthenticationRequest req(String path, String userId, String runtimeTokenHeader) {
    return new AuthenticationRequest.Builder("GET", path, path)
        .setUserId(userId)
        .setRuntimeTokenHeader(runtimeTokenHeader)
        .setUserIp("127.0.0.1")
        .build();
  }

  /**
   * Signs and Base64-encodes a {@link UserIdentity} token with the test {@link TokenManager}.
   */
  private String sign(String username, UserIdentity.IdentifierType type, List<String> groups,
      long ttlMillis) throws IOException {
    long now = System.currentTimeMillis();
    UserIdentity identity = new UserIdentity(username, type, groups, now, now + ttlMillis);
    AccessToken token = tokenManager.signIdentifier(identity);
    return Base64.getEncoder().encodeToString(tokenCodec.encode(token));
  }

  /**
   * Returns a stub {@link CredentialCipherService} that is either disabled or fails self-test.
   */
  private CredentialCipherService disabledCipherService(boolean enabledButFailingSelfTest) {
    return new CredentialCipherService() {
      @Override
      public boolean isEncryptionEnabled() {
        return enabledButFailingSelfTest;
      }

      @Override
      public void verifySelfTest() throws CipherException {
        throw new CipherOperationException("self-test failed");
      }

      @Override
      public Credential wrapExternalCredential(String userId, String rawToken) {
        throw new UnsupportedOperationException();
      }

      @Override
      public Credential unwrapExternalCredential(String userId, Credential encrypted) {
        throw new UnsupportedOperationException();
      }

      @Override
      public WrappedWorkerCredential wrapForWorker(WorkerScope scope, String userId,
          Credential inner, WorkerWrapContext context) {
        throw new UnsupportedOperationException();
      }

      @Override
      public UnwrappedWorkerCredential unwrapForWorker(String userId, String wrappedValue) {
        throw new UnsupportedOperationException();
      }

      @Override
      public boolean isWorkerWrappedValue(String credentialValue) {
        return false;
      }
    };
  }

  /**
   * Asserts that {@code action} throws {@link UnauthenticatedException}.
   */
  private void assertUnauthenticated(ThrowingAction action) throws Exception {
    try {
      action.run();
      Assert.fail("Expected UnauthenticatedException");
    } catch (UnauthenticatedException expected) {
      // expected
    }
  }

  /**
   * Asserts that {@code action} throws {@link UnauthorizedException}.
   */
  private void assertUnauthorized(ThrowingAction action) throws Exception {
    try {
      action.run();
      Assert.fail("Expected UnauthorizedException");
    } catch (UnauthorizedException expected) {
      // expected
    }
  }

  /**
   * Asserts that {@code action} throws {@link IllegalStateException}.
   */
  private void assertIllegalState(Runnable action) {
    try {
      action.run();
      Assert.fail("Expected IllegalStateException");
    } catch (IllegalStateException expected) {
      // expected
    }
  }

  @FunctionalInterface
  private interface ThrowingAction {
    void run() throws Exception;
  }
}
