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

package io.cdap.cdap.common.security.auth;

import io.cdap.cdap.common.app.RunIds;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.http.HttpRequestTargetValidator;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.security.spi.authentication.UnauthenticatedException;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Assert;
import org.junit.Test;

/**
 * Unit tests for core security primitives: {@link TokenClaimsCodec}, {@link VerifiedCaller},
 * {@link DefaultInternalCallAuthorizer}, {@link AllowAllInternalCallAuthorizer},
 * {@link CallerIdentityAccessor}, {@link CallerTrustTier}, and {@link ChannelAuthenticationMode}.
 */
public class SecurityAuthPrimitivesTest {

  private static final ProgramRunId SAMPLE_RUN_ID = new ProgramRunId(
      new ApplicationId("ns1", "app1", "1.0.0"), ProgramType.WORKFLOW, "wf1",
      RunIds.generate().getId());

  @Test
  public void testTokenClaimsCodecRoundTripAndValidation() {
    TokenClaimsCodec codec = new TokenClaimsCodec();

    // Runtime username JSON round-trip and OAuth claim round-trip
    String runtimeUsername = codec.encodeRuntimeUsername(SAMPLE_RUN_ID);
    Assert.assertEquals(Optional.of(SAMPLE_RUN_ID), codec.parseRuntimeRunId(runtimeUsername));
    List<String> oauthClaims = codec.encodeRuntimeOAuthClaims("github", "cred1");
    TokenClaimsCodec.ParsedClaims parsedOAuth = codec.parseClaims(oauthClaims);
    Assert.assertEquals(Optional.of("github/cred1"), parsedOAuth.getAllowedOAuthCredential());
    Assert.assertEquals(Optional.empty(), parsedOAuth.getPodId());
    Assert.assertEquals(Optional.empty(), parsedOAuth.getNamespace());
    Assert.assertEquals(Optional.empty(), parsedOAuth.getTaskId());
    Assert.assertEquals(Optional.empty(), parsedOAuth.getOnBehalfOfUser());
    Assert.assertEquals(Optional.empty(), parsedOAuth.getAllowedSecureKey());
    Assert.assertFalse(parsedOAuth.isReadOnlyScope());

    // Worker role claims (with and without scoped namespace)
    List<String> workerNoNs = codec.encodeWorkerRoleClaims("pod-1", null);
    TokenClaimsCodec.ParsedClaims parsedWorkerNoNs = codec.parseClaims(workerNoNs);
    Assert.assertEquals(Optional.of("pod-1"), parsedWorkerNoNs.getPodId());
    Assert.assertEquals(Optional.empty(), parsedWorkerNoNs.getNamespace());

    List<String> workerEmptyNs = codec.encodeWorkerRoleClaims("pod-2", "");
    Assert.assertEquals(Optional.empty(), codec.parseClaims(workerEmptyNs).getNamespace());

    List<String> workerWithNs = codec.encodeWorkerRoleClaims("pod-3", "tenantA");
    TokenClaimsCodec.ParsedClaims parsedWorkerWithNs = codec.parseClaims(workerWithNs);
    Assert.assertEquals(Optional.of("pod-3"), parsedWorkerWithNs.getPodId());
    Assert.assertEquals(Optional.of("tenantA"), parsedWorkerWithNs.getNamespace());

    // Task delegation claims (with and without optional fields)
    List<String> taskMinimal = codec.encodeTaskDelegationClaims("task-1", "nsA", null, "");
    TokenClaimsCodec.ParsedClaims parsedMinimal = codec.parseClaims(taskMinimal);
    Assert.assertEquals(Optional.of("task-1"), parsedMinimal.getTaskId());
    Assert.assertEquals(Optional.of("nsA"), parsedMinimal.getNamespace());
    Assert.assertEquals(Optional.empty(), parsedMinimal.getOnBehalfOfUser());
    Assert.assertEquals(Optional.empty(), parsedMinimal.getAllowedSecureKey());
    Assert.assertTrue(parsedMinimal.isReadOnlyScope());

    List<String> taskFull = codec.encodeTaskDelegationClaims("task-2", "nsB", "alice", "git-pat");
    TokenClaimsCodec.ParsedClaims parsedFull = codec.parseClaims(taskFull);
    Assert.assertEquals(Optional.of("task-2"), parsedFull.getTaskId());
    Assert.assertEquals(Optional.of("nsB"), parsedFull.getNamespace());
    Assert.assertEquals(Optional.of("alice"), parsedFull.getOnBehalfOfUser());
    Assert.assertEquals(Optional.of("git-pat"), parsedFull.getAllowedSecureKey());
    Assert.assertTrue(parsedFull.isReadOnlyScope());

    // Task dispatch claims (op:run with task + ns; disjoint op:token with requestId only)
    List<String> dispatchRun = codec.encodeTaskDispatchClaims("run-task-7", "nsC");
    TokenClaimsCodec.ParsedClaims parsedDispatchRun = codec.parseClaims(dispatchRun);
    Assert.assertEquals(Optional.of(TokenClaimsCodec.TASK_DISPATCH_OP_RUN),
        parsedDispatchRun.getOperation());
    Assert.assertEquals(Optional.of("run-task-7"), parsedDispatchRun.getTaskId());
    Assert.assertEquals(Optional.of("nsC"), parsedDispatchRun.getNamespace());

    List<String> dispatchToken = codec.encodeWorkerTokenDispatchClaims("tok-req-9");
    TokenClaimsCodec.ParsedClaims parsedDispatchToken = codec.parseClaims(dispatchToken);
    Assert.assertEquals(Optional.of(TokenClaimsCodec.TASK_DISPATCH_OP_TOKEN),
        parsedDispatchToken.getOperation());
    Assert.assertEquals(Optional.of("tok-req-9"), parsedDispatchToken.getTaskId());
    Assert.assertEquals(Optional.empty(), parsedDispatchToken.getNamespace());

    // Ignores null and unrecognized entries
    TokenClaimsCodec.ParsedClaims parsedMixed = codec.parseClaims(
        Arrays.asList(null, "custom-group", "pod:p1"));
    Assert.assertEquals(Optional.of("p1"), parsedMixed.getPodId());
  }

  @Test
  public void testTokenClaimsCodecRejectsDuplicatesAndMalformedClaims() {
    TokenClaimsCodec codec = new TokenClaimsCodec();

    assertIllegalArgument(() -> codec.parseClaims(Arrays.asList("pod:a", "pod:b")));
    assertIllegalArgument(() -> codec.parseClaims(Arrays.asList("ns:a", "ns:b")));
    assertIllegalArgument(() -> codec.parseClaims(Arrays.asList("task:a", "task:b")));
    assertIllegalArgument(() -> codec.parseClaims(Arrays.asList("obo:a", "obo:b")));
    assertIllegalArgument(() -> codec.parseClaims(Arrays.asList("key:a", "key:b")));
    assertIllegalArgument(() -> codec.parseClaims(Arrays.asList("oauth:p/c1", "oauth:p/c2")));
    assertIllegalArgument(() -> codec.parseClaims(Arrays.asList("op:run", "op:token")));
    assertIllegalArgument(() -> codec.parseClaims(Collections.singletonList("op:")));
    assertIllegalArgument(() -> codec.encodeTaskDispatchClaims("", "ns1"));
    assertIllegalArgument(() -> codec.encodeWorkerTokenDispatchClaims(""));

    // Empty, control-character, and malformed OAuth claim values
    assertIllegalArgument(() -> codec.encodeWorkerRoleClaims("", null));
    assertIllegalArgument(() -> codec.encodeWorkerRoleClaims("bad\nval", null));
    assertIllegalArgument(() -> codec.encodeWorkerRoleClaims("bad\u007fval", null));
    assertIllegalArgument(() -> codec.parseClaims(Collections.singletonList("pod:")));
    assertIllegalArgument(() -> codec.encodeRuntimeOAuthClaims("p/1", "c"));
    assertIllegalArgument(() -> codec.encodeRuntimeOAuthClaims("p", "c/1"));
    assertIllegalArgument(() -> codec.parseClaims(Collections.singletonList("oauth:noslash")));
    assertIllegalArgument(() -> codec.parseClaims(Collections.singletonList("oauth:/cred")));
    assertIllegalArgument(() -> codec.parseClaims(Collections.singletonList("oauth:prov/")));
    assertIllegalArgument(() -> codec.parseClaims(Collections.singletonList("oauth:a/b/c")));

    // Malformed runtime usernames
    Assert.assertEquals(Optional.empty(), codec.parseRuntimeRunId(null));
    Assert.assertEquals(Optional.empty(), codec.parseRuntimeRunId(""));
    Assert.assertEquals(Optional.empty(), codec.parseRuntimeRunId("not-json"));
    Assert.assertEquals(Optional.empty(), codec.parseRuntimeRunId("{}"));
    ProgramRunId badRunUuid = new ProgramRunId(
        new ApplicationId("ns1", "app1", "1.0.0"), ProgramType.WORKFLOW, "wf1", "not-a-uuid");
    Assert.assertEquals(Optional.empty(),
        codec.parseRuntimeRunId(codec.encodeRuntimeUsername(badRunUuid)));
  }

  @Test
  public void testVerifiedCallerBuilderGettersEqualsHashCodeAndToString() {
    Credential cred1 = new Credential("tok1", Credential.CredentialType.EXTERNAL_ENCRYPTED);
    Credential cred1Copy = new Credential("tok1", Credential.CredentialType.EXTERNAL_ENCRYPTED);
    Credential cred2 = new Credential("tok2", Credential.CredentialType.EXTERNAL_ENCRYPTED);
    Credential credInternal = new Credential("tok1", Credential.CredentialType.INTERNAL);

    VerifiedCaller caller1 = new VerifiedCaller.Builder(CallerTrustTier.RUNTIME, "alice")
        .setCredential(cred1)
        .setDelegatedViaWorker(WorkerScope.TASK_WORKER)
        .setBoundRunId(SAMPLE_RUN_ID)
        .setPodId("pod-1")
        .setTaskId("task-1")
        .setOnBehalfOfUser("bob")
        .setAllowedSecureKey("secret-1")
        .setAllowedOAuthCredential("prov/cred")
        .setReadOnlyDelegation(true)
        .setUserIp("10.0.0.1")
        .setCredentialDigest("digest-1")
        .build();

    VerifiedCaller caller1Copy = new VerifiedCaller.Builder(CallerTrustTier.RUNTIME, "alice")
        .setCredential(cred1Copy)
        .setDelegatedViaWorker(WorkerScope.TASK_WORKER)
        .setBoundNamespace("ns1")
        .setBoundRunId(SAMPLE_RUN_ID)
        .setPodId("pod-1")
        .setTaskId("task-1")
        .setOnBehalfOfUser("bob")
        .setAllowedSecureKey("secret-1")
        .setAllowedOAuthCredential("prov/cred")
        .setReadOnlyDelegation(true)
        .setUserIp("10.0.0.1")
        .setCredentialDigest("digest-1")
        .build();

    Assert.assertEquals(CallerTrustTier.RUNTIME, caller1.getTrustTier());
    Assert.assertEquals("alice", caller1.getPrincipalName());
    Assert.assertEquals(Optional.of(cred1), caller1.getCredential());
    Assert.assertEquals(Optional.of(WorkerScope.TASK_WORKER), caller1.getDelegatedViaWorker());
    Assert.assertTrue(caller1.isDelegatedViaWorker());
    Assert.assertEquals(Optional.of(SAMPLE_RUN_ID), caller1.getBoundRunId());
    Assert.assertEquals(Optional.of("ns1"), caller1.getBoundNamespace());
    Assert.assertEquals(Optional.of("pod-1"), caller1.getPodId());
    Assert.assertEquals(Optional.of("task-1"), caller1.getTaskId());
    Assert.assertEquals(Optional.of("bob"), caller1.getOnBehalfOfUser());
    Assert.assertEquals(Optional.of("secret-1"), caller1.getAllowedSecureKey());
    Assert.assertEquals(Optional.of("prov/cred"), caller1.getAllowedOAuthCredential());
    Assert.assertTrue(caller1.isReadOnlyDelegation());
    Assert.assertEquals(Optional.of("10.0.0.1"), caller1.getUserIp());
    Assert.assertEquals(Optional.of("digest-1"), caller1.getCredentialDigest());

    Principal principal = caller1.toPrincipal();
    Assert.assertEquals("alice", principal.getName());
    Assert.assertEquals(cred1, principal.getFullCredential());

    Assert.assertEquals(caller1, caller1);
    Assert.assertEquals(caller1, caller1Copy);
    Assert.assertEquals(caller1.hashCode(), caller1Copy.hashCode());
    Assert.assertNotEquals(caller1, "not-a-caller");
    Assert.assertTrue(caller1.toString().contains("alice"));

    VerifiedCaller diffCredValue = new VerifiedCaller.Builder(CallerTrustTier.RUNTIME, "alice")
        .setCredential(cred2).build();
    VerifiedCaller diffCredType = new VerifiedCaller.Builder(CallerTrustTier.RUNTIME, "alice")
        .setCredential(credInternal).build();
    VerifiedCaller noCred = new VerifiedCaller.Builder(CallerTrustTier.SYSTEM, "cdap").build();
    Assert.assertFalse(noCred.isDelegatedViaWorker());
    Assert.assertNotEquals(caller1, diffCredValue);
    Assert.assertNotEquals(diffCredValue, diffCredType);
    Assert.assertNotEquals(diffCredValue, noCred);
    Assert.assertNotEquals(noCred, diffCredValue);
    Assert.assertEquals(noCred.hashCode(),
        new VerifiedCaller.Builder(CallerTrustTier.SYSTEM, "cdap").build().hashCode());
  }

  @Test
  public void testInternalCallAuthorizersAndEnums() throws Exception {
    AtomicReference<VerifiedCaller> current = new AtomicReference<>();
    CallerIdentityAccessor accessor = () -> Optional.ofNullable(current.get());
    Assert.assertFalse(accessor.isRequestThread());

    // Disabled enforcement returns fallback or current caller
    CConfiguration disabledConf = CConfiguration.create();
    disabledConf.setBoolean(Constants.Security.ENABLED, false);
    disabledConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, false);
    DefaultInternalCallAuthorizer disabled = new DefaultInternalCallAuthorizer(disabledConf, accessor);
    Assert.assertEquals(CallerTrustTier.SYSTEM, disabled.requireSystem().getTrustTier());

    VerifiedCaller external = new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice").build();
    current.set(external);
    Assert.assertTrue(accessor.isRequestThread());
    Assert.assertEquals(external, disabled.requireSystem());

    // Enabled enforcement checks caller presence, anonymous, and tier set
    CConfiguration enabledConf = CConfiguration.create();
    enabledConf.setBoolean(Constants.Security.ENABLED, true);
    enabledConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    DefaultInternalCallAuthorizer strict = new DefaultInternalCallAuthorizer(enabledConf, accessor);
    strict.setMetricsCollectionService(new NoOpMetricsCollectionService());

    current.set(null);
    try {
      strict.requireSystem();
      Assert.fail("Expected UnauthenticatedException when caller is missing");
    } catch (UnauthenticatedException expected) {
      // expected
    }

    current.set(new VerifiedCaller.Builder(CallerTrustTier.ANONYMOUS, "").build());
    try {
      strict.requireSystem();
      Assert.fail("Expected UnauthenticatedException for anonymous caller");
    } catch (UnauthenticatedException expected) {
      // expected
    }

    current.set(external);
    try {
      strict.requireSystem();
      Assert.fail("Expected UnauthorizedException for disallowed tier");
    } catch (UnauthorizedException expected) {
      // expected
    }

    VerifiedCaller system = new VerifiedCaller.Builder(CallerTrustTier.SYSTEM, "cdap").build();
    current.set(system);
    Assert.assertEquals(system, strict.requireSystem());
    Assert.assertEquals(system, strict.requireTier(EnumSet.of(CallerTrustTier.SYSTEM)));
    Assert.assertEquals(system,
        strict.requireTier(CallerTrustTier.SYSTEM, CallerTrustTier.RUNTIME));

    // AllowAllInternalCallAuthorizer
    AllowAllInternalCallAuthorizer allowAll = new AllowAllInternalCallAuthorizer(accessor);
    Assert.assertEquals(system, allowAll.requireSystem());
    current.set(null);
    Assert.assertEquals(CallerTrustTier.SYSTEM, allowAll.requireSystem().getTrustTier());

    // Raw path preservation for %2F, WorkerScope envelope prefixes, and CredentialDigestUtil
    HttpRequestTargetValidator targetValidator = new HttpRequestTargetValidator();
    String encodedUri = "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1"
        + "/contexts/ns1/connections/conn%2Fname?foo=bar";
    Assert.assertEquals(
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1"
            + "/contexts/ns1/connections/conn%2Fname",
        targetValidator.extractRawPath(encodedUri));
    Assert.assertEquals(
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1"
            + "/contexts/ns1/connections/conn/name",
        targetValidator.extractCanonicalPath(encodedUri));
    Assert.assertNull(targetValidator.extractRawPath("/v3/namespaces/../secret"));

    Assert.assertEquals("w1:TW:", WorkerScope.TASK_WORKER.getWireEnvelopePrefix());
    Assert.assertEquals("w1:PR:", WorkerScope.PREVIEW_RUNNER.getWireEnvelopePrefix());
    Assert.assertNotEquals(
        CredentialDigestUtil.sha256ExternalEncrypted("secret"),
        CredentialDigestUtil.sha256RawCredential("secret"));
    Assert.assertEquals(
        CredentialDigestUtil.sha256HmacExternal("alice", Arrays.asList("b", "a")),
        CredentialDigestUtil.sha256HmacExternal("alice", Arrays.asList("a", "b")));

    // Enum and constants coverage
    Assert.assertEquals(7, CallerTrustTier.values().length);
    Assert.assertEquals(6, ChannelAuthenticationMode.values().length);
    Assert.assertTrue(Constants.Security.Headers.RESERVED_INTERNAL_HEADERS.contains("cdap-userid"));
  }

  /**
   * Asserts that {@code action} throws {@link IllegalArgumentException}.
   */
  private void assertIllegalArgument(Runnable action) {
    try {
      action.run();
      Assert.fail("Expected IllegalArgumentException");
    } catch (IllegalArgumentException expected) {
      // expected
    }
  }
}
