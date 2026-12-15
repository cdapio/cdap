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

import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.spi.authentication.UnauthenticatedException;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.netty.handler.codec.http.HttpRequest;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import javax.ws.rs.GET;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import org.junit.Assert;
import org.junit.Test;

/**
 * Unit tests for {@link EndpointAuthRule}, {@link HandlerKey}, {@link EndpointAuthPolicyFragment},
 * {@link ServiceEndpointAuthPolicy}, {@link EndpointAuthAnnotationScanner},
 * {@link AuthenticationRequest}, {@link RequestAuthenticator}, and non-strict
 * {@link CredentialVerifier} implementations.
 */
public class EndpointAuthPolicyAndVerifiersTest {

  @Path("/v3")
  private static final class ValidAnnotatedHandler extends AbstractHttpHandler {

    @GET
    @Path("/status")
    @EndpointAuth(allowAnonymous = true)
    public void status(HttpRequest request, HttpResponder responder) {
      // Test handler stub for annotation scanning.
    }

    @POST
    @Path("/worker")
    @EndpointAuth(
        tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.TASK_WORKER},
        workerExternal = {WorkerScope.TASK_WORKER},
        workerDelegation = {WorkerScope.PREVIEW_RUNNER})
    public void workerEndpoint(HttpRequest request, HttpResponder responder) {
      // Test handler stub for annotation scanning.
    }

    @GET
    @Path("/unannotated")
    public void unannotated(HttpRequest request, HttpResponder responder) {
      // Test handler stub for annotation scanning.
    }
  }

  private static final class MissingVerbHandler extends AbstractHttpHandler {

    @EndpointAuth(allowAnonymous = true)
    public void badMethod() {
      // Test handler stub for annotation scanning.
    }
  }

  private static final class EmptyRuleHandler extends AbstractHttpHandler {

    @GET
    @EndpointAuth
    public void emptyRule() {
      // Test handler stub for annotation scanning.
    }
  }

  private static final class ConflictingOverloadHandler extends AbstractHttpHandler {

    @GET
    @EndpointAuth(allowAnonymous = true)
    public void handle(String a) {
      // Test handler stub for annotation scanning.
    }

    @GET
    @EndpointAuth(tiers = {CallerTrustTier.SYSTEM})
    public void handle(int b) {
      // Test handler stub for annotation scanning.
    }
  }

  private static final class MixedAnnotatedOverloadHandler extends AbstractHttpHandler {

    @GET
    @EndpointAuth(allowAnonymous = true)
    public void list(String a) {
      // Test handler stub for annotation scanning.
    }

    @GET
    public void list(int b) {
      // Unannotated JAX-RS overload sharing (methodName, verb) must fail fast.
    }
  }

  private static final class AllowedOverloadHandler extends AbstractHttpHandler {

    @GET
    public void items(String a) {
      // Two unannotated JAX-RS overloads are permitted.
    }

    @GET
    public void items(int b) {
      // Two unannotated JAX-RS overloads are permitted.
    }

    @GET
    @EndpointAuth(allowAnonymous = true)
    public void ping() {
      // Annotated JAX-RS method with a non-JAX-RS helper overload is permitted.
    }

    public void ping(String helperArg) {
      // Plain helper overload without JAX-RS verb annotation.
    }
  }

  @Test
  public void testHandlerKeyAndVerifiedCallerCopy() {
    HandlerKey key1 = new HandlerKey(ValidAnnotatedHandler.class, "status", "get");
    HandlerKey key1Alias = key1;
    HandlerKey key2 = new HandlerKey(ValidAnnotatedHandler.class.getName(), "status", "GET");
    HandlerKey key3 = new HandlerKey(ValidAnnotatedHandler.class, "workerEndpoint", "POST");
    Object unrelated = new Object();

    Assert.assertEquals(ValidAnnotatedHandler.class.getName(), key1.getHandlerClassName());
    Assert.assertEquals("status", key1.getMethodName());
    Assert.assertEquals("GET", key1.getHttpMethod());
    Assert.assertEquals(key1Alias, key1);
    Assert.assertEquals(key1, key2);
    Assert.assertEquals(key1.hashCode(), key2.hashCode());
    Assert.assertNotEquals(key1, key3);
    Assert.assertNotEquals(key1, unrelated);
    Assert.assertTrue(key1.toString().contains("GET"));

    ProgramRunId runId = new ProgramRunId(
        new ApplicationId("ns1", "app1", "1.0"), ProgramType.WORKFLOW, "wf1", "run-1");
    Credential originalCred = new Credential("inner-cred", Credential.CredentialType.INTERNAL);
    Credential wireCred = new Credential("w1:TW:wire-cred", Credential.CredentialType.INTERNAL);
    VerifiedCaller original = new VerifiedCaller.Builder(CallerTrustTier.RUNTIME, "runtime")
        .setCredential(originalCred)
        .setDelegatedViaWorker(WorkerScope.TASK_WORKER)
        .setBoundRunId(runId)
        .setPodId("pod-1")
        .setTaskId("task-1")
        .setOnBehalfOfUser("alice")
        .setAllowedSecureKey("git-pat")
        .setAllowedOAuthCredential("github/cred1")
        .setReadOnlyDelegation(true)
        .setUserIp("10.0.0.1")
        .setCredentialDigest("sha256-digest")
        .build();

    Assert.assertEquals(original, VerifiedCaller.copy(original).build());
    VerifiedCaller withNewCred = VerifiedCaller.copy(original).setCredential(wireCred).build();
    Assert.assertEquals(wireCred, withNewCred.getCredential().orElse(null));
    Assert.assertEquals("github/cred1", withNewCred.getAllowedOAuthCredential().orElse(null));
    Assert.assertEquals("sha256-digest", withNewCred.getCredentialDigest().orElse(null));
    Assert.assertEquals(original.getBoundRunId(), withNewCred.getBoundRunId());
    Assert.assertEquals(original.getTaskId(), withNewCred.getTaskId());
    Assert.assertTrue(withNewCred.isReadOnlyDelegation());
  }

  @Test
  public void testEndpointAuthRuleAllowAnonymousAndTierEnforcement() {
    EndpointAuthRule anonRule = new EndpointAuthRule.Builder().allowAnonymous().build();
    Assert.assertTrue(anonRule.isAllowAnonymous());
    Assert.assertTrue(anonRule.isAllowed(
        new VerifiedCaller.Builder(CallerTrustTier.ANONYMOUS, "").build()));
    Assert.assertTrue(anonRule.isAllowed(
        new VerifiedCaller.Builder(CallerTrustTier.SYSTEM, "cdap").build()));
    Assert.assertTrue(anonRule.isAllowed(
        new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice").build()));
    Assert.assertTrue(anonRule.isAllowed(
        new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
            .setDelegatedViaWorker(WorkerScope.TASK_WORKER).build()));

    EndpointAuthRule rule = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.SYSTEM)
        .allowDirectTiers(EnumSet.of(CallerTrustTier.RUNTIME))
        .allowWorkerWrappedExternal(WorkerScope.TASK_WORKER)
        .allowWorkerWrappedTaskDelegation(WorkerScope.PREVIEW_RUNNER)
        .enableRuntimeTokenIdentityDerivation()
        .build();

    Assert.assertFalse(rule.isAllowAnonymous());
    Assert.assertEquals(EnumSet.of(CallerTrustTier.SYSTEM, CallerTrustTier.RUNTIME),
        rule.getAllowedDirectTiers());
    Assert.assertEquals(EnumSet.of(WorkerScope.TASK_WORKER),
        rule.getAllowedWorkerExternalScopes());
    Assert.assertEquals(EnumSet.of(WorkerScope.PREVIEW_RUNNER),
        rule.getAllowedWorkerTaskDelegationScopes());
    Assert.assertTrue(rule.isRuntimeTokenIdentityDerivation());

    Assert.assertFalse(rule.isAllowed(
        new VerifiedCaller.Builder(CallerTrustTier.ANONYMOUS, "").build()));
    Assert.assertTrue(rule.isAllowed(
        new VerifiedCaller.Builder(CallerTrustTier.SYSTEM, "cdap").build()));
    Assert.assertFalse(rule.isAllowed(
        new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice").build()));
    Assert.assertTrue(rule.isAllowed(
        new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
            .setDelegatedViaWorker(WorkerScope.TASK_WORKER).build()));
    Assert.assertFalse(rule.isAllowed(
        new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
            .setDelegatedViaWorker(WorkerScope.PREVIEW_RUNNER).build()));
    Assert.assertTrue(rule.isAllowed(
        new VerifiedCaller.Builder(CallerTrustTier.TASK_DELEGATION, "task")
            .setDelegatedViaWorker(WorkerScope.PREVIEW_RUNNER).build()));
    Assert.assertFalse(rule.isAllowed(
        new VerifiedCaller.Builder(CallerTrustTier.SYSTEM, "cdap")
            .setDelegatedViaWorker(WorkerScope.TASK_WORKER).build()));

    EndpointAuthRule ruleAlias = rule;
    EndpointAuthRule sameRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.SYSTEM, CallerTrustTier.RUNTIME)
        .allowWorkerWrappedExternal(WorkerScope.TASK_WORKER)
        .allowWorkerWrappedTaskDelegation(WorkerScope.PREVIEW_RUNNER)
        .enableRuntimeTokenIdentityDerivation()
        .build();
    EndpointAuthRule diffRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.SYSTEM).build();
    Object unrelated = new Object();

    Assert.assertEquals(ruleAlias, rule);
    Assert.assertEquals(rule, sameRule);
    Assert.assertEquals(rule.hashCode(), sameRule.hashCode());
    Assert.assertNotEquals(rule, diffRule);
    Assert.assertNotEquals(rule, unrelated);
    Assert.assertTrue(anonRule.toString().contains("allowAnonymous=true"));
  }

  @Test
  public void testPolicyFragmentsMergingScannerAndResolution() {
    EndpointAuthRule anonRule = new EndpointAuthRule.Builder().allowAnonymous().build();
    EndpointAuthRule sysRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.SYSTEM).build();

    EndpointAuthPolicyFragment frag1 = new EndpointAuthPolicyFragment.Builder("frag1")
        .addRule(ValidAnnotatedHandler.class, "status", "GET", anonRule)
        .addRule(ValidAnnotatedHandler.class, "status", "GET", anonRule)
        .addDynamicRule((m, p) -> "GET".equals(m) && p.startsWith("/v3/dynamic/"), anonRule)
        .build();
    Assert.assertEquals("frag1", frag1.getName());
    Assert.assertEquals(1, frag1.getHandlerRules().size());
    Assert.assertEquals(1, frag1.getDynamicRules().size());

    EndpointAuthPolicyFragment.Builder conflictBuilder =
        new EndpointAuthPolicyFragment.Builder("conflict")
            .addRule(ValidAnnotatedHandler.class, "status", "GET", anonRule);
    try {
      conflictBuilder.addRule(ValidAnnotatedHandler.class, "status", "GET", sysRule);
      Assert.fail("Expected IllegalArgumentException on conflicting rule in fragment");
    } catch (IllegalArgumentException expected) {
      // expected
    }

    EndpointAuthPolicyFragment conflictingFrag = new EndpointAuthPolicyFragment.Builder("frag2")
        .addRule(ValidAnnotatedHandler.class, "status", "GET", sysRule)
        .build();
    List<EndpointAuthPolicyFragment> conflictingList =
        Arrays.asList(frag1, conflictingFrag);
    try {
      new ServiceEndpointAuthPolicy(conflictingList);
      Assert.fail("Expected IllegalArgumentException on conflicting fragments");
    } catch (IllegalArgumentException expected) {
      // expected
    }

    // Annotation scanner
    EndpointAuthAnnotationScanner scanner = new EndpointAuthAnnotationScanner();
    EndpointAuthPolicyFragment scanned = scanner.scanHandlers(
        Collections.singletonList(new ValidAnnotatedHandler()));
    Assert.assertEquals(2, scanned.getHandlerRules().size());

    ServiceEndpointAuthPolicy empty = new ServiceEndpointAuthPolicy();
    Assert.assertSame(empty,
        empty.mergeWithAnnotations(new EndpointAuthPolicyFragment.Builder("empty").build()));

    ServiceEndpointAuthPolicy policy = new ServiceEndpointAuthPolicy(
        Collections.singletonList(frag1)).mergeWithAnnotations(scanned);
    Assert.assertEquals(2, policy.getHandlerRules().size());

    // Explicit rule takes precedence over scanned rule
    HandlerKey statusKey = new HandlerKey(ValidAnnotatedHandler.class, "status", "GET");
    Assert.assertEquals(anonRule, policy.resolve(statusKey, "/v3/status"));

    // Dynamic rule match
    HandlerKey dynKey = new HandlerKey(ValidAnnotatedHandler.class, "unannotated", "GET");
    Assert.assertEquals(anonRule, policy.resolve(dynKey, "/v3/dynamic/item"));

    // Prefix-aware default-deny rules
    EndpointAuthRule v3Default = policy.resolve(dynKey, "/v3/apps");
    Assert.assertEquals(EnumSet.of(CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER),
        v3Default.getAllowedDirectTiers());
    EndpointAuthRule internalDefault = policy.resolve(dynKey, "/v3Internal/secret");
    Assert.assertEquals(EnumSet.of(CallerTrustTier.SYSTEM),
        internalDefault.getAllowedDirectTiers());
    EndpointAuthRule v1Default = policy.resolve(dynKey, "/v1/topics");
    Assert.assertEquals(EnumSet.of(CallerTrustTier.SYSTEM), v1Default.getAllowedDirectTiers());
    EndpointAuthRule otherDefault = policy.resolve(dynKey, "/custom");
    Assert.assertEquals(EnumSet.of(CallerTrustTier.SYSTEM), otherDefault.getAllowedDirectTiers());

    // Scanner fail-fast validation
    assertIllegalState(() -> scanner.scanClasses(Collections.singletonList(MissingVerbHandler.class)));
    assertIllegalState(() -> scanner.scanClasses(Collections.singletonList(EmptyRuleHandler.class)));
    assertIllegalState(
        () -> scanner.scanClasses(Collections.singletonList(ConflictingOverloadHandler.class)));
    assertIllegalState(
        () -> scanner.scanClasses(Collections.singletonList(MixedAnnotatedOverloadHandler.class)));

    // Two unannotated JAX-RS overloads or an annotated JAX-RS method with a non-JAX-RS helper pass
    EndpointAuthPolicyFragment allowedOverloads = scanner.scanClasses(
        Collections.singletonList(AllowedOverloadHandler.class));
    Assert.assertEquals(1, allowedOverloads.getHandlerRules().size());
    Assert.assertTrue(allowedOverloads.getHandlerRules()
        .containsKey(new HandlerKey(AllowedOverloadHandler.class, "ping", "GET")));

    // mergeWithAnnotations preserves dynamic rules on the merged fragment
    EndpointAuthPolicyFragment dynOnlyFrag = new EndpointAuthPolicyFragment.Builder("dyn-only")
        .addDynamicRule((m, p) -> "GET".equals(m) && p.startsWith("/v3/extra/"), anonRule)
        .build();
    ServiceEndpointAuthPolicy mergedDynPolicy = empty.mergeWithAnnotations(dynOnlyFrag);
    Assert.assertEquals(anonRule, mergedDynPolicy.resolve(dynKey, "/v3/extra/item"));
  }

  @Test
  public void testAuthenticationRequestAndRequestAuthenticator() throws Exception {
    InetSocketAddress loopback = new InetSocketAddress(InetAddress.getLoopbackAddress(), 12345);
    List<String> mutableValues = new ArrayList<>(Arrays.asList("v1", "v2"));
    Map<String, List<String>> rawHeaders = new LinkedHashMap<>();
    rawHeaders.put("X-Custom", mutableValues);
    rawHeaders.put("x-custom", Collections.singletonList("v3"));
    rawHeaders.put("cdap-userid", Collections.singletonList("header-user"));
    AuthenticationRequest req = new AuthenticationRequest.Builder("get", "/v3/ping?a=1", "/v3/ping")
        .setUserId("alice")
        .setRuntimeTokenHeader("CDAP-Internal secret")
        .setUserIp("127.0.0.1")
        .setAuthorizationHeader("Bearer tok")
        .setRemoteAddress(loopback)
        .setHeaders(rawHeaders)
        .build();
    mutableValues.add("mutated-after-build");

    Assert.assertEquals("GET", req.getHttpMethod());
    Assert.assertEquals("/v3/ping?a=1", req.getRawUri());
    Assert.assertEquals("/v3/ping", req.getNormalizedPath());
    Assert.assertEquals("alice", req.getUserId());
    Assert.assertEquals("CDAP-Internal secret", req.getRuntimeTokenHeader());
    Assert.assertEquals("127.0.0.1", req.getUserIp());
    Assert.assertEquals("Bearer tok", req.getAuthorizationHeader());
    Assert.assertEquals(loopback, req.getRemoteAddress());
    Assert.assertEquals(Arrays.asList("v1", "v2", "v3"), req.getHeaderValues("x-custom"));
    Assert.assertEquals("v1", req.getFirstHeader("X-CUSTOM"));
    Assert.assertNull(req.getFirstHeader("X-Missing"));

    // Explicit identity fields fall back to headers when unset in builder
    AuthenticationRequest headerDerived = new AuthenticationRequest.Builder("GET", "/p", "/p")
        .setHeaders(rawHeaders)
        .build();
    Assert.assertEquals("header-user", headerDerived.getUserId());

    // parseRuntimeTokenCredential strictly parses valid headers and rejects malformed/whitespace
    Credential parsed = req.parseRuntimeTokenCredential();
    Assert.assertEquals(Credential.CredentialType.INTERNAL, parsed.getType());
    Assert.assertEquals("secret", parsed.getValue());
    assertUnauthenticated(() -> new AuthenticationRequest.Builder("GET", "/p", "/p")
        .build().parseRuntimeTokenCredential());
    assertUnauthenticated(() -> new AuthenticationRequest.Builder("GET", "/p", "/p")
        .setRuntimeTokenHeader("CDAP-Internal has space")
        .build().parseRuntimeTokenCredential());
    assertUnauthenticated(() -> new AuthenticationRequest.Builder("GET", "/p", "/p")
        .setRuntimeTokenHeader("Unknown-Scheme secret")
        .build().parseRuntimeTokenCredential());

    ServiceEndpointAuthPolicy policy = new ServiceEndpointAuthPolicy();
    HandlerKey key = new HandlerKey(ValidAnnotatedHandler.class, "unannotated", "GET");

    CredentialVerifier okVerifier = (r, rule) ->
        new VerifiedCaller.Builder(CallerTrustTier.SYSTEM, "cdap").build();
    RequestAuthenticator okAuth = new RequestAuthenticator(
        okVerifier, policy, new NoOpMetricsCollectionService());
    Assert.assertSame(policy, okAuth.getPolicy());
    Assert.assertSame(okVerifier, okAuth.getVerifier());
    Assert.assertEquals("cdap", okAuth.authenticate(req, key).getPrincipalName());

    RequestAuthenticator unauth = new RequestAuthenticator(
        (r, rule) -> {
          throw new UnauthenticatedException("bad");
        }, policy, new NoOpMetricsCollectionService());
    try {
      unauth.authenticate(req, key);
      Assert.fail("Expected UnauthenticatedException");
    } catch (UnauthenticatedException expected) {
      // expected
    }

    RequestAuthenticator denied = new RequestAuthenticator(
        (r, rule) -> {
          throw new UnauthorizedException("denied");
        }, policy, new NoOpMetricsCollectionService());
    try {
      denied.authenticate(req, key);
      Assert.fail("Expected UnauthorizedException");
    } catch (UnauthorizedException expected) {
      // expected
    }
  }

  @Test
  public void testNonStrictVerifiers() throws Exception {
    EndpointAuthRule sysRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.SYSTEM).build();
    EndpointAuthRule anonRule = new EndpointAuthRule.Builder().allowAnonymous().build();
    InetSocketAddress loopback = new InetSocketAddress(InetAddress.getLoopbackAddress(), 8080);
    InetSocketAddress nonLoopback = new InetSocketAddress(InetAddress.getByName("8.8.8.8"), 8080);

    EndpointAuthRule extOnlyRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.EXTERNAL_USER).build();

    // LoopbackLocalVerifier ignores unverified CDAP-UserId / credentials and enforces rule
    LoopbackLocalVerifier loopbackVerifier = new LoopbackLocalVerifier();
    loopbackVerifier.validateBindAddress("127.0.0.1");
    assertIllegalState(() -> loopbackVerifier.validateBindAddress(null));
    assertIllegalState(() -> loopbackVerifier.validateBindAddress("   "));
    assertIllegalState(() -> loopbackVerifier.validateBindAddress("0.0.0.0"));

    AuthenticationRequest loopbackWithCred = new AuthenticationRequest.Builder("GET", "/a", "/a")
        .setRemoteAddress(loopback)
        .setUserId("alice")
        .setRuntimeTokenHeader("CDAP-Internal tok123")
        .setUserIp("127.0.0.1")
        .build();
    VerifiedCaller c1 = loopbackVerifier.verify(loopbackWithCred, sysRule);
    Assert.assertEquals("loopback-local", c1.getPrincipalName());
    Assert.assertEquals(CallerTrustTier.SYSTEM, c1.getTrustTier());
    Assert.assertNull(c1.getCredential().orElse(null));
    assertUnauthorized(() -> loopbackVerifier.verify(loopbackWithCred, extOnlyRule));

    AuthenticationRequest loopbackNoCred = new AuthenticationRequest.Builder("GET", "/a", "/a")
        .setRemoteAddress(loopback)
        .setRuntimeTokenHeader("bad-header")
        .build();
    Assert.assertEquals("loopback-local",
        loopbackVerifier.verify(loopbackNoCred, sysRule).getPrincipalName());

    assertUnauthenticated(() -> loopbackVerifier.verify(
        new AuthenticationRequest.Builder("GET", "/a", "/a").setRemoteAddress(nonLoopback).build(),
        sysRule));
    assertUnauthenticated(() -> loopbackVerifier.verify(
        new AuthenticationRequest.Builder("GET", "/a", "/a").build(), sysRule));

    // PerRunTokenVerifier
    try {
      new PerRunTokenVerifier("   ");
      Assert.fail("Expected IllegalArgumentException for blank token");
    } catch (IllegalArgumentException expected) {
      // expected
    }
    PerRunTokenVerifier perRun = new PerRunTokenVerifier("run-secret-1");
    Assert.assertEquals(CallerTrustTier.ANONYMOUS,
        perRun.verify(new AuthenticationRequest.Builder("GET", "/p", "/p").build(), anonRule)
            .getTrustTier());
    Assert.assertEquals(CallerTrustTier.ANONYMOUS,
        perRun.verify(new AuthenticationRequest.Builder("GET", "/p", "/p")
            .setRuntimeTokenHeader("   ")
            .setAuthorizationHeader("   ").build(), anonRule).getTrustTier());
    // Forged Authorization header on an allowAnonymous route must fail 401
    assertUnauthenticated(() -> perRun.verify(
        new AuthenticationRequest.Builder("GET", "/p", "/p")
            .setAuthorizationHeader("Bearer wrong-secret").build(), anonRule));
    Assert.assertEquals("runtime-local",
        perRun.verify(new AuthenticationRequest.Builder("GET", "/p", "/p")
            .setRuntimeTokenHeader("CDAP-Internal run-secret-1").build(), sysRule)
            .getPrincipalName());
    Assert.assertEquals("runtime-local",
        perRun.verify(new AuthenticationRequest.Builder("GET", "/p", "/p")
            .setUserId("spark-user")
            .setAuthorizationHeader("Bearer run-secret-1").build(), sysRule)
            .getPrincipalName());
    Assert.assertEquals("runtime-local",
        perRun.verify(new AuthenticationRequest.Builder("GET", "/p", "/p")
            .setRuntimeTokenHeader("run-secret-1").build(), sysRule)
            .getPrincipalName());
    assertUnauthorized(() -> perRun.verify(
        new AuthenticationRequest.Builder("GET", "/p", "/p")
            .setRuntimeTokenHeader("CDAP-Internal run-secret-1").build(), extOnlyRule));
    assertUnauthenticated(() -> perRun.verify(
        new AuthenticationRequest.Builder("GET", "/p", "/p")
            .setRuntimeTokenHeader("CDAP-Internal wrong").build(), sysRule));
    assertUnauthenticated(() -> perRun.verify(
        new AuthenticationRequest.Builder("GET", "/p", "/p").build(), sysRule));

    // UntrustedWorkerDispatchVerifier
    EndpointAuthRule workerDispatchRule = new EndpointAuthRule.Builder()
        .allowWorkerWrappedExternal(WorkerScope.TASK_WORKER)
        .allowWorkerWrappedExternal(WorkerScope.PREVIEW_RUNNER)
        .allowWorkerWrappedTaskDelegation(WorkerScope.TASK_WORKER)
        .allowWorkerWrappedTaskDelegation(WorkerScope.PREVIEW_RUNNER)
        .build();
    UntrustedWorkerDispatchVerifier workerVerifier =
        new UntrustedWorkerDispatchVerifier(new NoOpDispatchSignatureVerifier());
    Assert.assertEquals(CallerTrustTier.ANONYMOUS,
        workerVerifier.verify(new AuthenticationRequest.Builder("GET", "/p", "/p").build(), anonRule)
            .getTrustTier());
    Assert.assertEquals(CallerTrustTier.ANONYMOUS,
        workerVerifier.verify(new AuthenticationRequest.Builder("GET", "/p", "/p")
            .setRuntimeTokenHeader("   ").build(), anonRule).getTrustTier());
    VerifiedCaller dispatched = workerVerifier.verify(
        new AuthenticationRequest.Builder("POST", "/run", "/run")
            .setUserId("alice")
            .setRuntimeTokenHeader("CDAP-External-Encrypted w1:TW:abc")
            .setHeaders(Collections.singletonMap(
                Constants.Security.Headers.TASK_ID, Collections.singletonList("task-99")))
            .setUserIp("10.0.0.2")
            .build(), workerDispatchRule);
    Assert.assertEquals(CallerTrustTier.EXTERNAL_USER, dispatched.getTrustTier());
    Assert.assertEquals("alice", dispatched.getPrincipalName());
    Assert.assertEquals(WorkerScope.TASK_WORKER, dispatched.getDelegatedViaWorker().orElse(null));
    Assert.assertEquals("task-99", dispatched.getTaskId().orElse(null));
    Assert.assertEquals(Credential.CredentialType.EXTERNAL_ENCRYPTED,
        dispatched.getCredential().orElse(null).getType());
    VerifiedCaller previewDelegation = workerVerifier.verify(
        new AuthenticationRequest.Builder("POST", "/run", "/run")
            .setUserId("task-delegation")
            .setRuntimeTokenHeader("CDAP-Internal w1:PR:delegation")
            .build(), workerDispatchRule);
    Assert.assertEquals(CallerTrustTier.TASK_DELEGATION, previewDelegation.getTrustTier());
    Assert.assertEquals(WorkerScope.PREVIEW_RUNNER,
        previewDelegation.getDelegatedViaWorker().orElse(null));
    assertUnauthorized(() -> workerVerifier.verify(
        new AuthenticationRequest.Builder("POST", "/run", "/run")
            .setUserId("alice")
            .setRuntimeTokenHeader("CDAP-External-Encrypted w1:TW:abc")
            .build(), sysRule));

    // Unwrapped external or internal credentials (missing w1:TW: / w1:PR: prefix) MUST fail 401
    assertUnauthenticated(() -> workerVerifier.verify(
        new AuthenticationRequest.Builder("POST", "/run", "/run")
            .setUserId("alice")
            .setRuntimeTokenHeader("CDAP-External-Encrypted w1:abc")
            .build(), workerDispatchRule));
    assertUnauthenticated(() -> workerVerifier.verify(
        new AuthenticationRequest.Builder("POST", "/run", "/run")
            .setUserId("alice")
            .setRuntimeTokenHeader("CDAP-External-Encrypted raw-cipher")
            .build(), workerDispatchRule));
    assertUnauthenticated(() -> workerVerifier.verify(
        new AuthenticationRequest.Builder("POST", "/run", "/run")
            .setUserId("cdap")
            .setRuntimeTokenHeader("CDAP-Internal tok").build(), workerDispatchRule));
    assertUnauthenticated(() -> workerVerifier.verify(
        new AuthenticationRequest.Builder("POST", "/run", "/run")
            .setRuntimeTokenHeader("CDAP-Internal tok").build(), workerDispatchRule));
    assertUnauthenticated(() -> workerVerifier.verify(
        new AuthenticationRequest.Builder("POST", "/run", "/run")
            .setUserId("alice")
            .setRuntimeTokenHeader("malformed").build(), workerDispatchRule));
    assertUnauthenticated(() -> workerVerifier.verify(
        new AuthenticationRequest.Builder("POST", "/run", "/run")
            .setUserId("alice")
            .setRuntimeTokenHeader("CDAP-External-Encrypted w1:TW:bad space").build(),
        workerDispatchRule));
    assertUnauthenticated(() -> workerVerifier.verify(
        new AuthenticationRequest.Builder("POST", "/run", "/run")
            .setUserId("alice")
            .setRuntimeTokenHeader("Unknown-Scheme tok").build(), workerDispatchRule));

    // UserProgramServiceVerifier trims userId and omits credentials
    UserProgramServiceVerifier userProg = new UserProgramServiceVerifier();
    Assert.assertEquals(CallerTrustTier.ANONYMOUS,
        userProg.verify(new AuthenticationRequest.Builder("GET", "/u", "/u").build(), sysRule)
            .getTrustTier());
    VerifiedCaller extUser = userProg.verify(
        new AuthenticationRequest.Builder("GET", "/u", "/u")
            .setUserId("  bob  ")
            .setRuntimeTokenHeader("CDAP-Internal secret")
            .build(), sysRule);
    Assert.assertEquals(CallerTrustTier.EXTERNAL_USER, extUser.getTrustTier());
    Assert.assertEquals("bob", extUser.getPrincipalName());
    Assert.assertNull(extUser.getCredential().orElse(null));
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

  @FunctionalInterface
  private interface ThrowingAction {
    void run() throws Exception;
  }
}
