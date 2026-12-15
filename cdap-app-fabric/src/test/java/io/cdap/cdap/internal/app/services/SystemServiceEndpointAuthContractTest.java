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

package io.cdap.cdap.internal.app.services;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.TypeLiteral;
import com.google.inject.name.Names;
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
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.security.auth.AuthenticationRequest;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.EndpointAuthRule;
import io.cdap.cdap.common.security.auth.HandlerKey;
import io.cdap.cdap.common.security.auth.ServiceEndpointAuthPolicy;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.common.service.ServiceDiscoverable;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramId;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.AuthenticationMode;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.auth.verifier.StrictCredentialVerifier;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.guice.HttpServerSecurityModule;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Collections;
import org.apache.hadoop.conf.Configuration;
import org.junit.Assert;
import org.junit.Test;

/**
 * Contract tests verifying that every system-service entry in
 * {@code runtime-callback-allowlist.json} aligns with the package-private
 * {@link SystemServiceEndpointAuthPolicyFragment} rules while keeping non-allowlisted sibling
 * endpoints closed to remote runtimes and delegated workers.
 */
public class SystemServiceEndpointAuthContractTest {

  private static final HandlerKey DYNAMIC_GET =
      new HandlerKey("DynamicSystemService", "handle", "GET");
  private static final HandlerKey DYNAMIC_POST =
      new HandlerKey("DynamicSystemService", "handle", "POST");
  private static final HandlerKey DYNAMIC_PUT =
      new HandlerKey("DynamicSystemService", "handle", "PUT");

  /**
   * Test-only helper exposing {@link SystemServiceEndpointAuthPolicyFragment#toPolicy()} to
   * sibling test packages without widening production visibility.
   *
   * @param appName system application name
   * @param serviceName system service name
   * @return resolved endpoint authorization policy for the system service
   */
  public static ServiceEndpointAuthPolicy policyFor(String appName, String serviceName) {
    return new SystemServiceEndpointAuthPolicyFragment(appName, serviceName).toPolicy();
  }

  /**
   * Verifies that every user-service rule in {@code runtime-callback-allowlist.json} targets the
   * {@code system} namespace and is permitted by {@link SystemServiceEndpointAuthPolicyFragment}
   * for {@link CallerTrustTier#RUNTIME} callers, while sibling OAuth management endpoints stay
   * denied.
   */
  @Test
  public void testRuntimeCallbackAllowlistMatchesSystemServicePolicies() throws Exception {
    ProgramRunId boundRun = NamespaceId.DEFAULT.app("myApp", "1.0")
        .workflow("wf").run(RunIds.generate());
    VerifiedCaller runtimeCaller = new VerifiedCaller.Builder(CallerTrustTier.RUNTIME, "runtime")
        .setBoundRunId(boundRun)
        .setCredential(new Credential("tok", Credential.CredentialType.INTERNAL))
        .build();

    JsonArray rules = loadRuntimeCallbackAllowlist();
    int systemServiceRuleCount = 0;
    for (JsonElement ruleEl : rules) {
      JsonObject rule = ruleEl.getAsJsonObject();
      String service = rule.get("service").getAsString();
      if (!ServiceDiscoverable.isUserService(service)) {
        continue;
      }
      systemServiceRuleCount++;
      ProgramId svcId = ServiceDiscoverable.getId(service);
      Assert.assertEquals("Allowlisted user service must be in system namespace: " + service,
          NamespaceId.SYSTEM, svcId.getNamespaceId());
      ServiceEndpointAuthPolicy sysPolicy = new SystemServiceEndpointAuthPolicyFragment(
          svcId.getApplication(), svcId.getProgram()).toPolicy();
      String pathTemplate = rule.get("pathTemplate").getAsString();
      String concretePath = materializePath(pathTemplate, boundRun);
      for (JsonElement methodEl : rule.getAsJsonArray("methods")) {
        String method = methodEl.getAsString();
        EndpointAuthRule resolved = sysPolicy.resolve(
            new HandlerKey("DynamicSystemService", "handle", method), concretePath);
        Assert.assertTrue("System service policy must allow RUNTIME for "
            + service + " " + method + " " + pathTemplate, resolved.isAllowed(runtimeCaller));
        Assert.assertTrue("System service policy must set allowSystemNamespace for "
            + service + " " + method + " " + pathTemplate, resolved.isAllowSystemNamespace());
      }
    }
    Assert.assertTrue("Expected at least 5 system-service allowlist rules, found "
        + systemServiceRuleCount, systemServiceRuleCount >= 5);

    ServiceEndpointAuthPolicy studioPolicy =
        new SystemServiceEndpointAuthPolicyFragment("pipeline", "studio").toPolicy();
    Assert.assertFalse("RUNTIME must be denied on OAuth authurl",
        studioPolicy.resolve(DYNAMIC_GET,
            "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/github/authurl")
            .isAllowed(runtimeCaller));
    Assert.assertFalse("RUNTIME must be denied on OAuth /valid",
        studioPolicy.resolve(DYNAMIC_GET,
            "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/github"
                + "/credential/cred-1/valid")
            .isAllowed(runtimeCaller));
    Assert.assertFalse("RUNTIME must be denied on PUT OAuth provider",
        studioPolicy.resolve(DYNAMIC_PUT,
            "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/github")
            .isAllowed(runtimeCaller));
  }

  /**
   * Verifies that {@link SystemServiceEndpointAuthPolicyFragment} permits worker-delegated reads
   * on {@code dataprep/service} {@code GET .../methods/config} while denying bare worker role
   * tokens, write methods, unrelated dataprep paths, and worker-delegated calls to
   * {@code delta/assessor}.
   */
  @Test
  public void testSystemServiceEndpointAuthPolicyDelegationRules() {
    ServiceEndpointAuthPolicy dataprepPolicy =
        new SystemServiceEndpointAuthPolicyFragment("dataprep", "service").toPolicy();
    String configPath = "/v3/namespaces/system/apps/dataprep/services/service/methods/config";
    String otherDataprepPath =
        "/v3/namespaces/system/apps/dataprep/services/service/methods/v1/contexts/default/workspaces";

    VerifiedCaller previewDelegatedUser =
        new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
            .setDelegatedViaWorker(WorkerScope.PREVIEW_RUNNER)
            .setBoundNamespace("default")
            .setTaskId("preview-1")
            .build();
    VerifiedCaller taskWorkerDelegatedUser =
        new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
            .setDelegatedViaWorker(WorkerScope.TASK_WORKER)
            .setBoundNamespace("default")
            .setTaskId("task-1")
            .build();
    VerifiedCaller previewTaskDelegation =
        new VerifiedCaller.Builder(CallerTrustTier.TASK_DELEGATION,
            Constants.Security.Authentication.TASK_DELEGATION_IDENTITY)
            .setDelegatedViaWorker(WorkerScope.PREVIEW_RUNNER)
            .setBoundNamespace("default")
            .setTaskId("preview-1")
            .setReadOnlyDelegation(true)
            .build();
    VerifiedCaller barePreviewRole =
        new VerifiedCaller.Builder(CallerTrustTier.PREVIEW_RUNNER,
            Constants.Security.Authentication.PREVIEW_RUNNER_IDENTITY)
            .setPodId("preview-runner-0")
            .build();
    VerifiedCaller bareTaskWorkerRole =
        new VerifiedCaller.Builder(CallerTrustTier.TASK_WORKER,
            Constants.Security.Authentication.TASK_WORKER_IDENTITY)
            .setPodId("task-worker-0")
            .build();

    EndpointAuthRule getConfigRule = dataprepPolicy.resolve(DYNAMIC_GET, configPath);
    Assert.assertTrue("PREVIEW_RUNNER wrapped EXTERNAL_USER must be allowed on dataprep GET config",
        getConfigRule.isAllowed(previewDelegatedUser));
    Assert.assertTrue("TASK_WORKER wrapped EXTERNAL_USER must be allowed on dataprep GET config",
        getConfigRule.isAllowed(taskWorkerDelegatedUser));
    Assert.assertTrue("PREVIEW_RUNNER wrapped TASK_DELEGATION must be allowed on dataprep GET config",
        getConfigRule.isAllowed(previewTaskDelegation));
    Assert.assertFalse("Bare PREVIEW_RUNNER role token must be denied on dataprep GET config",
        getConfigRule.isAllowed(barePreviewRole));
    Assert.assertFalse("Bare TASK_WORKER role token must be denied on dataprep GET config",
        getConfigRule.isAllowed(bareTaskWorkerRole));

    Assert.assertFalse("POST on dataprep config must stay denied to delegated preview callers",
        dataprepPolicy.resolve(DYNAMIC_POST, configPath).isAllowed(previewDelegatedUser));
    Assert.assertFalse("Unrelated dataprep paths must stay denied to delegated preview callers",
        dataprepPolicy.resolve(DYNAMIC_GET, otherDataprepPath).isAllowed(previewDelegatedUser));

    ServiceEndpointAuthPolicy deltaPolicy =
        new SystemServiceEndpointAuthPolicyFragment("delta", "assessor").toPolicy();
    String deltaOffsetPath =
        "/v3/namespaces/system/apps/delta/services/assessor/methods/v1/contexts/default/apps/a1"
            + "/generations/1/instances/0/offset";
    Assert.assertFalse("Worker-delegated callers must stay denied on delta assessor callbacks",
        deltaPolicy.resolve(DYNAMIC_GET, deltaOffsetPath).isAllowed(previewDelegatedUser));
  }

  /**
   * Exercises real {@link StrictCredentialVerifier} against real
   * {@link SystemServiceEndpointAuthPolicyFragment} policies to verify bound-application matching
   * on {@code delta/assessor}, 2-segment list vs 3-segment get separation for {@code RUNTIME} on
   * {@code pipeline/studio}, and cross-namespace / non-allowlisted path denials.
   */
  @Test
  public void testStrictCredentialVerifierEnforcesDeltaBoundAppAndStudioConnectionRules()
      throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.set(Constants.Security.Authentication.MODE, AuthenticationMode.PROXY.name());
    cConf.setBoolean(Constants.Security.Authentication.PROPAGATE_USER_CREDENTIAL, true);
    cConf.set(Constants.Security.Encryption.USER_CREDENTIAL_ENCRYPTION_CIPHER_NAME, "TEST_CIPHER");
    SConfiguration sConf = SConfiguration.create();
    sConf.setBoolean(Constants.Security.Authentication.USER_CREDENTIAL_ENCRYPTION_ENABLED, true);

    Injector injector = Guice.createInjector(
        new IOModule(),
        new ConfigModule(cConf, new Configuration(), sConf),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(AeadCipher.class)
                .annotatedWith(Names.named(
                    UserCredentialAeadEncryptionModule.USER_CREDENTIAL_ENCRYPTION))
                .toInstance(new AesGcmTestAeadCipher());
            bind(CredentialCipherService.class).to(AeadCredentialCipherService.class);
          }
        },
        new HttpServerSecurityModule(HttpServerSecurityModule.Profile.STRICT));

    TokenManager tokenManager = injector.getInstance(TokenManager.class);
    Services.startAndWait(tokenManager);
    try {
      Codec<AccessToken> tokenCodec = injector.getInstance(
          Key.get(new TypeLiteral<Codec<AccessToken>>() { }));
      TokenClaimsCodec claimsCodec = injector.getInstance(TokenClaimsCodec.class);
      CredentialCipherService cipherService = injector.getInstance(CredentialCipherService.class);
      StrictCredentialVerifier verifier = injector.getInstance(StrictCredentialVerifier.class);

      ProgramRunId boundRun = NamespaceId.DEFAULT.app("myApp", "1.0")
          .workflow("wf").run(RunIds.generate());
      long now = System.currentTimeMillis();
      AccessToken rtToken = tokenManager.signIdentifier(new UserIdentity(
          claimsCodec.encodeRuntimeUsername(boundRun),
          UserIdentity.IdentifierType.RUNTIME,
          Collections.emptyList(),
          now, now + 60_000L));
      String rtHeader = Credential.CredentialType.INTERNAL.getQualifiedName() + " "
          + Base64.getEncoder().encodeToString(tokenCodec.encode(rtToken));

      Credential aliceOuter = cipherService.wrapExternalCredential("alice", "oauth-alice");
      WrappedWorkerCredential wrappedAlice = cipherService.wrapForWorker(
          WorkerScope.TASK_WORKER, "alice", aliceOuter,
          new WorkerWrapContext("default", "task-1", now + 60_000L));
      String wrappedAliceHeader = wrappedAlice.getWireType().getQualifiedName()
          + " " + wrappedAlice.getWireValue();

      // delta/assessor: RUNTIME bound to default/myApp succeeds on myApp and fails on otherApp
      ServiceEndpointAuthPolicy deltaPolicy = policyFor("delta", "assessor");
      String ownDeltaPath = "/v3/namespaces/system/apps/delta/services/assessor/methods/v1"
          + "/contexts/default/apps/myApp/generations/1/instances/0/offset";
      String foreignAppDeltaPath = "/v3/namespaces/system/apps/delta/services/assessor/methods/v1"
          + "/contexts/default/apps/otherApp/generations/1/instances/0/offset";
      String foreignNsDeltaPath = "/v3/namespaces/system/apps/delta/services/assessor/methods/v1"
          + "/contexts/otherNs/apps/myApp/generations/1/instances/0/offset";

      verifyRequest(verifier, deltaPolicy, "GET", ownDeltaPath,
          Constants.Security.Authentication.RUNTIME_IDENTITY, rtHeader);
      verifyRequest(verifier, deltaPolicy, "PUT", ownDeltaPath,
          Constants.Security.Authentication.RUNTIME_IDENTITY, rtHeader);
      assertVerifyUnauthorized(verifier, deltaPolicy, "GET", foreignAppDeltaPath,
          Constants.Security.Authentication.RUNTIME_IDENTITY, rtHeader);
      assertVerifyUnauthorized(verifier, deltaPolicy, "PUT", foreignAppDeltaPath,
          Constants.Security.Authentication.RUNTIME_IDENTITY, rtHeader);
      assertVerifyUnauthorized(verifier, deltaPolicy, "GET", foreignNsDeltaPath,
          Constants.Security.Authentication.RUNTIME_IDENTITY, rtHeader);

      // pipeline/studio: RUNTIME gets 3-segment connection get, denied on 2-segment list & foreign ns
      ServiceEndpointAuthPolicy studioPolicy = policyFor("pipeline", "studio");
      String studioConnGet = "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1"
          + "/contexts/default/connections/c1";
      String studioConnList = "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1"
          + "/contexts/default/connections";
      String studioForeignGet = "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1"
          + "/contexts/otherNs/connections/c1";
      String studioSystemGet = "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1"
          + "/contexts/system/connections/c1";
      String studioUnlistedNamespaces = "/v3/namespaces/system/apps/pipeline/services/studio"
          + "/methods/v1/namespaces/default/connections/c1";

      verifyRequest(verifier, studioPolicy, "GET", studioConnGet,
          Constants.Security.Authentication.RUNTIME_IDENTITY, rtHeader);
      assertVerifyUnauthorized(verifier, studioPolicy, "GET", studioConnList,
          Constants.Security.Authentication.RUNTIME_IDENTITY, rtHeader);
      assertVerifyUnauthorized(verifier, studioPolicy, "GET", studioForeignGet,
          Constants.Security.Authentication.RUNTIME_IDENTITY, rtHeader);
      assertVerifyUnauthorized(verifier, studioPolicy, "GET", studioSystemGet,
          Constants.Security.Authentication.RUNTIME_IDENTITY, rtHeader);
      assertVerifyUnauthorized(verifier, studioPolicy, "GET", studioUnlistedNamespaces,
          Constants.Security.Authentication.RUNTIME_IDENTITY, rtHeader);

      // Worker-wrapped EXTERNAL_USER allowed on both list & get in bound ns, denied elsewhere
      verifyRequest(verifier, studioPolicy, "GET", studioConnGet, "alice", wrappedAliceHeader);
      verifyRequest(verifier, studioPolicy, "GET", studioConnList, "alice", wrappedAliceHeader);
      assertVerifyUnauthorized(verifier, studioPolicy, "GET", studioForeignGet,
          "alice", wrappedAliceHeader);
      assertVerifyUnauthorized(verifier, studioPolicy, "GET", studioSystemGet,
          "alice", wrappedAliceHeader);
      assertVerifyUnauthorized(verifier, studioPolicy, "GET", studioUnlistedNamespaces,
          "alice", wrappedAliceHeader);
    } finally {
      Services.stopAndWait(tokenManager);
    }
  }

  private static VerifiedCaller verifyRequest(StrictCredentialVerifier verifier,
      ServiceEndpointAuthPolicy policy, String method, String path, String userId,
      String runtimeTokenHeader) throws Exception {
    EndpointAuthRule rule = policy.resolve(
        new HandlerKey("DynamicSystemService", "handle", method), path);
    AuthenticationRequest req = new AuthenticationRequest.Builder(method, path, path)
        .setRawPath(path)
        .setUserId(userId)
        .setRuntimeTokenHeader(runtimeTokenHeader)
        .build();
    return verifier.verify(req, rule);
  }

  private static void assertVerifyUnauthorized(StrictCredentialVerifier verifier,
      ServiceEndpointAuthPolicy policy, String method, String path, String userId,
      String runtimeTokenHeader) throws Exception {
    try {
      verifyRequest(verifier, policy, method, path, userId, runtimeTokenHeader);
      Assert.fail("Expected UnauthorizedException for " + method + " " + path);
    } catch (UnauthorizedException expected) {
      // expected
    }
  }

  private JsonArray loadRuntimeCallbackAllowlist() throws IOException {
    try (InputStream in = getClass().getClassLoader()
        .getResourceAsStream("runtime-callback-allowlist.json")) {
      Assert.assertNotNull("Missing runtime-callback-allowlist.json on test classpath", in);
      try (BufferedReader reader = new BufferedReader(
          new InputStreamReader(in, StandardCharsets.UTF_8))) {
        return JsonParser.parseReader(reader).getAsJsonArray();
      }
    }
  }

  private String materializePath(String pathTemplate, ProgramRunId boundRun) {
    return pathTemplate
        .replace("{namespace}", boundRun.getNamespace())
        .replace("{app}", boundRun.getApplication())
        .replace("{key}", "stateKey")
        .replace("{connection}", "conn-1")
        .replace("{provider}", "github")
        .replace("{credential}", "cred-1")
        .replace("{generation}", "1")
        .replace("{instance}", "inst-1");
  }
}
