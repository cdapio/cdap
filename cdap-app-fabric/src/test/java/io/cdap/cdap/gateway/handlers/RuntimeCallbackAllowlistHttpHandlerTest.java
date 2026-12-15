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

package io.cdap.cdap.gateway.handlers;

import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.name.Names;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.common.HttpExceptionHandler;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.guice.LocalLocationModule;
import io.cdap.cdap.common.guice.NamespaceAdminTestModule;
import io.cdap.cdap.common.guice.NoOpAuditLogModule;
import io.cdap.cdap.common.http.DefaultHttpRequestConfig;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.config.Config;
import io.cdap.cdap.config.ConfigStore;
import io.cdap.cdap.config.guice.ConfigStoreModule;
import io.cdap.cdap.data.runtime.ConstantTransactionSystemClient;
import io.cdap.cdap.data.runtime.DataSetsModules;
import io.cdap.cdap.data.runtime.StorageModule;
import io.cdap.cdap.data.runtime.SystemDatasetRuntimeModule;
import io.cdap.cdap.internal.app.runtime.monitor.RuntimeCallbackAllowlistStore;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.proto.id.InstanceId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Permission;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.AccessTokenCodec;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.auth.verifier.VerifiedPrincipalResolverModule;
import io.cdap.cdap.security.authorization.AccessControllerInstantiator;
import io.cdap.cdap.security.authorization.DefaultAccessEnforcer;
import io.cdap.cdap.security.authorization.InternalAccessEnforcer;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authorization.AccessControllerSpi;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.AuditLogContext;
import io.cdap.cdap.security.spi.authorization.AuthorizationResponse;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.cdap.spi.data.StructuredTableAdmin;
import io.cdap.cdap.store.StoreDefinition;
import io.cdap.common.http.HttpMethod;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpRequests;
import io.cdap.common.http.HttpResponse;
import io.cdap.http.NettyHttpService;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Collections;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.tephra.TransactionSystemClient;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;

/**
 * Unit tests for {@link RuntimeCallbackAllowlistHttpHandler} and
 * {@link RuntimeCallbackAllowlistHttpHandlerInternal}.
 */
public class RuntimeCallbackAllowlistHttpHandlerTest {

  private static final String ADMIN_USER = "admin";
  private static final String READ_ONLY_USER = "viewer";
  private static final String NON_ADMIN_USER = "developer";
  private static final String PUBLIC_PATH = "/v3/runtime/allowlist/extra";
  private static final String INTERNAL_PATH = "/v3Internal/runtime/allowlist/extra";
  private static final String VALID_RULES =
      "[{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
          + "\"pathTemplate\":\"/v3/namespaces/{namespace}/items/{item}\","
          + "\"namespaceRule\":\"RUN\"}]";
  private static final String PRETTY_VALID_RULES =
      "[\n  {\n    \"service\": \"custom.service\",\n    \"methods\": [\"GET\"],\n"
          + "    \"pathTemplate\": \"/v3/namespaces/{namespace}/items/{item}\",\n"
          + "    \"namespaceRule\": \"RUN\"\n  }\n]";

  @ClassRule
  public static final TemporaryFolder TEMP_FOLDER = new TemporaryFolder();

  private static final AtomicReference<Principal> CALLER = new AtomicReference<>();

  private static ConfigStore configStore;
  private static TokenManager tokenManager;
  private static AccessTokenCodec accessTokenCodec;
  private static NettyHttpService httpService;
  private static URL baseUrl;

  @BeforeClass
  public static void setup() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, TEMP_FOLDER.newFolder().getAbsolutePath());
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.Authorization.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);

    AuthorizationResponse authorized = new AuthorizationResponse.Builder()
        .setAuthorized(AuthorizationResponse.AuthorizationStatus.AUTHORIZED)
        .setAuditLogContext(AuditLogContext.Builder.defaultNotRequired())
        .build();
    AccessControllerSpi externalAccessController = Mockito.mock(AccessControllerSpi.class);
    Answer<AuthorizationResponse> enforceAnswer = invocation -> {
      Principal principal = invocation.getArgument(1);
      Object permArg = invocation.getArgument(2);
      Set<?> requested = permArg instanceof Set
          ? (Set<?>) permArg : Collections.singleton(permArg);
      if (ADMIN_USER.equals(principal.getName())) {
        return authorized;
      }
      if (READ_ONLY_USER.equals(principal.getName())
          && requested.equals(Collections.singleton(StandardPermission.GET))) {
        return authorized;
      }
      throw new UnauthorizedException(principal, StandardPermission.UPDATE, InstanceId.SELF);
    };
    Mockito.doAnswer(enforceAnswer).when(externalAccessController).enforce(
        Mockito.eq(InstanceId.SELF), Mockito.any(Principal.class), Mockito.any(Permission.class));
    Mockito.doAnswer(enforceAnswer).when(externalAccessController).enforce(
        Mockito.eq(InstanceId.SELF), Mockito.any(Principal.class), Mockito.anySet());

    AccessControllerInstantiator instantiator = Mockito.mock(AccessControllerInstantiator.class);
    Mockito.when(instantiator.get()).thenReturn(externalAccessController);

    Injector injector = Guice.createInjector(
        new ConfigModule(cConf),
        new IOModule(),
        new LocalLocationModule(),
        new SystemDatasetRuntimeModule().getInMemoryModules(),
        new DataSetsModules().getInMemoryModules(),
        new NamespaceAdminTestModule(),
        new StorageModule(),
        new ConfigStoreModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new NoOpAuditLogModule(),
        new UserCredentialAeadEncryptionModule(),
        new VerifiedPrincipalResolverModule(),
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(MetricsCollectionService.class).to(NoOpMetricsCollectionService.class);
            bind(TransactionSystemClient.class).to(ConstantTransactionSystemClient.class);
            bind(AccessControllerInstantiator.class).toInstance(instantiator);
            bind(Key.get(AccessEnforcer.class,
                Names.named(DefaultAccessEnforcer.INTERNAL_ACCESS_ENFORCER)))
                .to(InternalAccessEnforcer.class);
            bind(AccessEnforcer.class).to(DefaultAccessEnforcer.class);
            bind(AuthenticationContext.class).toInstance(CALLER::get);
          }
        });

    StoreDefinition.ConfigStore.create(injector.getInstance(StructuredTableAdmin.class));
    configStore = injector.getInstance(ConfigStore.class);
    tokenManager = injector.getInstance(TokenManager.class);
    Services.startAndWait(tokenManager);
    accessTokenCodec = injector.getInstance(AccessTokenCodec.class);

    httpService = NettyHttpService.builder("RuntimeCallbackAllowlistHttpHandlerTest")
        .setHttpHandlers(
            injector.getInstance(RuntimeCallbackAllowlistHttpHandler.class),
            injector.getInstance(RuntimeCallbackAllowlistHttpHandlerInternal.class))
        .setExceptionHandler(new HttpExceptionHandler())
        .build();
    httpService.start();

    InetSocketAddress addr = httpService.getBindAddress();
    baseUrl = new URL(String.format("http://%s:%d", addr.getHostName(), addr.getPort()));
  }

  @AfterClass
  public static void teardown() throws Exception {
    try {
      if (httpService != null) {
        httpService.stop();
      }
    } finally {
      if (tokenManager != null) {
        Services.stopAndWait(tokenManager);
      }
    }
  }

  @Before
  public void resetState() throws Exception {
    CALLER.set(externalPrincipal(ADMIN_USER));
    HttpResponse clearResp = put(PUBLIC_PATH, "[]");
    Assert.assertEquals(HttpResponseStatus.OK.code(), clearResp.getResponseCode());
  }

  @Test
  public void testAdminReadWriteAndClear() throws Exception {
    // Delete stored config row to verify absent row returns []
    configStore.delete(NamespaceId.SYSTEM.getNamespace(), "runtime.allowlist", "extra");

    HttpResponse initialGet = get(PUBLIC_PATH);
    Assert.assertEquals(HttpResponseStatus.OK.code(), initialGet.getResponseCode());
    Assert.assertEquals("[]", initialGet.getResponseBodyAsString());

    HttpResponse initialInternalGet = get(INTERNAL_PATH);
    Assert.assertEquals(HttpResponseStatus.OK.code(), initialInternalGet.getResponseCode());
    Assert.assertEquals("[]", initialInternalGet.getResponseBodyAsString());

    // Admin PUT stores valid rules (pretty-printed input is canonicalized)
    HttpResponse putResp = put(PUBLIC_PATH, PRETTY_VALID_RULES);
    Assert.assertEquals(HttpResponseStatus.OK.code(), putResp.getResponseCode());

    HttpResponse getResp = get(PUBLIC_PATH);
    Assert.assertEquals(HttpResponseStatus.OK.code(), getResp.getResponseCode());
    Assert.assertEquals(VALID_RULES, getResp.getResponseBodyAsString());

    HttpResponse internalGetResp = get(INTERNAL_PATH);
    Assert.assertEquals(HttpResponseStatus.OK.code(), internalGetResp.getResponseCode());
    Assert.assertEquals(VALID_RULES, internalGetResp.getResponseBodyAsString());

    // Empty array clears
    HttpResponse clearResp = put(PUBLIC_PATH, "[]");
    Assert.assertEquals(HttpResponseStatus.OK.code(), clearResp.getResponseCode());
    Assert.assertEquals("[]", get(PUBLIC_PATH).getResponseBodyAsString());
    Assert.assertEquals("[]", get(INTERNAL_PATH).getResponseBodyAsString());
  }

  @Test
  public void testNonAdminAndReadOnlyPermissions() throws Exception {
    Assert.assertEquals(HttpResponseStatus.OK.code(),
        put(PUBLIC_PATH, VALID_RULES).getResponseCode());

    // User with neither GET nor UPDATE is denied on both
    CALLER.set(externalPrincipal(NON_ADMIN_USER));
    Assert.assertEquals(HttpResponseStatus.FORBIDDEN.code(),
        get(PUBLIC_PATH).getResponseCode());
    Assert.assertEquals(HttpResponseStatus.FORBIDDEN.code(),
        put(PUBLIC_PATH, "[]").getResponseCode());

    // User with GET only (no UPDATE) can read but cannot write
    CALLER.set(externalPrincipal(READ_ONLY_USER));
    HttpResponse readOnlyGet = get(PUBLIC_PATH);
    Assert.assertEquals(HttpResponseStatus.OK.code(), readOnlyGet.getResponseCode());
    Assert.assertEquals(VALID_RULES, readOnlyGet.getResponseBodyAsString());
    Assert.assertEquals(HttpResponseStatus.FORBIDDEN.code(),
        put(PUBLIC_PATH, "[]").getResponseCode());

    // Stored rules remain unchanged
    CALLER.set(externalPrincipal(ADMIN_USER));
    Assert.assertEquals(VALID_RULES, get(PUBLIC_PATH).getResponseBodyAsString());
  }

  @Test
  public void testRuntimeIdentityForbidden() throws Exception {
    Assert.assertEquals(HttpResponseStatus.OK.code(),
        put(PUBLIC_PATH, VALID_RULES).getResponseCode());

    // 1. Valid INTERNAL token with username="runtime" and principal name="runtime"
    Credential runtimeInternalCred = mintInternalCredential(
        Constants.Security.Authentication.RUNTIME_IDENTITY);
    CALLER.set(new Principal(Constants.Security.Authentication.RUNTIME_IDENTITY,
        Principal.PrincipalType.USER, runtimeInternalCred));
    Assert.assertEquals(HttpResponseStatus.FORBIDDEN.code(),
        put(PUBLIC_PATH, "[]").getResponseCode());
    Assert.assertEquals(HttpResponseStatus.FORBIDDEN.code(),
        get(PUBLIC_PATH).getResponseCode());

    // 2. Valid INTERNAL token with username="runtime" even if principal name differs
    CALLER.set(new Principal(ADMIN_USER, Principal.PrincipalType.USER, runtimeInternalCred));
    Assert.assertEquals(HttpResponseStatus.FORBIDDEN.code(),
        put(PUBLIC_PATH, "[]").getResponseCode());
    Assert.assertEquals(HttpResponseStatus.FORBIDDEN.code(),
        get(PUBLIC_PATH).getResponseCode());

    // 3. Principal name="runtime" with legacy/non-INTERNAL credential is rejected by
    //    rejectRuntimeIdentity (not externalAccessController)
    CALLER.set(externalPrincipal(Constants.Security.Authentication.RUNTIME_IDENTITY));
    HttpResponse runtimeExtPut = put(PUBLIC_PATH, "[]");
    Assert.assertEquals(HttpResponseStatus.FORBIDDEN.code(), runtimeExtPut.getResponseCode());
    String putBody = runtimeExtPut.getResponseBodyAsString();
    Assert.assertTrue("Expected runtime identity rejection, got: " + putBody,
        putBody.contains("Runtime identity is not allowed"));
    HttpResponse runtimeExtGet = get(PUBLIC_PATH);
    Assert.assertEquals(HttpResponseStatus.FORBIDDEN.code(), runtimeExtGet.getResponseCode());
    String getBody = runtimeExtGet.getResponseBodyAsString();
    Assert.assertTrue("Expected runtime identity rejection, got: " + getBody,
        getBody.contains("Runtime identity is not allowed"));

    // 4. Principal name="runtime" paired with a valid non-runtime INTERNAL credential is still
    //    rejected (InternalAccessEnforcer would allow it if the principal-name guard were absent)
    Credential systemInternalCred = mintInternalCredential("cdap");
    CALLER.set(new Principal(Constants.Security.Authentication.RUNTIME_IDENTITY,
        Principal.PrincipalType.USER, systemInternalCred));
    Assert.assertEquals(HttpResponseStatus.FORBIDDEN.code(),
        put(PUBLIC_PATH, "[]").getResponseCode());
    Assert.assertEquals(HttpResponseStatus.FORBIDDEN.code(),
        get(PUBLIC_PATH).getResponseCode());

    // 5. Signed RUNTIME token (username=JSON ProgramRunId, IdentifierType.RUNTIME) is rejected
    //    even with a non-"runtime" principal name
    ProgramRunId runId = NamespaceId.DEFAULT.app("myApp", "1.0").program(ProgramType.WORKFLOW,
        "wf").run("run1");
    Credential runScopedRuntimeCred = mintRuntimeCredential(runId);
    CALLER.set(new Principal(ADMIN_USER, Principal.PrincipalType.USER, runScopedRuntimeCred));
    Assert.assertEquals(HttpResponseStatus.FORBIDDEN.code(),
        put(PUBLIC_PATH, "[]").getResponseCode());
    Assert.assertEquals(HttpResponseStatus.FORBIDDEN.code(),
        get(PUBLIC_PATH).getResponseCode());

    // Stored rules remain untouched
    CALLER.set(externalPrincipal(ADMIN_USER));
    Assert.assertEquals(VALID_RULES, get(PUBLIC_PATH).getResponseBodyAsString());
  }

  @Test
  public void testMalformedInternalCredentialForbidden() throws Exception {
    Assert.assertEquals(HttpResponseStatus.OK.code(),
        put(PUBLIC_PATH, VALID_RULES).getResponseCode());

    // Invalid Base64 INTERNAL credential (e.g. EMPTY_USER_CREDENTIAL) fails closed with 403
    CALLER.set(new Principal(ADMIN_USER, Principal.PrincipalType.USER,
        new Credential("CDAP-empty-user-credential", Credential.CredentialType.INTERNAL)));
    Assert.assertEquals(HttpResponseStatus.FORBIDDEN.code(),
        put(PUBLIC_PATH, "[]").getResponseCode());
    Assert.assertEquals(HttpResponseStatus.FORBIDDEN.code(),
        get(PUBLIC_PATH).getResponseCode());

    // Valid Base64 with invalid token payload fails closed with 403
    String garbageBase64 = Base64.getEncoder().encodeToString(
        "not-a-token".getBytes(StandardCharsets.UTF_8));
    CALLER.set(new Principal(ADMIN_USER, Principal.PrincipalType.USER,
        new Credential(garbageBase64, Credential.CredentialType.INTERNAL)));
    Assert.assertEquals(HttpResponseStatus.FORBIDDEN.code(),
        put(PUBLIC_PATH, "[]").getResponseCode());

    // 5. Signed RUNTIME token (username=JSON ProgramRunId, IdentifierType.RUNTIME) is rejected
    //    even with a non-"runtime" principal name
    ProgramRunId runId = NamespaceId.DEFAULT.app("myApp", "1.0").program(ProgramType.WORKFLOW,
        "wf").run("run1");
    Credential runScopedRuntimeCred = mintRuntimeCredential(runId);
    CALLER.set(new Principal(ADMIN_USER, Principal.PrincipalType.USER, runScopedRuntimeCred));
    Assert.assertEquals(HttpResponseStatus.FORBIDDEN.code(),
        put(PUBLIC_PATH, "[]").getResponseCode());
    Assert.assertEquals(HttpResponseStatus.FORBIDDEN.code(),
        get(PUBLIC_PATH).getResponseCode());

    // Stored rules remain untouched
    CALLER.set(externalPrincipal(ADMIN_USER));
    Assert.assertEquals(VALID_RULES, get(PUBLIC_PATH).getResponseBodyAsString());
  }

  @Test
  public void testNonRuntimeInternalAndNullCredentialAllowed() throws Exception {
    Assert.assertEquals(HttpResponseStatus.OK.code(),
        put(PUBLIC_PATH, VALID_RULES).getResponseCode());

    // Valid non-runtime INTERNAL system credential succeeds on GET and PUT
    Credential systemInternalCred = mintInternalCredential("cdap");
    CALLER.set(new Principal("cdap", Principal.PrincipalType.USER, systemInternalCred));
    HttpResponse sysGet = get(PUBLIC_PATH);
    Assert.assertEquals(HttpResponseStatus.OK.code(), sysGet.getResponseCode());
    Assert.assertEquals(VALID_RULES, sysGet.getResponseBodyAsString());
    Assert.assertEquals(HttpResponseStatus.OK.code(), put(PUBLIC_PATH, "[]").getResponseCode());
    Assert.assertEquals("[]", get(PUBLIC_PATH).getResponseBodyAsString());

    // Non-runtime principal with null credential does not NPE and fails closed when internal auth
    // is enabled
    CALLER.set(new Principal(ADMIN_USER, Principal.PrincipalType.USER));
    HttpResponse nullCredGet = get(PUBLIC_PATH);
    Assert.assertEquals(HttpResponseStatus.FORBIDDEN.code(), nullCredGet.getResponseCode());
    Assert.assertTrue("Expected missing-credential rejection, got: "
            + nullCredGet.getResponseBodyAsString(),
        nullCredGet.getResponseBodyAsString().contains("Missing verified credential"));
  }

  @Test
  public void testInvalidPayloadsReturnBadRequestAndStoreNothing() throws Exception {
    Assert.assertEquals(HttpResponseStatus.OK.code(),
        put(PUBLIC_PATH, VALID_RULES).getResponseCode());

    assertBadRequest("", "must be a JSON array");
    assertBadRequest("   ", "must be a JSON array");
    assertBadRequest("{}", "must be a JSON array");
    assertBadRequest("[not-json", "Invalid JSON in runtime callback allowlist");
    assertBadRequest("[123]", "must be a JSON object");
    assertBadRequest(
        "[{\"service\":\"svc\",\"methods\":[\"PATCH\"],\"pathTemplate\":\"/v3/ping\"}]",
        "Unsupported method 'PATCH'");
    assertBadRequest(
        "[{\"service\":\"svc\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/x\"}]",
        "captures {namespace} and must explicitly specify namespaceRule");
    assertBadRequest(
        "[{\"service\":\"svc\",\"methods\":[\"GET\"],\"pathTemplate\":\"/v3/ping\","
            + "\"unexpectedField\":\"x\"}]",
        "Unknown field 'unexpectedField'");
    assertBadRequest(
        "[{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/ping\"},"
            + "{\"service\":\"svc\",\"methods\":[\"PATCH\"],\"pathTemplate\":\"/v3/bad\"}]",
        "Unsupported method 'PATCH'");
    assertBadRequest(
        "[{\"service\":\"metrics\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/metrics/search\"}]",
        "targets forbidden service");
    assertBadRequest(
        "[{\"service\":\"secure.store.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/securekeys/{name}\","
            + "\"namespaceRule\":\"NONE\",\"scopeKind\":\"NONE\"}]",
        "captures {namespace} and cannot use namespaceRule=NONE");
    assertBadRequest(
        "[{\"service\":\"secure.store.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/securekeys/shared-key\","
            + "\"namespaceRule\":\"RUN\",\"scopeKind\":\"NONE\"}]",
        "overlaps restricted bundled rule");
    // Alias service overlapping bundled secret rule
    assertBadRequest(
        "[{\"service\":\"appfabric\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/securekeys/{name}\","
            + "\"namespaceRule\":\"RUN\"}]",
        "overlaps restricted bundled rule");
    // Same guard with renamed capture or widened namespace scoping
    assertBadRequest(
        "[{\"service\":\"secure.store.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{ns}/securekeys/{name}\","
            + "\"scopeKind\":\"SECRET\"}]",
        "captures '{ns}' after 'namespaces' and must name it '{namespace}'");
    assertBadRequest(
        "[{\"service\":\"secure.store.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/securekeys/{name}\","
            + "\"namespaceRule\":\"RUN_OR_SYSTEM\",\"scopeKind\":\"SECRET\"}]",
        "overlaps restricted bundled rule");
    // Renamed captures on namespace- and app-scoped bundled states path
    assertBadRequest(
        "[{\"service\":\"appfabric\",\"methods\":[\"GET\",\"PUT\",\"DELETE\"],"
            + "\"pathTemplate\":\"/v3Internal/namespaces/{namespace-id}/apps/{app-id}/"
            + "states/{key}\"}]",
        "captures '{namespace-id}' after 'namespaces' and must name it '{namespace}'");
    // Disjoint-method overlap, literal non-system namespace, and unscoped applicationRule=RUN
    assertBadRequest(
        "[{\"service\":\"secure.store.service\",\"methods\":[\"PUT\",\"DELETE\"],"
            + "\"pathTemplate\":\"/v3/namespaces/prod/securekeys/{name}\"}]",
        "uses literal 'prod' after 'namespaces' and must use '{namespace}' or 'system'");
    assertBadRequest(
        "[{\"service\":\"secure.store.service\",\"methods\":[\"PUT\",\"DELETE\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/securekeys/{name}\","
            + "\"namespaceRule\":\"RUN\"}]",
        "overlaps restricted bundled rule '/v3/namespaces/{namespace}/securekeys/{name}'");
    assertBadRequest(
        "[{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/apps/{app}/custom\","
            + "\"namespaceRule\":\"RUN_OR_SYSTEM\",\"applicationRule\":\"RUN\"}]",
        "uses applicationRule=RUN and must also use namespaceRule=RUN");
    assertBadRequest(
        "[{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/system/apps/{app}/custom\","
            + "\"applicationRule\":\"RUN\"}]",
        "uses applicationRule=RUN and must also use namespaceRule=RUN");
    assertBadRequest(
        "[{\"service\":\"svc.system.custom.svc\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/system/apps/{app}/services/svc/methods/v1/"
            + "contexts/{namespace}/data\",\"namespaceRule\":\"RUN\","
            + "\"applicationRule\":\"RUN\"}]",
        "uses applicationRule=RUN and must place 'apps/{app}' directly after "
            + "'namespaces/{namespace}' or 'contexts/{namespace}'");
    assertBadRequest(
        "[{\"service\":\"appfabric\",\"methods\":[\"PUT\"],"
            + "\"pathTemplate\":\"/v3/{a}/prod\"}]",
        "overlaps restricted bundled rule '/v3/namespaces/{namespace}'");

    // Previously stored valid rules are untouched
    Assert.assertEquals(VALID_RULES, get(PUBLIC_PATH).getResponseBodyAsString());
  }

  private static void assertBadRequest(String payload, String expectedMessageSubstring)
      throws IOException {
    HttpResponse resp = put(PUBLIC_PATH, payload);
    Assert.assertEquals("Expected 400 for payload: " + payload,
        HttpResponseStatus.BAD_REQUEST.code(), resp.getResponseCode());
    String msg = resp.getResponseBodyAsString();
    Assert.assertTrue("Expected message containing '" + expectedMessageSubstring + "', got: " + msg,
        msg.contains(expectedMessageSubstring));
  }

  @Test
  public void testPutBodySizeLimitEnforced() throws Exception {
    Assert.assertEquals(HttpResponseStatus.OK.code(),
        put(PUBLIC_PATH, VALID_RULES).getResponseCode());

    // Body exceeding MAX_EXTRA_RULES_BODY_BYTES by 1 byte returns 400 and stores nothing
    String overLimit = padValidRulesToBytes(
        RuntimeCallbackAllowlistStore.MAX_EXTRA_RULES_BODY_BYTES + 1);
    Assert.assertEquals(RuntimeCallbackAllowlistStore.MAX_EXTRA_RULES_BODY_BYTES + 1,
        overLimit.getBytes(StandardCharsets.UTF_8).length);
    assertBadRequest(overLimit, "exceeds maximum size of "
        + RuntimeCallbackAllowlistStore.MAX_EXTRA_RULES_BODY_BYTES);
    Assert.assertEquals(VALID_RULES, get(PUBLIC_PATH).getResponseBodyAsString());

    // Body at exact MAX_EXTRA_RULES_BODY_BYTES returns 200 and stores normalized rules
    Assert.assertEquals(HttpResponseStatus.OK.code(), put(PUBLIC_PATH, "[]").getResponseCode());
    String atLimit = padValidRulesToBytes(
        RuntimeCallbackAllowlistStore.MAX_EXTRA_RULES_BODY_BYTES);
    Assert.assertEquals(RuntimeCallbackAllowlistStore.MAX_EXTRA_RULES_BODY_BYTES,
        atLimit.getBytes(StandardCharsets.UTF_8).length);
    Assert.assertEquals(HttpResponseStatus.OK.code(),
        put(PUBLIC_PATH, atLimit).getResponseCode());
    Assert.assertEquals(VALID_RULES, get(PUBLIC_PATH).getResponseBodyAsString());
  }

  @Test
  public void testPutRuleCountLimitEnforced() throws Exception {
    Assert.assertEquals(HttpResponseStatus.OK.code(),
        put(PUBLIC_PATH, VALID_RULES).getResponseCode());

    // 101 rules (< 64 KiB) returns 400 and leaves stored rules untouched
    String overLimit = buildSyntheticRulesJson(101);
    Assert.assertTrue(overLimit.getBytes(StandardCharsets.UTF_8).length
        < RuntimeCallbackAllowlistStore.MAX_EXTRA_RULES_BODY_BYTES);
    assertBadRequest(overLimit, "exceeds maximum of 100 rules");
    Assert.assertEquals(VALID_RULES, get(PUBLIC_PATH).getResponseBodyAsString());

    // Exactly 100 rules returns 200 and is stored
    String atLimit = buildSyntheticRulesJson(100);
    Assert.assertEquals(HttpResponseStatus.OK.code(),
        put(PUBLIC_PATH, atLimit).getResponseCode());
    Assert.assertEquals(atLimit, get(PUBLIC_PATH).getResponseBodyAsString());
  }

  @Test
  public void testDeeplyNestedJsonPutReturnsBadRequestAndStoresNothing() throws Exception {
    Assert.assertEquals(HttpResponseStatus.OK.code(),
        put(PUBLIC_PATH, VALID_RULES).getResponseCode());

    // Depth 10,000 = 20,000 bytes (< 64 KiB body cap) is rejected with 400, not 500
    String deeplyNested = deeplyNestedJsonArray(10_000);
    Assert.assertTrue(deeplyNested.getBytes(StandardCharsets.UTF_8).length
        < RuntimeCallbackAllowlistStore.MAX_EXTRA_RULES_BODY_BYTES);
    HttpResponse resp = put(PUBLIC_PATH, deeplyNested);
    Assert.assertEquals(HttpResponseStatus.BAD_REQUEST.code(), resp.getResponseCode());
    Assert.assertEquals(VALID_RULES, get(PUBLIC_PATH).getResponseBodyAsString());
  }

  @Test
  public void testNullPrincipalForbiddenOnGetAndPut() throws Exception {
    Assert.assertEquals(HttpResponseStatus.OK.code(),
        put(PUBLIC_PATH, VALID_RULES).getResponseCode());

    CALLER.set(null);
    HttpResponse getResp = get(PUBLIC_PATH);
    Assert.assertEquals(HttpResponseStatus.FORBIDDEN.code(), getResp.getResponseCode());
    HttpResponse putResp = put(PUBLIC_PATH, "[]");
    Assert.assertEquals(HttpResponseStatus.FORBIDDEN.code(), putResp.getResponseCode());

    // 5. Signed RUNTIME token (username=JSON ProgramRunId, IdentifierType.RUNTIME) is rejected
    //    even with a non-"runtime" principal name
    ProgramRunId runId = NamespaceId.DEFAULT.app("myApp", "1.0").program(ProgramType.WORKFLOW,
        "wf").run("run1");
    Credential runScopedRuntimeCred = mintRuntimeCredential(runId);
    CALLER.set(new Principal(ADMIN_USER, Principal.PrincipalType.USER, runScopedRuntimeCred));
    Assert.assertEquals(HttpResponseStatus.FORBIDDEN.code(),
        put(PUBLIC_PATH, "[]").getResponseCode());
    Assert.assertEquals(HttpResponseStatus.FORBIDDEN.code(),
        get(PUBLIC_PATH).getResponseCode());

    // Stored rules remain untouched
    CALLER.set(externalPrincipal(ADMIN_USER));
    Assert.assertEquals(VALID_RULES, get(PUBLIC_PATH).getResponseBodyAsString());
  }

  private static String padValidRulesToBytes(int targetBytes) {
    int pad = targetBytes - VALID_RULES.getBytes(StandardCharsets.UTF_8).length;
    Assert.assertTrue("Target size too small", pad >= 0);
    StringBuilder sb = new StringBuilder(targetBytes);
    sb.append('[');
    for (int i = 0; i < pad; i++) {
      sb.append(' ');
    }
    sb.append(VALID_RULES, 1, VALID_RULES.length());
    return sb.toString();
  }

  private static String buildSyntheticRulesJson(int count) {
    StringBuilder sb = new StringBuilder("[");
    for (int i = 0; i < count; i++) {
      if (i > 0) {
        sb.append(',');
      }
      sb.append("{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
          + "\"pathTemplate\":\"/v3/r/").append(i).append("\"}");
    }
    return sb.append(']').toString();
  }

  private static String deeplyNestedJsonArray(int depth) {
    StringBuilder sb = new StringBuilder(depth * 2);
    for (int i = 0; i < depth; i++) {
      sb.append('[');
    }
    for (int i = 0; i < depth; i++) {
      sb.append(']');
    }
    return sb.toString();
  }

  @Test
  public void testMissingOrBlankRulesPropertyReturnsEmptyArray() throws Exception {
    configStore.createOrUpdate(NamespaceId.SYSTEM.getNamespace(), "runtime.allowlist",
        new Config("extra", Collections.emptyMap()));
    Assert.assertEquals("[]", get(PUBLIC_PATH).getResponseBodyAsString());
    Assert.assertEquals("[]", get(INTERNAL_PATH).getResponseBodyAsString());

    configStore.createOrUpdate(NamespaceId.SYSTEM.getNamespace(), "runtime.allowlist",
        new Config("extra", Collections.singletonMap("rules", "   ")));
    Assert.assertEquals("[]", get(PUBLIC_PATH).getResponseBodyAsString());
    Assert.assertEquals("[]", get(INTERNAL_PATH).getResponseBodyAsString());
  }

  private static Principal externalPrincipal(String name) throws IOException {
    long now = System.currentTimeMillis();
    AccessToken token = tokenManager.signIdentifier(new UserIdentity(
        name, UserIdentity.IdentifierType.EXTERNAL, Collections.emptyList(),
        now, now + TimeUnit.MINUTES.toMillis(5)));
    String encoded = Base64.getEncoder().encodeToString(accessTokenCodec.encode(token));
    return new Principal(name, Principal.PrincipalType.USER,
        new Credential(encoded, Credential.CredentialType.EXTERNAL));
  }

  private static Credential mintRuntimeCredential(ProgramRunId runId) throws IOException {
    long now = System.currentTimeMillis();
    String username = new TokenClaimsCodec().encodeRuntimeUsername(runId);
    AccessToken token = tokenManager.signIdentifier(new UserIdentity(
        username, UserIdentity.IdentifierType.RUNTIME, Collections.emptyList(),
        now, now + TimeUnit.MINUTES.toMillis(5)));
    String encoded = Base64.getEncoder().encodeToString(accessTokenCodec.encode(token));
    return new Credential(encoded, Credential.CredentialType.INTERNAL);
  }

  private static Credential mintInternalCredential(String username) throws IOException {
    long now = System.currentTimeMillis();
    AccessToken token = tokenManager.signIdentifier(new UserIdentity(
        username, UserIdentity.IdentifierType.INTERNAL, Collections.emptyList(),
        now, now + TimeUnit.MINUTES.toMillis(5)));
    String encoded = Base64.getEncoder().encodeToString(accessTokenCodec.encode(token));
    return new Credential(encoded, Credential.CredentialType.INTERNAL);
  }

  private static HttpResponse get(String path) throws IOException {
    HttpRequest request = HttpRequest.builder(HttpMethod.GET, new URL(baseUrl, path)).build();
    return HttpRequests.execute(request, new DefaultHttpRequestConfig(false));
  }

  private static HttpResponse put(String path, String body) throws IOException {
    HttpRequest request = HttpRequest.builder(HttpMethod.PUT, new URL(baseUrl, path))
        .withBody(body, StandardCharsets.UTF_8)
        .build();
    return HttpRequests.execute(request, new DefaultHttpRequestConfig(false));
  }
}
