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

package io.cdap.cdap.internal.app.worker.sidecar;

import com.google.gson.Gson;
import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.TypeLiteral;
import com.google.inject.name.Names;
import io.cdap.cdap.api.artifact.ArtifactInfo;
import io.cdap.cdap.api.artifact.ArtifactManager;
import io.cdap.cdap.api.artifact.CloseableClassLoader;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.discovery.URIScheme;
import io.cdap.cdap.common.encryption.AeadCipher;
import io.cdap.cdap.common.encryption.AeadCredentialCipherService;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.WorkerWrapContext;
import io.cdap.cdap.common.encryption.WrappedWorkerCredential;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.guice.InMemoryDiscoveryModule;
import io.cdap.cdap.common.guice.NoOpAuditLogModule;
import io.cdap.cdap.common.guice.RemoteAuthenticatorModules;
import io.cdap.cdap.common.http.CommonNettyHttpServiceBuilder;
import io.cdap.cdap.common.http.CommonNettyHttpServiceFactory;
import io.cdap.cdap.common.internal.remote.NoOpInternalAuthenticator;
import io.cdap.cdap.common.internal.remote.NoOpRemoteAuthenticator;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.common.security.auth.ChannelAuthenticationMode;
import io.cdap.cdap.common.security.auth.ServiceEndpointAuthPolicy;
import io.cdap.cdap.common.security.auth.SidecarWorkerRoleTokenSupplier;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.proto.credential.ProvisionedCredential;
import io.cdap.cdap.proto.id.ArtifactId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.GcpMetadataTaskContext;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.auth.context.AuthenticationContextModules;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.guice.HttpServerSecurityModule;
import io.cdap.cdap.security.spi.authentication.UnauthenticatedException;
import io.cdap.cdap.security.spi.authenticator.RemoteAuthenticator;
import io.cdap.cdap.security.spi.encryption.CipherException;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpRequests;
import io.cdap.common.http.HttpResponse;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.File;
import java.net.InetAddress;
import java.net.URL;
import java.nio.ByteBuffer;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import javax.crypto.Cipher;
import javax.crypto.KeyGenerator;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import javax.ws.rs.GET;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import org.apache.hadoop.conf.Configuration;
import org.apache.twill.discovery.InMemoryDiscoveryService;
import org.junit.Assert;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Security tests for worker sidecar role-token issuance, user-namespace artifact non-escalation,
 * system-artifact path preservation, and task-scoped GCP metadata envelope verification and
 * ambiguity fail-closed checks.
 */
public class WorkerSidecarSecurityTest {

  @ClassRule
  public static final TemporaryFolder TEMP_FOLDER = new TemporaryFolder();

  private static final Gson GSON = new Gson();

  @Test
  public void testRoleTokenEndpointMountedOnlyForWorkerRoles() throws Exception {
    // 1. TASK_WORKER role -> mounts /v3Internal/sidecar/role-token and signs TASK_WORKER token.
    verifyRoleTokenEndpoint(UserIdentity.IdentifierType.TASK_WORKER,
        Constants.Security.Authentication.TASK_WORKER_IDENTITY, "tw-pod-1", "nsA");

    // 2. PREVIEW_RUNNER role -> mounts /v3Internal/sidecar/role-token and signs PREVIEW_RUNNER.
    verifyRoleTokenEndpoint(UserIdentity.IdentifierType.PREVIEW_RUNNER,
        Constants.Security.Authentication.PREVIEW_RUNNER_IDENTITY, "pr-pod-2", null);

    // 3. Unset / SYSTEM role -> endpoint MUST NOT be mounted (404).
    CConfiguration cConf = createBaseConf();
    Injector injector = createSidecarInjector(cConf);
    TokenManager tokenManager = injector.getInstance(TokenManager.class);
    Services.startAndWait(tokenManager);
    ArtifactLocalizerService service = createSidecarService(injector, cConf);
    Services.startAndWait(service);
    try {
      URL url = new URL("http", InetAddress.getLoopbackAddress().getHostAddress(),
          service.getPort(), SidecarWorkerRoleTokenSupplier.ROLE_TOKEN_PATH);
      HttpResponse response = HttpRequests.execute(HttpRequest.get(url).build());
      Assert.assertEquals(404, response.getResponseCode());
    } finally {
      Services.stopAndWait(service);
      Services.stopAndWait(tokenManager);
    }
  }

  private void verifyRoleTokenEndpoint(UserIdentity.IdentifierType role,
      String expectedPrincipal, String podId, String scopedNs) throws Exception {
    CConfiguration cConf = createBaseConf();
    cConf.set(Constants.Security.Authentication.SIDECAR_WORKER_ROLE, role.name());
    cConf.set(Constants.Security.Authentication.SIDECAR_POD_ID, podId);
    if (scopedNs != null) {
      cConf.set(Constants.Security.Authentication.SIDECAR_SCOPED_NAMESPACE, scopedNs);
    }

    Injector injector = createSidecarInjector(cConf);
    TokenManager tokenManager = injector.getInstance(TokenManager.class);
    Codec<AccessToken> codec = injector.getInstance(Key.get(new TypeLiteral<Codec<AccessToken>>() {
    }));
    Services.startAndWait(tokenManager);
    ArtifactLocalizerService service = createSidecarService(injector, cConf);
    Services.startAndWait(service);
    try {
      URL url = new URL("http", InetAddress.getLoopbackAddress().getHostAddress(),
          service.getPort(), SidecarWorkerRoleTokenSupplier.ROLE_TOKEN_PATH);
      HttpResponse response = HttpRequests.execute(HttpRequest.get(url).build());
      Assert.assertEquals(200, response.getResponseCode());

      SidecarWorkerRoleTokenSupplier.RoleTokenPayload payload = GSON.fromJson(
          response.getResponseBodyAsString(),
          SidecarWorkerRoleTokenSupplier.RoleTokenPayload.class);
      Assert.assertEquals(expectedPrincipal, payload.getPrincipal());
      Assert.assertTrue(payload.getExpiresAtEpochMs() > System.currentTimeMillis());

      AccessToken decoded = codec.decode(Base64.getDecoder().decode(payload.getToken()));
      tokenManager.validateSecret(decoded);
      UserIdentity identity = decoded.getIdentifier();
      Assert.assertEquals(role, identity.getIdentifierType());
      Assert.assertEquals(expectedPrincipal, identity.getUsername());
      TokenClaimsCodec.ParsedClaims claims = new TokenClaimsCodec()
          .parseClaims(identity.getGroups());
      Assert.assertEquals(Optional.of(podId), claims.getPodId());
      Assert.assertEquals(Optional.ofNullable(scopedNs), claims.getNamespace());
    } finally {
      Services.stopAndWait(service);
      Services.stopAndWait(tokenManager);
    }
  }

  @Test
  public void testUserNamespaceArtifactNonEscalationAndSharedCacheValidation() throws Exception {
    AtomicReference<String> seenUserId = new AtomicReference<>();
    AtomicReference<String> seenToken = new AtomicReference<>();
    AtomicReference<String> seenUri = new AtomicReference<>();

    CConfiguration cConf = createBaseConf();
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.set(Constants.Security.Authentication.SIDECAR_WORKER_ROLE,
        UserIdentity.IdentifierType.TASK_WORKER.name());

    NettyHttpService fakeAppFabric = new CommonNettyHttpServiceBuilder(
        CConfiguration.create(), "fake-appfabric", new NoOpMetricsCollectionService(),
        ChannelAuthenticationMode.LOOPBACK_LOCAL, new ServiceEndpointAuthPolicy(),
        null, auditLogContexts -> { })
        .setHost(InetAddress.getLoopbackAddress().getHostAddress())
        .setHttpHandlers(new FakeArtifactDownloadHandler(seenUserId, seenToken, seenUri))
        .build();
    fakeAppFabric.start();
    try {
      InMemoryDiscoveryService discovery = new InMemoryDiscoveryService();
      discovery.register(URIScheme.createDiscoverable(
          Constants.Service.APP_FABRIC_HTTP, fakeAppFabric));
      RemoteClientFactory clientFactory = new RemoteClientFactory(discovery,
          headerSetter -> {
            headerSetter.accept(Constants.Security.Headers.USER_ID, "system-master");
            headerSetter.accept(Constants.Security.Headers.RUNTIME_TOKEN,
                "CDAP-Internal system-secret-token");
          });
      ArtifactLocalizer localizer = new ArtifactLocalizer(cConf, clientFactory, null);

      ArtifactId userArtifact = new NamespaceId("tenantA").artifact("myart", "1.0.0");

      // 1. Missing caller credential in worker sidecar MUST fail with UnauthenticatedException
      //    and NEVER escalate to system-master.
      try {
        localizer.getArtifact(userArtifact, ArtifactLocalizer.CallerAuthHeaders.EMPTY);
        Assert.fail("Expected UnauthenticatedException when user-ns fetch has no caller creds");
      } catch (UnauthenticatedException expected) {
        Assert.assertNull("AppFabric must not have been called", seenUserId.get());
      }

      // 1b. Uppercase "SYSTEM" namespace is treated as a regular user namespace and MUST fail
      //     closed without caller credentials (exact "system" matching).
      ArtifactId fakeSystemArtifact = new NamespaceId("SYSTEM").artifact("evil", "1.0.0");
      try {
        localizer.getArtifact(fakeSystemArtifact, ArtifactLocalizer.CallerAuthHeaders.EMPTY);
        Assert.fail("Expected UnauthenticatedException for uppercase 'SYSTEM' namespace");
      } catch (UnauthenticatedException expected) {
        Assert.assertNull("AppFabric must not have been called for 'SYSTEM'", seenUserId.get());
      }

      // 2. With caller credential: forwards ONLY caller credential and uses standard cache path.
      File jarAlice = localizer.getArtifact(userArtifact,
          new ArtifactLocalizer.CallerAuthHeaders(
              "alice", "CDAP-External-Encrypted w1:TW:abc", "10.0.0.1"));
      Assert.assertEquals("alice", seenUserId.get());
      Assert.assertEquals("CDAP-External-Encrypted w1:TW:abc", seenToken.get());
      Assert.assertTrue(jarAlice.getAbsolutePath().contains("/artifacts/tenantA/myart/1.0.0/"));
      Assert.assertFalse(jarAlice.getAbsolutePath().contains("/tasks/"));

      // 3. Subsequent caller forwards its own credential to AppFabric (re-authorizing every
      //    request) while reusing the same local cache path instead of creating per-task copies.
      File jarBob = localizer.getArtifact(userArtifact,
          new ArtifactLocalizer.CallerAuthHeaders(
              "bob", "CDAP-External-Encrypted w1:TW:def", "10.0.0.2"));
      Assert.assertEquals("bob", seenUserId.get());
      Assert.assertEquals("CDAP-External-Encrypted w1:TW:def", seenToken.get());
      Assert.assertEquals(jarAlice.getAbsolutePath(), jarBob.getAbsolutePath());

      // 4. SYSTEM artifact HTTP localization also requires caller credentials in worker-sidecar
      //    mode (never escalating to system-master on HTTP request threads), while off-thread
      //    startup preloading via fetchArtifact() still uses the sidecar's default RemoteClient.
      ArtifactId sysArtifact = NamespaceId.SYSTEM.artifact("sysart", "1.0.0");
      seenUserId.set(null);
      seenToken.set(null);
      try {
        localizer.getArtifact(sysArtifact, ArtifactLocalizer.CallerAuthHeaders.EMPTY);
        Assert.fail("Expected UnauthenticatedException when system-ns HTTP fetch has no caller creds");
      } catch (UnauthenticatedException expected) {
        Assert.assertNull("AppFabric must not have been called without caller creds",
            seenUserId.get());
      }

      File sysJarAsAlice = localizer.getArtifact(sysArtifact,
          new ArtifactLocalizer.CallerAuthHeaders(
              "alice", "CDAP-External-Encrypted w1:TW:abc", "10.0.0.1"));
      Assert.assertEquals("alice", seenUserId.get());
      Assert.assertEquals("CDAP-External-Encrypted w1:TW:abc", seenToken.get());
      Assert.assertEquals(
          "/v3Internal/namespaces/system/artifacts/sysart/versions/1.0.0/download?scope=SYSTEM",
          seenUri.get());
      Assert.assertTrue(sysJarAsAlice.getAbsolutePath().contains("/artifacts/system/sysart/1.0.0/"));
      Assert.assertFalse(sysJarAsAlice.getAbsolutePath().contains("/tasks/"));

      File sysJarPreloaded = localizer.fetchArtifact(sysArtifact);
      Assert.assertEquals("system-master", seenUserId.get());
      Assert.assertEquals(sysJarAsAlice.getAbsolutePath(), sysJarPreloaded.getAbsolutePath());
    } finally {
      fakeAppFabric.stop();
    }
  }

  /**
   * Verifies {@link ArtifactLocalizerClient} forwards caller authentication headers from its
   * {@code InternalAuthenticator} to the sidecar without attaching {@code X-CDAP-Task-Id}.
   */
  @Test
  public void testArtifactLocalizerClientForwardsCallerAuthHeaders() throws Exception {
    AtomicReference<String> seenUserId = new AtomicReference<>();
    AtomicReference<String> seenToken = new AtomicReference<>();
    AtomicReference<String> seenTaskId = new AtomicReference<>("unset");
    CConfiguration cConf = createBaseConf();
    NettyHttpService fakeSidecar = new CommonNettyHttpServiceBuilder(
        cConf, "fake-sidecar-headers", new NoOpMetricsCollectionService(),
        ChannelAuthenticationMode.LOOPBACK_LOCAL, new ServiceEndpointAuthPolicy(),
        null, auditLogContexts -> { })
        .setHost(InetAddress.getLoopbackAddress().getHostAddress())
        .setHttpHandlers(new FakeSidecarHeaderHandler(seenUserId, seenToken, seenTaskId))
        .build();
    fakeSidecar.start();
    try {
      cConf.setInt(Constants.ArtifactLocalizer.PORT, fakeSidecar.getBindAddress().getPort());
      ArtifactLocalizerClient client = new ArtifactLocalizerClient(
          cConf, headerSetter -> {
            headerSetter.accept(Constants.Security.Headers.USER_ID, "alice");
            headerSetter.accept(Constants.Security.Headers.RUNTIME_TOKEN,
                "CDAP-External-Encrypted w1:TW:abc");
          });

      ArtifactId artifactId = new NamespaceId("tenantA").artifact("plug", "1.0.0");
      client.getArtifactLocation(artifactId);

      Assert.assertEquals("alice", seenUserId.get());
      Assert.assertEquals("CDAP-External-Encrypted w1:TW:abc", seenToken.get());
      Assert.assertNull(seenTaskId.get());
    } finally {
      fakeSidecar.stop();
    }
  }

  @Test
  public void testGcpMetadataPerTaskIsolationAndAmbiguityFailClosed() throws Exception {
    CConfiguration cConf = createBaseConf();
    InMemoryDiscoveryService discovery = new InMemoryDiscoveryService();
    RemoteClientFactory clientFactory = new RemoteClientFactory(
        discovery, new NoOpInternalAuthenticator());

    NettyHttpService server = new CommonNettyHttpServiceBuilder(
        cConf, "gcp-meta-isolation-test", new NoOpMetricsCollectionService(),
        ChannelAuthenticationMode.LOOPBACK_LOCAL, new ServiceEndpointAuthPolicy(),
        null, auditLogContexts -> { })
        .setHost(InetAddress.getLoopbackAddress().getHostAddress())
        .setHttpHandlers(
            new GcpMetadataHttpHandlerInternal(cConf, clientFactory, new NoOpRemoteAuthenticator()),
            new FakeProvisionHandler())
        .build();
    server.start();
    discovery.register(URIScheme.createDiscoverable(Constants.Service.APP_FABRIC_HTTP, server));
    try {
      String baseUrl = String.format("http://%s:%d",
          InetAddress.getLoopbackAddress().getHostAddress(),
          server.getBindAddress().getPort());

      // Empty or null JSON context body must return 400 Bad Request rather than NPE (500).
      Assert.assertEquals(400, HttpRequests.execute(
          HttpRequest.put(new URL(baseUrl + "/set-context"))
              .addHeader("Metadata-Flavor", "Google")
              .build()).getResponseCode());
      Assert.assertEquals(400, HttpRequests.execute(
          HttpRequest.put(new URL(baseUrl + "/set-context"))
              .addHeader("Metadata-Flavor", "Google")
              .withBody("null")
              .build()).getResponseCode());

      // Set task A (nsA) alone: standard Google Cloud SDK token fetch resolves task A.
      GcpMetadataTaskContext ctxA = new GcpMetadataTaskContext("nsA", "alice", "1.1.1.1",
          new Credential("credA", Credential.CredentialType.EXTERNAL_ENCRYPTED));
      GcpMetadataTaskContext ctxB = new GcpMetadataTaskContext("nsB", "bob", "2.2.2.2",
          new Credential("credB", Credential.CredentialType.EXTERNAL_ENCRYPTED));

      Assert.assertEquals(200, HttpRequests.execute(
          HttpRequest.put(new URL(baseUrl + "/set-context"))
              .addHeader("Metadata-Flavor", "Google")
              .addHeader(Constants.Security.Headers.TASK_ID, "task-A")
              .withBody(GSON.toJson(ctxA))
              .build()).getResponseCode());

      HttpResponse respA = HttpRequests.execute(
          HttpRequest.get(new URL(baseUrl
                  + "/computeMetadata/v1/instance/service-accounts/default/token"))
              .addHeader("Metadata-Flavor", "Google")
              .build());
      Assert.assertEquals(200, respA.getResponseCode());
      Assert.assertTrue(respA.getResponseBodyAsString().contains("tok-nsA-alice"));

      // Adding a concurrent task for the exact same (namespace, userId) MUST succeed.
      Assert.assertEquals(200, HttpRequests.execute(
          HttpRequest.put(new URL(baseUrl + "/set-context"))
              .addHeader("Metadata-Flavor", "Google")
              .addHeader(Constants.Security.Headers.TASK_ID, "task-A2")
              .withBody(GSON.toJson(ctxA))
              .build()).getResponseCode());

      HttpResponse respSameUser = HttpRequests.execute(
          HttpRequest.get(new URL(baseUrl
                  + "/computeMetadata/v1/instance/service-accounts/default/token"))
              .addHeader("Metadata-Flavor", "Google")
              .build());
      Assert.assertEquals(200, respSameUser.getResponseCode());
      Assert.assertTrue(respSameUser.getResponseBodyAsString().contains("tok-nsA-alice"));

      Assert.assertEquals(200, HttpRequests.execute(
          HttpRequest.delete(new URL(baseUrl + "/clear-context"))
              .addHeader("Metadata-Flavor", "Google")
              .addHeader(Constants.Security.Headers.TASK_ID, "task-A2")
              .build()).getResponseCode());

      // Adding a second concurrent task B for a different (namespace, userId) MUST fail closed (403).
      Assert.assertEquals(200, HttpRequests.execute(
          HttpRequest.put(new URL(baseUrl + "/set-context"))
              .addHeader("Metadata-Flavor", "Google")
              .addHeader(Constants.Security.Headers.TASK_ID, "task-B")
              .withBody(GSON.toJson(ctxB))
              .build()).getResponseCode());

      HttpResponse ambiguousResp = HttpRequests.execute(
          HttpRequest.get(new URL(baseUrl
                  + "/computeMetadata/v1/instance/service-accounts/default/token"))
              .addHeader("Metadata-Flavor", "Google")
              .build());
      Assert.assertEquals(403, ambiguousResp.getResponseCode());

      // Clearing task-A must NOT clear task-B; once sole remaining context is task-B, fetch works.
      Assert.assertEquals(200, HttpRequests.execute(
          HttpRequest.delete(new URL(baseUrl + "/clear-context"))
              .addHeader("Metadata-Flavor", "Google")
              .addHeader(Constants.Security.Headers.TASK_ID, "task-A")
              .build()).getResponseCode());
      HttpResponse respBAfterClearA = HttpRequests.execute(
          HttpRequest.get(new URL(baseUrl
                  + "/computeMetadata/v1/instance/service-accounts/default/token"))
              .addHeader("Metadata-Flavor", "Google")
              .build());
      Assert.assertEquals(200, respBAfterClearA.getResponseCode());
      Assert.assertTrue(respBAfterClearA.getResponseBodyAsString().contains("tok-nsB-bob"));
    } finally {
      server.stop();
    }
  }

  @Test
  public void testGcpMetadataWorkerSidecarVerifiesW1Envelope() throws Exception {
    CConfiguration cConf = createBaseConf();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.set(Constants.Security.Authentication.SIDECAR_WORKER_ROLE,
        UserIdentity.IdentifierType.TASK_WORKER.name());
    cConf.set(Constants.Security.Encryption.USER_CREDENTIAL_ENCRYPTION_CIPHER_NAME, "test-gcm");
    SConfiguration sConf = SConfiguration.create();
    sConf.setBoolean(Constants.Security.Authentication.USER_CREDENTIAL_ENCRYPTION_ENABLED, true);

    CredentialCipherService cipherService = Guice.createInjector(
        new ConfigModule(cConf, new Configuration(), sConf),
        new AbstractModule() {
          @Override
          protected void configure() {
            try {
              bind(AeadCipher.class)
                  .annotatedWith(Names.named(
                      UserCredentialAeadEncryptionModule.USER_CREDENTIAL_ENCRYPTION))
                  .toInstance(new TestAesGcmCipher());
            } catch (Exception e) {
              throw new RuntimeException(e);
            }
            bind(CredentialCipherService.class).to(AeadCredentialCipherService.class);
          }
        }).getInstance(CredentialCipherService.class);

    InMemoryDiscoveryService discovery = new InMemoryDiscoveryService();
    RemoteClientFactory clientFactory = new RemoteClientFactory(
        discovery, new NoOpInternalAuthenticator());

    NettyHttpService server = new CommonNettyHttpServiceBuilder(
        CConfiguration.create(), "gcp-meta-w1-test", new NoOpMetricsCollectionService(),
        ChannelAuthenticationMode.LOOPBACK_LOCAL, new ServiceEndpointAuthPolicy(),
        null, auditLogContexts -> { })
        .setHost(InetAddress.getLoopbackAddress().getHostAddress())
        .setHttpHandlers(
            new GcpMetadataHttpHandlerInternal(cConf, clientFactory,
                new NoOpRemoteAuthenticator(), cipherService),
            new FakeProvisionHandler())
        .build();
    server.start();
    discovery.register(URIScheme.createDiscoverable(Constants.Service.APP_FABRIC_HTTP, server));
    try {
      String baseUrl = String.format("http://%s:%d",
          InetAddress.getLoopbackAddress().getHostAddress(),
          server.getBindAddress().getPort());
      Credential encryptedCred = cipherService.wrapExternalCredential("alice", "bearer-secret");
      long futureExpiry = System.currentTimeMillis() + 60_000L;
      WrappedWorkerCredential validTw = cipherService.wrapForWorker(
          WorkerScope.TASK_WORKER, "alice", encryptedCred,
          new WorkerWrapContext("nsA", "task-1", futureExpiry));
      WrappedWorkerCredential wrongScopePr = cipherService.wrapForWorker(
          WorkerScope.PREVIEW_RUNNER, "alice", encryptedCred,
          new WorkerWrapContext("nsA", "task-1", futureExpiry));

      // Forged unwrapped credential rejected 403.
      GcpMetadataTaskContext forgedCtx = new GcpMetadataTaskContext("nsA", "alice", "1.1.1.1",
          new Credential("forged", Credential.CredentialType.EXTERNAL_ENCRYPTED));
      Assert.assertEquals(403, HttpRequests.execute(
          HttpRequest.put(new URL(baseUrl + "/set-context"))
              .addHeader("Metadata-Flavor", "Google")
              .addHeader(Constants.Security.Headers.TASK_ID, "task-1")
              .withBody(GSON.toJson(forgedCtx))
              .build()).getResponseCode());

      // Preview-scoped w1:PR: envelope rejected on TASK_WORKER sidecar.
      GcpMetadataTaskContext wrongScopeCtx = new GcpMetadataTaskContext("nsA", "alice", "1.1.1.1",
          wrongScopePr.toWireCredential());
      Assert.assertEquals(403, HttpRequests.execute(
          HttpRequest.put(new URL(baseUrl + "/set-context"))
              .addHeader("Metadata-Flavor", "Google")
              .addHeader(Constants.Security.Headers.TASK_ID, "task-1")
              .withBody(GSON.toJson(wrongScopeCtx))
              .build()).getResponseCode());

      // Valid w1:TW: for nsA rejected when body claims nsB.
      GcpMetadataTaskContext wrongNsCtx = new GcpMetadataTaskContext("nsB", "alice", "1.1.1.1",
          validTw.toWireCredential());
      Assert.assertEquals(403, HttpRequests.execute(
          HttpRequest.put(new URL(baseUrl + "/set-context"))
              .addHeader("Metadata-Flavor", "Google")
              .addHeader(Constants.Security.Headers.TASK_ID, "task-1")
              .withBody(GSON.toJson(wrongNsCtx))
              .build()).getResponseCode());

      // Valid w1:TW: for task-1 rejected when header omits X-CDAP-Task-Id or claims task-2.
      GcpMetadataTaskContext validCtx = new GcpMetadataTaskContext("nsA", "alice", "1.1.1.1",
          validTw.toWireCredential());
      Assert.assertEquals(403, HttpRequests.execute(
          HttpRequest.put(new URL(baseUrl + "/set-context"))
              .addHeader("Metadata-Flavor", "Google")
              .withBody(GSON.toJson(validCtx))
              .build()).getResponseCode());
      Assert.assertEquals(403, HttpRequests.execute(
          HttpRequest.put(new URL(baseUrl + "/set-context"))
              .addHeader("Metadata-Flavor", "Google")
              .addHeader(Constants.Security.Headers.TASK_ID, "task-2")
              .withBody(GSON.toJson(validCtx))
              .build()).getResponseCode());

      // Matching w1:TW: envelope succeeds 200 and provisions for nsA/alice.
      Assert.assertEquals(200, HttpRequests.execute(
          HttpRequest.put(new URL(baseUrl + "/set-context"))
              .addHeader("Metadata-Flavor", "Google")
              .addHeader(Constants.Security.Headers.TASK_ID, "task-1")
              .withBody(GSON.toJson(validCtx))
              .build()).getResponseCode());
      HttpResponse tokenResp = HttpRequests.execute(
          HttpRequest.get(new URL(baseUrl
                  + "/computeMetadata/v1/instance/service-accounts/default/token"))
              .addHeader("Metadata-Flavor", "Google")
              .build());
      Assert.assertEquals(200, tokenResp.getResponseCode());
      Assert.assertTrue(tokenResp.getResponseBodyAsString().contains("tok-nsA-alice"));
    } finally {
      server.stop();
    }
  }

  private CConfiguration createBaseConf() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, TEMP_FOLDER.newFolder().getAbsolutePath());
    cConf.setInt(Constants.ArtifactLocalizer.PORT, 0);
    return cConf;
  }

  private Injector createSidecarInjector(CConfiguration cConf) {
    return Guice.createInjector(
        new ConfigModule(cConf),
        new IOModule(),
        new InMemoryDiscoveryModule(),
        RemoteAuthenticatorModules.getNoOpModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new AuthenticationContextModules().getMasterModule(),
        new NoOpAuditLogModule(),
        new UserCredentialAeadEncryptionModule(),
        new HttpServerSecurityModule(HttpServerSecurityModule.Profile.STRICT),
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(MetricsCollectionService.class).toInstance(new NoOpMetricsCollectionService());
          }
        }
    );
  }

  private ArtifactLocalizerService createSidecarService(Injector injector, CConfiguration cConf) {
    ArtifactLocalizer localizer = new ArtifactLocalizer(
        cConf, injector.getInstance(RemoteClientFactory.class),
        (namespaceId, retryStrategy) -> new ArtifactManager() {
          @Override
          public List<ArtifactInfo> listArtifacts() {
            return Collections.emptyList();
          }

          @Override
          public List<ArtifactInfo> listArtifacts(String namespace) {
            return Collections.emptyList();
          }

          @Override
          public CloseableClassLoader createClassLoader(
              ArtifactInfo artifactInfo, ClassLoader parentClassLoader) {
            throw new UnsupportedOperationException();
          }

          @Override
          public CloseableClassLoader createClassLoader(
              String namespace, ArtifactInfo artifactInfo,
              ClassLoader parentClassLoader) {
            throw new UnsupportedOperationException();
          }
        });
    return new ArtifactLocalizerService(
        cConf,
        localizer,
        injector.getInstance(CommonNettyHttpServiceFactory.class),
        injector.getInstance(RemoteClientFactory.class),
        injector.getInstance(RemoteAuthenticator.class),
        injector.getInstance(TokenManager.class),
        injector.getInstance(Key.get(new TypeLiteral<Codec<AccessToken>>() {
        })),
        injector.getInstance(TokenClaimsCodec.class),
        injector.getInstance(CredentialCipherService.class));
  }

  /**
   * Public handler recording inbound authentication headers on sidecar artifact requests.
   */
  public static final class FakeSidecarHeaderHandler extends AbstractHttpHandler {

    private final AtomicReference<String> seenUserId;
    private final AtomicReference<String> seenToken;
    private final AtomicReference<String> seenTaskId;

    FakeSidecarHeaderHandler(AtomicReference<String> seenUserId,
        AtomicReference<String> seenToken, AtomicReference<String> seenTaskId) {
      this.seenUserId = seenUserId;
      this.seenToken = seenToken;
      this.seenTaskId = seenTaskId;
    }

    @GET
    @Path("/v3Internal/worker/artifact/namespaces/{ns}/artifacts/{art}/versions/{ver}")
    public void fetch(io.netty.handler.codec.http.HttpRequest request,
        HttpResponder responder) {
      seenUserId.set(request.headers().get(Constants.Security.Headers.USER_ID));
      seenToken.set(request.headers().get(Constants.Security.Headers.RUNTIME_TOKEN));
      seenTaskId.set(request.headers().get(Constants.Security.Headers.TASK_ID));
      responder.sendString(HttpResponseStatus.OK, "/tmp/fake.jar");
    }
  }

  @Path(Constants.Gateway.INTERNAL_API_VERSION_3 + "/namespaces/{ns}/artifacts/{art}/versions/{ver}")
  public static final class FakeArtifactDownloadHandler extends AbstractHttpHandler {

    private final AtomicReference<String> seenUserId;
    private final AtomicReference<String> seenToken;
    private final AtomicReference<String> seenUri;

    FakeArtifactDownloadHandler(AtomicReference<String> seenUserId,
        AtomicReference<String> seenToken, AtomicReference<String> seenUri) {
      this.seenUserId = seenUserId;
      this.seenToken = seenToken;
      this.seenUri = seenUri;
    }

    @GET
    @Path("/download")
    public void download(io.netty.handler.codec.http.HttpRequest request, HttpResponder responder) {
      seenUserId.set(request.headers().get(Constants.Security.Headers.USER_ID));
      seenToken.set(request.headers().get(Constants.Security.Headers.RUNTIME_TOKEN));
      seenUri.set(request.uri());
      DefaultHttpHeaders headers = new DefaultHttpHeaders();
      headers.set("Last-Modified", "Thu, 01 Jan 2026 00:00:00 GMT");
      responder.sendBytes(HttpResponseStatus.OK,
          ByteBuffer.wrap("jar-bytes".getBytes()), headers);
    }
  }

  private static final class TestAesGcmCipher implements AeadCipher {
    private final SecretKey key;

    private TestAesGcmCipher() throws Exception {
      KeyGenerator kg = KeyGenerator.getInstance("AES");
      kg.init(128);
      this.key = kg.generateKey();
    }

    @Override
    public byte[] encrypt(byte[] plainData, byte[] associatedData) throws CipherException {
      try {
        byte[] iv = new byte[12];
        new SecureRandom().nextBytes(iv);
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
        throw new CipherException("Encrypt failed", e);
      }
    }

    @Override
    public byte[] decrypt(byte[] cipherData, byte[] associatedData) throws CipherException {
      try {
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(Cipher.DECRYPT_MODE, key, new GCMParameterSpec(128, cipherData, 0, 12));
        if (associatedData != null) {
          cipher.updateAAD(associatedData);
        }
        return cipher.doFinal(cipherData, 12, cipherData.length - 12);
      } catch (Exception e) {
        throw new CipherException("Decrypt failed", e);
      }
    }
  }

  @Path(Constants.Gateway.INTERNAL_API_VERSION_3 + "/namespaces/{ns}/credentials/workloadIdentity")
  public static final class FakeProvisionHandler extends AbstractHttpHandler {

    @GET
    @Path("/provision")
    public void provision(io.netty.handler.codec.http.HttpRequest request, HttpResponder responder,
        @PathParam("ns") String ns) {
      String user = request.headers().get(Constants.Security.Headers.USER_ID);
      ProvisionedCredential cred = new ProvisionedCredential(
          "tok-" + ns + "-" + user, Instant.now().plusSeconds(3600));
      responder.sendJson(HttpResponseStatus.OK, GSON.toJson(cred));
    }
  }
}
