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

package io.cdap.cdap.security.authorization;

import static org.mockito.Matchers.any;
import static org.mockito.Matchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.TypeLiteral;
import com.google.inject.name.Names;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.api.metrics.MetricsContext;
import io.cdap.cdap.common.app.RunIds;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.discovery.URIScheme;
import io.cdap.cdap.common.encryption.AeadCipher;
import io.cdap.cdap.common.encryption.AeadCredentialCipherService;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.internal.remote.InternalAuthenticator;
import io.cdap.cdap.common.internal.remote.NoOpInternalAuthenticator;
import io.cdap.cdap.common.internal.remote.NoOpRemoteAuthenticator;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.security.auth.CallerIdentityAccessor;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.proto.element.EntityType;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.ConnectionEntityId;
import io.cdap.cdap.proto.id.EntityId;
import io.cdap.cdap.proto.id.InstanceId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.proto.id.SystemAppEntityId;
import io.cdap.cdap.proto.security.Authorizable;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.NamespacePermission;
import io.cdap.cdap.proto.security.Permission;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.proto.security.Role;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.auth.UserIdentity.IdentifierType;
import io.cdap.cdap.security.auth.context.AuthenticationContextModules;
import io.cdap.cdap.security.auth.context.SystemInternalTokenIssuer;
import io.cdap.cdap.security.auth.verifier.VerifiedPrincipalResolver;
import io.cdap.cdap.security.auth.verifier.VerifiedPrincipalResolverModule;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authorization.AccessControllerSpi;
import io.cdap.cdap.security.spi.authorization.AuditLogContext;
import io.cdap.cdap.security.spi.authorization.AuthorizationResponse;
import io.cdap.cdap.security.spi.authorization.AuthorizedResult;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.cdap.security.spi.encryption.CipherOperationException;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.crypto.Cipher;
import javax.crypto.KeyGenerator;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import org.apache.twill.common.Cancellable;
import org.apache.twill.discovery.Discoverable;
import org.apache.twill.discovery.InMemoryDiscoveryService;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Security tests for {@link DelegatingRoleController}, {@link DelegatingPermissionManager}
 * (caller-only cryptographic verification and {@code listGrants} enforcement),
 * {@link DefaultAccessEnforcer} (tier enforcement even when external authorization is disabled),
 * and {@link RemoteAccessEnforcer} (tier- and credential-fingerprint-scoped cache isolation and
 * null-safe visibility handling).
 */
public class AuthorizationDelegationAndCacheSecurityTest {

  private static TokenManager tokenManager;
  private static Codec<AccessToken> accessTokenCodec;
  private static AeadCipher aesGcmCipher;
  private static CredentialCipherService cipherService;
  private static VerifiedPrincipalResolver resolver;
  private static TokenClaimsCodec claimsCodec;
  private static SecurityMetricsService metricsService;

  @BeforeClass
  public static void setupClass() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    SConfiguration sConf = SConfiguration.create();
    sConf.set(Constants.Security.Authentication.USER_CREDENTIAL_ENCRYPTION_ENABLED, "true");

    aesGcmCipher = new AesGcmTestCipher();
    claimsCodec = new TokenClaimsCodec();

    Injector injector = Guice.createInjector(
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(CConfiguration.class).toInstance(cConf);
            bind(SConfiguration.class).toInstance(sConf);
            bind(AeadCipher.class)
                .annotatedWith(Names.named(
                    UserCredentialAeadEncryptionModule.USER_CREDENTIAL_ENCRYPTION))
                .toInstance(aesGcmCipher);
            bind(CredentialCipherService.class).to(AeadCredentialCipherService.class);
            bind(TokenClaimsCodec.class).toInstance(claimsCodec);
          }
        },
        new IOModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new VerifiedPrincipalResolverModule()
    );
    tokenManager = injector.getInstance(TokenManager.class);
    tokenManager.startAsync().awaitRunning();
    accessTokenCodec = injector.getInstance(Key.get(new TypeLiteral<Codec<AccessToken>>() {
    }));
    cipherService = injector.getInstance(CredentialCipherService.class);
    resolver = injector.getInstance(VerifiedPrincipalResolver.class);

    MetricsCollectionService mockMetrics = mock(MetricsCollectionService.class);
    when(mockMetrics.getContext(any(Map.class))).thenReturn(mock(MetricsContext.class));
    metricsService = new SecurityMetricsService(cConf, mockMetrics);
  }

  @AfterClass
  public static void tearDownClass() {
    if (tokenManager != null) {
      tokenManager.stopAsync().awaitTerminated();
    }
  }

  private static String signToken(String username, IdentifierType type) throws IOException {
    long now = System.currentTimeMillis();
    UserIdentity identity = new UserIdentity(username, type, Collections.emptyList(), now,
        now + 60_000L);
    AccessToken token = tokenManager.signIdentifier(identity);
    return Base64.getEncoder().encodeToString(accessTokenCodec.encode(token));
  }

  @Test
  public void testDelegatingPermissionManagerResolvesCallerOnlyAndEnforcesListGrants()
      throws Exception {
    AtomicReference<Principal> seenCaller = new AtomicReference<>();
    AtomicReference<Principal> seenTarget = new AtomicReference<>();
    AccessControllerSpi spi = mock(AccessControllerSpi.class);
    when(spi.grant(any(), any(), any(), any())).thenAnswer(inv -> {
      seenCaller.set((Principal) inv.getArguments()[0]);
      seenTarget.set((Principal) inv.getArguments()[2]);
      return new AuthorizationResponse.Builder()
          .setAuthorized(AuthorizationResponse.AuthorizationStatus.AUTHORIZED)
          .setAuditLogContext(
              AuditLogContext.Builder.defaultNotRequired())
          .build();
    });
    when(spi.listGrants(any(), any())).thenReturn(
        new AuthorizedResult<>(Collections.emptySet(),
            new AuthorizationResponse.Builder()
                .setAuthorized(AuthorizationResponse.AuthorizationStatus.UNAUTHORIZED)
                .setPrincipal("admin")
                .setEntity("namespace:ns1")
                .setMissingPermissions(Collections.singleton("GET"))
                .setAuditLogContext(
                    AuditLogContext.Builder
                        .defaultNotRequired())
                .build()));

    AccessControllerInstantiator instantiator = mock(AccessControllerInstantiator.class);
    when(instantiator.get()).thenReturn(spi);

    AtomicReference<Principal> activeCaller = new AtomicReference<>();
    AuthenticationContext authCtx = activeCaller::get;
    DelegatingPermissionManager manager = new DelegatingPermissionManager(
        instantiator, authCtx, resolver, metricsService);

    // Caller has encrypted external credential; target principal has NO credential at all.
    Credential encryptedCred = cipherService.wrapExternalCredential("admin", "admin-bearer");
    activeCaller.set(new Principal("admin", Principal.PrincipalType.USER, null, encryptedCred));
    Principal unverifiedTarget = new Principal("bob", Principal.PrincipalType.USER);

    manager.grant(Authorizable.fromEntityId(new NamespaceId("ns1")), unverifiedTarget,
        Collections.singleton(StandardPermission.GET));
    Assert.assertEquals("admin", seenCaller.get().getName());
    Assert.assertEquals("admin-bearer", seenCaller.get().getFullCredential().getValue());
    Assert.assertEquals(unverifiedTarget, seenTarget.get());

    // Unauthorized listGrants MUST throw UnauthorizedException
    try {
      manager.listGrants(unverifiedTarget);
      Assert.fail("Expected UnauthorizedException from listGrants");
    } catch (UnauthorizedException expected) {
      // expected
    }

    // Worker caller with valid pod claim MUST be rejected by CallerPrincipalVerifier before SPI
    String workerTok = signTokenWithGroups(
        Constants.Security.Authentication.TASK_WORKER_IDENTITY,
        IdentifierType.TASK_WORKER,
        new TokenClaimsCodec().encodeWorkerRoleClaims("tw-pod-1", null));
    activeCaller.set(new Principal(Constants.Security.Authentication.TASK_WORKER_IDENTITY,
        Principal.PrincipalType.USER, null,
        new Credential(workerTok, Credential.CredentialType.INTERNAL)));
    try {
      manager.grant(Authorizable.fromEntityId(new NamespaceId("ns1")), unverifiedTarget,
          Collections.singleton(StandardPermission.GET));
      Assert.fail("Expected UnauthorizedException for TASK_WORKER caller");
    } catch (UnauthorizedException expected) {
      Assert.assertTrue(expected.getMessage().contains("cannot perform"));
    }
  }

  @Test
  public void testDelegatingRoleControllerRejectsNonSystemNonExternalCallers() throws Exception {
    AccessControllerSpi spi = mock(AccessControllerSpi.class);
    when(spi.createRole(any(), any())).thenReturn(
        new AuthorizationResponse.Builder()
            .setAuthorized(AuthorizationResponse.AuthorizationStatus.AUTHORIZED)
            .setAuditLogContext(
                AuditLogContext.Builder
                    .defaultNotRequired())
            .build());
    AccessControllerInstantiator instantiator = mock(AccessControllerInstantiator.class);
    when(instantiator.get()).thenReturn(spi);

    AtomicReference<Principal> activeCaller = new AtomicReference<>();
    DelegatingRoleController roleController = new DelegatingRoleController(
        instantiator, activeCaller::get, resolver, metricsService);

    // Valid SYSTEM caller succeeds
    String sysTok = signToken("cdap", IdentifierType.INTERNAL);
    activeCaller.set(new Principal("cdap", Principal.PrincipalType.USER, null,
        new Credential(sysTok, Credential.CredentialType.INTERNAL)));
    roleController.createRole(new Role("admins"));

    // PREVIEW_RUNNER caller with valid pod claim rejected by CallerPrincipalVerifier
    String previewTok = signTokenWithGroups(
        Constants.Security.Authentication.PREVIEW_RUNNER_IDENTITY,
        IdentifierType.PREVIEW_RUNNER,
        new TokenClaimsCodec().encodeWorkerRoleClaims("pr-pod-1", null));
    activeCaller.set(new Principal(Constants.Security.Authentication.PREVIEW_RUNNER_IDENTITY,
        Principal.PrincipalType.USER, null,
        new Credential(previewTok, Credential.CredentialType.INTERNAL)));
    try {
      roleController.createRole(new Role("admins"));
      Assert.fail("Expected UnauthorizedException for PREVIEW_RUNNER");
    } catch (UnauthorizedException expected) {
      Assert.assertTrue(expected.getMessage().contains("cannot perform"));
    }
  }

  @Test
  public void testRemoteAccessEnforcerCacheIsolatesByCredentialTypeAndFingerprint()
      throws Exception {
    AtomicInteger enforceCalls = new AtomicInteger();
    MockPrivilegesHandler mockHandler = new MockPrivilegesHandler(enforceCalls);
    NettyHttpService server = NettyHttpService.builder("mock-appfabric")
        .setHost(InetAddress.getLoopbackAddress().getHostAddress())
        .setHttpHandlers(mockHandler)
        .build();
    server.start();
    InMemoryDiscoveryService discovery = new InMemoryDiscoveryService();
    Cancellable registration = discovery.register(
        URIScheme.createDiscoverable(Constants.Service.APP_FABRIC_HTTP, server));
    try {
      CConfiguration cConf = CConfiguration.create();
      cConf.setBoolean(Constants.Security.ENABLED, true);
      cConf.setBoolean(Constants.Security.Authorization.ENABLED, true);
      cConf.setInt(Constants.Security.Authorization.CACHE_MAX_ENTRIES, 100);
      cConf.setInt(Constants.Security.Authorization.CACHE_TTL_SECS, 300);

      RemoteClientFactory factory = new RemoteClientFactory(
          discovery, new NoOpInternalAuthenticator(), new NoOpRemoteAuthenticator());
      RemoteAccessEnforcer enforcer = new RemoteAccessEnforcer(cConf, factory);
      AtomicReference<VerifiedCaller> activeCaller = new AtomicReference<>();
      enforcer.setCallerIdentityAccessor(() -> Optional.ofNullable(activeCaller.get()));

      NamespaceId ns = new NamespaceId("ns1");
      Credential sysCred1 = new Credential("signed-system-token-1",
          Credential.CredentialType.INTERNAL);
      Credential sysCred2 = new Credential("signed-system-token-2",
          Credential.CredentialType.INTERNAL);
      Principal systemAlice1 = new Principal("alice", Principal.PrincipalType.USER, null, sysCred1);
      Principal systemAlice2 = new Principal("alice", Principal.PrincipalType.USER, null, sysCred2);
      Principal externalAlice = new Principal("alice", Principal.PrincipalType.USER, null,
          new Credential("external-bearer-token-1", Credential.CredentialType.EXTERNAL));
      Principal externalAlice2 = new Principal("alice", Principal.PrincipalType.USER, null,
          new Credential("external-bearer-token-2", Credential.CredentialType.EXTERNAL));

      // 1. Verified SYSTEM "alice" -> allowed & cached across fresh timestamped INTERNAL tokens
      activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.SYSTEM, "alice")
          .setCredential(sysCred1)
          .build());
      enforcer.enforce(ns, systemAlice1, StandardPermission.GET);
      Assert.assertEquals(1, enforceCalls.get());

      activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.SYSTEM, "alice")
          .setCredential(sysCred2)
          .build());
      enforcer.enforce(ns, systemAlice2, StandardPermission.GET);
      Assert.assertEquals("Verified SYSTEM must hit cache across distinct fresh token bytes",
          1, enforceCalls.get());

      // 2. Off-request-thread unverified INTERNAL token bypasses cache (prevents eviction churn)
      activeCaller.set(null);
      enforcer.enforce(ns, systemAlice1, StandardPermission.GET);
      enforcer.enforce(ns, systemAlice1, StandardPermission.GET);
      Assert.assertEquals("Off-thread unverified INTERNAL tokens must bypass cache",
          3, enforceCalls.get());

      // 3. EXTERNAL "alice" with same username MUST NOT hit SYSTEM cache entry (must call server & deny!)
      try {
        enforcer.enforce(ns, externalAlice, StandardPermission.GET);
        Assert.fail("Expected UnauthorizedException for EXTERNAL alice; must not reuse SYSTEM cache");
      } catch (UnauthorizedException expected) {
        // expected
      }
      Assert.assertEquals(4, enforceCalls.get());

      // 4. Different EXTERNAL credential value for "alice" must also be a distinct cache key
      try {
        enforcer.enforce(ns, externalAlice2, StandardPermission.GET);
        Assert.fail("Expected UnauthorizedException for second EXTERNAL credential");
      } catch (UnauthorizedException expected) {
        // expected
      }
      Assert.assertEquals(5, enforceCalls.get());

      // 5. RemoteAccessEnforcer.isVisible handles UNAUTHORIZED and missing entries safely (no NPE)
      Set<? extends EntityId> visible = enforcer.isVisible(
          Collections.singleton(new NamespaceId("hiddenNs")), externalAlice);
      Assert.assertTrue("Hidden/missing entity must not be visible and must not NPE",
          visible.isEmpty());

      // 6. RemoteAccessEnforcer.isVisible rejects non-200 HTTP responses as IOException (not JsonSyntaxException)
      try {
        enforcer.isVisible(Collections.singleton(new NamespaceId("errorNs")), externalAlice);
        Assert.fail("Expected AccessException wrapping IOException on non-200 isVisible response");
      } catch (Exception expected) {
        Throwable cause = expected;
        boolean foundIoException = false;
        while (cause != null) {
          if (cause instanceof IOException) {
            foundIoException = true;
            break;
          }
          cause = cause.getCause();
        }
        Assert.assertTrue("Expected IOException cause on non-200 isVisible response, got: "
            + expected, foundIoException);
      }
    } finally {
      registration.cancel();
      server.stop();
    }
  }

  /**
   * Verifies {@link RemoteAccessEnforcer} achieves cache hits across randomized per-request AEAD
   * ciphertexts of the same bearer token (both via {@link VerifiedCaller#getCredentialDigest()}
   * and via {@link CredentialCipherService} fallback), while strictly isolating different bearer
   * tokens, direct vs. worker-delegated scopes, distinct {@code RUNTIME} runs, and bypassing cache
   * on unverifiable/forged ciphertexts.
   */
  @Test
  public void testRemoteAccessEnforcerCacheHitsAcrossRandomizedAeadAndIsolatesTokensAndScopes()
      throws Exception {
    AtomicInteger enforceCalls = new AtomicInteger();
    AtomicInteger visibleCalls = new AtomicInteger();
    NettyHttpService server = NettyHttpService.builder("mock-appfabric-aead-cache")
        .setHost(InetAddress.getLoopbackAddress().getHostAddress())
        .setHttpHandlers(new AllowAllCountingPrivilegesHandler(enforceCalls, visibleCalls))
        .build();
    server.start();
    InMemoryDiscoveryService discovery = new InMemoryDiscoveryService();
    Cancellable registration = discovery.register(
        URIScheme.createDiscoverable(Constants.Service.APP_FABRIC_HTTP, server));
    try {
      CConfiguration cConf = CConfiguration.create();
      cConf.setBoolean(Constants.Security.ENABLED, true);
      cConf.setBoolean(Constants.Security.Authorization.ENABLED, true);
      cConf.setInt(Constants.Security.Authorization.CACHE_MAX_ENTRIES, 100);
      cConf.setInt(Constants.Security.Authorization.CACHE_TTL_SECS, 300);

      RemoteClientFactory factory = new RemoteClientFactory(
          discovery, new NoOpInternalAuthenticator(), new NoOpRemoteAuthenticator());
      RemoteAccessEnforcer enforcer = new RemoteAccessEnforcer(cConf, factory);
      AtomicReference<VerifiedCaller> activeCaller = new AtomicReference<>();
      enforcer.setCallerIdentityAccessor(() -> Optional.ofNullable(activeCaller.get()));
      enforcer.setCredentialCipherService(cipherService);

      NamespaceId ns = new NamespaceId("ns1");
      // Two distinct AES-GCM ciphertexts of the SAME bearer token for "alice".
      Credential enc1 = cipherService.wrapExternalCredential("alice", "oauth-token-A");
      Credential enc2 = cipherService.wrapExternalCredential("alice", "oauth-token-A");
      Assert.assertNotEquals("AES-GCM must produce distinct ciphertexts per request",
          enc1.getValue(), enc2.getValue());
      // Ciphertext of a DIFFERENT bearer token for "alice".
      Credential encOtherToken = cipherService.wrapExternalCredential("alice", "oauth-token-B");
      // Corrupted/forged ciphertext that fails AEAD verification.
      Credential forgedEnc = new Credential("forged-ciphertext",
          Credential.CredentialType.EXTERNAL_ENCRYPTED);

      Principal alice1 = new Principal("alice", Principal.PrincipalType.USER, null, enc1);
      Principal alice2 = new Principal("alice", Principal.PrincipalType.USER, null, enc2);
      Principal aliceOther = new Principal("alice", Principal.PrincipalType.USER, null,
          encOtherToken);
      Principal aliceForged = new Principal("alice", Principal.PrincipalType.USER, null, forgedEnc);

      // 1. CipherService fallback (no active VerifiedCaller): same bearer token hits cache across
      //    distinct AEAD ciphertexts; different bearer token misses; forged ciphertext bypasses.
      enforcer.enforce(ns, alice1, StandardPermission.GET);
      Assert.assertEquals(1, enforceCalls.get());
      enforcer.enforce(ns, alice2, StandardPermission.GET);
      Assert.assertEquals("Same bearer token with new random IV must hit cache",
          1, enforceCalls.get());

      enforcer.enforce(ns, aliceOther, StandardPermission.GET);
      Assert.assertEquals("Different bearer token for same user must miss cache",
          2, enforceCalls.get());

      enforcer.enforce(ns, aliceForged, StandardPermission.GET);
      enforcer.enforce(ns, aliceForged, StandardPermission.GET);
      Assert.assertEquals("Undecryptable EXTERNAL_ENCRYPTED must bypass cache every time",
          4, enforceCalls.get());

      // 2. isVisible also hits cache across randomized ciphertexts of same bearer token and misses
      //    for a different bearer token.
      enforcer.isVisible(Collections.singleton(ns), alice1);
      enforcer.isVisible(Collections.singleton(ns), alice2);
      Assert.assertEquals("isVisible must hit cache across randomized ciphertexts",
          1, visibleCalls.get());
      enforcer.isVisible(Collections.singleton(ns), aliceOther);
      Assert.assertEquals("isVisible must miss cache for different bearer token",
          2, visibleCalls.get());

      // 3. VerifiedCaller path: worker-delegated EXTERNAL_USER in ns1 must NOT share cache with
      //    direct EXTERNAL_USER or worker-delegated in ns2, yet hits within same worker scope.
      String digestA = "digest-A";
      activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
          .setCredential(enc1)
          .setCredentialDigest(digestA)
          .setDelegatedViaWorker(WorkerScope.TASK_WORKER)
          .setBoundNamespace("ns1")
          .build());
      enforcer.enforce(ns, alice1, StandardPermission.GET);
      Assert.assertEquals("Worker-delegated call must not share direct user cache entry",
          5, enforceCalls.get());

      activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
          .setCredential(enc2)
          .setCredentialDigest(digestA)
          .setDelegatedViaWorker(WorkerScope.TASK_WORKER)
          .setBoundNamespace("ns1")
          .build());
      enforcer.enforce(ns, alice2, StandardPermission.GET);
      Assert.assertEquals("Same worker scope and bearer digest must hit cache",
          5, enforceCalls.get());

      // A worker-delegated caller bound to ns2 must be denied locally when targeting ns1 (0 RPCs).
      activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
          .setCredential(enc2)
          .setCredentialDigest(digestA)
          .setDelegatedViaWorker(WorkerScope.TASK_WORKER)
          .setBoundNamespace("ns2")
          .build());
      try {
        enforcer.enforce(ns, alice2, StandardPermission.GET);
        Assert.fail("Worker-delegated caller bound to ns2 must be denied on ns1");
      } catch (UnauthorizedException expected) {
        // expected
      }
      Assert.assertEquals("Cross-namespace worker denial must short-circuit locally",
          5, enforceCalls.get());

      // On an entity readable by both ns1- and ns2-bound workers, distinct boundNamespace values
      // must isolate cache entries.
      EntityId sharedSystemArtifact = NamespaceId.SYSTEM.artifact("shared-lib", "1.0.0");
      activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
          .setCredential(enc1)
          .setCredentialDigest(digestA)
          .setDelegatedViaWorker(WorkerScope.TASK_WORKER)
          .setBoundNamespace("ns1")
          .build());
      enforcer.enforce(sharedSystemArtifact, alice1, StandardPermission.GET);
      Assert.assertEquals(6, enforceCalls.get());

      activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
          .setCredential(enc2)
          .setCredentialDigest(digestA)
          .setDelegatedViaWorker(WorkerScope.TASK_WORKER)
          .setBoundNamespace("ns2")
          .build());
      enforcer.enforce(sharedSystemArtifact, alice2, StandardPermission.GET);
      Assert.assertEquals("Different boundNamespace must miss cache",
          7, enforceCalls.get());

      // 4. Two RUNTIME callers sharing username "runtime" with distinct run IDs must never share,
      //    while a fresh token for the same run hits cache, and distinct allowedOAuthCredential
      //    claims isolate cache entries.
      ProgramRunId run1 = new ProgramRunId(
          new ApplicationId("ns1", "app1", "1.0"), ProgramType.SPARK, "spark1",
          RunIds.generate().getId());
      ProgramRunId run2 = new ProgramRunId(
          new ApplicationId("ns1", "app2", "1.0"), ProgramType.SPARK, "spark2",
          RunIds.generate().getId());
      Credential rtCred1 = new Credential("rt-token-1", Credential.CredentialType.INTERNAL);
      Credential rtCred1Fresh = new Credential("rt-token-1-fresh",
          Credential.CredentialType.INTERNAL);
      Credential rtCred1OAuthA = new Credential("rt-token-1-oauth-a",
          Credential.CredentialType.INTERNAL);
      Credential rtCred1OAuthB = new Credential("rt-token-1-oauth-b",
          Credential.CredentialType.INTERNAL);
      Credential rtCred2 = new Credential("rt-token-2", Credential.CredentialType.INTERNAL);
      Principal rtPrincipal1 = new Principal("runtime", Principal.PrincipalType.USER, null,
          rtCred1);
      Principal rtPrincipal1Fresh = new Principal("runtime", Principal.PrincipalType.USER, null,
          rtCred1Fresh);
      Principal rtPrincipal1OAuthA = new Principal("runtime", Principal.PrincipalType.USER, null,
          rtCred1OAuthA);
      Principal rtPrincipal1OAuthB = new Principal("runtime", Principal.PrincipalType.USER, null,
          rtCred1OAuthB);
      Principal rtPrincipal2 = new Principal("runtime", Principal.PrincipalType.USER, null,
          rtCred2);
      activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.RUNTIME, "runtime")
          .setCredential(rtCred1)
          .setBoundRunId(run1)
          .build());
      enforcer.enforce(ns, rtPrincipal1, StandardPermission.GET);
      Assert.assertEquals(8, enforceCalls.get());

      activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.RUNTIME, "runtime")
          .setCredential(rtCred1Fresh)
          .setBoundRunId(run1)
          .build());
      enforcer.enforce(ns, rtPrincipal1Fresh, StandardPermission.GET);
      Assert.assertEquals("Same RUNTIME run with fresh token bytes must hit cache",
          8, enforceCalls.get());

      activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.RUNTIME, "runtime")
          .setCredential(rtCred1OAuthA)
          .setBoundRunId(run1)
          .setAllowedOAuthCredential("github/cred-1")
          .build());
      enforcer.enforce(ns, rtPrincipal1OAuthA, StandardPermission.GET);
      Assert.assertEquals("RUNTIME with allowedOAuthCredential must not share plain RUNTIME cache",
          9, enforceCalls.get());

      activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.RUNTIME, "runtime")
          .setCredential(rtCred1OAuthB)
          .setBoundRunId(run1)
          .setAllowedOAuthCredential("github/cred-2")
          .build());
      enforcer.enforce(ns, rtPrincipal1OAuthB, StandardPermission.GET);
      Assert.assertEquals("Distinct allowedOAuthCredential claims must isolate cache entries",
          10, enforceCalls.get());

      activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.RUNTIME, "runtime")
          .setCredential(rtCred2)
          .setBoundRunId(run2)
          .build());
      enforcer.enforce(ns, rtPrincipal2, StandardPermission.GET);
      Assert.assertEquals("Distinct RUNTIME runs must not share cache entries",
          11, enforceCalls.get());
    } finally {
      registration.cancel();
      server.stop();
    }
  }

  /**
   * Verifies {@link RemoteAccessEnforcer} reuses cached results for a verified {@code EXTERNAL_USER}
   * caller whose credential digest differs on every request, while still isolating different
   * users and different verified scopes.
   */
  @Test
  public void testRemoteAccessEnforcerCacheHitsForVerifiedExternalUserAcrossCredentialDigests()
      throws Exception {
    AtomicInteger enforceCalls = new AtomicInteger();
    AtomicInteger visibleCalls = new AtomicInteger();
    NettyHttpService server = NettyHttpService.builder("mock-appfabric-external-user-cache")
        .setHost(InetAddress.getLoopbackAddress().getHostAddress())
        .setHttpHandlers(new AllowAllCountingPrivilegesHandler(enforceCalls, visibleCalls))
        .build();
    server.start();
    InMemoryDiscoveryService discovery = new InMemoryDiscoveryService();
    Cancellable registration = discovery.register(
        URIScheme.createDiscoverable(Constants.Service.APP_FABRIC_HTTP, server));
    try {
      CConfiguration cConf = CConfiguration.create();
      cConf.setBoolean(Constants.Security.ENABLED, true);
      cConf.setBoolean(Constants.Security.Authorization.ENABLED, true);
      cConf.setInt(Constants.Security.Authorization.CACHE_MAX_ENTRIES, 100);
      cConf.setInt(Constants.Security.Authorization.CACHE_TTL_SECS, 300);

      RemoteClientFactory factory = new RemoteClientFactory(
          discovery, new NoOpInternalAuthenticator(), new NoOpRemoteAuthenticator());
      RemoteAccessEnforcer enforcer = new RemoteAccessEnforcer(cConf, factory);
      AtomicReference<VerifiedCaller> activeCaller = new AtomicReference<>();
      enforcer.setCallerIdentityAccessor(() -> Optional.ofNullable(activeCaller.get()));
      enforcer.setCredentialCipherService(cipherService);

      NamespaceId ns = new NamespaceId("ns1");
      Credential aliceCred1 = cipherService.wrapExternalCredential("alice", "alice-token-1");
      Credential aliceCred2 = cipherService.wrapExternalCredential("alice", "alice-token-2");
      Credential bobCred = cipherService.wrapExternalCredential("bob", "bob-token");
      Principal alice1 = new Principal("alice", Principal.PrincipalType.USER, null, aliceCred1);
      Principal alice2 = new Principal("alice", Principal.PrincipalType.USER, null, aliceCred2);
      Principal bob = new Principal("bob", Principal.PrincipalType.USER, null, bobCred);

      // 1. Same user and verified scope with a different credential digest per request hits cache.
      activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
          .setCredential(aliceCred1)
          .setCredentialDigest("digest-1")
          .build());
      enforcer.isVisible(Collections.singleton(ns), alice1);
      enforcer.enforce(ns, alice1, StandardPermission.GET);
      Assert.assertEquals(1, visibleCalls.get());
      Assert.assertEquals(1, enforceCalls.get());

      activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
          .setCredential(aliceCred2)
          .setCredentialDigest("digest-2")
          .build());
      enforcer.isVisible(Collections.singleton(ns), alice2);
      enforcer.enforce(ns, alice2, StandardPermission.GET);
      Assert.assertEquals("isVisible must hit cache for the same verified user",
          1, visibleCalls.get());
      Assert.assertEquals("enforce must hit cache for the same verified user",
          1, enforceCalls.get());

      // 2. A different user never shares cache entries.
      activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "bob")
          .setCredential(bobCred)
          .setCredentialDigest("digest-1")
          .build());
      enforcer.isVisible(Collections.singleton(ns), bob);
      enforcer.enforce(ns, bob, StandardPermission.GET);
      Assert.assertEquals("isVisible must miss cache for a different user", 2, visibleCalls.get());
      Assert.assertEquals("enforce must miss cache for a different user", 2, enforceCalls.get());

      // 3. The same user with a different verified scope does not share cache entries.
      activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
          .setCredential(aliceCred1)
          .setCredentialDigest("digest-1")
          .setDelegatedViaWorker(WorkerScope.TASK_WORKER)
          .setBoundNamespace("ns1")
          .build());
      enforcer.isVisible(Collections.singleton(ns), alice1);
      enforcer.enforce(ns, alice1, StandardPermission.GET);
      Assert.assertEquals("isVisible must miss cache for a different verified scope",
          3, visibleCalls.get());
      Assert.assertEquals("enforce must miss cache for a different verified scope",
          3, enforceCalls.get());
    } finally {
      registration.cancel();
      server.stop();
    }
  }

  /**
   * Verifies {@link DefaultAccessEnforcer} enforces non-{@code SYSTEM} internal token tiers
   * ({@code RUNTIME}, {@code TASK_DELEGATION}, {@code TASK_WORKER}, {@code PREVIEW_RUNNER}) AND
   * {@code SYSTEM} via {@link InternalAccessEnforcer} when authorization is enabled, and verifies
   * {@code TASK_DELEGATION} permits {@link NamespacePermission#PROVISION_CREDENTIAL} strictly on
   * its bound namespace.
   */
  @Test
  public void testDefaultAccessEnforcerEnforcesInternalTiers()
      throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.setBoolean(Constants.Security.Authorization.ENABLED, true);

    AccessControllerInstantiator instantiator = mock(AccessControllerInstantiator.class);
    when(instantiator.get()).thenReturn(mock(AccessControllerSpi.class));
    InternalAccessEnforcer internalEnforcer = new InternalAccessEnforcer(
        cConf, tokenManager, accessTokenCodec);
    DefaultAccessEnforcer enforcer = new DefaultAccessEnforcer(
        cConf, instantiator, internalEnforcer, resolver, metricsService);

    // 1. RUNTIME bound to ns1/app1: allowed on ns1, denied on ns2
    ProgramRunId boundRun = new ProgramRunId(
        new ApplicationId("ns1", "app1", "1.0"), ProgramType.SPARK, "spark1",
        RunIds.generate().getId());
    String rtToken = signTokenWithGroups(claimsCodec.encodeRuntimeUsername(boundRun),
        IdentifierType.RUNTIME, Collections.emptyList());
    Principal rtPrincipal = new Principal("runtime", Principal.PrincipalType.USER,
        new Credential(rtToken, Credential.CredentialType.INTERNAL));
    enforcer.enforce(new NamespaceId("ns1").app("app1"), rtPrincipal, StandardPermission.GET);
    assertUnauthorized(() -> enforcer.enforce(
        new NamespaceId("ns2").app("victim"), rtPrincipal, StandardPermission.GET));

    // 2. TASK_DELEGATION bound to ns1: allows GET and PROVISION_CREDENTIAL on ns1, denies DELETE
    //    and denies ns2 or system
    String tdToken = signTokenWithGroups("task-delegation", IdentifierType.TASK_DELEGATION,
        claimsCodec.encodeTaskDelegationClaims("task-1", "ns1", "alice", null));
    Principal tdPrincipal = new Principal("task-delegation", Principal.PrincipalType.USER,
        new Credential(tdToken, Credential.CredentialType.INTERNAL));
    enforcer.enforce(new NamespaceId("ns1"), tdPrincipal, StandardPermission.GET);
    enforcer.enforce(new NamespaceId("ns1"), tdPrincipal, NamespacePermission.PROVISION_CREDENTIAL);
    assertUnauthorized(() -> enforcer.enforce(
        new NamespaceId("ns1"), tdPrincipal, StandardPermission.DELETE));
    assertUnauthorized(() -> enforcer.enforce(
        new NamespaceId("ns2"), tdPrincipal, NamespacePermission.PROVISION_CREDENTIAL));
    assertUnauthorized(() -> enforcer.enforce(
        NamespaceId.SYSTEM, tdPrincipal, NamespacePermission.PROVISION_CREDENTIAL));

    // 3. TASK_WORKER & PREVIEW_RUNNER rejected on entity RBAC
    String twToken = signTokenWithGroups("task-worker", IdentifierType.TASK_WORKER,
        claimsCodec.encodeWorkerRoleClaims("pod-1", "ns1"));
    Principal twPrincipal = new Principal("task-worker", Principal.PrincipalType.USER,
        new Credential(twToken, Credential.CredentialType.INTERNAL));
    assertUnauthorized(() -> enforcer.enforce(
        new NamespaceId("ns1"), twPrincipal, StandardPermission.GET));

    String prToken = signTokenWithGroups("preview-runner", IdentifierType.PREVIEW_RUNNER,
        claimsCodec.encodeWorkerRoleClaims("pod-2", "ns1"));
    Principal prPrincipal = new Principal("preview-runner", Principal.PrincipalType.USER,
        new Credential(prToken, Credential.CredentialType.INTERNAL));
    assertUnauthorized(() -> enforcer.enforce(
        new NamespaceId("ns1"), prPrincipal, StandardPermission.GET));

    // 4. SYSTEM caller still runs through InternalAccessEnforcer (allowed on system entities)
    String sysToken = signToken("cdap", IdentifierType.INTERNAL);
    Principal sysPrincipal = new Principal("cdap", Principal.PrincipalType.USER,
        new Credential(sysToken, Credential.CredentialType.INTERNAL));
    enforcer.enforce(NamespaceId.SYSTEM, sysPrincipal, StandardPermission.GET);
  }

  /**
   * Verifies {@link DefaultAccessEnforcer} enforces least-privilege {@code RUNTIME} rules for
   * {@link EntityType#SYSTEM_APP_ENTITY} connections (same-namespace {@code GET} and {@code USE}
   * only), denies {@code StandardPermission.USE} on connections for {@code TASK_DELEGATION}, and
   * enforces {@code NamespaceId.SYSTEM} OAuth refresh-token secure keys (exact {@code GET} matching
   * the exchanged token's {@code oauth:<provider>/<credential>} claim only).
   */
  @Test
  public void testDefaultAccessEnforcerRuntimeConnectionsAndScopedOAuthRefreshKey()
      throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.setBoolean(Constants.Security.Authorization.ENABLED, true);

    AccessControllerInstantiator instantiator = mock(AccessControllerInstantiator.class);
    when(instantiator.get()).thenReturn(mock(AccessControllerSpi.class));
    InternalAccessEnforcer internalEnforcer = new InternalAccessEnforcer(
        cConf, tokenManager, accessTokenCodec);
    DefaultAccessEnforcer enforcer = new DefaultAccessEnforcer(
        cConf, instantiator, internalEnforcer, resolver, metricsService);

    ProgramRunId boundRun = new ProgramRunId(
        new ApplicationId("ns1", "app1", "1.0"), ProgramType.SPARK, "spark1",
        RunIds.generate().getId());

    // Plain RUNTIME token without oauth: claim
    String plainRtToken = signTokenWithGroups(claimsCodec.encodeRuntimeUsername(boundRun),
        IdentifierType.RUNTIME, Collections.emptyList());
    Principal plainRt = new Principal("runtime", Principal.PrincipalType.USER,
        new Credential(plainRtToken, Credential.CredentialType.INTERNAL));

    // Connections (SYSTEM_APP_ENTITY): GET and USE allowed in bound namespace (matching
    // ConnectionHandler ?requireUse=true); LIST, mutations, and cross-namespace/system denied.
    ConnectionEntityId ns1Conn = new ConnectionEntityId("ns1", "conn-1");
    enforcer.enforce(ns1Conn, plainRt, StandardPermission.GET);
    enforcer.enforce(ns1Conn, plainRt, StandardPermission.USE);
    enforcer.enforce(ns1Conn, plainRt, EnumSet.of(StandardPermission.GET, StandardPermission.USE));
    assertUnauthorized(() -> enforcer.enforce(ns1Conn, plainRt, StandardPermission.LIST));
    assertUnauthorized(() -> enforcer.enforce(ns1Conn, plainRt, StandardPermission.CREATE));
    assertUnauthorized(() -> enforcer.enforce(ns1Conn, plainRt, StandardPermission.UPDATE));
    assertUnauthorized(() -> enforcer.enforce(ns1Conn, plainRt, StandardPermission.DELETE));
    assertUnauthorized(() -> enforcer.enforceOnParent(
        EntityType.SYSTEM_APP_ENTITY, new NamespaceId("ns1"), plainRt, StandardPermission.LIST));
    assertUnauthorized(() -> enforcer.enforce(
        new ConnectionEntityId("ns2", "conn-1"), plainRt, StandardPermission.GET));
    assertUnauthorized(() -> enforcer.enforce(
        new ConnectionEntityId("ns2", "conn-1"), plainRt, StandardPermission.USE));
    assertUnauthorized(() -> enforcer.enforce(
        new ConnectionEntityId(NamespaceId.SYSTEM.getNamespace(), "conn-1"),
        plainRt, StandardPermission.GET));
    assertUnauthorized(() -> enforcer.enforce(
        new ConnectionEntityId(NamespaceId.SYSTEM.getNamespace(), "conn-1"),
        plainRt, StandardPermission.USE));

    // TASK_DELEGATION has no per-connection scope and must be denied StandardPermission.USE on
    // connections even inside its bound namespace.
    String tdToken = signTokenWithGroups("task-delegation", IdentifierType.TASK_DELEGATION,
        claimsCodec.encodeTaskDelegationClaims("task-conn", "ns1", "alice", null));
    Principal tdPrincipal = new Principal("task-delegation", Principal.PrincipalType.USER,
        new Credential(tdToken, Credential.CredentialType.INTERNAL));
    assertUnauthorized(() -> enforcer.enforce(ns1Conn, tdPrincipal, StandardPermission.USE));
    assertUnauthorized(() -> enforcer.enforce(
        ns1Conn, tdPrincipal, EnumSet.of(StandardPermission.GET, StandardPermission.USE)));

    // Plain RUNTIME token cannot read ANY system-namespace secure key (including OAuth keys)
    assertUnauthorized(() -> enforcer.enforce(
        NamespaceId.SYSTEM.secureKey("oauthrefreshtoken-github-cred-1"),
        plainRt, StandardPermission.GET));
    assertUnauthorized(() -> enforcer.enforce(
        NamespaceId.SYSTEM.secureKey("oauthclientcreds-github"),
        plainRt, StandardPermission.GET));

    // Exchanged RUNTIME token carrying oauth:GitHub/Cred-1 allows GET ONLY on the exact lowercased
    // refresh-token key; denies other credentials, client creds, access tokens, writes, and LIST.
    String oauthRtToken = signTokenWithGroups(claimsCodec.encodeRuntimeUsername(boundRun),
        IdentifierType.RUNTIME, claimsCodec.encodeRuntimeOAuthClaims("GitHub", "Cred-1"));
    Principal oauthRt = new Principal("runtime", Principal.PrincipalType.USER,
        new Credential(oauthRtToken, Credential.CredentialType.INTERNAL));

    enforcer.enforce(NamespaceId.SYSTEM.secureKey("oauthrefreshtoken-github-cred-1"),
        oauthRt, StandardPermission.GET);
    assertUnauthorized(() -> enforcer.enforce(
        NamespaceId.SYSTEM.secureKey("oauthrefreshtoken-github-cred-1"),
        oauthRt, StandardPermission.UPDATE));
    assertUnauthorized(() -> enforcer.enforce(
        NamespaceId.SYSTEM.secureKey("oauthrefreshtoken-github-cred-1"),
        oauthRt, StandardPermission.DELETE));
    assertUnauthorized(() -> enforcer.enforce(
        NamespaceId.SYSTEM.secureKey("oauthrefreshtoken-github-cred-1"),
        oauthRt, StandardPermission.LIST));
    assertUnauthorized(() -> enforcer.enforce(
        NamespaceId.SYSTEM.secureKey("oauthrefreshtoken-github-other"),
        oauthRt, StandardPermission.GET));
    assertUnauthorized(() -> enforcer.enforce(
        NamespaceId.SYSTEM.secureKey("oauthrefreshtoken-other-cred-1"),
        oauthRt, StandardPermission.GET));
    assertUnauthorized(() -> enforcer.enforce(
        NamespaceId.SYSTEM.secureKey("oauthclientcreds-github"),
        oauthRt, StandardPermission.GET));
    assertUnauthorized(() -> enforcer.enforce(
        NamespaceId.SYSTEM.secureKey("oauthaccesstoken-github-cred-1"),
        oauthRt, StandardPermission.GET));
    assertUnauthorized(() -> enforcer.enforceOnParent(
        EntityType.SECUREKEY, NamespaceId.SYSTEM, oauthRt, StandardPermission.LIST));
  }

  /**
   * Verifies that {@link DefaultAccessEnforcer} enforces internal trust-tier isolation (including
   * {@code RUNTIME}, {@code TASK_DELEGATION}, worker rejection, and worker-delegated
   * {@code EXTERNAL_USER} namespace bounds) even when external RBAC
   * ({@code security.authorization.enabled}) is {@code false} and internal auth is enabled.
   */
  @Test
  public void testDefaultAccessEnforcerEnforcesInternalAuthWhenExternalAuthorizationDisabled()
      throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.setBoolean(Constants.Security.Authorization.ENABLED, false);

    AccessControllerSpi spi = mock(AccessControllerSpi.class);
    AccessControllerInstantiator instantiator = mock(AccessControllerInstantiator.class);
    when(instantiator.get()).thenReturn(spi);
    InternalAccessEnforcer internalEnforcer = new InternalAccessEnforcer(
        cConf, tokenManager, accessTokenCodec);
    DefaultAccessEnforcer enforcer = new DefaultAccessEnforcer(
        cConf, instantiator, internalEnforcer, resolver, metricsService);

    // Direct EXTERNAL_USER is allowed without invoking the disabled external RBAC SPI.
    Credential aliceCred = cipherService.wrapExternalCredential("alice", "alice-bearer");
    Principal alice = new Principal("alice", Principal.PrincipalType.USER, aliceCred);
    enforcer.enforce(new NamespaceId("ns1"), alice, StandardPermission.GET);
    Assert.assertEquals(Collections.singleton(new NamespaceId("ns1")),
        enforcer.isVisible(Collections.singleton(new NamespaceId("ns1")), alice));

    // RUNTIME token is STILL isolated to its bound namespace.
    ProgramRunId boundRun = new ProgramRunId(
        new ApplicationId("ns1", "app1", "1.0"), ProgramType.SPARK, "spark1",
        RunIds.generate().getId());
    String rtToken = signTokenWithGroups(claimsCodec.encodeRuntimeUsername(boundRun),
        IdentifierType.RUNTIME, Collections.emptyList());
    Principal rtPrincipal = new Principal("runtime", Principal.PrincipalType.USER,
        new Credential(rtToken, Credential.CredentialType.INTERNAL));
    enforcer.enforce(new NamespaceId("ns1").app("app1"), rtPrincipal, StandardPermission.GET);
    assertUnauthorized(() -> enforcer.enforce(
        new NamespaceId("ns2").app("victim"), rtPrincipal, StandardPermission.GET));

    // TASK_DELEGATION is STILL restricted to read-only within its bound namespace.
    String tdToken = signTokenWithGroups("task-delegation", IdentifierType.TASK_DELEGATION,
        claimsCodec.encodeTaskDelegationClaims("task-1", "ns1", "alice", null));
    Principal tdPrincipal = new Principal("task-delegation", Principal.PrincipalType.USER,
        new Credential(tdToken, Credential.CredentialType.INTERNAL));
    enforcer.enforce(new NamespaceId("ns1"), tdPrincipal, StandardPermission.GET);
    assertUnauthorized(() -> enforcer.enforce(
        new NamespaceId("ns2"), tdPrincipal, StandardPermission.GET));
    assertUnauthorized(() -> enforcer.enforce(
        new NamespaceId("ns1"), tdPrincipal, StandardPermission.DELETE));

    // TASK_WORKER is STILL rejected unconditionally.
    String twToken = signTokenWithGroups("task-worker", IdentifierType.TASK_WORKER,
        claimsCodec.encodeWorkerRoleClaims("pod-1", "ns1"));
    Principal twPrincipal = new Principal("task-worker", Principal.PrincipalType.USER,
        new Credential(twToken, Credential.CredentialType.INTERNAL));
    assertUnauthorized(() -> enforcer.enforce(
        new NamespaceId("ns1"), twPrincipal, StandardPermission.GET));
  }

  /**
   * Verifies that {@link DefaultAccessEnforcer} enforces worker-delegated {@code boundNamespace}
   * containment for {@code EXTERNAL_USER} calls whose {@code w1:} envelope was unwrapped at the
   * HTTP edge (preserving {@code boundNamespace} via matching {@link VerifiedCaller}), while not
   * leaking channel caller scope onto mismatched body subjects.
   */
  @Test
  public void testDefaultAccessEnforcerWorkerDelegatedExternalUserBoundNamespace()
      throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.setBoolean(Constants.Security.Authorization.ENABLED, false);

    AccessControllerInstantiator instantiator = mock(AccessControllerInstantiator.class);
    when(instantiator.get()).thenReturn(mock(AccessControllerSpi.class));
    InternalAccessEnforcer internalEnforcer = new InternalAccessEnforcer(
        cConf, tokenManager, accessTokenCodec);
    DefaultAccessEnforcer enforcer = new DefaultAccessEnforcer(
        cConf, instantiator, internalEnforcer, resolver, metricsService);

    AtomicReference<VerifiedCaller> activeCaller = new AtomicReference<>();
    enforcer.setCallerIdentityAccessor(() -> Optional.ofNullable(activeCaller.get()));

    Credential aliceCred = cipherService.wrapExternalCredential("alice", "alice-bearer");
    Principal alice = new Principal("alice", Principal.PrincipalType.USER, aliceCred);
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
        .setCredential(aliceCred)
        .setDelegatedViaWorker(WorkerScope.TASK_WORKER)
        .setBoundNamespace("ns1")
        .build());

    // Allowed: bound namespace (read/write), shared system artifact read, InstanceId.SELF read.
    enforcer.enforce(new NamespaceId("ns1").app("app1"), alice, StandardPermission.UPDATE);
    enforcer.enforce(NamespaceId.SYSTEM.artifact("sys-art", "1.0"), alice, StandardPermission.GET);
    enforcer.enforce(InstanceId.SELF, alice, StandardPermission.GET);
    enforcer.enforceOnParent(EntityType.ARTIFACT, NamespaceId.SYSTEM, alice,
        StandardPermission.LIST);

    // Denied: cross-namespace, system mutations, system secure keys, and parent checks on ns2.
    assertUnauthorized(() -> enforcer.enforce(
        new NamespaceId("ns2").app("victim"), alice, StandardPermission.GET));
    assertUnauthorized(() -> enforcer.enforce(
        NamespaceId.SYSTEM.artifact("sys-art", "1.0"), alice, StandardPermission.UPDATE));
    assertUnauthorized(() -> enforcer.enforce(
        NamespaceId.SYSTEM.secureKey("secret"), alice, StandardPermission.GET));
    assertUnauthorized(() -> enforcer.enforceOnParent(
        EntityType.APPLICATION, new NamespaceId("ns2"), alice, StandardPermission.LIST));

    // isVisible filters out ns2 and system secure keys while keeping ns1 and system artifacts.
    EntityId ns1App = new NamespaceId("ns1").app("app1");
    EntityId ns2App = new NamespaceId("ns2").app("victim");
    EntityId sysArtifact = NamespaceId.SYSTEM.artifact("sys-art", "1.0");
    EntityId sysKey = NamespaceId.SYSTEM.secureKey("secret");
    Set<? extends EntityId> visible = enforcer.isVisible(
        new HashSet<>(Arrays.asList(ns1App, ns2App, sysArtifact, sysKey)), alice);
    Assert.assertEquals(new HashSet<>(Arrays.asList(ns1App, sysArtifact)), visible);

    // Mismatched channel caller credential does NOT leak worker boundNamespace onto another subject.
    Credential otherCred = cipherService.wrapExternalCredential("bob", "bob-bearer");
    Principal bob = new Principal("bob", Principal.PrincipalType.USER, otherCred);
    enforcer.enforce(new NamespaceId("ns2").app("bob-app"), bob, StandardPermission.GET);
  }

  /**
   * Verifies that {@link DefaultAccessEnforcer} and {@link TrustTierAccessPolicy} permit
   * {@link StandardPermission#GET} on the non-secret system dataprep directive config entity
   * ({@code system_app_entity:system.dataprep.config.directives}) for {@code RUNTIME},
   * {@code TASK_DELEGATION}, and worker-delegated {@code EXTERNAL_USER} callers (while still
   * delegating worker-wrapped {@code EXTERNAL_USER} checks to external RBAC), and deny mutations,
   * {@code LIST}, other {@code system}-namespace {@code SYSTEM_APP_ENTITY} instances, and
   * direct worker role tokens.
   */
  @Test
  public void testSystemDataprepDirectivesConfigAccessAcrossTrustTiers() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.setBoolean(Constants.Security.Authorization.ENABLED, true);

    AccessControllerSpi spi = mock(AccessControllerSpi.class);
    when(spi.enforce(any(EntityId.class), any(Principal.class), any(Set.class)))
        .thenReturn(new AuthorizationResponse.Builder()
            .setAuthorized(AuthorizationResponse.AuthorizationStatus.AUTHORIZED)
            .setAuditLogContext(AuditLogContext.Builder.defaultNotRequired())
            .build());
    AccessControllerInstantiator instantiator = mock(AccessControllerInstantiator.class);
    when(instantiator.get()).thenReturn(spi);
    InternalAccessEnforcer internalEnforcer = new InternalAccessEnforcer(
        cConf, tokenManager, accessTokenCodec);
    DefaultAccessEnforcer enforcer = new DefaultAccessEnforcer(
        cConf, instantiator, internalEnforcer, resolver, metricsService);

    AtomicReference<VerifiedCaller> activeCaller = new AtomicReference<>();
    enforcer.setCallerIdentityAccessor(() -> Optional.ofNullable(activeCaller.get()));

    SystemAppEntityId dataprepConfig = new SystemAppEntityId(
        NamespaceId.SYSTEM.getNamespace(), "dataprep", "config", "directives");
    SystemAppEntityId otherDataprepEntity = new SystemAppEntityId(
        NamespaceId.SYSTEM.getNamespace(), "dataprep", "workspace", "ws-1");
    SystemAppEntityId otherDataprepConfig = new SystemAppEntityId(
        NamespaceId.SYSTEM.getNamespace(), "dataprep", "config", "other");
    SystemAppEntityId otherSystemAppConfig = new SystemAppEntityId(
        NamespaceId.SYSTEM.getNamespace(), "otherapp", "config", "directives");
    ConnectionEntityId systemConn = new ConnectionEntityId(
        NamespaceId.SYSTEM.getNamespace(), "conn-1");

    // 1. RUNTIME caller: strictly GET on system.dataprep.config.directives allowed; LIST/USE/
    // mutations, parent LIST, and other system SYSTEM_APP_ENTITY instances denied.
    ProgramRunId boundRun = new ProgramRunId(
        new ApplicationId("ns1", "app1", "1.0"), ProgramType.SPARK, "spark1",
        RunIds.generate().getId());
    String rtToken = signTokenWithGroups(claimsCodec.encodeRuntimeUsername(boundRun),
        IdentifierType.RUNTIME, Collections.emptyList());
    Principal rtPrincipal = new Principal("runtime", Principal.PrincipalType.USER,
        new Credential(rtToken, Credential.CredentialType.INTERNAL));

    enforcer.enforce(dataprepConfig, rtPrincipal, StandardPermission.GET);
    Assert.assertEquals(Collections.singleton(dataprepConfig), enforcer.isVisible(
        new HashSet<>(Arrays.asList(dataprepConfig, otherDataprepEntity, otherDataprepConfig,
            otherSystemAppConfig, systemConn)), rtPrincipal));
    assertUnauthorized(() -> enforcer.enforce(dataprepConfig, rtPrincipal,
        StandardPermission.LIST));
    assertUnauthorized(() -> enforcer.enforce(dataprepConfig, rtPrincipal,
        StandardPermission.USE));
    assertUnauthorized(() -> enforcer.enforce(dataprepConfig, rtPrincipal,
        StandardPermission.UPDATE));
    assertUnauthorized(() -> enforcer.enforce(dataprepConfig, rtPrincipal,
        StandardPermission.DELETE));
    assertUnauthorized(() -> enforcer.enforce(otherDataprepEntity, rtPrincipal,
        StandardPermission.GET));
    assertUnauthorized(() -> enforcer.enforce(otherDataprepConfig, rtPrincipal,
        StandardPermission.GET));
    assertUnauthorized(() -> enforcer.enforce(otherSystemAppConfig, rtPrincipal,
        StandardPermission.GET));
    assertUnauthorized(() -> enforcer.enforce(systemConn, rtPrincipal, StandardPermission.GET));
    assertUnauthorized(() -> enforcer.enforceOnParent(
        EntityType.SYSTEM_APP_ENTITY, NamespaceId.SYSTEM, rtPrincipal, StandardPermission.LIST));

    // 2. TASK_DELEGATION caller: strictly GET on system.dataprep.config.directives allowed;
    // LIST/USE/mutations and other system SYSTEM_APP_ENTITY instances denied.
    String tdToken = signTokenWithGroups("task-delegation", IdentifierType.TASK_DELEGATION,
        claimsCodec.encodeTaskDelegationClaims("task-cfg", "ns1", "alice", null));
    Principal tdPrincipal = new Principal("task-delegation", Principal.PrincipalType.USER,
        new Credential(tdToken, Credential.CredentialType.INTERNAL));

    enforcer.enforce(dataprepConfig, tdPrincipal, StandardPermission.GET);
    assertUnauthorized(() -> enforcer.enforce(dataprepConfig, tdPrincipal,
        StandardPermission.LIST));
    assertUnauthorized(() -> enforcer.enforce(dataprepConfig, tdPrincipal,
        StandardPermission.USE));
    assertUnauthorized(() -> enforcer.enforce(dataprepConfig, tdPrincipal,
        StandardPermission.UPDATE));
    assertUnauthorized(() -> enforcer.enforce(otherDataprepEntity, tdPrincipal,
        StandardPermission.GET));
    assertUnauthorized(() -> enforcer.enforce(otherDataprepConfig, tdPrincipal,
        StandardPermission.GET));
    assertUnauthorized(() -> enforcer.enforce(systemConn, tdPrincipal, StandardPermission.GET));
    assertUnauthorized(() -> enforcer.enforceOnParent(
        EntityType.SYSTEM_APP_ENTITY, NamespaceId.SYSTEM, tdPrincipal, StandardPermission.LIST));

    // 3. Worker-delegated EXTERNAL_USER (PREVIEW_RUNNER and TASK_WORKER): passes local tier
    // containment strictly for GET on system.dataprep.config.directives and delegates to external
    // RBAC; rejects mutations, LIST, and other system SYSTEM_APP_ENTITY instances locally.
    Credential aliceCred = cipherService.wrapExternalCredential("alice", "alice-bearer");
    Principal alice = new Principal("alice", Principal.PrincipalType.USER, aliceCred);
    for (WorkerScope scope : Arrays.asList(WorkerScope.PREVIEW_RUNNER, WorkerScope.TASK_WORKER)) {
      activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
          .setCredential(aliceCred)
          .setDelegatedViaWorker(scope)
          .setBoundNamespace("ns1")
          .build());
      enforcer.enforce(dataprepConfig, alice, StandardPermission.GET);
      assertUnauthorized(() -> enforcer.enforce(dataprepConfig, alice, StandardPermission.LIST));
      assertUnauthorized(() -> enforcer.enforce(dataprepConfig, alice, StandardPermission.UPDATE));
      assertUnauthorized(() -> enforcer.enforce(dataprepConfig, alice, StandardPermission.DELETE));
      assertUnauthorized(() -> enforcer.enforce(otherDataprepEntity, alice,
          StandardPermission.GET));
      assertUnauthorized(() -> enforcer.enforce(otherDataprepConfig, alice,
          StandardPermission.GET));
      assertUnauthorized(() -> enforcer.enforce(otherSystemAppConfig, alice,
          StandardPermission.GET));
      assertUnauthorized(() -> enforcer.enforce(systemConn, alice, StandardPermission.GET));
      assertUnauthorized(() -> enforcer.enforceOnParent(
          EntityType.SYSTEM_APP_ENTITY, NamespaceId.SYSTEM, alice, StandardPermission.LIST));
    }
    // External RBAC SPI was invoked exactly twice (once for PREVIEW_RUNNER, once for TASK_WORKER)
    // and never for denied local-policy checks.
    verify(spi, times(2)).enforce(
        eq(dataprepConfig), any(Principal.class), eq(Collections.singleton(StandardPermission.GET)));
    activeCaller.set(null);

    // 4. Direct TASK_WORKER and PREVIEW_RUNNER role tokens remain unconditionally denied.
    String twToken = signTokenWithGroups("task-worker", IdentifierType.TASK_WORKER,
        claimsCodec.encodeWorkerRoleClaims("pod-1", "ns1"));
    Principal twPrincipal = new Principal("task-worker", Principal.PrincipalType.USER,
        new Credential(twToken, Credential.CredentialType.INTERNAL));
    assertUnauthorized(() -> enforcer.enforce(dataprepConfig, twPrincipal, StandardPermission.GET));

    String prToken = signTokenWithGroups("preview-runner", IdentifierType.PREVIEW_RUNNER,
        claimsCodec.encodeWorkerRoleClaims("pod-2", "ns1"));
    Principal prPrincipal = new Principal("preview-runner", Principal.PrincipalType.USER,
        new Credential(prToken, Credential.CredentialType.INTERNAL));
    assertUnauthorized(() -> enforcer.enforce(dataprepConfig, prPrincipal, StandardPermission.GET));
  }

  /**
   * Verifies that worker-delegated {@code EXTERNAL_USER} callers may delegate strictly
   * {@link StandardPermission#GET} on {@code system.oauthrefreshtoken-<provider>-<credential>}
   * secure keys to external RBAC (so instance-level users keep working while namespace-only users
   * are rejected by RBAC), while mutations, {@code LIST}, malformed names, and other
   * {@code system} secure keys stay denied locally.
   */
  @Test
  public void testWorkerDelegatedSystemOAuthRefreshTokenKeyAccess() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.setBoolean(Constants.Security.Authorization.ENABLED, true);

    EntityId oauthKey = NamespaceId.SYSTEM.secureKey("oauthrefreshtoken-github-cred-1");
    EntityId oauthClientCreds = NamespaceId.SYSTEM.secureKey("oauthclientcreds-github");
    EntityId oauthAccessToken = NamespaceId.SYSTEM.secureKey("oauthaccesstoken-github-cred-1");
    EntityId otherSystemKey = NamespaceId.SYSTEM.secureKey("other-secret");
    EntityId prefixOnlyKey = NamespaceId.SYSTEM.secureKey("oauthrefreshtoken-");
    EntityId missingCredKey = NamespaceId.SYSTEM.secureKey("oauthrefreshtoken-github");
    EntityId trailingDashKey = NamespaceId.SYSTEM.secureKey("oauthrefreshtoken-github-");
    EntityId leadingDashKey = NamespaceId.SYSTEM.secureKey("oauthrefreshtoken--cred-1");

    AccessControllerSpi spi = mock(AccessControllerSpi.class);
    when(spi.enforce(any(EntityId.class), any(Principal.class), any(Set.class)))
        .thenAnswer(invocation -> {
          EntityId entity = invocation.getArgument(0);
          Principal p = invocation.getArgument(1);
          Set<Permission> perms = invocation.getArgument(2);
          if (!"admin".equals(p.getName())) {
            throw new UnauthorizedException(p, perms, entity);
          }
          return new AuthorizationResponse.Builder()
              .setAuthorized(AuthorizationResponse.AuthorizationStatus.AUTHORIZED)
              .setAuditLogContext(AuditLogContext.Builder.defaultNotRequired())
              .build();
        });
    AccessControllerInstantiator instantiator = mock(AccessControllerInstantiator.class);
    when(instantiator.get()).thenReturn(spi);
    InternalAccessEnforcer internalEnforcer = new InternalAccessEnforcer(
        cConf, tokenManager, accessTokenCodec);
    DefaultAccessEnforcer enforcer = new DefaultAccessEnforcer(
        cConf, instantiator, internalEnforcer, resolver, metricsService);

    AtomicReference<VerifiedCaller> activeCaller = new AtomicReference<>();
    enforcer.setCallerIdentityAccessor(() -> Optional.ofNullable(activeCaller.get()));

    Credential adminCred = cipherService.wrapExternalCredential("admin", "admin-bearer");
    Principal admin = new Principal("admin", Principal.PrincipalType.USER, adminCred);
    Credential aliceCred = cipherService.wrapExternalCredential("alice", "alice-bearer");
    Principal alice = new Principal("alice", Principal.PrincipalType.USER, aliceCred);

    for (WorkerScope scope : Arrays.asList(WorkerScope.PREVIEW_RUNNER, WorkerScope.TASK_WORKER)) {
      activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "admin")
          .setCredential(adminCred)
          .setDelegatedViaWorker(scope)
          .setBoundNamespace("ns1")
          .build());
      enforcer.enforce(oauthKey, admin, StandardPermission.GET);
      assertUnauthorized(() -> enforcer.enforce(oauthKey, admin, StandardPermission.LIST));
      assertUnauthorized(() -> enforcer.enforce(oauthKey, admin, StandardPermission.UPDATE));
      assertUnauthorized(() -> enforcer.enforce(oauthKey, admin, StandardPermission.DELETE));
      assertUnauthorized(() -> enforcer.enforce(oauthClientCreds, admin, StandardPermission.GET));
      assertUnauthorized(() -> enforcer.enforce(oauthAccessToken, admin, StandardPermission.GET));
      assertUnauthorized(() -> enforcer.enforce(otherSystemKey, admin, StandardPermission.GET));
      assertUnauthorized(() -> enforcer.enforce(prefixOnlyKey, admin, StandardPermission.GET));
      assertUnauthorized(() -> enforcer.enforce(missingCredKey, admin, StandardPermission.GET));
      assertUnauthorized(() -> enforcer.enforce(trailingDashKey, admin, StandardPermission.GET));
      assertUnauthorized(() -> enforcer.enforce(leadingDashKey, admin, StandardPermission.GET));
      assertUnauthorized(() -> enforcer.enforceOnParent(
          EntityType.SECUREKEY, NamespaceId.SYSTEM, admin, StandardPermission.LIST));

      activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
          .setCredential(aliceCred)
          .setDelegatedViaWorker(scope)
          .setBoundNamespace("ns1")
          .build());
      assertUnauthorized(() -> enforcer.enforce(oauthKey, alice, StandardPermission.GET));
    }
    // External RBAC SPI is consulted only for GET on the valid oauthrefreshtoken key (4 calls:
    // admin + alice across PREVIEW_RUNNER and TASK_WORKER), never for rejected local checks.
    verify(spi, times(4)).enforce(
        eq(oauthKey), any(Principal.class), eq(Collections.singleton(StandardPermission.GET)));
    verify(spi, times(4)).enforce(any(EntityId.class), any(Principal.class), any(Set.class));
    activeCaller.set(null);
  }

  /**
   * Verifies that the Guice-injected 3-arg constructor of {@link RemoteAccessEnforcer} uses the
   * injected {@code serviceInternalAuthenticator} and configures caching identically.
   */
  @Test
  public void testRemoteAccessEnforcerInjectedConstructorUsesServiceAuthenticator()
      throws Exception {
    AtomicInteger enforceCalls = new AtomicInteger();
    AtomicInteger visibleCalls = new AtomicInteger();
    AtomicInteger authHeaderApplied = new AtomicInteger();
    NettyHttpService server = NettyHttpService.builder("mock-appfabric-injected")
        .setHost(InetAddress.getLoopbackAddress().getHostAddress())
        .setHttpHandlers(new AllowAllCountingPrivilegesHandler(enforceCalls, visibleCalls))
        .build();
    server.start();
    InMemoryDiscoveryService discovery = new InMemoryDiscoveryService();
    Cancellable registration = discovery.register(
        URIScheme.createDiscoverable(Constants.Service.APP_FABRIC_HTTP, server));
    try {
      CConfiguration cConf = CConfiguration.create();
      cConf.setBoolean(Constants.Security.ENABLED, true);
      cConf.setBoolean(Constants.Security.Authorization.ENABLED, true);
      cConf.setInt(Constants.Security.Authorization.CACHE_MAX_ENTRIES, 100);
      cConf.setInt(Constants.Security.Authorization.CACHE_TTL_SECS, 300);

      InternalAuthenticator recordingAuth = setHeader -> {
        authHeaderApplied.incrementAndGet();
        setHeader.accept(Constants.Security.Headers.USER_ID, "cdap");
        setHeader.accept(Constants.Security.Headers.RUNTIME_TOKEN,
            "CDAP-Internal-Token test-service-token");
      };
      RemoteClientFactory factory = new RemoteClientFactory(
          discovery, new NoOpInternalAuthenticator(), new NoOpRemoteAuthenticator());
      RemoteAccessEnforcer enforcer = new RemoteAccessEnforcer(cConf, factory, recordingAuth);

      Principal externalAlice = new Principal("alice", Principal.PrincipalType.USER, null,
          new Credential("external-bearer-token", Credential.CredentialType.EXTERNAL));
      enforcer.enforce(new NamespaceId("ns1"), externalAlice, StandardPermission.GET);
      enforcer.enforce(new NamespaceId("ns1"), externalAlice, StandardPermission.GET);

      Assert.assertEquals("Second identical call must hit cache", 1, enforceCalls.get());
      Assert.assertEquals("Injected service authenticator must sign the outbound HTTP call",
          1, authHeaderApplied.get());
    } finally {
      registration.cancel();
      server.stop();
    }
  }

  /**
   * Verifies {@link SystemInternalTokenIssuer} and the Guice-bound
   * {@code SYSTEM_INTERNAL_AUTHENTICATOR} mint verifiable {@code SYSTEM} credentials and reject
   * non-positive TTLs.
   */
  @Test
  public void testSystemInternalTokenIssuerAndAuthenticator() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);

    Injector injector = Guice.createInjector(
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(CConfiguration.class).toInstance(cConf);
            bind(SConfiguration.class).toInstance(SConfiguration.create());
            bind(TokenManager.class).toInstance(tokenManager);
            bind(new TypeLiteral<Codec<AccessToken>>() { }).toInstance(accessTokenCodec);
          }
        },
        new AuthenticationContextModules().getMasterModule()
    );

    SystemInternalTokenIssuer issuer = injector.getInstance(SystemInternalTokenIssuer.class);
    Principal systemPrincipal = issuer.mintSystemPrincipal(60_000L);
    Assert.assertNotNull(systemPrincipal.getFullCredential());
    Assert.assertEquals(Credential.CredentialType.INTERNAL,
        systemPrincipal.getFullCredential().getType());
    Assert.assertEquals(CallerTrustTier.SYSTEM,
        resolver.resolve(systemPrincipal).getVerifiedCaller().getTrustTier());

    try {
      issuer.mintSystemPrincipal(0L);
      Assert.fail("Expected IllegalArgumentException for non-positive TTL");
    } catch (IllegalArgumentException expected) {
      // expected
    }

    InternalAuthenticator sysAuth = injector.getInstance(Key.get(InternalAuthenticator.class,
        Names.named(Constants.Security.Authentication.SYSTEM_INTERNAL_AUTHENTICATOR)));
    Map<String, String> headers = new LinkedHashMap<>();
    sysAuth.applyInternalAuthenticationHeaders(headers::put);
    Assert.assertEquals(systemPrincipal.getName(),
        headers.get(Constants.Security.Headers.USER_ID));
    String authHeader = headers.get(Constants.Security.Headers.RUNTIME_TOKEN);
    Assert.assertNotNull(authHeader);
    Assert.assertTrue("Expected CDAP-Internal-Token prefix",
        authHeader.startsWith(Credential.CredentialType.INTERNAL.getQualifiedName() + " "));
  }

  @Test
  public void testRemoteAccessEnforcerEnforcesTrustTiersWhenRbacDisabledAndWorkerBoundNs()
      throws Exception {
    AtomicInteger enforceCalls = new AtomicInteger();
    AtomicInteger visibleCalls = new AtomicInteger();
    AllowAllCountingPrivilegesHandler mockHandler =
        new AllowAllCountingPrivilegesHandler(enforceCalls, visibleCalls);
    NettyHttpService server = NettyHttpService.builder("mock-appfabric-tiers")
        .setHost(InetAddress.getLoopbackAddress().getHostAddress())
        .setHttpHandlers(mockHandler)
        .build();
    server.start();
    try {
      InMemoryDiscoveryService discovery = new InMemoryDiscoveryService();
      discovery.register(new Discoverable(Constants.Service.APP_FABRIC_HTTP,
          server.getBindAddress()));
      RemoteClientFactory clientFactory = new RemoteClientFactory(discovery,
          new NoOpInternalAuthenticator());

      // Case 1: security.authorization.enabled=false, security.internal.auth.enabled=true.
      // RemoteAccessEnforcer must STILL enforce non-external trust tiers locally (e.g., RUNTIME
      // OAuth secure-key claims) without issuing remote /v1/execute/* calls.
      CConfiguration rbacOffConf = CConfiguration.create();
      rbacOffConf.setBoolean(Constants.Security.ENABLED, true);
      rbacOffConf.setBoolean(Constants.Security.Authorization.ENABLED, false);
      rbacOffConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);

      AtomicReference<VerifiedCaller> activeCaller = new AtomicReference<>();
      CallerIdentityAccessor accessor = new CallerIdentityAccessor() {
        @Override
        public Optional<VerifiedCaller> getVerifiedCaller() {
          return Optional.ofNullable(activeCaller.get());
        }

        @Override
        public boolean isRequestThread() {
          return true;
        }
      };

      RemoteAccessEnforcer rbacOffEnforcer = new RemoteAccessEnforcer(rbacOffConf, clientFactory);
      rbacOffEnforcer.setCallerIdentityAccessor(accessor);

      ProgramRunId runId = new NamespaceId("ns1").app("pipe").workflow("wf").run("run-1");
      Credential rtCred = new Credential("rt-tok", Credential.CredentialType.INTERNAL);
      Principal rtPrincipal = new Principal(Constants.Security.Authentication.RUNTIME_IDENTITY,
          Principal.PrincipalType.USER, null, rtCred);
      activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.RUNTIME,
          Constants.Security.Authentication.RUNTIME_IDENTITY)
          .setCredential(rtCred)
          .setBoundRunId(runId)
          .setAllowedOAuthCredential("github/cred-1")
          .build());

      // Matching OAuth key is allowed locally; non-matching OAuth key is denied locally (zero RPC).
      rbacOffEnforcer.enforce(NamespaceId.SYSTEM.secureKey("oauthrefreshtoken-github-cred-1"),
          rtPrincipal, Collections.singleton(StandardPermission.GET));
      assertUnauthorized(() -> rbacOffEnforcer.enforce(
          NamespaceId.SYSTEM.secureKey("oauthrefreshtoken-github-other"),
          rtPrincipal, Collections.singleton(StandardPermission.GET)));
      assertUnauthorized(() -> rbacOffEnforcer.enforce(
          new NamespaceId("ns2").dataset("d1"),
          rtPrincipal, Collections.singleton(StandardPermission.GET)));
      Assert.assertEquals(0, enforceCalls.get());

      // Case 2: security.authorization.enabled=true with worker-delegated EXTERNAL_USER bound to
      // ns1. Cross-namespace entities must be rejected locally BEFORE remote RPC or caching.
      CConfiguration rbacOnConf = CConfiguration.create();
      rbacOnConf.setBoolean(Constants.Security.ENABLED, true);
      rbacOnConf.setBoolean(Constants.Security.Authorization.ENABLED, true);
      rbacOnConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);

      RemoteAccessEnforcer rbacOnEnforcer = new RemoteAccessEnforcer(rbacOnConf, clientFactory);
      rbacOnEnforcer.setCallerIdentityAccessor(accessor);
      rbacOnEnforcer.setCredentialCipherService(cipherService);

      Credential aliceEnc = cipherService.wrapExternalCredential("alice", "alice-bearer-token");
      Principal alicePrincipal = new Principal("alice", Principal.PrincipalType.USER, null,
          aliceEnc);
      activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
          .setCredential(aliceEnc)
          .setDelegatedViaWorker(WorkerScope.TASK_WORKER)
          .setBoundNamespace("ns1")
          .build());

      // Same-namespace check reaches remote privileges handler and succeeds.
      rbacOnEnforcer.enforce(new NamespaceId("ns1").dataset("ds1"), alicePrincipal,
          Collections.singleton(StandardPermission.GET));
      Assert.assertEquals(1, enforceCalls.get());

      // Cross-namespace enforce and enforceOnParent fail closed locally without hitting remote.
      assertUnauthorized(() -> rbacOnEnforcer.enforce(new NamespaceId("ns2").dataset("ds2"),
          alicePrincipal, Collections.singleton(StandardPermission.GET)));
      assertUnauthorized(() -> rbacOnEnforcer.enforceOnParent(EntityType.DATASET,
          new NamespaceId("ns2"), alicePrincipal, StandardPermission.LIST));
      Assert.assertEquals(1, enforceCalls.get());

      // Cross-namespace isVisible filters out ns2 locally without hitting remote.
      Set<? extends EntityId> visible = rbacOnEnforcer.isVisible(
          Collections.singleton(new NamespaceId("ns2").dataset("ds2")), alicePrincipal);
      Assert.assertTrue(visible.isEmpty());
      Assert.assertEquals(0, visibleCalls.get());
    } finally {
      server.stop();
    }
  }

  private static String signTokenWithGroups(String username, IdentifierType type,
      List<String> groups) throws IOException {
    long now = System.currentTimeMillis();
    UserIdentity identity = new UserIdentity(username, type, groups, now, now + 60_000L);
    AccessToken token = tokenManager.signIdentifier(identity);
    return Base64.getEncoder().encodeToString(accessTokenCodec.encode(token));
  }

  private static void assertUnauthorized(ThrowingRunnable action) throws Exception {
    try {
      action.run();
      Assert.fail("Expected UnauthorizedException");
    } catch (UnauthorizedException expected) {
      // expected
    }
  }

  private interface ThrowingRunnable {
    void run() throws Exception;
  }

  /**
   * Minimal HTTP handler emulating {@code /v1/execute/enforce} and {@code /v1/execute/isVisible}:
   * allows {@code INTERNAL} credentials and rejects {@code EXTERNAL} credentials with 403.
   */
  @Path("/v1/execute")
  public static final class MockPrivilegesHandler extends AbstractHttpHandler {

    private final AtomicInteger calls;

    MockPrivilegesHandler(AtomicInteger calls) {
      this.calls = calls;
    }

    @POST
    @Path("/enforce")
    public void enforce(FullHttpRequest request, HttpResponder responder) {
      calls.incrementAndGet();
      String body = request.content().toString(StandardCharsets.UTF_8);
      if (body.contains("\"INTERNAL\"")) {
        responder.sendString(HttpResponseStatus.OK, "[]");
      } else {
        responder.sendString(HttpResponseStatus.FORBIDDEN, "Forbidden");
      }
    }

    @POST
    @Path("/isVisible")
    public void isVisible(FullHttpRequest request, HttpResponder responder) {
      String body = request.content().toString(StandardCharsets.UTF_8);
      if (body.contains("\"errorNs\"")) {
        responder.sendString(HttpResponseStatus.BAD_REQUEST, "<html>Bad Request</html>");
        return;
      }
      // Return empty map (missing entity) to verify RemoteAccessEnforcer.loadVisibility null safety
      responder.sendString(HttpResponseStatus.OK, "{}");
    }
  }

  /**
   * Counting handler that authorizes all {@code /v1/execute/enforce} and
   * {@code /v1/execute/isVisible} calls so tests can observe exact cache hits and misses.
   */
  @Path("/v1/execute")
  public static final class AllowAllCountingPrivilegesHandler extends AbstractHttpHandler {

    private final AtomicInteger enforceCalls;
    private final AtomicInteger visibleCalls;

    AllowAllCountingPrivilegesHandler(AtomicInteger enforceCalls, AtomicInteger visibleCalls) {
      this.enforceCalls = enforceCalls;
      this.visibleCalls = visibleCalls;
    }

    @POST
    @Path("/enforce")
    public void enforce(FullHttpRequest request, HttpResponder responder) {
      enforceCalls.incrementAndGet();
      responder.sendString(HttpResponseStatus.OK, "[]");
    }

    @POST
    @Path("/isVisible")
    public void isVisible(FullHttpRequest request, HttpResponder responder) {
      visibleCalls.incrementAndGet();
      responder.sendString(HttpResponseStatus.OK, "{}");
    }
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
}
