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

package io.cdap.cdap.internal.namespace.credential;

import static org.mockito.Matchers.any;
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
import io.cdap.cdap.api.auditlogging.AuditLogWriter;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.api.metrics.MetricsContext;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.encryption.AeadCipher;
import io.cdap.cdap.common.encryption.AeadCredentialCipherService;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.http.CommonNettyHttpServiceFactory;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.namespace.NamespaceAdmin;
import io.cdap.cdap.common.security.auth.CallerIdentityAccessor;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.ChannelAuthenticationMode;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.internal.credential.CredentialIdentityManager;
import io.cdap.cdap.internal.credential.CredentialProfileManager;
import io.cdap.cdap.internal.credential.CredentialProviderLoader;
import io.cdap.cdap.internal.credential.DefaultCredentialProviderService;
import io.cdap.cdap.proto.NamespaceMeta;
import io.cdap.cdap.proto.credential.CredentialIdentity;
import io.cdap.cdap.proto.credential.CredentialProfile;
import io.cdap.cdap.proto.credential.CredentialProvider;
import io.cdap.cdap.proto.credential.ProvisionedCredential;
import io.cdap.cdap.proto.id.CredentialIdentityId;
import io.cdap.cdap.proto.id.CredentialProfileId;
import io.cdap.cdap.proto.id.EntityId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.NamespacePermission;
import io.cdap.cdap.proto.security.Permission;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.auth.context.AuthenticationContextModules;
import io.cdap.cdap.security.authorization.AccessControllerInstantiator;
import io.cdap.cdap.security.authorization.AuthorizationEnforcementModule;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.guice.HttpServerSecurityModule;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.authorization.AccessControllerSpi;
import io.cdap.cdap.security.spi.authorization.AuditLogContext;
import io.cdap.cdap.security.spi.authorization.AuthorizationResponse;
import io.cdap.cdap.security.spi.encryption.CipherOperationException;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpRequests;
import io.cdap.common.http.HttpResponse;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.net.InetSocketAddress;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import javax.crypto.Cipher;
import javax.crypto.KeyGenerator;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import javax.ws.rs.GET;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.Assert;
import org.junit.Test;

/**
 * End-to-end security regression tests for {@link DefaultNamespaceCredentialProviderService} wired
 * with the real 3-stage Netty security pipeline ({@code SecurityContextChannelHandler}), real
 * {@code SystemAuthenticationContext} / {@code MasterAuthenticationContext}, real
 * {@code DefaultInternalSystemContextRunner}, real {@code DefaultAccessEnforcer} +
 * {@code InternalAccessEnforcer}, and real {@link DefaultCredentialProviderService}.
 */
public class NamespaceCredentialProviderSecurityTest {

  private static final String PROVIDER_TYPE = "gcp-wi-credential-provider";
  private static final String SCOPES = "https://www.googleapis.com/auth/cloud-platform";

  /**
   * Verifies that on a real authenticated HTTP request thread ({@code isRequestThread() == true})
   * with {@code security.internal.auth.enabled=true}, {@code security.authorization.enabled=true},
   * and Layer-1 AEAD encryption enabled:
   * <ul>
   *   <li>The outer {@code PROVISION_CREDENTIAL} check enforces RBAC for {@code alice} on
   *       {@code ns1} via the external {@link AccessControllerSpi} (receiving the unwrapped
   *       credential), while rejecting unauthorized {@code bob} with 403.</li>
   *   <li>The inner {@code system}-namespace {@link DefaultCredentialProviderService} calls clear
   *       {@code VerifiedCallerContext} and {@code SecurityRequestContext}, causing real
   *       {@code SystemAuthenticationContext} to mint a real HMAC-signed {@code INTERNAL} token
   *       for the OS master user that real {@code DefaultAccessEnforcer} routes through
   *       {@code InternalAccessEnforcer} (even though {@link AccessControllerSpi} denies
   *       {@code alice} on {@code NamespaceId.SYSTEM}).</li>
   *   <li>After {@code provision(...)} returns on the HTTP request thread, both
   *       {@code VerifiedCallerContext} ({@code isRequestThread() == true}) and
   *       {@code SecurityRequestContext} ({@code userId}, {@code userIp}, {@code userCredential})
   *       are restored intact.</li>
   * </ul>
   */
  @Test
  public void testProvisionWithRealSystemAuthAndEnforcerOnHttpRequestThread() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.setBoolean(Constants.Security.Authorization.ENABLED, true);
    cConf.set(Constants.Security.Authentication.MODE, "PROXY");
    cConf.setBoolean(Constants.Security.Authentication.PROXY_REQUIRE_CREDENTIAL, true);
    SConfiguration sConf = SConfiguration.create();
    sConf.set(Constants.Security.Authentication.USER_CREDENTIAL_ENCRYPTION_ENABLED, "true");

    AeadCipher aesGcmCipher = new AesGcmTestCipher();

    List<EntityId> spiCheckedEntities = Collections.synchronizedList(new ArrayList<>());
    List<Principal> spiCheckedPrincipals = Collections.synchronizedList(new ArrayList<>());
    AccessControllerSpi spi = mock(AccessControllerSpi.class);
    when(spi.enforce(any(EntityId.class), any(Principal.class), any(Set.class)))
        .thenAnswer(inv -> {
          EntityId entity = (EntityId) inv.getArguments()[0];
          Principal principal = (Principal) inv.getArguments()[1];
          @SuppressWarnings("unchecked")
          Set<? extends Permission> perms = (Set<? extends Permission>) inv.getArguments()[2];
          spiCheckedEntities.add(entity);
          spiCheckedPrincipals.add(principal);
          boolean authorized = "alice".equals(principal.getName())
              && new NamespaceId("ns1").equals(entity)
              && perms.contains(NamespacePermission.PROVISION_CREDENTIAL);
          AuthorizationResponse.AuthorizationStatus status = authorized
              ? AuthorizationResponse.AuthorizationStatus.AUTHORIZED
              : AuthorizationResponse.AuthorizationStatus.UNAUTHORIZED;
          return new AuthorizationResponse.Builder()
              .setAuthorized(status)
              .setPrincipal(principal.getName())
              .setEntity(entity.toString())
              .setMissingPermissions(authorized
                  ? Collections.emptySet()
                  : Collections.singleton("PROVISION_CREDENTIAL"))
              .setAuditLogContext(AuditLogContext.Builder.defaultNotRequired())
              .build();
        });
    AccessControllerInstantiator instantiator = mock(AccessControllerInstantiator.class);
    when(instantiator.get()).thenReturn(spi);

    NamespaceAdmin namespaceAdmin = mock(NamespaceAdmin.class);
    when(namespaceAdmin.get(new NamespaceId("ns1")))
        .thenReturn(new NamespaceMeta.Builder().setName("ns1").build());

    String identityName = GcpWorkloadIdentityUtil.getWorkloadIdentityName(new NamespaceId("ns1"));
    CredentialIdentityId identityId =
        new CredentialIdentityId(NamespaceId.SYSTEM.getNamespace(), identityName);
    CredentialIdentityManager identityManager = mock(CredentialIdentityManager.class);
    when(identityManager.get(identityId)).thenReturn(Optional.of(new CredentialIdentity(
        NamespaceId.SYSTEM.getNamespace(), GcpWorkloadIdentityUtil.SYSTEM_PROFILE_NAME,
        "ns1-wi", "sa@proj.iam.gserviceaccount.com")));

    CredentialProfileId profileId = new CredentialProfileId(
        NamespaceId.SYSTEM.getNamespace(), GcpWorkloadIdentityUtil.SYSTEM_PROFILE_NAME);
    CredentialProfileManager profileManager = mock(CredentialProfileManager.class);
    when(profileManager.get(profileId)).thenReturn(Optional.of(new CredentialProfile(
        PROVIDER_TYPE, "System WI profile", Collections.emptyMap())));

    AtomicBoolean innerIsRequestThread = new AtomicBoolean(true);
    AtomicReference<String> innerUserId = new AtomicReference<>("unset");
    AtomicReference<Credential> innerCredential = new AtomicReference<>();
    AtomicReference<Principal> innerMintedPrincipal = new AtomicReference<>();
    AtomicReference<AuthenticationContext> authContextHolder = new AtomicReference<>();
    AtomicReference<CallerIdentityAccessor> accessorHolder = new AtomicReference<>();

    io.cdap.cdap.security.spi.credential.CredentialProvider spiProvider =
        mock(io.cdap.cdap.security.spi.credential.CredentialProvider.class);
    when(spiProvider.provision(any(), any(), any(), any())).thenAnswer(inv -> {
      innerIsRequestThread.set(accessorHolder.get().isRequestThread());
      innerUserId.set(SecurityRequestContext.getUserId());
      innerCredential.set(SecurityRequestContext.getUserCredential());
      innerMintedPrincipal.set(authContextHolder.get().getPrincipal());
      return new ProvisionedCredential("gcp-access-token", Instant.now().plusSeconds(3600));
    });
    CredentialProviderLoader providerLoader = mock(CredentialProviderLoader.class);
    when(providerLoader.loadCredentialProviders())
        .thenReturn(Collections.singletonMap(PROVIDER_TYPE, spiProvider));

    MetricsCollectionService metricsService = mock(MetricsCollectionService.class);
    when(metricsService.getContext(any(Map.class))).thenReturn(mock(MetricsContext.class));
    AuditLogWriter auditLogWriter = mock(AuditLogWriter.class);

    Injector injector = Guice.createInjector(
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(CConfiguration.class).toInstance(cConf);
            bind(SConfiguration.class).toInstance(sConf);
            bind(AeadCipher.class)
                .annotatedWith(
                    Names.named(UserCredentialAeadEncryptionModule.USER_CREDENTIAL_ENCRYPTION))
                .toInstance(aesGcmCipher);
            bind(CredentialCipherService.class).to(AeadCredentialCipherService.class);
            bind(MetricsCollectionService.class).toInstance(metricsService);
            bind(AuditLogWriter.class).toInstance(auditLogWriter);
            bind(AccessControllerInstantiator.class).toInstance(instantiator);
            bind(NamespaceAdmin.class).toInstance(namespaceAdmin);
            bind(CredentialIdentityManager.class).toInstance(identityManager);
            bind(CredentialProfileManager.class).toInstance(profileManager);
            bind(CredentialProviderLoader.class).toInstance(providerLoader);
            bind(CredentialProvider.class).to(DefaultCredentialProviderService.class);
            bind(NamespaceCredentialProviderService.class)
                .to(DefaultNamespaceCredentialProviderService.class);
          }
        },
        new IOModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new AuthenticationContextModules().getMasterModule(),
        new AuthorizationEnforcementModule().getInMemoryModules(),
        new HttpServerSecurityModule(HttpServerSecurityModule.Profile.STRICT)
    );

    TokenManager tokenManager = injector.getInstance(TokenManager.class);
    Codec<AccessToken> tokenCodec = injector.getInstance(Key.get(
        new TypeLiteral<Codec<AccessToken>>() {
        }));
    CredentialCipherService cipherService = injector.getInstance(CredentialCipherService.class);
    CallerIdentityAccessor callerIdentityAccessor =
        injector.getInstance(CallerIdentityAccessor.class);
    AuthenticationContext authContext = injector.getInstance(AuthenticationContext.class);
    authContextHolder.set(authContext);
    accessorHolder.set(callerIdentityAccessor);

    NamespaceCredentialProviderService service =
        injector.getInstance(NamespaceCredentialProviderService.class);
    CommonNettyHttpServiceFactory httpServiceFactory =
        injector.getInstance(CommonNettyHttpServiceFactory.class);

    AtomicBoolean beforeIsRequestThread = new AtomicBoolean(false);
    AtomicBoolean afterIsRequestThread = new AtomicBoolean(false);
    AtomicReference<Optional<VerifiedCaller>> afterVerifiedCaller = new AtomicReference<>();
    AtomicReference<String> afterUserId = new AtomicReference<>();
    AtomicReference<String> afterUserIp = new AtomicReference<>();
    AtomicReference<Credential> afterCredential = new AtomicReference<>();

    ProvisionTestHandler handler = new ProvisionTestHandler(
        service, callerIdentityAccessor, beforeIsRequestThread, afterIsRequestThread,
        afterVerifiedCaller, afterUserId, afterUserIp, afterCredential);

    NettyHttpService httpService = httpServiceFactory
        .builder("test-ns-cred-strict", ChannelAuthenticationMode.STRICT)
        .setHost("127.0.0.1")
        .setPort(0)
        .setHttpHandlers(Collections.singleton(handler))
        .build();

    Services.startAndWait(tokenManager);
    httpService.start();
    try {
      InetSocketAddress addr = httpService.getBindAddress();
      URL url = new URL(String.format("http://%s:%d/v3/namespaces/ns1/test-provision",
          addr.getHostString(), addr.getPort()));

      // 1. Authorized caller 'alice' with Layer-1 encrypted EXTERNAL credential succeeds.
      Credential aliceEncrypted =
          cipherService.wrapExternalCredential("alice", "oauth-token-alice");
      HttpResponse aliceResp = HttpRequests.execute(HttpRequest.get(url)
          .addHeader(Constants.Security.Headers.USER_ID, "alice")
          .addHeader(Constants.Security.Headers.USER_IP, "10.1.2.3")
          .addHeader(Constants.Security.Headers.RUNTIME_TOKEN,
              aliceEncrypted.getType().getQualifiedName() + " " + aliceEncrypted.getValue())
          .build());
      Assert.assertEquals(200, aliceResp.getResponseCode());
      Assert.assertEquals("gcp-access-token", aliceResp.getResponseBodyAsString());

      // Verify outer request thread saw isRequestThread()==true both BEFORE and AFTER provision().
      Assert.assertTrue("Outer request must run with isRequestThread()==true before provision()",
          beforeIsRequestThread.get());
      Assert.assertTrue("Outer request must restore isRequestThread()==true after provision()",
          afterIsRequestThread.get());
      Assert.assertTrue("VerifiedCaller must be restored after provision()",
          afterVerifiedCaller.get().isPresent());
      Assert.assertEquals(CallerTrustTier.EXTERNAL_USER,
          afterVerifiedCaller.get().get().getTrustTier());
      Assert.assertEquals("alice", afterVerifiedCaller.get().get().getPrincipalName());
      Assert.assertEquals("alice", afterUserId.get());
      Assert.assertEquals("10.1.2.3", afterUserIp.get());
      Assert.assertNotNull(afterCredential.get());
      Assert.assertEquals(aliceEncrypted.getType(), afterCredential.get().getType());
      Assert.assertEquals(aliceEncrypted.getValue(), afterCredential.get().getValue());

      // Verify inner runAsSystem cleared request thread context and minted a real signed INTERNAL
      // token for the OS master user (which real InternalAccessEnforcer validated).
      Assert.assertFalse("Inner runAsSystem must clear VerifiedCallerContext (isRequestThread)",
          innerIsRequestThread.get());
      Assert.assertNull("Inner runAsSystem must clear SecurityRequestContext.userId",
          innerUserId.get());
      Assert.assertNull("Inner runAsSystem must clear SecurityRequestContext.userCredential",
          innerCredential.get());

      Principal minted = innerMintedPrincipal.get();
      Assert.assertNotNull(minted);
      Assert.assertEquals(UserGroupInformation.getCurrentUser().getShortUserName(),
          minted.getName());
      Assert.assertNotNull(minted.getFullCredential());
      Assert.assertEquals(Credential.CredentialType.INTERNAL,
          minted.getFullCredential().getType());
      AccessToken parsedMinted = tokenCodec.decode(
          Base64.getDecoder().decode(minted.getFullCredential().getValue()));
      tokenManager.validateSecret(parsedMinted);
      Assert.assertEquals(UserIdentity.IdentifierType.INTERNAL,
          parsedMinted.getIdentifier().getIdentifierType());

      // External AccessControllerSpi was invoked ONLY for alice on ns1 (with unwrapped token),
      // NEVER for system-namespace CredentialIdentityId / CredentialProfileId.
      Assert.assertEquals(1, spiCheckedEntities.size());
      Assert.assertEquals(new NamespaceId("ns1"), spiCheckedEntities.get(0));
      Assert.assertEquals("alice", spiCheckedPrincipals.get(0).getName());
      Assert.assertEquals(Credential.CredentialType.EXTERNAL,
          spiCheckedPrincipals.get(0).getFullCredential().getType());
      Assert.assertEquals("oauth-token-alice",
          spiCheckedPrincipals.get(0).getFullCredential().getValue());

      // 2. Unauthorized caller 'bob' is rejected 403 and NEVER reaches inner CredentialProvider.
      Credential bobEncrypted = cipherService.wrapExternalCredential("bob", "oauth-token-bob");
      HttpResponse bobResp = HttpRequests.execute(HttpRequest.get(url)
          .addHeader(Constants.Security.Headers.USER_ID, "bob")
          .addHeader(Constants.Security.Headers.USER_IP, "10.1.2.4")
          .addHeader(Constants.Security.Headers.RUNTIME_TOKEN,
              bobEncrypted.getType().getQualifiedName() + " " + bobEncrypted.getValue())
          .build());
      Assert.assertEquals(403, bobResp.getResponseCode());
      verify(spiProvider, times(1)).provision(any(), any(), any(), any());
    } finally {
      httpService.stop();
      Services.stopAndWait(tokenManager);
    }
  }

  /**
   * Verifies that when {@code security.internal.auth.enabled=false} and
   * {@code security.enabled=false}, {@link DefaultNamespaceCredentialProviderService#provision}
   * works cleanly with real {@code MasterAuthenticationContext} and an unstarted
   * {@link TokenManager}, clearing and restoring {@link SecurityRequestContext} without throwing
   * {@link IllegalStateException}.
   */
  @Test
  public void testProvisionWithInternalAuthDisabledAndMasterAuthContext() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, false);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, false);
    cConf.setBoolean(Constants.Security.Authorization.ENABLED, false);
    SConfiguration sConf = SConfiguration.create();

    AccessControllerInstantiator instantiator = mock(AccessControllerInstantiator.class);
    NamespaceAdmin namespaceAdmin = mock(NamespaceAdmin.class);
    when(namespaceAdmin.get(new NamespaceId("ns1")))
        .thenReturn(new NamespaceMeta.Builder().setName("ns1").build());

    String identityName = GcpWorkloadIdentityUtil.getWorkloadIdentityName(new NamespaceId("ns1"));
    CredentialIdentityId identityId =
        new CredentialIdentityId(NamespaceId.SYSTEM.getNamespace(), identityName);
    CredentialIdentityManager identityManager = mock(CredentialIdentityManager.class);
    when(identityManager.get(identityId)).thenReturn(Optional.of(new CredentialIdentity(
        NamespaceId.SYSTEM.getNamespace(), GcpWorkloadIdentityUtil.SYSTEM_PROFILE_NAME,
        "ns1-wi", "sa@proj.iam.gserviceaccount.com")));

    CredentialProfileId profileId = new CredentialProfileId(
        NamespaceId.SYSTEM.getNamespace(), GcpWorkloadIdentityUtil.SYSTEM_PROFILE_NAME);
    CredentialProfileManager profileManager = mock(CredentialProfileManager.class);
    when(profileManager.get(profileId)).thenReturn(Optional.of(new CredentialProfile(
        PROVIDER_TYPE, "System WI profile", Collections.emptyMap())));

    AtomicReference<Principal> innerPrincipal = new AtomicReference<>();
    AtomicReference<AuthenticationContext> authContextHolder = new AtomicReference<>();
    io.cdap.cdap.security.spi.credential.CredentialProvider spiProvider =
        mock(io.cdap.cdap.security.spi.credential.CredentialProvider.class);
    when(spiProvider.provision(any(), any(), any(), any())).thenAnswer(inv -> {
      innerPrincipal.set(authContextHolder.get().getPrincipal());
      return new ProvisionedCredential("gcp-access-token-insecure", Instant.now().plusSeconds(600));
    });
    CredentialProviderLoader providerLoader = mock(CredentialProviderLoader.class);
    when(providerLoader.loadCredentialProviders())
        .thenReturn(Collections.singletonMap(PROVIDER_TYPE, spiProvider));

    MetricsCollectionService metricsService = mock(MetricsCollectionService.class);
    when(metricsService.getContext(any(Map.class))).thenReturn(mock(MetricsContext.class));
    AeadCipher noopCipher = mock(AeadCipher.class);

    Injector injector = Guice.createInjector(
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(CConfiguration.class).toInstance(cConf);
            bind(SConfiguration.class).toInstance(sConf);
            bind(AeadCipher.class)
                .annotatedWith(
                    Names.named(UserCredentialAeadEncryptionModule.USER_CREDENTIAL_ENCRYPTION))
                .toInstance(noopCipher);
            bind(CredentialCipherService.class).to(AeadCredentialCipherService.class);
            bind(MetricsCollectionService.class).toInstance(metricsService);
            bind(AccessControllerInstantiator.class).toInstance(instantiator);
            bind(NamespaceAdmin.class).toInstance(namespaceAdmin);
            bind(CredentialIdentityManager.class).toInstance(identityManager);
            bind(CredentialProfileManager.class).toInstance(profileManager);
            bind(CredentialProviderLoader.class).toInstance(providerLoader);
            bind(CredentialProvider.class).to(DefaultCredentialProviderService.class);
            bind(NamespaceCredentialProviderService.class)
                .to(DefaultNamespaceCredentialProviderService.class);
          }
        },
        new IOModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new AuthenticationContextModules().getMasterModule(),
        new AuthorizationEnforcementModule().getInMemoryModules(),
        new HttpServerSecurityModule(HttpServerSecurityModule.Profile.STRICT)
    );

    // Deliberately do NOT start TokenManager (matches security.enabled=false deployments).
    authContextHolder.set(injector.getInstance(AuthenticationContext.class));
    NamespaceCredentialProviderService service =
        injector.getInstance(NamespaceCredentialProviderService.class);

    SecurityRequestContext.setUserId("alice");
    SecurityRequestContext.setUserIp("10.2.3.4");
    try {
      ProvisionedCredential result = service.provision("ns1", SCOPES);
      Assert.assertEquals("gcp-access-token-insecure", result.get());
      Assert.assertEquals(UserGroupInformation.getCurrentUser().getShortUserName(),
          innerPrincipal.get().getName());
      Assert.assertEquals("alice", SecurityRequestContext.getUserId());
      Assert.assertEquals("10.2.3.4", SecurityRequestContext.getUserIp());
    } finally {
      SecurityRequestContext.reset();
    }
  }

  /**
   * Public HTTP handler exercising {@link NamespaceCredentialProviderService#provision} on a real
   * Netty dispatcher thread bound by {@code SecurityContextChannelHandler}.
   */
  public static final class ProvisionTestHandler extends AbstractHttpHandler {

    private final NamespaceCredentialProviderService service;
    private final CallerIdentityAccessor accessor;
    private final AtomicBoolean beforeIsRequestThread;
    private final AtomicBoolean afterIsRequestThread;
    private final AtomicReference<Optional<VerifiedCaller>> afterVerifiedCaller;
    private final AtomicReference<String> afterUserId;
    private final AtomicReference<String> afterUserIp;
    private final AtomicReference<Credential> afterCredential;

    /**
     * Creates a {@link ProvisionTestHandler}.
     */
    public ProvisionTestHandler(NamespaceCredentialProviderService service,
        CallerIdentityAccessor accessor,
        AtomicBoolean beforeIsRequestThread,
        AtomicBoolean afterIsRequestThread,
        AtomicReference<Optional<VerifiedCaller>> afterVerifiedCaller,
        AtomicReference<String> afterUserId,
        AtomicReference<String> afterUserIp,
        AtomicReference<Credential> afterCredential) {
      this.service = service;
      this.accessor = accessor;
      this.beforeIsRequestThread = beforeIsRequestThread;
      this.afterIsRequestThread = afterIsRequestThread;
      this.afterVerifiedCaller = afterVerifiedCaller;
      this.afterUserId = afterUserId;
      this.afterUserIp = afterUserIp;
      this.afterCredential = afterCredential;
    }

    /**
     * Invokes {@link NamespaceCredentialProviderService#provision} and captures pre/post thread
     * security context state.
     */
    @GET
    @Path("/v3/namespaces/{namespace}/test-provision")
    public void testProvision(io.netty.handler.codec.http.HttpRequest request,
        HttpResponder responder, @PathParam("namespace") String namespace) throws Exception {
      beforeIsRequestThread.set(accessor.isRequestThread());
      ProvisionedCredential cred = service.provision(namespace, SCOPES);
      afterIsRequestThread.set(accessor.isRequestThread());
      afterVerifiedCaller.set(accessor.getVerifiedCaller());
      afterUserId.set(SecurityRequestContext.getUserId());
      afterUserIp.set(SecurityRequestContext.getUserIp());
      afterCredential.set(SecurityRequestContext.getUserCredential());
      responder.sendString(HttpResponseStatus.OK, cred.get());
    }
  }

  /**
   * Self-contained AES-256-GCM {@link AeadCipher} for real user-bound AEAD testing.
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
        byte[] ciphertext = cipher.doFinal(plainData);
        byte[] combined = new byte[iv.length + ciphertext.length];
        System.arraycopy(iv, 0, combined, 0, iv.length);
        System.arraycopy(ciphertext, 0, combined, iv.length, ciphertext.length);
        return combined;
      } catch (Exception e) {
        throw new CipherOperationException("AES-GCM encrypt failed", e);
      }
    }

    @Override
    public byte[] decrypt(byte[] cipherData, byte[] associatedData)
        throws CipherOperationException {
      try {
        if (cipherData.length <= 12) {
          throw new CipherOperationException("Ciphertext too short");
        }
        byte[] iv = Arrays.copyOfRange(cipherData, 0, 12);
        byte[] ciphertext = Arrays.copyOfRange(cipherData, 12, cipherData.length);
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(Cipher.DECRYPT_MODE, key, new GCMParameterSpec(128, iv));
        if (associatedData != null) {
          cipher.updateAAD(associatedData);
        }
        return cipher.doFinal(ciphertext);
      } catch (CipherOperationException e) {
        throw e;
      } catch (Exception e) {
        throw new CipherOperationException("AES-GCM decrypt failed", e);
      }
    }
  }
}
