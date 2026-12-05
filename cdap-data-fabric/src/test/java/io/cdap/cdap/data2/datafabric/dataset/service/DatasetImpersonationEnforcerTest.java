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

package io.cdap.cdap.data2.datafabric.dataset.service;

import static org.mockito.Matchers.any;
import static org.mockito.Matchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyZeroInteractions;
import static org.mockito.Mockito.when;

import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.TypeLiteral;
import com.google.inject.name.Names;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.api.metrics.MetricsContext;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.encryption.AeadCipher;
import io.cdap.cdap.common.encryption.AeadCredentialCipherService;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.InternalCallAuthorizer;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.proto.element.EntityType;
import io.cdap.cdap.proto.id.DatasetId;
import io.cdap.cdap.proto.id.EntityId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Permission;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.context.AuthenticationContextModules;
import io.cdap.cdap.security.authorization.AccessControllerInstantiator;
import io.cdap.cdap.security.authorization.AuthorizationEnforcementModule;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.spi.authorization.AccessControllerSpi;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.AuditLogContext;
import io.cdap.cdap.security.spi.authorization.AuthorizationResponse;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.cdap.security.spi.encryption.CipherOperationException;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpVersion;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import javax.crypto.Cipher;
import javax.crypto.KeyGenerator;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

/**
 * Security unit tests for {@link DatasetImpersonationEnforcer}, verifying that
 * {@code X-CDAP-Impersonation-User} requires a {@code SYSTEM} hop, enforces target-user RBAC
 * via {@link AccessEnforcer} with signed {@code EXTERNAL} or Layer-1 encrypted
 * {@code EXTERNAL_ENCRYPTED} credentials, and degrades safely when {@link TokenManager} is not
 * running ({@code security.enabled=false}).
 */
public class DatasetImpersonationEnforcerTest {

  /**
   * Verifies non-{@code SYSTEM} callers supplying {@code X-CDAP-Impersonation-User} are rejected
   * with {@link UnauthorizedException} before touching {@link AccessEnforcer}.
   */
  @Test
  public void testNonSystemCallerWithImpersonationHeaderRejected() throws Exception {
    AccessEnforcer enforcer = mock(AccessEnforcer.class);
    InternalCallAuthorizer authorizer = tiers -> {
      throw new UnauthorizedException("Forbidden");
    };
    DatasetImpersonationEnforcer impersonation =
        new DatasetImpersonationEnforcer(authorizer, enforcer);

    DefaultFullHttpRequest req = new DefaultFullHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/namespaces/ns1/data/datasets/ds1");
    req.headers().set(Constants.Security.Headers.IMPERSONATION_USER, "alice");

    try {
      impersonation.enforceIfImpersonating(req, new DatasetId("ns1", "ds1"), StandardPermission.GET);
      Assert.fail("Expected UnauthorizedException for non-SYSTEM caller");
    } catch (UnauthorizedException expected) {
      // expected
    }
    verifyZeroInteractions(enforcer);
  }

  /**
   * Verifies {@code SYSTEM} caller impersonating an unauthorized user fails RBAC, while an
   * authorized user succeeds and receives a signed {@code EXTERNAL} credential for RBAC
   * enforcement.
   */
  @Test
  public void testSystemCallerEnforcesImpersonatedUserRbacWithSignedExternalCredential()
      throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    Injector injector = Guice.createInjector(
        new ConfigModule(cConf),
        new IOModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules());
    TokenManager tokenManager = injector.getInstance(TokenManager.class);
    Codec<AccessToken> codec = injector.getInstance(Key.get(new TypeLiteral<Codec<AccessToken>>() {
    }));
    Services.startAndWait(tokenManager);
    try {
      InternalCallAuthorizer authorizer = systemOnlyAuthorizer();

      // 1. Authorized impersonated user receives signed EXTERNAL credential (never SYSTEM).
      AccessEnforcer allowEnforcer = mock(AccessEnforcer.class);
      DatasetImpersonationEnforcer impersonation =
          new DatasetImpersonationEnforcer(authorizer, allowEnforcer);
      impersonation.setTokenSigner(tokenManager, codec);

      DefaultFullHttpRequest req = new DefaultFullHttpRequest(
          HttpVersion.HTTP_1_1, HttpMethod.PUT, "/v3/namespaces/ns1/data/datasets/ds1");
      req.headers().set(Constants.Security.Headers.IMPERSONATION_USER, "alice");
      DatasetId dsId = new DatasetId("ns1", "ds1");
      impersonation.enforceIfImpersonating(req, dsId, StandardPermission.CREATE);

      ArgumentCaptor<Principal> principalCaptor = ArgumentCaptor.forClass(Principal.class);
      verify(allowEnforcer).enforce(eq(dsId), principalCaptor.capture(),
          eq(StandardPermission.CREATE));
      Principal enforced = principalCaptor.getValue();
      Assert.assertEquals("alice", enforced.getName());
      Assert.assertNotNull(enforced.getFullCredential());
      Assert.assertEquals(Credential.CredentialType.EXTERNAL,
          enforced.getFullCredential().getType());
      AccessToken parsed = codec.decode(
          Base64.getDecoder().decode(enforced.getFullCredential().getValue()));
      tokenManager.validateSecret(parsed);
      Assert.assertEquals("alice", parsed.getIdentifier().getUsername());

      // 2. Unauthorized impersonated user throws UnauthorizedException from AccessEnforcer.
      AccessEnforcer denyEnforcer = mock(AccessEnforcer.class);
      doThrow(new UnauthorizedException("alice denied"))
          .when(denyEnforcer).enforceOnParent(eq(EntityType.DATASET),
              eq(new NamespaceId("ns1")), any(Principal.class), eq(StandardPermission.LIST));
      DatasetImpersonationEnforcer denying =
          new DatasetImpersonationEnforcer(authorizer, denyEnforcer);
      denying.setTokenSigner(tokenManager, codec);

      try {
        denying.enforceOnParentIfImpersonating(req, EntityType.DATASET,
            new NamespaceId("ns1"), StandardPermission.LIST);
        Assert.fail("Expected UnauthorizedException when impersonated user lacks permission");
      } catch (UnauthorizedException expected) {
        // expected
      }

      // 3. Request WITHOUT impersonation header is a no-op.
      DefaultFullHttpRequest plainReq = new DefaultFullHttpRequest(
          HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/namespaces/ns1/data/datasets/ds1");
      denying.enforceIfImpersonating(plainReq, dsId, StandardPermission.GET);
    } finally {
      Services.stopAndWait(tokenManager);
    }
  }

  /**
   * Verifies that when {@link TokenManager} is injected but NOT started (e.g.,
   * {@code security.enabled=false}), {@link DatasetImpersonationEnforcer} does not crash with
   * {@link IllegalStateException} and falls back cleanly to an uncredentialed {@link Principal}.
   */
  @Test
  public void testUnstartedTokenManagerDoesNotCrashImpersonation() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, false);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, false);
    Injector injector = Guice.createInjector(
        new ConfigModule(cConf),
        new IOModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules());
    // Intentionally NOT started!
    TokenManager unstartedTokenManager = injector.getInstance(TokenManager.class);
    Codec<AccessToken> codec = injector.getInstance(Key.get(new TypeLiteral<Codec<AccessToken>>() {
    }));
    Assert.assertFalse("TokenManager must not be running in this test",
        unstartedTokenManager.isRunning());

    AccessEnforcer enforcer = mock(AccessEnforcer.class);
    DatasetImpersonationEnforcer impersonation =
        new DatasetImpersonationEnforcer(systemOnlyAuthorizer(), enforcer);
    impersonation.setTokenSigner(unstartedTokenManager, codec);

    DefaultFullHttpRequest req = new DefaultFullHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/namespaces/ns1/data/datasets/ds1");
    req.headers().set(Constants.Security.Headers.IMPERSONATION_USER, "alice");
    DatasetId dsId = new DatasetId("ns1", "ds1");

    impersonation.enforceIfImpersonating(req, dsId, StandardPermission.GET);

    ArgumentCaptor<Principal> principalCaptor = ArgumentCaptor.forClass(Principal.class);
    verify(enforcer).enforce(eq(dsId), principalCaptor.capture(), eq(StandardPermission.GET));
    Assert.assertEquals("alice", principalCaptor.getValue().getName());
    Assert.assertNull(principalCaptor.getValue().getFullCredential());
  }

  /**
   * Verifies end-to-end impersonation under {@code PROXY} mode with
   * {@code security.authentication.proxy.require.credential=true} and Layer-1 AEAD user-credential
   * encryption enabled, wired against REAL {@code DefaultAccessEnforcer}, REAL
   * {@code DefaultVerifiedPrincipalResolver}, REAL AES-256-GCM
   * {@link AeadCredentialCipherService}, and a REAL started {@link TokenManager}.
   */
  @Test
  public void testProxyRequireCredentialEncryptedImpersonationWithRealEnforcer() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.setBoolean(Constants.Security.Authorization.ENABLED, true);
    cConf.set(Constants.Security.Authentication.MODE, "PROXY");
    cConf.setBoolean(Constants.Security.Authentication.PROXY_REQUIRE_CREDENTIAL, true);
    SConfiguration sConf = SConfiguration.create();
    sConf.set(Constants.Security.Authentication.USER_CREDENTIAL_ENCRYPTION_ENABLED, "true");

    AeadCipher aesGcmCipher = new AesGcmTestCipher();
    DatasetId dsId = new DatasetId("ns1", "ds1");
    AtomicReference<Principal> seenBySpi = new AtomicReference<>();

    AccessControllerSpi spi = mock(AccessControllerSpi.class);
    when(spi.enforce(any(EntityId.class), any(Principal.class), any(Set.class)))
        .thenAnswer(inv -> {
          EntityId entity = (EntityId) inv.getArguments()[0];
          Principal principal = (Principal) inv.getArguments()[1];
          @SuppressWarnings("unchecked")
          Set<? extends Permission> perms = (Set<? extends Permission>) inv.getArguments()[2];
          seenBySpi.set(principal);
          boolean allowed = "alice".equals(principal.getName())
              && dsId.equals(entity)
              && perms.contains(StandardPermission.CREATE);
          return new AuthorizationResponse.Builder()
              .setAuthorized(allowed
                  ? AuthorizationResponse.AuthorizationStatus.AUTHORIZED
                  : AuthorizationResponse.AuthorizationStatus.UNAUTHORIZED)
              .setPrincipal(principal.getName())
              .setEntity(entity.toString())
              .setMissingPermissions(allowed
                  ? Collections.emptySet()
                  : Collections.singleton("CREATE"))
              .setAuditLogContext(AuditLogContext.Builder.defaultNotRequired())
              .build();
        });
    AccessControllerInstantiator instantiator = mock(AccessControllerInstantiator.class);
    when(instantiator.get()).thenReturn(spi);

    MetricsCollectionService metricsService = mock(MetricsCollectionService.class);
    when(metricsService.getContext(any(Map.class))).thenReturn(mock(MetricsContext.class));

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
            bind(TokenClaimsCodec.class).toInstance(new TokenClaimsCodec());
            bind(MetricsCollectionService.class).toInstance(metricsService);
            bind(AccessControllerInstantiator.class).toInstance(instantiator);
          }
        },
        new IOModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new AuthenticationContextModules().getMasterModule(),
        new AuthorizationEnforcementModule().getInMemoryModules()
    );

    TokenManager tokenManager = injector.getInstance(TokenManager.class);
    Codec<AccessToken> codec = injector.getInstance(Key.get(new TypeLiteral<Codec<AccessToken>>() {
    }));
    CredentialCipherService cipherService = injector.getInstance(CredentialCipherService.class);
    AccessEnforcer realEnforcer = injector.getInstance(AccessEnforcer.class);

    Services.startAndWait(tokenManager);
    try {
      DatasetImpersonationEnforcer impersonation =
          new DatasetImpersonationEnforcer(systemOnlyAuthorizer(), realEnforcer);
      impersonation.setTokenSigner(tokenManager, codec);
      impersonation.setCipherService(cipherService);

      // 1. Authorized impersonated user 'alice' passes real DefaultVerifiedPrincipalResolver
      //    (unwrapping EXTERNAL_ENCRYPTED) and real DefaultAccessEnforcer.
      DefaultFullHttpRequest aliceReq = new DefaultFullHttpRequest(
          HttpVersion.HTTP_1_1, HttpMethod.PUT, "/v3/namespaces/ns1/data/datasets/ds1");
      aliceReq.headers().set(Constants.Security.Headers.IMPERSONATION_USER, "alice");
      impersonation.enforceIfImpersonating(aliceReq, dsId, StandardPermission.CREATE);

      Principal unwrappedAlice = seenBySpi.get();
      Assert.assertNotNull("SPI must have been invoked for alice", unwrappedAlice);
      Assert.assertEquals("alice", unwrappedAlice.getName());
      Assert.assertNotNull(unwrappedAlice.getFullCredential());
      Assert.assertEquals(Credential.CredentialType.EXTERNAL,
          unwrappedAlice.getFullCredential().getType());

      // 2. Unauthorized impersonated user 'bob' is rejected with UnauthorizedException.
      DefaultFullHttpRequest bobReq = new DefaultFullHttpRequest(
          HttpVersion.HTTP_1_1, HttpMethod.PUT, "/v3/namespaces/ns1/data/datasets/ds1");
      bobReq.headers().set(Constants.Security.Headers.IMPERSONATION_USER, "bob");
      try {
        impersonation.enforceIfImpersonating(bobReq, dsId, StandardPermission.CREATE);
        Assert.fail("Expected UnauthorizedException for unauthorized impersonated user bob");
      } catch (UnauthorizedException expected) {
        // expected
      }
    } finally {
      Services.stopAndWait(tokenManager);
    }
  }

  /**
   * Returns an {@link InternalCallAuthorizer} backed by a verified {@link CallerTrustTier#SYSTEM}
   * caller.
   */
  private InternalCallAuthorizer systemOnlyAuthorizer() {
    VerifiedCaller systemCaller =
        new VerifiedCaller.Builder(CallerTrustTier.SYSTEM, "cdap").build();
    return tiers -> {
      if (!tiers.contains(systemCaller.getTrustTier())) {
        throw new UnauthorizedException("Forbidden");
      }
      return systemCaller;
    };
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
