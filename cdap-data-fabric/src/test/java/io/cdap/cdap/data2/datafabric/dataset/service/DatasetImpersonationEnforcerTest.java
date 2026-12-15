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
import static org.mockito.Matchers.anyLong;
import static org.mockito.Mockito.mock;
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
import io.cdap.cdap.common.encryption.DisabledCredentialCipherService;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.http.DefaultCallerIdentityAccessor;
import io.cdap.cdap.common.http.DefaultInternalSystemContextRunner;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.security.auth.CallerIdentityAccessor;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.EndpointAuth;
import io.cdap.cdap.common.security.auth.ImpersonationCredentialIssuer;
import io.cdap.cdap.common.security.auth.InternalCallAuthorizer;
import io.cdap.cdap.common.security.auth.InternalSystemContextRunner;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.proto.id.DatasetId;
import io.cdap.cdap.proto.id.EntityId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Permission;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.context.AuthenticationContextModules;
import io.cdap.cdap.security.auth.verifier.DefaultImpersonationCredentialIssuer;
import io.cdap.cdap.security.authorization.AccessControllerInstantiator;
import io.cdap.cdap.security.authorization.AuthorizationEnforcementModule;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.authorization.AccessControllerSpi;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.AuditLogContext;
import io.cdap.cdap.security.spi.authorization.AuthorizationResponse;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.cdap.security.spi.encryption.CipherOperationException;
import io.cdap.http.HttpResponder;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpVersion;
import java.io.IOException;
import java.lang.reflect.Method;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import javax.crypto.Cipher;
import javax.crypto.KeyGenerator;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

/**
 * Security unit tests for {@link DatasetImpersonationEnforcer} and
 * {@link DefaultImpersonationCredentialIssuer}, verifying {@code SYSTEM}-only admission,
 * execution-context binding and restoration, fail-closed rejection under {@code PROXY} mode with
 * {@code proxy.require.credential=true}, rejection on bulk/list endpoints, and HTTP 500
 * propagation on signing/cipher failures.
 */
public class DatasetImpersonationEnforcerTest {

  private final InternalSystemContextRunner contextRunner =
      new DefaultInternalSystemContextRunner();
  private final CallerIdentityAccessor callerIdentityAccessor =
      new DefaultCallerIdentityAccessor();

  @After
  public void cleanUpContexts() {
    SecurityRequestContext.reset();
  }

  /**
   * Verifies non-{@code SYSTEM} callers supplying {@code X-CDAP-Impersonation-User} are rejected
   * with {@link UnauthorizedException} before executing the downstream action.
   */
  @Test
  public void testNonSystemCallerWithImpersonationHeaderRejected() throws Exception {
    InternalCallAuthorizer authorizer = tiers -> {
      throw new UnauthorizedException("Forbidden");
    };
    ImpersonationCredentialIssuer issuer = mock(ImpersonationCredentialIssuer.class);
    DatasetImpersonationEnforcer impersonation =
        new DatasetImpersonationEnforcer(authorizer, issuer, contextRunner);

    DefaultFullHttpRequest req = new DefaultFullHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/namespaces/ns1/data/datasets/ds1");
    req.headers().set(Constants.Security.Headers.IMPERSONATION_USER, "alice");

    AtomicBoolean invoked = new AtomicBoolean(false);
    try {
      impersonation.runWithImpersonation(req, () -> invoked.set(true));
      Assert.fail("Expected UnauthorizedException for non-SYSTEM caller");
    } catch (UnauthorizedException expected) {
      // expected
    }
    Assert.assertFalse("Downstream action must not execute for unauthorized caller",
        invoked.get());
  }

  /**
   * Verifies blank {@code X-CDAP-Impersonation-User} values are rejected and bulk/list endpoints
   * reject the impersonation header outright while permitting plain requests.
   */
  @Test
  public void testBlankHeaderAndBulkEndpointImpersonationRejected() throws Exception {
    ImpersonationCredentialIssuer issuer = user -> null;
    DatasetImpersonationEnforcer impersonation =
        new DatasetImpersonationEnforcer(systemOnlyAuthorizer(), issuer, contextRunner);

    DefaultFullHttpRequest blankReq = new DefaultFullHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/namespaces/ns1/data/datasets/ds1",
        Unpooled.EMPTY_BUFFER, new DefaultHttpHeaders(false), new DefaultHttpHeaders(false));
    blankReq.headers().set(Constants.Security.Headers.IMPERSONATION_USER, "   ");
    try {
      impersonation.runWithImpersonation(blankReq, () -> { });
      Assert.fail("Expected UnauthorizedException for blank impersonation header");
    } catch (UnauthorizedException expected) {
      // expected
    }

    DefaultFullHttpRequest listWithImp = new DefaultFullHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/namespaces/ns1/data/datasets/");
    listWithImp.headers().set(Constants.Security.Headers.IMPERSONATION_USER, "alice");
    try {
      impersonation.rejectImpersonation(listWithImp);
      Assert.fail("Expected UnauthorizedException on bulk/list endpoint with impersonation header");
    } catch (UnauthorizedException expected) {
      // expected
    }

    // Plain request without impersonation header executes directly without mutating contexts.
    DefaultFullHttpRequest plainReq = new DefaultFullHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/namespaces/ns1/data/datasets/ds1");
    impersonation.rejectImpersonation(plainReq);
    SecurityRequestContext.setUserId("original-caller");
    String result = impersonation.executeWithImpersonation(plainReq, () -> {
      Assert.assertEquals("original-caller", SecurityRequestContext.getUserId());
      Assert.assertNull(callerIdentityAccessor.getVerifiedCaller().orElse(null));
      return "ok";
    });
    Assert.assertEquals("ok", result);
  }

  /**
   * Verifies cross-user impersonation fails closed with {@link UnauthorizedException} under
   * {@code PROXY} mode with {@code security.authentication.proxy.require.credential=true} rather
   * than synthesizing a CDAP-signed token that an external RBAC SPI would reject.
   */
  @Test
  public void testProxyModeRequireCredentialFailsClosed() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.set(Constants.Security.Authentication.MODE, "PROXY");
    cConf.setBoolean(Constants.Security.Authentication.PROXY_REQUIRE_CREDENTIAL, true);

    Injector injector = Guice.createInjector(
        new ConfigModule(cConf),
        new IOModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules());
    TokenManager tokenManager = injector.getInstance(TokenManager.class);
    Codec<AccessToken> codec = injector.getInstance(Key.get(new TypeLiteral<Codec<AccessToken>>() {
    }));
    Services.startAndWait(tokenManager);
    try {
      ImpersonationCredentialIssuer issuer = new DefaultImpersonationCredentialIssuer(
          cConf, tokenManager, codec, new DisabledCredentialCipherService());
      DatasetImpersonationEnforcer impersonation =
          new DatasetImpersonationEnforcer(systemOnlyAuthorizer(), issuer, contextRunner);

      DefaultFullHttpRequest req = new DefaultFullHttpRequest(
          HttpVersion.HTTP_1_1, HttpMethod.PUT, "/v3/namespaces/ns1/data/datasets/ds1");
      req.headers().set(Constants.Security.Headers.IMPERSONATION_USER, "alice");
      try {
        impersonation.runWithImpersonation(req, () -> Assert.fail("Must not execute action"));
        Assert.fail("Expected UnauthorizedException when proxy requires external credential");
      } catch (UnauthorizedException expected) {
        Assert.assertTrue(expected.getMessage().contains("Cross-user impersonation"));
      }
    } finally {
      Services.stopAndWait(tokenManager);
    }
  }

  /**
   * Verifies end-to-end execution-context binding under {@code MANAGED} mode with real AEAD
   * encryption, real {@code DefaultAccessEnforcer}, real {@code DefaultVerifiedPrincipalResolver},
   * and real {@link TokenManager}: the impersonated principal is bound into both
   * {@link SecurityRequestContext} and {@link VerifiedCallerContext} during the action, RBAC
   * allows authorized {@code alice} and denies unauthorized {@code bob}, and prior {@code SYSTEM}
   * contexts are restored on both normal return and exception.
   */
  @Test
  public void testManagedModeBindsImpersonatedContextAndRestoresPriorContext() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.setBoolean(Constants.Security.Authorization.ENABLED, true);
    cConf.set(Constants.Security.Authentication.MODE, "MANAGED");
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
    AuthenticationContext authContext = injector.getInstance(AuthenticationContext.class);

    Services.startAndWait(tokenManager);
    try {
      ImpersonationCredentialIssuer issuer = new DefaultImpersonationCredentialIssuer(
          cConf, tokenManager, codec, cipherService);
      DatasetImpersonationEnforcer impersonation =
          new DatasetImpersonationEnforcer(systemOnlyAuthorizer(), issuer, contextRunner);

      // Establish prior request thread context.
      Credential systemCred = new Credential("sys-tok", Credential.CredentialType.INTERNAL);
      SecurityRequestContext.setUserId("cdap");
      SecurityRequestContext.setUserCredential(systemCred);

      // 1. Authorized impersonated user 'alice' runs with EXTERNAL_USER context and passes RBAC.
      DefaultFullHttpRequest aliceReq = new DefaultFullHttpRequest(
          HttpVersion.HTTP_1_1, HttpMethod.PUT, "/v3/namespaces/ns1/data/datasets/ds1");
      aliceReq.headers().set(Constants.Security.Headers.IMPERSONATION_USER, "alice");
      impersonation.runWithImpersonation(aliceReq, () -> {
        VerifiedCaller active = callerIdentityAccessor.getVerifiedCaller().orElse(null);
        Assert.assertNotNull(active);
        Assert.assertEquals(CallerTrustTier.EXTERNAL_USER, active.getTrustTier());
        Assert.assertEquals("alice", active.getPrincipalName());
        realEnforcer.enforce(dsId, authContext.getPrincipal(), StandardPermission.CREATE);
      });

      Principal unwrappedAlice = seenBySpi.get();
      Assert.assertNotNull("SPI must have been invoked for alice", unwrappedAlice);
      Assert.assertEquals("alice", unwrappedAlice.getName());
      Assert.assertNotNull(unwrappedAlice.getFullCredential());
      Assert.assertEquals(Credential.CredentialType.EXTERNAL,
          unwrappedAlice.getFullCredential().getType());

      // Prior context must be fully restored after exit.
      Assert.assertEquals("cdap", SecurityRequestContext.getUserId());
      Assert.assertEquals(systemCred, SecurityRequestContext.getUserCredential());
      Assert.assertNull(callerIdentityAccessor.getVerifiedCaller().orElse(null));

      // 2. Unauthorized impersonated user 'bob' fails RBAC and prior context is still restored.
      DefaultFullHttpRequest bobReq = new DefaultFullHttpRequest(
          HttpVersion.HTTP_1_1, HttpMethod.PUT, "/v3/namespaces/ns1/data/datasets/ds1");
      bobReq.headers().set(Constants.Security.Headers.IMPERSONATION_USER, "bob");
      try {
        impersonation.runWithImpersonation(bobReq,
            () -> realEnforcer.enforce(dsId, authContext.getPrincipal(), StandardPermission.CREATE));
        Assert.fail("Expected UnauthorizedException for unauthorized impersonated user bob");
      } catch (UnauthorizedException expected) {
        // expected
      }
      Assert.assertEquals("cdap", SecurityRequestContext.getUserId());
      Assert.assertEquals(systemCred, SecurityRequestContext.getUserCredential());
      Assert.assertNull(callerIdentityAccessor.getVerifiedCaller().orElse(null));
    } finally {
      Services.stopAndWait(tokenManager);
    }
  }

  /**
   * Verifies that when {@link TokenManager} is not running (e.g., {@code security.enabled=false}),
   * {@link DefaultImpersonationCredentialIssuer} returns {@code null} cleanly and binds the
   * impersonated username without crashing.
   */
  @Test
  public void testUnstartedTokenManagerDegradesCleanlyWhenSecurityDisabled() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, false);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, false);
    Injector injector = Guice.createInjector(
        new ConfigModule(cConf),
        new IOModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules());
    TokenManager unstartedTokenManager = injector.getInstance(TokenManager.class);
    Codec<AccessToken> codec = injector.getInstance(Key.get(new TypeLiteral<Codec<AccessToken>>() {
    }));
    Assert.assertFalse(unstartedTokenManager.isRunning());

    ImpersonationCredentialIssuer issuer = new DefaultImpersonationCredentialIssuer(
        cConf, unstartedTokenManager, codec, new DisabledCredentialCipherService());
    DatasetImpersonationEnforcer impersonation =
        new DatasetImpersonationEnforcer(systemOnlyAuthorizer(), issuer, contextRunner);

    DefaultFullHttpRequest req = new DefaultFullHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/namespaces/ns1/data/datasets/ds1");
    req.headers().set(Constants.Security.Headers.IMPERSONATION_USER, "alice");

    impersonation.runWithImpersonation(req, () -> {
      Assert.assertEquals("alice", SecurityRequestContext.getUserId());
      Assert.assertNull(SecurityRequestContext.getUserCredential());
    });
  }

  /**
   * Verifies internal cipher failures propagate as {@link IOException} (server error) rather than
   * {@link UnauthorizedException}.
   */
  @Test
  public void testCipherFailureThrowsIOExceptionNotUnauthorized() throws Exception {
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
    CredentialCipherService failingCipher = mock(CredentialCipherService.class);
    when(failingCipher.isEncryptionEnabled()).thenReturn(true);
    when(failingCipher.wrapExternalCredential(any(String.class), any(String.class), anyLong()))
        .thenThrow(new CipherOperationException("KMS unavailable"));

    Services.startAndWait(tokenManager);
    try {
      ImpersonationCredentialIssuer issuer = new DefaultImpersonationCredentialIssuer(
          cConf, tokenManager, codec, failingCipher);
      try {
        issuer.issueImpersonationCredential("alice");
        Assert.fail("Expected IOException on cipher failure");
      } catch (IOException expected) {
        Assert.assertTrue(expected.getCause() instanceof CipherOperationException);
      }
    } finally {
      Services.stopAndWait(tokenManager);
    }
  }

  /**
   * Verifies that when {@code security.internal.auth.enabled=true} and {@link TokenManager} is
   * not running, {@link DefaultImpersonationCredentialIssuer} fails closed with
   * {@link IllegalStateException} rather than returning {@code null}.
   */
  @Test
  public void testUnstartedTokenManagerFailsClosedWhenInternalAuthEnabled() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    Injector injector = Guice.createInjector(
        new ConfigModule(cConf),
        new IOModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules());
    TokenManager unstartedTokenManager = injector.getInstance(TokenManager.class);
    Codec<AccessToken> codec = injector.getInstance(Key.get(new TypeLiteral<Codec<AccessToken>>() {
    }));
    Assert.assertFalse(unstartedTokenManager.isRunning());

    ImpersonationCredentialIssuer issuer = new DefaultImpersonationCredentialIssuer(
        cConf, unstartedTokenManager, codec, new DisabledCredentialCipherService());
    try {
      issuer.issueImpersonationCredential("alice");
      Assert.fail("Expected IllegalStateException when TokenManager is not running");
    } catch (IllegalStateException expected) {
      // expected
    }
  }

  /**
   * Verifies multi-valued {@code X-CDAP-Impersonation-User} headers are rejected to prevent
   * header smuggling.
   */
  @Test
  public void testMultipleImpersonationHeadersRejected() throws Exception {
    ImpersonationCredentialIssuer issuer = user -> null;
    DatasetImpersonationEnforcer impersonation =
        new DatasetImpersonationEnforcer(systemOnlyAuthorizer(), issuer, contextRunner);

    DefaultFullHttpRequest req = new DefaultFullHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/namespaces/ns1/data/datasets/ds1");
    req.headers().add(Constants.Security.Headers.IMPERSONATION_USER, "alice");
    req.headers().add(Constants.Security.Headers.IMPERSONATION_USER, "bob");
    try {
      impersonation.runWithImpersonation(req, () -> Assert.fail("Must not execute"));
      Assert.fail("Expected UnauthorizedException for multiple impersonation headers");
    } catch (UnauthorizedException expected) {
      // expected
    }
  }

  /**
   * Verifies {@link DatasetInstanceHandler#executeAdmin} explicitly permits
   * {@link CallerTrustTier#RUNTIME} so runtime dataset admin operations (such as truncation of
   * workflow-local datasets) are not blocked by endpoint authentication before
   * {@code DefaultAccessEnforcer}.
   */
  @Test
  public void testExecuteAdminEndpointPermitsRuntimeTier() throws Exception {
    Method method = DatasetInstanceHandler.class.getMethod("executeAdmin",
        HttpRequest.class, HttpResponder.class, String.class, String.class, String.class);
    EndpointAuth auth = method.getAnnotation(EndpointAuth.class);
    Assert.assertNotNull("executeAdmin must carry @EndpointAuth", auth);
    Assert.assertTrue("executeAdmin must allow RUNTIME tier",
        Arrays.asList(auth.tiers()).contains(CallerTrustTier.RUNTIME));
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
