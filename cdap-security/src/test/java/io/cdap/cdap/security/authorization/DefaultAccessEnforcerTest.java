/*
 * Copyright © 2016-2026 Cask Data, Inc.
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

import com.google.common.collect.ImmutableSet;
import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.TypeLiteral;
import com.google.inject.name.Names;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.api.metrics.MetricsContext;
import io.cdap.cdap.api.security.AccessException;
import io.cdap.cdap.common.app.RunIds;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.encryption.AeadCipher;
import io.cdap.cdap.common.encryption.AeadCredentialCipherService;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.FakeAeadCipher;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.metrics.ProgramTypeMetricTag;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.common.test.AppJarHelper;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.proto.element.EntityType;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.DatasetId;
import io.cdap.cdap.proto.id.EntityId;
import io.cdap.cdap.proto.id.InstanceId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramId;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.proto.id.SecureKeyId;
import io.cdap.cdap.proto.security.Authorizable;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Permission;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.auth.UserIdentity.IdentifierType;
import io.cdap.cdap.security.auth.context.AuthenticationTestContext;
import io.cdap.cdap.security.auth.verifier.VerifiedPrincipalResolver;
import io.cdap.cdap.security.auth.verifier.VerifiedPrincipalResolverModule;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authorization.AccessControllerSpi;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.AccessEnforcerSpi;
import io.cdap.cdap.security.spi.authorization.NoOpAccessController;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import java.io.IOException;
import java.util.Base64;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.jar.Attributes;
import java.util.jar.Manifest;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.twill.filesystem.Location;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExpectedException;

/**
 * Tests for {@link DefaultAccessEnforcer} covering signed caller trust-tier enforcement,
 * user-bound AEAD decryption, and rejection of unverified or lower-tier principals.
 */
public class DefaultAccessEnforcerTest extends AuthorizationTestBase {

  private static final Principal ALICE = new Principal("alice", Principal.PrincipalType.USER);
  private static final Principal BOB = new Principal("bob", Principal.PrincipalType.USER);
  private static final NamespaceId NS = new NamespaceId("ns");
  private static final ApplicationId APP = NS.app("app");

  private static FakeAeadCipher fakeAeadCipher;
  private static TokenManager tokenManager;
  private static Codec<AccessToken> accessTokenCodec;
  private static final TokenClaimsCodec CLAIMS_CODEC = new TokenClaimsCodec();

  private static class ControllerWrapper {
    private final AccessControllerSpi accessController;
    private final DefaultAccessEnforcer defaultAccessEnforcer;
    private final MetricsContext mockMetricsContext;
    private final AuthenticationContext authenticationContext;
    private final CredentialCipherService cipherService;

    ControllerWrapper(AccessControllerSpi accessController,
        DefaultAccessEnforcer defaultAccessEnforcer,
        MetricsContext mockMetricsContext,
        AuthenticationContext authenticationContext,
        CredentialCipherService cipherService) {
      this.accessController = accessController;
      this.defaultAccessEnforcer = defaultAccessEnforcer;
      this.mockMetricsContext = mockMetricsContext;
      this.authenticationContext = authenticationContext;
      this.cipherService = cipherService;
    }
  }

  @Rule
  public ExpectedException thrown = ExpectedException.none();

  @BeforeClass
  public static void setupClass() throws Exception {
    Manifest manifest = new Manifest();
    manifest.getMainAttributes().put(Attributes.Name.MAIN_CLASS,
        InMemoryAccessControllerV2.class.getName());
    Location externalAuthJar = AppJarHelper.createDeploymentJar(
        locationFactory, InMemoryAccessControllerV2.class, manifest);
    CCONF.set(Constants.Security.Authorization.EXTENSION_JAR_PATH, externalAuthJar.toString());
    fakeAeadCipher = new FakeAeadCipher();
    fakeAeadCipher.initialize();

    CConfiguration tokenConf = CConfiguration.copy(CCONF);
    tokenConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    Injector tokenInjector = Guice.createInjector(
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(CConfiguration.class).toInstance(tokenConf);
          }
        },
        new IOModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules()
    );
    tokenManager = tokenInjector.getInstance(TokenManager.class);
    tokenManager.startAsync().awaitRunning();
    accessTokenCodec = tokenInjector.getInstance(Key.get(new TypeLiteral<Codec<AccessToken>>() {
    }));
  }

  @AfterClass
  public static void tearDownClass() {
    if (tokenManager != null) {
      tokenManager.stopAsync().awaitTerminated();
    }
  }

  private static String signToken(String username, IdentifierType type, List<String> groups)
      throws IOException {
    long now = System.currentTimeMillis();
    UserIdentity identity = new UserIdentity(username, type, groups, now, now + 60_000L);
    AccessToken token = tokenManager.signIdentifier(identity);
    return Base64.getEncoder().encodeToString(accessTokenCodec.encode(token));
  }

  private static ControllerWrapper createControllerWrapper(CConfiguration cConf,
      SConfiguration sConf,
      AccessEnforcer internalAccessEnforcer) {
    MetricsCollectionService mockMetricsCollectionService = mock(MetricsCollectionService.class);
    SecurityMetricsService securityMetricsService = new SecurityMetricsService(
        cConf, mockMetricsCollectionService);
    MetricsContext mockMetricsContext = mock(MetricsContext.class);
    when(mockMetricsCollectionService.getContext(any(Map.class))).thenReturn(mockMetricsContext);
    AccessControllerInstantiator accessControllerInstantiator = new AccessControllerInstantiator(
        cConf, AUTH_CONTEXT_FACTORY);

    Injector resolverInjector = Guice.createInjector(
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(CConfiguration.class).toInstance(cConf);
            bind(SConfiguration.class).toInstance(sConf);
            bind(AeadCipher.class)
                .annotatedWith(Names.named(
                    UserCredentialAeadEncryptionModule.USER_CREDENTIAL_ENCRYPTION))
                .toInstance(fakeAeadCipher);
            bind(CredentialCipherService.class).to(AeadCredentialCipherService.class);
            bind(TokenManager.class).toInstance(tokenManager);
            bind(new TypeLiteral<Codec<AccessToken>>() {
            }).toInstance(accessTokenCodec);
            bind(TokenClaimsCodec.class).toInstance(CLAIMS_CODEC);
          }
        },
        new VerifiedPrincipalResolverModule()
    );
    VerifiedPrincipalResolver resolver =
        resolverInjector.getInstance(VerifiedPrincipalResolver.class);
    CredentialCipherService cipherService =
        resolverInjector.getInstance(CredentialCipherService.class);

    AuthenticationTestContext authenticationContext = new AuthenticationTestContext();
    AccessEnforcer effectiveInternalEnforcer = internalAccessEnforcer != null
        ? internalAccessEnforcer
        : new InternalAccessEnforcer(cConf, tokenManager, accessTokenCodec);
    DefaultAccessEnforcer defaultAccessEnforcer = new DefaultAccessEnforcer(
        cConf, accessControllerInstantiator, effectiveInternalEnforcer, resolver,
        securityMetricsService);
    return new ControllerWrapper(accessControllerInstantiator.get(), defaultAccessEnforcer,
        mockMetricsContext, authenticationContext, cipherService);
  }

  @Test
  public void testAuthenticationDisabled() throws IOException, AccessException {
    CConfiguration cConfCopy = CConfiguration.copy(CCONF);
    cConfCopy.setBoolean(Constants.Security.ENABLED, false);
    verifyDisabled(cConfCopy);
  }

  @Test
  public void testAuthorizationDisabled() throws IOException, AccessException {
    CConfiguration cConfCopy = CConfiguration.copy(CCONF);
    cConfCopy.setBoolean(Constants.Security.Authorization.ENABLED, false);
    // With security.enabled=true, security.internal.auth.enabled defaults to true:
    // unverified credential-less principals are rejected, while verified EXTERNAL_USER
    // principals bypass external RBAC extension checks.
    ControllerWrapper internalAuthWrapper = createControllerWrapper(cConfCopy, SCONF, null);
    assertAuthorizationFailure(internalAuthWrapper.defaultAccessEnforcer, NS, ALICE,
        StandardPermission.UPDATE);
    Principal verifiedAlice = new Principal(ALICE.getName(), Principal.PrincipalType.USER, null,
        new Credential(signToken(ALICE.getName(), IdentifierType.EXTERNAL, Collections.emptyList()),
            Credential.CredentialType.EXTERNAL));
    internalAuthWrapper.defaultAccessEnforcer.enforce(NS, verifiedAlice, StandardPermission.UPDATE);
    verify(internalAuthWrapper.mockMetricsContext, times(0))
        .increment(any(String.class), any(Long.class));
    verify(internalAuthWrapper.mockMetricsContext, times(0))
        .gauge(any(String.class), any(Long.class));

    // When internal auth is also disabled, credential-less principals bypass enforcement.
    cConfCopy.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, false);
    verifyDisabled(cConfCopy);
  }

  @Test
  public void testPropagationDisabled() throws AccessException {
    CConfiguration cConfCopy = CConfiguration.copy(CCONF);
    cConfCopy.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, false);
    cConfCopy.setBoolean(Constants.Security.Authentication.PROPAGATE_USER_CREDENTIAL, false);
    ControllerWrapper controllerWrapper = createControllerWrapper(cConfCopy, SCONF, null);
    controllerWrapper.accessController.grant(null, Authorizable.fromEntityId(NS), ALICE,
        ImmutableSet.of(StandardPermission.UPDATE));
    DefaultAccessEnforcer accessEnforcer = controllerWrapper.defaultAccessEnforcer;
    accessEnforcer.enforce(NS, ALICE, StandardPermission.UPDATE);
    try {
      accessEnforcer.enforce(APP, ALICE, StandardPermission.UPDATE);
      Assert.fail("Alice should not have ADMIN privilege on the APP.");
    } catch (UnauthorizedException ignored) {
      // expected
    }
    verify(controllerWrapper.mockMetricsContext, times(1))
        .increment(Constants.Metrics.Authorization.EXTENSION_CHECK_SUCCESS_COUNT, 1);
    verify(controllerWrapper.mockMetricsContext, times(1))
        .increment(Constants.Metrics.Authorization.EXTENSION_CHECK_FAILURE_COUNT, 1);
    verify(controllerWrapper.mockMetricsContext, times(2))
        .gauge(eq(Constants.Metrics.Authorization.EXTENSION_CHECK_MILLIS), any(Long.class));
  }

  @Test
  public void testAuthEnforce() throws IOException, AccessException {
    Principal aliceAuth = new Principal("alice", Principal.PrincipalType.USER, null,
        new Credential(signToken("alice", IdentifierType.EXTERNAL, Collections.emptyList()),
            Credential.CredentialType.EXTERNAL));
    Principal bobAuth = new Principal("bob", Principal.PrincipalType.USER, null,
        new Credential(signToken("bob", IdentifierType.EXTERNAL, Collections.emptyList()),
            Credential.CredentialType.EXTERNAL));

    ControllerWrapper controllerWrapper = createControllerWrapper(CCONF, SCONF, null);
    AccessControllerSpi accessController = controllerWrapper.accessController;
    DefaultAccessEnforcer authEnforcementService = controllerWrapper.defaultAccessEnforcer;
    assertAuthorizationFailure(authEnforcementService, NS, aliceAuth, StandardPermission.UPDATE);

    DatasetId ds = NS.dataset("ds");
    accessController.grant(controllerWrapper.authenticationContext.getPrincipal(),
        Authorizable.fromEntityId(NS), ALICE,
        ImmutableSet.of(StandardPermission.GET, StandardPermission.UPDATE));
    accessController.grant(controllerWrapper.authenticationContext.getPrincipal(),
        Authorizable.fromEntityId(ds), BOB, ImmutableSet.of(StandardPermission.UPDATE));
    accessController.grant(controllerWrapper.authenticationContext.getPrincipal(),
        Authorizable.fromEntityId(NS, EntityType.DATASET), ALICE,
        ImmutableSet.of(StandardPermission.LIST));

    authEnforcementService
        .enforce(NS, aliceAuth, ImmutableSet.of(StandardPermission.GET, StandardPermission.UPDATE));
    authEnforcementService.enforceOnParent(EntityType.DATASET, NS, aliceAuth,
        StandardPermission.LIST);
    assertAuthorizationFailure(authEnforcementService, NS, aliceAuth,
        EnumSet.allOf(StandardPermission.class));
    assertAuthorizationFailure(authEnforcementService, ds, aliceAuth, StandardPermission.GET);
    assertAuthorizationFailure(authEnforcementService, ds, aliceAuth, StandardPermission.UPDATE);
    assertAuthorizationFailure(authEnforcementService, EntityType.DATASET, NS, aliceAuth,
        StandardPermission.CREATE);

    assertAuthorizationFailure(authEnforcementService, NS, aliceAuth, StandardPermission.DELETE);
    authEnforcementService.enforce(ds, bobAuth, StandardPermission.UPDATE);

    accessController.revoke(controllerWrapper.authenticationContext.getPrincipal(),
        Authorizable.fromEntityId(NS), ALICE, ImmutableSet.of(StandardPermission.GET));
    assertAuthorizationFailure(authEnforcementService, NS, aliceAuth, StandardPermission.GET);

    accessController.revoke(controllerWrapper.authenticationContext.getPrincipal(),
        Authorizable.fromEntityId(NS));

    assertAuthorizationFailure(authEnforcementService, NS, aliceAuth, StandardPermission.GET);
    assertAuthorizationFailure(authEnforcementService, NS, aliceAuth, StandardPermission.UPDATE);
    authEnforcementService.enforce(ds, bobAuth, StandardPermission.UPDATE);

    verify(controllerWrapper.mockMetricsContext, times(4))
        .increment(Constants.Metrics.Authorization.EXTENSION_CHECK_SUCCESS_COUNT, 1);
    verify(controllerWrapper.mockMetricsContext, times(9))
        .increment(Constants.Metrics.Authorization.EXTENSION_CHECK_FAILURE_COUNT, 1);
    verify(controllerWrapper.mockMetricsContext, times(13))
        .gauge(eq(Constants.Metrics.Authorization.EXTENSION_CHECK_MILLIS), any(Long.class));
  }

  @Test
  public void testIsVisible() throws IOException, AccessException {
    Principal aliceAuth = new Principal("alice", Principal.PrincipalType.USER, null,
        new Credential(signToken("alice", IdentifierType.EXTERNAL, Collections.emptyList()),
            Credential.CredentialType.EXTERNAL));
    Principal bobAuth = new Principal("bob", Principal.PrincipalType.USER, null,
        new Credential(signToken("bob", IdentifierType.EXTERNAL, Collections.emptyList()),
            Credential.CredentialType.EXTERNAL));

    ControllerWrapper controllerWrapper = createControllerWrapper(CCONF, SCONF, null);
    AccessControllerSpi accessController = controllerWrapper.accessController;
    final DefaultAccessEnforcer authEnforcementService = controllerWrapper.defaultAccessEnforcer;

    NamespaceId ns1 = new NamespaceId("ns1");
    NamespaceId ns2 = new NamespaceId("ns2");
    DatasetId ds11 = ns1.dataset("ds11");
    DatasetId ds12 = ns1.dataset("ds12");
    DatasetId ds21 = ns2.dataset("ds21");
    DatasetId ds22 = ns2.dataset("ds22");
    DatasetId ds23 = ns2.dataset("ds33");
    accessController.grant(controllerWrapper.authenticationContext.getPrincipal(),
        Authorizable.fromEntityId(ns1), ALICE, Collections.singleton(StandardPermission.UPDATE));
    accessController.grant(controllerWrapper.authenticationContext.getPrincipal(),
        Authorizable.fromEntityId(ns2), ALICE, Collections.singleton(StandardPermission.UPDATE));
    accessController.grant(controllerWrapper.authenticationContext.getPrincipal(),
        Authorizable.fromEntityId(ds11), ALICE, Collections.singleton(StandardPermission.GET));
    accessController.grant(controllerWrapper.authenticationContext.getPrincipal(),
        Authorizable.fromEntityId(ds11), BOB, Collections.singleton(StandardPermission.UPDATE));
    accessController.grant(controllerWrapper.authenticationContext.getPrincipal(),
        Authorizable.fromEntityId(ds21), ALICE, Collections.singleton(StandardPermission.UPDATE));
    accessController.grant(controllerWrapper.authenticationContext.getPrincipal(),
        Authorizable.fromEntityId(ds12), BOB, Collections.singleton(StandardPermission.UPDATE));
    accessController.grant(controllerWrapper.authenticationContext.getPrincipal(),
        Authorizable.fromEntityId(ds12), BOB, EnumSet.allOf(StandardPermission.class));
    accessController.grant(controllerWrapper.authenticationContext.getPrincipal(),
        Authorizable.fromEntityId(ds21), ALICE, Collections.singleton(StandardPermission.UPDATE));
    accessController.grant(controllerWrapper.authenticationContext.getPrincipal(),
        Authorizable.fromEntityId(ds23), ALICE, Collections.singleton(StandardPermission.UPDATE));
    accessController.grant(controllerWrapper.authenticationContext.getPrincipal(),
        Authorizable.fromEntityId(ds22), BOB, Collections.singleton(StandardPermission.UPDATE));

    Set<NamespaceId> namespaces = ImmutableSet.of(ns1, ns2);
    Assert.assertEquals(namespaces.size(),
        authEnforcementService.isVisible(namespaces, aliceAuth).size());
    Assert.assertEquals(namespaces.size(),
        authEnforcementService.isVisible(namespaces, bobAuth).size());
    Set<DatasetId> expectedDatasetIds = ImmutableSet.of(ds11, ds21, ds23);
    Assert.assertEquals(expectedDatasetIds.size(),
        authEnforcementService.isVisible(expectedDatasetIds, aliceAuth).size());
    expectedDatasetIds = ImmutableSet.of(ds12, ds22);
    Assert.assertEquals(Collections.EMPTY_SET,
        authEnforcementService.isVisible(expectedDatasetIds, aliceAuth));
    expectedDatasetIds = ImmutableSet.of(ds11, ds12, ds22);
    Assert.assertEquals(expectedDatasetIds.size(),
        authEnforcementService.isVisible(expectedDatasetIds, bobAuth).size());
    expectedDatasetIds = ImmutableSet.of(ds21, ds23);
    Assert.assertTrue(authEnforcementService.isVisible(expectedDatasetIds, bobAuth).isEmpty());
    verify(controllerWrapper.mockMetricsContext, times(6))
        .increment(Constants.Metrics.Authorization.NON_INTERNAL_VISIBILITY_CHECK_COUNT, 1);
    verify(controllerWrapper.mockMetricsContext, times(6))
        .gauge(eq(Constants.Metrics.Authorization.EXTENSION_VISIBILITY_MILLIS), any(Long.class));
  }

  @Test
  public void testAuthEnforceWithEncryptedCredential() throws Exception {
    SConfiguration sConfCopy = enableCredentialEncryption();
    ControllerWrapper controllerWrapper = createControllerWrapper(CCONF, sConfCopy, null);
    Credential cred = controllerWrapper.cipherService.wrapExternalCredential("userFoo",
        "credential");
    Principal userWithCredEncrypted = new Principal("userFoo", Principal.PrincipalType.USER, null,
        cred);

    AccessControllerSpi accessController = controllerWrapper.accessController;
    DefaultAccessEnforcer accessEnforcer = controllerWrapper.defaultAccessEnforcer;

    assertAuthorizationFailure(accessEnforcer, NS, userWithCredEncrypted,
        StandardPermission.UPDATE);
    accessController.grant(controllerWrapper.authenticationContext.getPrincipal(),
        Authorizable.fromEntityId(NS), userWithCredEncrypted,
        ImmutableSet.of(StandardPermission.GET, StandardPermission.UPDATE));

    accessEnforcer.enforce(NS, userWithCredEncrypted, StandardPermission.GET);
    accessEnforcer.enforce(NS, userWithCredEncrypted, StandardPermission.UPDATE);
    verify(controllerWrapper.mockMetricsContext, times(2))
        .increment(Constants.Metrics.Authorization.EXTENSION_CHECK_SUCCESS_COUNT, 1);
    verify(controllerWrapper.mockMetricsContext, times(1))
        .increment(Constants.Metrics.Authorization.EXTENSION_CHECK_FAILURE_COUNT, 1);
    verify(controllerWrapper.mockMetricsContext, times(3))
        .gauge(eq(Constants.Metrics.Authorization.EXTENSION_CHECK_MILLIS), any(Long.class));

    // Replaying userFoo's AEAD ciphertext under another username ("bob") must fail
    Principal replayedAsBob = new Principal("bob", Principal.PrincipalType.USER, null, cred);
    assertAuthorizationFailure(accessEnforcer, NS, replayedAsBob, StandardPermission.GET);
  }

  @Test
  public void testAuthEnforceWithBadEncryptedCredential() throws AccessException {
    thrown.expect(UnauthorizedException.class);

    SConfiguration sConfCopy = enableCredentialEncryption();
    String badCipherCred = Base64.getEncoder()
        .encodeToString("invalid encrypted credential".getBytes());

    Principal userWithCredEncrypted = new Principal("userFoo", Principal.PrincipalType.USER, null,
        new Credential(badCipherCred, Credential.CredentialType.EXTERNAL_ENCRYPTED));

    ControllerWrapper controllerWrapper = createControllerWrapper(CCONF, sConfCopy, null);
    AccessControllerSpi accessController = controllerWrapper.accessController;
    DefaultAccessEnforcer accessEnforcer = controllerWrapper.defaultAccessEnforcer;

    accessController.grant(controllerWrapper.authenticationContext.getPrincipal(),
        Authorizable.fromEntityId(NS), userWithCredEncrypted,
        ImmutableSet.of(StandardPermission.GET));

    accessEnforcer.enforce(NS, userWithCredEncrypted, StandardPermission.GET);
  }

  @Test
  public void testIsVisibleWithEncryptedCredential() throws Exception {
    SConfiguration sConfCopy = enableCredentialEncryption();
    ControllerWrapper controllerWrapper = createControllerWrapper(CCONF, sConfCopy, null);
    Credential cred = controllerWrapper.cipherService.wrapExternalCredential("userFoo",
        "credential");
    Principal userWithCredEncrypted = new Principal("userFoo", Principal.PrincipalType.USER, null,
        cred);

    AccessControllerSpi accessController = controllerWrapper.accessController;
    DefaultAccessEnforcer accessEnforcer = controllerWrapper.defaultAccessEnforcer;

    Set<NamespaceId> namespaces = ImmutableSet.of(NS);
    Assert.assertEquals(0, accessEnforcer.isVisible(namespaces, userWithCredEncrypted).size());

    accessController.grant(controllerWrapper.authenticationContext.getPrincipal(),
        Authorizable.fromEntityId(NS), userWithCredEncrypted,
        ImmutableSet.of(StandardPermission.GET, StandardPermission.UPDATE));

    Assert.assertEquals(1, accessEnforcer.isVisible(namespaces, userWithCredEncrypted).size());
    verify(controllerWrapper.mockMetricsContext, times(2))
        .increment(Constants.Metrics.Authorization.NON_INTERNAL_VISIBILITY_CHECK_COUNT, 1);
    verify(controllerWrapper.mockMetricsContext, times(2))
        .gauge(eq(Constants.Metrics.Authorization.EXTENSION_VISIBILITY_MILLIS), any(Long.class));
  }

  @Test
  public void testSpoofedMasterUserNameDoesNotBypassAuthorization()
      throws IOException, AccessException {
    CConfiguration cConfCopy = CConfiguration.copy(CCONF);
    Principal spoofedMaster = new Principal(
        UserGroupInformation.getCurrentUser().getShortUserName(), Principal.PrincipalType.USER);
    ControllerWrapper controllerWrapper = createControllerWrapper(cConfCopy, SCONF, null);
    DefaultAccessEnforcer accessEnforcer = controllerWrapper.defaultAccessEnforcer;

    assertAuthorizationFailure(accessEnforcer, NamespaceId.SYSTEM, spoofedMaster,
        StandardPermission.GET);
    assertAuthorizationFailure(accessEnforcer, NamespaceId.SYSTEM, spoofedMaster,
        EnumSet.allOf(StandardPermission.class));
    Assert.assertTrue(accessEnforcer.isVisible(
        ImmutableSet.of(NS, NamespaceId.SYSTEM), spoofedMaster).isEmpty());
  }

  @Test
  public void testInternalAuthEnforce() throws IOException, AccessException {
    String signedSystemToken = signToken("system", IdentifierType.INTERNAL, Collections.emptyList());
    Principal userWithInternalCred = new Principal("system", Principal.PrincipalType.USER, null,
        new Credential(signedSystemToken, Credential.CredentialType.INTERNAL));
    CConfiguration cConfCopy = CConfiguration.copy(CCONF);
    cConfCopy.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    ControllerWrapper controllerWrapper = createControllerWrapper(
        cConfCopy, SCONF, new NoOpAccessController());
    AccessControllerSpi accessController = controllerWrapper.accessController;
    DefaultAccessEnforcer accessEnforcer = controllerWrapper.defaultAccessEnforcer;

    assertAuthorizationFailureV2(accessController, NS, userWithInternalCred, StandardPermission.GET);
    accessEnforcer.enforce(NS, userWithInternalCred, StandardPermission.GET);
    accessEnforcer.enforce(NS, userWithInternalCred, StandardPermission.UPDATE);
    verify(controllerWrapper.mockMetricsContext, times(2))
        .increment(Constants.Metrics.Authorization.INTERNAL_CHECK_SUCCESS_COUNT, 1);

    // Forged INTERNAL credential must fail closed
    Principal forgedInternal = new Principal("system", Principal.PrincipalType.USER, null,
        new Credential("forged-token", Credential.CredentialType.INTERNAL));
    assertAuthorizationFailure(accessEnforcer, NS, forgedInternal, StandardPermission.GET);
  }

  @Test
  public void testInternalIsVisible() throws IOException, AccessException {
    String signedSystemToken = signToken("system", IdentifierType.INTERNAL, Collections.emptyList());
    Principal userWithInternalCred = new Principal("system", Principal.PrincipalType.USER, null,
        new Credential(signedSystemToken, Credential.CredentialType.INTERNAL));
    CConfiguration cConfCopy = CConfiguration.copy(CCONF);
    cConfCopy.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    ControllerWrapper controllerWrapper = createControllerWrapper(
        cConfCopy, SCONF, new NoOpAccessController());
    AccessControllerSpi accessController = controllerWrapper.accessController;
    DefaultAccessEnforcer accessEnforcer = controllerWrapper.defaultAccessEnforcer;
    Set<EntityId> namespaces = ImmutableSet.of(NS);

    Assert.assertEquals(Collections.emptyMap(),
        accessController.isVisible(namespaces, userWithInternalCred));
    Assert.assertEquals(namespaces, accessEnforcer.isVisible(namespaces, userWithInternalCred));
    verify(controllerWrapper.mockMetricsContext, times(1))
        .increment(Constants.Metrics.Authorization.INTERNAL_VISIBILITY_CHECK_COUNT, 1);
  }

  @Test
  public void testRuntimeAndTaskDelegationAndWorkerTierMatrix()
      throws IOException, AccessException {
    CConfiguration cConfCopy = CConfiguration.copy(CCONF);
    cConfCopy.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    ControllerWrapper wrapper = createControllerWrapper(
        cConfCopy, SCONF, new NoOpAccessController());
    DefaultAccessEnforcer enforcer = wrapper.defaultAccessEnforcer;

    // 1. RUNTIME run-bound token
    ProgramRunId boundRun = APP.program(ProgramType.SPARK, "sparkProg").run(RunIds.generate());
    String runtimeToken = signToken(CLAIMS_CODEC.encodeRuntimeUsername(boundRun),
        IdentifierType.RUNTIME, Collections.emptyList());
    Principal runtimePrincipal = new Principal(Constants.Security.Authentication.RUNTIME_IDENTITY,
        Principal.PrincipalType.USER, null,
        new Credential(runtimeToken, Credential.CredentialType.INTERNAL));

    enforcer.enforce(NS, runtimePrincipal, StandardPermission.GET);
    enforcer.enforce(APP, runtimePrincipal, StandardPermission.GET);
    enforcer.enforce(NS.dataset("ds1"), runtimePrincipal, StandardPermission.UPDATE);
    enforcer.enforce(NS.dataset("localDs." + boundRun.getRun()), runtimePrincipal,
        StandardPermission.DELETE);
    assertAuthorizationFailure(enforcer, NS.dataset("ds1"), runtimePrincipal,
        StandardPermission.DELETE);
    enforcer.enforceOnParent(EntityType.DATASET, NS, runtimePrincipal, StandardPermission.CREATE);
    assertAuthorizationFailure(enforcer, new NamespaceId("other"), runtimePrincipal,
        StandardPermission.GET);
    assertAuthorizationFailure(enforcer, APP, runtimePrincipal, StandardPermission.DELETE);
    assertAuthorizationFailure(enforcer, InstanceId.SELF, runtimePrincipal, StandardPermission.GET);

    // 2. TASK_DELEGATION read-only bound-namespace token with optional exact secure key
    String delegationToken = signToken(Constants.Security.Authentication.TASK_DELEGATION_IDENTITY,
        IdentifierType.TASK_DELEGATION,
        CLAIMS_CODEC.encodeTaskDelegationClaims("task-1", "ns", "alice", "git-pat"));
    Principal delegationPrincipal = new Principal(
        Constants.Security.Authentication.TASK_DELEGATION_IDENTITY, Principal.PrincipalType.USER,
        null, new Credential(delegationToken, Credential.CredentialType.INTERNAL));

    enforcer.enforce(NS, delegationPrincipal, StandardPermission.GET);
    enforcer.enforce(APP, delegationPrincipal, StandardPermission.LIST);
    enforcer.enforce(new SecureKeyId("ns", "git-pat"), delegationPrincipal, StandardPermission.GET);
    assertAuthorizationFailure(enforcer, new SecureKeyId("ns", "other-secret"),
        delegationPrincipal, StandardPermission.GET);
    assertAuthorizationFailure(enforcer, NS, delegationPrincipal, StandardPermission.UPDATE);
    assertAuthorizationFailure(enforcer, new NamespaceId("other"), delegationPrincipal,
        StandardPermission.GET);

    // 3. TASK_WORKER, PREVIEW_RUNNER, and legacy (INTERNAL, "runtime") unconditionally rejected
    String taskWorkerTok = signToken("task-worker-pod", IdentifierType.TASK_WORKER,
        Collections.emptyList());
    Principal taskWorker = new Principal("task-worker-pod", Principal.PrincipalType.USER, null,
        new Credential(taskWorkerTok, Credential.CredentialType.INTERNAL));
    assertAuthorizationFailure(enforcer, NS, taskWorker, StandardPermission.GET);
    Assert.assertTrue(enforcer.isVisible(ImmutableSet.of(NS), taskWorker).isEmpty());

    String previewTok = signToken("preview-pod", IdentifierType.PREVIEW_RUNNER,
        Collections.emptyList());
    Principal previewRunner = new Principal("preview-pod", Principal.PrincipalType.USER, null,
        new Credential(previewTok, Credential.CredentialType.INTERNAL));
    assertAuthorizationFailure(enforcer, NS, previewRunner, StandardPermission.GET);
    Assert.assertTrue(enforcer.isVisible(ImmutableSet.of(NS), previewRunner).isEmpty());

    String legacyRuntimeTok = signToken(Constants.Security.Authentication.RUNTIME_IDENTITY,
        IdentifierType.INTERNAL, Collections.emptyList());
    Principal legacyRuntime = new Principal(Constants.Security.Authentication.RUNTIME_IDENTITY,
        Principal.PrincipalType.USER, null,
        new Credential(legacyRuntimeTok, Credential.CredentialType.INTERNAL));
    assertAuthorizationFailure(enforcer, NS, legacyRuntime, StandardPermission.GET);
    Assert.assertTrue(enforcer.isVisible(ImmutableSet.of(NS), legacyRuntime).isEmpty());
  }

  @Test
  public void testMetricsContextNotCalledIfDisabled() throws IOException, AccessException {
    Principal aliceAuth = new Principal("alice", Principal.PrincipalType.USER, null,
        new Credential(signToken("alice", IdentifierType.EXTERNAL, Collections.emptyList()),
            Credential.CredentialType.EXTERNAL));
    CConfiguration cConfCopy = CConfiguration.copy(CCONF);
    cConfCopy.setBoolean(Constants.Metrics.AUTHORIZATION_METRICS_ENABLED, false);
    ControllerWrapper controllerWrapper = createControllerWrapper(cConfCopy, SCONF, null);
    AccessControllerSpi accessController = controllerWrapper.accessController;
    DefaultAccessEnforcer accessEnforcer = controllerWrapper.defaultAccessEnforcer;
    accessController.grant(controllerWrapper.authenticationContext.getPrincipal(),
        Authorizable.fromEntityId(NS), ALICE,
        ImmutableSet.of(StandardPermission.GET, StandardPermission.UPDATE));
    accessEnforcer.enforce(NS, aliceAuth,
        ImmutableSet.of(StandardPermission.GET, StandardPermission.UPDATE));
    verify(controllerWrapper.mockMetricsContext, times(0))
        .increment(any(String.class), any(Long.class));
    verify(controllerWrapper.mockMetricsContext, times(0))
        .gauge(any(String.class), any(Long.class));
  }

  private SConfiguration enableCredentialEncryption() {
    SConfiguration sConfCopy = SConfiguration.copy(SCONF);
    sConfCopy.set(Constants.Security.Authentication.USER_CREDENTIAL_ENCRYPTION_ENABLED, "true");
    return sConfCopy;
  }

  private void verifyDisabled(CConfiguration cConf) throws IOException, AccessException {
    ControllerWrapper controllerWrapper = createControllerWrapper(cConf, SCONF, null);
    AccessControllerSpi accessController = controllerWrapper.accessController;
    DefaultAccessEnforcer authEnforcementService = controllerWrapper.defaultAccessEnforcer;
    DatasetId ds = NS.dataset("ds");
    accessController.grant(controllerWrapper.authenticationContext.getPrincipal(),
        Authorizable.fromEntityId(ds), BOB, ImmutableSet.of(StandardPermission.UPDATE));
    authEnforcementService.enforce(NS, ALICE, StandardPermission.UPDATE);
    authEnforcementService.enforce(ds, BOB, StandardPermission.UPDATE);
    authEnforcementService.enforce(NS, BOB, StandardPermission.GET);
    authEnforcementService.enforce(ds, BOB, StandardPermission.GET);
    Assert.assertEquals(2,
        authEnforcementService.isVisible(ImmutableSet.<EntityId>of(NS, ds), BOB).size());
    verify(controllerWrapper.mockMetricsContext, times(0))
        .increment(any(String.class), any(Long.class));
    verify(controllerWrapper.mockMetricsContext, times(0))
        .gauge(any(String.class), any(Long.class));
  }

  private void assertAuthorizationFailure(AccessEnforcer authEnforcementService,
      EntityId entityId, Principal principal,
      Permission permission) throws AccessException {
    try {
      authEnforcementService.enforce(entityId, principal, permission);
      Assert.fail(String.format("Expected %s to not have '%s' privilege on %s but it does.",
          principal, permission, entityId));
    } catch (UnauthorizedException expected) {
      // expected
    }
  }

  private void assertAuthorizationFailure(AccessEnforcer authEnforcementService,
      EntityType entityType,
      EntityId parentId, Principal principal,
      Permission permission) throws AccessException {
    try {
      authEnforcementService.enforceOnParent(entityType, parentId, principal, permission);
      Assert.fail(String.format("Expected %s to not have '%s' privilege on %s in %s but it does.",
          principal, permission, entityType, parentId));
    } catch (UnauthorizedException expected) {
      // expected
    }
  }

  private void assertAuthorizationFailure(AccessEnforcer authEnforcementService,
      EntityId entityId, Principal principal,
      Set<? extends Permission> permissions) throws AccessException {
    try {
      authEnforcementService.enforce(entityId, principal, permissions);
      Assert.fail(String.format("Expected %s to not have '%s' privileges on %s but it does.",
          principal, permissions, entityId));
    } catch (UnauthorizedException expected) {
      // expected
    }
  }

  private void assertAuthorizationFailureV2(AccessEnforcerSpi authEnforcementService,
      EntityId entityId, Principal principal,
      Permission permission) throws AccessException {
    try {
      authEnforcementService.enforce(entityId, principal, permission);
      Assert.fail(String.format("Expected %s to not have '%s' privilege on %s but it does.",
          principal, permission, entityId));
    } catch (UnauthorizedException expected) {
      // expected
    }
  }

  @Test
  public void testExpectedMetricsTagsForEntityId() {
    String namespaceName = "namespace";
    NamespaceId namespaceId = new NamespaceId(namespaceName);
    Map<String, String> expectedTags = new HashMap<>();
    expectedTags.put(Constants.Metrics.Tag.NAMESPACE, namespaceName);
    Map<String, String> tags = SecurityMetricsService.createEntityIdMetricsTags(namespaceId);
    Assert.assertEquals(expectedTags, tags);
  }

  @Test
  public void testExpectedMetricsTagsForChildEntityId() {
    String namespaceName = "namespace";
    NamespaceId namespaceId = new NamespaceId(namespaceName);
    String appName = "app";
    ApplicationId applicationId = namespaceId.app(appName);
    String programName = "program";
    ProgramId programId = applicationId.program(ProgramType.SPARK, programName);
    Map<String, String> expectedTags = new HashMap<>();
    expectedTags.put(Constants.Metrics.Tag.NAMESPACE, namespaceName);
    expectedTags.put(Constants.Metrics.Tag.APP, appName);
    expectedTags.put(Constants.Metrics.Tag.PROGRAM, programName);
    expectedTags.put(Constants.Metrics.Tag.PROGRAM_TYPE,
        ProgramTypeMetricTag.getTagName(programId.getType()));
    Map<String, String> tags = SecurityMetricsService.createEntityIdMetricsTags(programId);
    Assert.assertEquals(expectedTags, tags);
  }

  @Test
  public void testDefaultNamespaceTagForEntityIdWithNoNamespace() {
    Map<String, String> expectedTags = new HashMap<>();
    expectedTags.put(Constants.Metrics.Tag.NAMESPACE, "system");
    expectedTags.put(Constants.Metrics.Tag.INSTANCE_ID, "");
    Map<String, String> tags = SecurityMetricsService.createEntityIdMetricsTags(InstanceId.SELF);

    Assert.assertEquals(expectedTags, tags);
  }
}
