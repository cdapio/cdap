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

package io.cdap.cdap.messaging.server;

import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.Scopes;
import com.google.inject.TypeLiteral;
import com.google.inject.name.Names;
import com.google.inject.util.Modules;
import io.cdap.cdap.api.common.Bytes;
import io.cdap.cdap.api.dataset.lib.CloseableIterator;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.api.security.AccessException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.guice.InMemoryDiscoveryModule;
import io.cdap.cdap.common.guice.NoOpAuditLogModule;
import io.cdap.cdap.common.guice.RemoteAuthenticatorModules;
import io.cdap.cdap.common.internal.remote.DefaultInternalAuthenticator;
import io.cdap.cdap.common.internal.remote.InternalAuthenticator;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.messaging.DefaultMessageFetchRequest;
import io.cdap.cdap.messaging.DefaultTopicMetadata;
import io.cdap.cdap.messaging.client.DefaultClientMessagingService;
import io.cdap.cdap.messaging.client.StoreRequestBuilder;
import io.cdap.cdap.messaging.guice.MessagingServerRuntimeModule;
import io.cdap.cdap.messaging.spi.MessagingService;
import io.cdap.cdap.messaging.spi.RawMessage;
import io.cdap.cdap.messaging.spi.RollbackDetail;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.TopicId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.auth.context.AuthenticationContextModules;
import io.cdap.cdap.security.authorization.AuthorizationEnforcementModule;
import io.cdap.cdap.security.authorization.DefaultAccessEnforcer;
import io.cdap.cdap.security.authorization.InternalAccessEnforcer;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.guice.HttpServerSecurityModule;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.authentication.UnauthenticatedException;
import io.cdap.cdap.security.spi.authenticator.RemoteAuthenticator;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.common.http.HttpMethod;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpRequests;
import io.cdap.common.http.HttpResponse;
import java.io.File;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URL;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;
import org.apache.tephra.TxConstants;
import org.apache.twill.discovery.DiscoveryService;
import org.apache.twill.discovery.DiscoveryServiceClient;
import org.apache.twill.discovery.InMemoryDiscoveryService;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Tests internal-auth enforcement across {@link MetadataHandler}, {@link StoreHandler},
 * {@link FetchHandler}, and {@link io.cdap.cdap.messaging.client.AbstractClientMessagingService}.
 */
public class MessagingHandlersInternalAuthTest {

  @ClassRule
  public static final TemporaryFolder TEMP_FOLDER = new TemporaryFolder();

  private static final long TOKEN_TTL_MILLIS = TimeUnit.MINUTES.toMillis(5);
  private static final NamespaceId USER_NS = new NamespaceId("bankb");
  private static final TopicId USER_TOPIC = USER_NS.topic("secrets");
  private static final TopicId USER_METRICS_TOPIC = USER_NS.topic("metrics0");
  private static final TopicId SYSTEM_METRICS_TOPIC = NamespaceId.SYSTEM.topic("metrics0");
  private static final TopicId SYSTEM_METRICS_LAST_TOPIC = NamespaceId.SYSTEM.topic("metrics9");
  private static final TopicId SYSTEM_METRICS_OOB_TOPIC = NamespaceId.SYSTEM.topic("metrics10");
  private static final TopicId SYSTEM_AUDIT_TOPIC = NamespaceId.SYSTEM.topic("auditlogevent0");
  private static final TopicId SYSTEM_PREVIEW_TOPIC = NamespaceId.SYSTEM.topic("preview");
  private static final TopicId SYSTEM_PREVIEW_LOG_TOPIC = NamespaceId.SYSTEM.topic("previewlog0");
  private static final TopicId SYSTEM_STATUS_TOPIC = NamespaceId.SYSTEM.topic("programstatus");

  private static final AtomicReference<Principal> CALLER = new AtomicReference<>();

  private static File tempDir;
  private static MessagingHttpService httpService;
  private static DiscoveryServiceClient discoveryServiceClient;
  private static TokenManager tokenManager;
  private static Codec<AccessToken> accessTokenCodec;
  private static MessagingService client;
  private static URL baseUrl;

  @BeforeClass
  public static void setup() throws Exception {
    File localDataDir = TEMP_FOLDER.newFolder();
    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, localDataDir.getAbsolutePath());
    cConf.set(Constants.MessagingSystem.HTTP_SERVER_BIND_ADDRESS,
        InetAddress.getLocalHost().getHostName());
    cConf.setLong(TxConstants.Manager.CFG_TX_MAX_LIFETIME, 10000000000L);
    // Explicitly disable user RBAC to prove TMS internal auth does not depend on it.
    cConf.setBoolean(Constants.Security.Authorization.ENABLED, false);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    tempDir = new File(localDataDir, cConf.get(Constants.AppFabric.TEMP_DIR));

    Injector injector = Guice.createInjector(
        new ConfigModule(cConf),
        new IOModule(),
        RemoteAuthenticatorModules.getNoOpModule(),
        new InMemoryDiscoveryModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new MessagingServerRuntimeModule().getInMemoryModules(),
        new NoOpAuditLogModule(),
        new UserCredentialAeadEncryptionModule(),
        new HttpServerSecurityModule(HttpServerSecurityModule.Profile.STRICT),
        Modules.override(new AuthorizationEnforcementModule().getNoOpModules()).with(
            new AbstractModule() {
              @Override
              protected void configure() {
                bind(MetricsCollectionService.class).toInstance(new NoOpMetricsCollectionService());
                bind(AuthenticationContext.class).toInstance(CALLER::get);
                bind(InternalAuthenticator.class).to(DefaultInternalAuthenticator.class);
                bind(AccessEnforcer.class)
                    .annotatedWith(Names.named(DefaultAccessEnforcer.INTERNAL_ACCESS_ENFORCER))
                    .to(InternalAccessEnforcer.class).in(Scopes.SINGLETON);
              }
            })
    );

    tokenManager = injector.getInstance(TokenManager.class);
    Services.startAndWait(tokenManager);
    accessTokenCodec = injector.getInstance(
        Key.get(new TypeLiteral<
            Codec<AccessToken>>() {
        }));

    httpService = injector.getInstance(MessagingHttpService.class);
    Services.startAndWait(httpService);

    discoveryServiceClient = injector.getInstance(DiscoveryServiceClient.class);
    InetSocketAddress bindAddress = discoveryServiceClient
        .discover(Constants.Service.MESSAGING_SERVICE)
        .iterator().next().getSocketAddress();
    baseUrl = new URL("http", bindAddress.getHostName(), bindAddress.getPort(), "");
    client = new DefaultClientMessagingService(injector.getInstance(RemoteClientFactory.class),
        false);

    // Pre-create topics using a valid signed system token.
    CALLER.set(signedInternalPrincipal("cdap"));
    for (TopicId topic : new TopicId[]{
        USER_TOPIC, USER_METRICS_TOPIC, SYSTEM_METRICS_TOPIC, SYSTEM_METRICS_LAST_TOPIC,
        SYSTEM_METRICS_OOB_TOPIC, SYSTEM_AUDIT_TOPIC, SYSTEM_PREVIEW_TOPIC,
        SYSTEM_PREVIEW_LOG_TOPIC, SYSTEM_STATUS_TOPIC}) {
      client.createTopic(new DefaultTopicMetadata(topic));
    }
  }

  @AfterClass
  public static void tearDown() {
    if (httpService != null) {
      Services.stopAndWait(httpService);
    }
    if (tokenManager != null) {
      Services.stopAndWait(tokenManager);
    }
  }

  @Before
  public void resetCaller() {
    CALLER.set(null);
  }

  @Test
  public void testSignedSystemInternalTokenAllowedOnAllEndpoints() throws Exception {
    CALLER.set(signedInternalPrincipal("cdap"));

    TopicId ephemeral = USER_NS.topic("ephemeral");
    client.createTopic(new DefaultTopicMetadata(ephemeral));
    client.updateTopic(new DefaultTopicMetadata(ephemeral, Collections.singletonMap("k", "v")));
    Assert.assertEquals("v", client.getTopicMetadataProperties(ephemeral).get("k"));
    Assert.assertTrue(client.listTopics(USER_NS).contains(ephemeral));

    client.publish(StoreRequestBuilder.of(ephemeral).addPayload("hello").build());
    RollbackDetail rollback = client.publish(
        StoreRequestBuilder.of(ephemeral).setTransaction(100L).addPayload("tx").build());
    Assert.assertNotNull(rollback);
    client.storePayload(
        StoreRequestBuilder.of(ephemeral).setTransaction(101L).addPayload("payload").build());
    client.rollback(ephemeral, rollback);

    try (CloseableIterator<RawMessage> it =
        client.fetch(new DefaultMessageFetchRequest.Builder().setTopicId(ephemeral).build())) {
      Assert.assertTrue(it.hasNext());
      Assert.assertEquals("hello", Bytes.toString(it.next().getPayload()));
    }

    client.deleteTopic(ephemeral);
  }

  @Test
  public void testExternalUserRejectedOnAllEndpointsAndNamespaces() throws Exception {
    // Unsigned external token -> 401 UnauthenticatedException
    CALLER.set(new Principal("alice", Principal.PrincipalType.USER,
        new Credential("external-user-token", Credential.CredentialType.EXTERNAL)));

    assertAllEndpointsRejected(USER_TOPIC, UnauthenticatedException.class);
    assertAllEndpointsRejected(SYSTEM_METRICS_TOPIC, UnauthenticatedException.class);
    assertAllEndpointsRejected(SYSTEM_STATUS_TOPIC, UnauthenticatedException.class);

    // Valid signed EXTERNAL token -> 403 UnauthorizedException (authenticated, disallowed tier)
    long now = System.currentTimeMillis();
    CALLER.set(signedPrincipal("alice", UserIdentity.IdentifierType.EXTERNAL,
        now, now + TOKEN_TTL_MILLIS, Credential.CredentialType.EXTERNAL));
    assertAllEndpointsRejected(USER_TOPIC, UnauthorizedException.class);
    assertAllEndpointsRejected(SYSTEM_METRICS_TOPIC, UnauthorizedException.class);
    assertAllEndpointsRejected(SYSTEM_STATUS_TOPIC, UnauthorizedException.class);
  }

  @Test
  public void testExternalUserRejectedBeforeBodyParsingOrSpillFileCreation() throws Exception {
    CALLER.set(new Principal("alice", Principal.PrincipalType.USER,
        new Credential("external-user-token", Credential.CredentialType.EXTERNAL)));

    long now = System.currentTimeMillis();
    Principal externalUser = signedPrincipal("alice", UserIdentity.IdentifierType.EXTERNAL,
        now, now + TOKEN_TTL_MILLIS);
    String externalHeader = Credential.CredentialType.EXTERNAL.getQualifiedName() + " "
        + externalUser.getFullCredential().getValue();

    int beforeCount = countTempFiles();
    HttpResponse publishResp = HttpRequests.execute(
        HttpRequest.post(new URL(baseUrl, "/v1/namespaces/bankb/topics/secrets/publish"))
            .addHeader(Constants.Security.Headers.USER_ID, "alice")
            .addHeader(Constants.Security.Headers.RUNTIME_TOKEN, externalHeader)
            .withBody("not-valid-avro-payload")
            .build());
    Assert.assertEquals(403, publishResp.getResponseCode());
    Assert.assertEquals(beforeCount, countTempFiles());

    HttpResponse storeResp = HttpRequests.execute(
        HttpRequest.post(new URL(baseUrl, "/v1/namespaces/bankb/topics/secrets/store"))
            .addHeader(Constants.Security.Headers.USER_ID, "alice")
            .addHeader(Constants.Security.Headers.RUNTIME_TOKEN, externalHeader)
            .withBody("not-valid-avro-payload")
            .build());
    Assert.assertEquals(403, storeResp.getResponseCode());
    Assert.assertEquals(beforeCount, countTempFiles());
  }

  @Test
  public void testForgedEmptyAndMissingCredentialsRejected() throws Exception {
    // Forged INTERNAL token (invalid Base64 / signature)
    CALLER.set(new Principal("cdap", Principal.PrincipalType.USER,
        new Credential("not-a-valid-token", Credential.CredentialType.INTERNAL)));
    assertAllEndpointsRejected(USER_TOPIC, UnauthenticatedException.class);

    // Crafted Base64 payload ("AgE=") that triggers NegativeArraySizeException in BinaryDecoder
    CALLER.set(new Principal("cdap", Principal.PrincipalType.USER,
        new Credential("AgE=", Credential.CredentialType.INTERNAL)));
    assertAllEndpointsRejected(USER_TOPIC, UnauthenticatedException.class);

    // Expired signed INTERNAL token
    long expiredAt = System.currentTimeMillis() - TimeUnit.MINUTES.toMillis(1);
    CALLER.set(signedPrincipal("cdap", UserIdentity.IdentifierType.INTERNAL,
        expiredAt - TOKEN_TTL_MILLIS, expiredAt));
    assertAllEndpointsRejected(USER_TOPIC, UnauthenticatedException.class);

    // Signed token with EXTERNAL identifier type presented on CDAP-Internal wire type -> 401
    long now = System.currentTimeMillis();
    CALLER.set(signedPrincipal("alice", UserIdentity.IdentifierType.EXTERNAL,
        now, now + TOKEN_TTL_MILLIS));
    assertAllEndpointsRejected(USER_TOPIC, UnauthenticatedException.class);

    // Empty INTERNAL token
    CALLER.set(new Principal("cdap", Principal.PrincipalType.USER,
        new Credential("", Credential.CredentialType.INTERNAL)));
    assertAllEndpointsRejected(USER_TOPIC, UnauthenticatedException.class);

    // Missing credential
    CALLER.set(new Principal("cdap", Principal.PrincipalType.USER, (Credential) null));
    assertAllEndpointsRejected(USER_TOPIC, UnauthenticatedException.class);
    assertThrowsException(UnauthenticatedException.class, () ->
        client.publish(StoreRequestBuilder.of(SYSTEM_METRICS_TOPIC).addPayload("msg").build()));

    // Null principal
    CALLER.set(null);
    assertAllEndpointsRejected(USER_TOPIC, UnauthenticatedException.class);
    assertThrowsException(UnauthenticatedException.class, () ->
        client.publish(StoreRequestBuilder.of(SYSTEM_METRICS_TOPIC).addPayload("msg").build()));
  }

  @Test
  public void testSignedRuntimeIdentityRejectedOnAllEndpoints() throws Exception {
    CALLER.set(signedInternalPrincipal(Constants.Security.Authentication.RUNTIME_IDENTITY));

    assertAllEndpointsRejected(USER_TOPIC, UnauthenticatedException.class);
    assertAllEndpointsRejected(SYSTEM_METRICS_TOPIC, UnauthenticatedException.class);
    assertAllEndpointsRejected(SYSTEM_STATUS_TOPIC, UnauthenticatedException.class);
  }

  @Test
  public void testSignedWorkerRoleTokensEnforceSplitTopicsAndExcludeAudit() throws Exception {
    long now = System.currentTimeMillis();

    // Signed TASK_WORKER role token (with mandatory pod:<id> claim): allowed on metrics ONLY.
    TokenClaimsCodec claimsCodec =
        new TokenClaimsCodec();
    CALLER.set(signedPrincipal(Constants.Security.Authentication.TASK_WORKER_IDENTITY,
        UserIdentity.IdentifierType.TASK_WORKER,
        claimsCodec.encodeWorkerRoleClaims("task-worker-pod-1", null), now,
        now + TOKEN_TTL_MILLIS));
    client.publish(StoreRequestBuilder.of(SYSTEM_METRICS_TOPIC).addPayload("tw-m0").build());
    client.publish(StoreRequestBuilder.of(SYSTEM_METRICS_LAST_TOPIC).addPayload("tw-m9").build());
    assertThrowsException(UnauthorizedException.class, () ->
        client.publish(StoreRequestBuilder.of(SYSTEM_PREVIEW_TOPIC).addPayload("tw-prev").build()));
    assertThrowsException(UnauthorizedException.class, () ->
        client.publish(
            StoreRequestBuilder.of(SYSTEM_PREVIEW_LOG_TOPIC).addPayload("tw-plog").build()));
    assertThrowsException(UnauthorizedException.class, () ->
        client.publish(StoreRequestBuilder.of(SYSTEM_AUDIT_TOPIC).addPayload("tw-audit").build()));
    assertThrowsException(UnauthorizedException.class, () ->
        client.publish(StoreRequestBuilder.of(SYSTEM_STATUS_TOPIC).addPayload("tw-stat").build()));
    assertThrowsException(UnauthorizedException.class, () ->
        client.publish(StoreRequestBuilder.of(USER_TOPIC).addPayload("tw-user").build()));

    // Signed PREVIEW_RUNNER role token (with mandatory pod:<id> claim): allowed on preview + metrics.
    CALLER.set(signedPrincipal(Constants.Security.Authentication.PREVIEW_RUNNER_IDENTITY,
        UserIdentity.IdentifierType.PREVIEW_RUNNER,
        claimsCodec.encodeWorkerRoleClaims("preview-runner-pod-1", null), now,
        now + TOKEN_TTL_MILLIS));
    client.publish(StoreRequestBuilder.of(SYSTEM_PREVIEW_TOPIC).addPayload("pr-prev").build());
    client.publish(StoreRequestBuilder.of(SYSTEM_PREVIEW_LOG_TOPIC).addPayload("pr-plog").build());
    client.publish(StoreRequestBuilder.of(SYSTEM_METRICS_TOPIC).addPayload("pr-m0").build());
    assertThrowsException(UnauthorizedException.class, () ->
        client.publish(StoreRequestBuilder.of(SYSTEM_AUDIT_TOPIC).addPayload("pr-audit").build()));
    assertThrowsException(UnauthorizedException.class, () ->
        client.publish(StoreRequestBuilder.of(SYSTEM_STATUS_TOPIC).addPayload("pr-stat").build()));
    assertThrowsException(UnauthorizedException.class, () ->
        client.publish(StoreRequestBuilder.of(USER_TOPIC).addPayload("pr-user").build()));
  }

  @Test
  public void testWorkerPlaceholderBackdoorRejectedOnAllTopics() throws Exception {
    // EXTERNAL credential carrying the legacy worker placeholder string must be rejected (401).
    String legacyPlaceholder = "empty-worker-user-credential";
    CALLER.set(new Principal("alice", Principal.PrincipalType.USER,
        new Credential(legacyPlaceholder,
            Credential.CredentialType.EXTERNAL)));
    assertThrowsException(UnauthenticatedException.class, () ->
        client.publish(StoreRequestBuilder.of(SYSTEM_METRICS_TOPIC).addPayload("forged").build()));

    // Legacy empty-worker-user-credential (INTERNAL) backdoor is unconditionally removed:
    // workers must authenticate with signed TASK_WORKER or PREVIEW_RUNNER role tokens.
    CALLER.set(new Principal("empty-worker-user-id", Principal.PrincipalType.USER,
        new Credential(legacyPlaceholder,
            Credential.CredentialType.INTERNAL)));
    assertThrowsException(UnauthenticatedException.class, () ->
        client.publish(StoreRequestBuilder.of(SYSTEM_METRICS_TOPIC).addPayload("m1").build()));
    assertThrowsException(UnauthenticatedException.class, () ->
        client.publish(StoreRequestBuilder.of(SYSTEM_METRICS_LAST_TOPIC).addPayload("m9").build()));
    assertThrowsException(UnauthenticatedException.class, () ->
        client.publish(StoreRequestBuilder.of(SYSTEM_AUDIT_TOPIC).addPayload("a1").build()));
    assertThrowsException(UnauthenticatedException.class, () ->
        client.publish(StoreRequestBuilder.of(SYSTEM_PREVIEW_TOPIC).addPayload("p1").build()));
    assertThrowsException(UnauthenticatedException.class, () ->
        client.publish(StoreRequestBuilder.of(SYSTEM_PREVIEW_LOG_TOPIC).addPayload("l1").build()));
    assertThrowsException(UnauthenticatedException.class, () ->
        client.publish(StoreRequestBuilder.of(SYSTEM_METRICS_OOB_TOPIC).addPayload("m10").build()));
    assertThrowsException(UnauthenticatedException.class, () ->
        client.publish(StoreRequestBuilder.of(SYSTEM_STATUS_TOPIC).addPayload("forged").build()));
    assertThrowsException(UnauthenticatedException.class, () ->
        client.publish(StoreRequestBuilder.of(USER_TOPIC).addPayload("forged").build()));
    assertThrowsException(UnauthenticatedException.class, () ->
        client.publish(StoreRequestBuilder.of(USER_METRICS_TOPIC).addPayload("forged").build()));
    assertAllEndpointsRejected(SYSTEM_METRICS_TOPIC, UnauthenticatedException.class);
  }

  @Test
  public void testInternalAuthDisabledAllowsUnauthenticatedRequests() throws Exception {
    CConfiguration disabledConf = CConfiguration.create();
    disabledConf.set(Constants.CFG_LOCAL_DATA_DIR, TEMP_FOLDER.newFolder().getAbsolutePath());
    disabledConf.set(Constants.MessagingSystem.HTTP_SERVER_BIND_ADDRESS,
        InetAddress.getLocalHost().getHostName());
    disabledConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, false);

    InMemoryDiscoveryService isolatedDiscovery = new InMemoryDiscoveryService();
    Injector injector = Guice.createInjector(
        new ConfigModule(disabledConf),
        new IOModule(),
        RemoteAuthenticatorModules.getNoOpModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new MessagingServerRuntimeModule().getInMemoryModules(),
        new NoOpAuditLogModule(),
        new UserCredentialAeadEncryptionModule(),
        new HttpServerSecurityModule(HttpServerSecurityModule.Profile.STRICT),
        Modules.override(new AuthorizationEnforcementModule().getNoOpModules()).with(
            new AbstractModule() {
              @Override
              protected void configure() {
                bind(DiscoveryService.class).toInstance(isolatedDiscovery);
                bind(DiscoveryServiceClient.class).toInstance(isolatedDiscovery);
                bind(MetricsCollectionService.class).toInstance(new NoOpMetricsCollectionService());
                bind(AuthenticationContext.class).toInstance(() -> null);
                bind(InternalAuthenticator.class).to(DefaultInternalAuthenticator.class);
                bind(AccessEnforcer.class)
                    .annotatedWith(Names.named(DefaultAccessEnforcer.INTERNAL_ACCESS_ENFORCER))
                    .to(InternalAccessEnforcer.class).in(Scopes.SINGLETON);
              }
            })
    );

    MessagingHttpService localService = injector.getInstance(MessagingHttpService.class);
    Services.startAndWait(localService);
    try {
      MessagingService localClient = new DefaultClientMessagingService(
          injector.getInstance(RemoteClientFactory.class), false);
      TopicId topic = USER_NS.topic("unauth");
      localClient.createTopic(new DefaultTopicMetadata(topic));
      localClient.publish(StoreRequestBuilder.of(topic).addPayload("ok").build());
      Assert.assertTrue(localClient.listTopics(USER_NS).contains(topic));
      try (CloseableIterator<RawMessage> it =
          localClient.fetch(new DefaultMessageFetchRequest.Builder().setTopicId(topic).build())) {
        Assert.assertTrue(it.hasNext());
        Assert.assertEquals("ok", Bytes.toString(it.next().getPayload()));
      }
    } finally {
      Services.stopAndWait(localService);
    }
  }

  @Test
  public void testNoOpAccessControllerAllowsUnauthenticatedRequestsWhenInternalAuthEnabled()
      throws Exception {
    CConfiguration enabledConf = CConfiguration.create();
    enabledConf.set(Constants.CFG_LOCAL_DATA_DIR, TEMP_FOLDER.newFolder().getAbsolutePath());
    enabledConf.set(Constants.MessagingSystem.HTTP_SERVER_BIND_ADDRESS,
        InetAddress.getLoopbackAddress().getHostAddress());
    enabledConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);

    InMemoryDiscoveryService isolatedDiscovery = new InMemoryDiscoveryService();
    Injector injector = Guice.createInjector(
        new ConfigModule(enabledConf),
        RemoteAuthenticatorModules.getNoOpModule(),
        new AuthorizationEnforcementModule().getNoOpModules(),
        new MessagingServerRuntimeModule().getInMemoryModules(),
        new NoOpAuditLogModule(),
        new UserCredentialAeadEncryptionModule(),
        new HttpServerSecurityModule(HttpServerSecurityModule.Profile.PREVIEW_RUNNER),
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(DiscoveryService.class).toInstance(isolatedDiscovery);
            bind(DiscoveryServiceClient.class).toInstance(isolatedDiscovery);
            bind(MetricsCollectionService.class).toInstance(new NoOpMetricsCollectionService());
            bind(AuthenticationContext.class).toInstance(() -> null);
            bind(InternalAuthenticator.class).to(DefaultInternalAuthenticator.class);
          }
        }
    );

    MessagingHttpService localService = injector.getInstance(MessagingHttpService.class);
    Services.startAndWait(localService);
    try {
      MessagingService localClient = new DefaultClientMessagingService(
          injector.getInstance(RemoteClientFactory.class), false);
      TopicId topic = USER_NS.topic("noop-local");
      localClient.createTopic(new DefaultTopicMetadata(topic));
      localClient.publish(StoreRequestBuilder.of(topic).addPayload("local-ok").build());
      Assert.assertTrue(localClient.listTopics(USER_NS).contains(topic));
      try (CloseableIterator<RawMessage> it =
          localClient.fetch(new DefaultMessageFetchRequest.Builder().setTopicId(topic).build())) {
        Assert.assertTrue(it.hasNext());
        Assert.assertEquals("local-ok", Bytes.toString(it.next().getPayload()));
      }
    } finally {
      Services.stopAndWait(localService);
    }
  }

  @Test
  public void testSecurityEnabledChannelHandlerWithMasterAuthenticationContext() throws Exception {
    CConfiguration secConf = CConfiguration.create();
    secConf.set(Constants.CFG_LOCAL_DATA_DIR, TEMP_FOLDER.newFolder().getAbsolutePath());
    secConf.set(Constants.MessagingSystem.HTTP_SERVER_BIND_ADDRESS,
        InetAddress.getLocalHost().getHostName());
    secConf.setBoolean(Constants.Security.ENABLED, true);
    secConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);

    InMemoryDiscoveryService isolatedDiscovery = new InMemoryDiscoveryService();
    Injector injector = Guice.createInjector(
        new ConfigModule(secConf),
        new IOModule(),
        RemoteAuthenticatorModules.getNoOpModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new AuthenticationContextModules().getMasterModule(),
        new MessagingServerRuntimeModule().getInMemoryModules(),
        new NoOpAuditLogModule(),
        new UserCredentialAeadEncryptionModule(),
        new HttpServerSecurityModule(HttpServerSecurityModule.Profile.STRICT),
        Modules.override(new AuthorizationEnforcementModule().getNoOpModules()).with(
            new AbstractModule() {
              @Override
              protected void configure() {
                bind(DiscoveryService.class).toInstance(isolatedDiscovery);
                bind(DiscoveryServiceClient.class).toInstance(isolatedDiscovery);
                bind(MetricsCollectionService.class).toInstance(new NoOpMetricsCollectionService());
                bind(AccessEnforcer.class)
                    .annotatedWith(Names.named(DefaultAccessEnforcer.INTERNAL_ACCESS_ENFORCER))
                    .to(InternalAccessEnforcer.class).in(Scopes.SINGLETON);
              }
            })
    );

    TokenManager localTokenManager = injector.getInstance(TokenManager.class);
    Services.startAndWait(localTokenManager);
    MessagingHttpService localService = injector.getInstance(MessagingHttpService.class);
    Services.startAndWait(localService);
    try {
      InetSocketAddress addr = isolatedDiscovery.discover(Constants.Service.MESSAGING_SERVICE)
          .iterator().next().getSocketAddress();
      URL localUrl = new URL("http", addr.getHostName(), addr.getPort(), "");

      // Unauthenticated HTTP request -> StrictCredentialVerifier rejects with 401
      HttpResponse unauthResp = HttpRequests.execute(
          HttpRequest.get(new URL(localUrl, "/v1/namespaces/bankb/topics")).build());
      Assert.assertEquals(401, unauthResp.getResponseCode());

      // Signed CDAP-Internal token in X-CDAP-Runtime-Token header -> 200
      Codec<AccessToken> localCodec = injector.getInstance(
          Key.get(new TypeLiteral<
              Codec<AccessToken>>() {
          }));
      long now = System.currentTimeMillis();
      AccessToken signed = localTokenManager.signIdentifier(new UserIdentity("cdap",
          UserIdentity.IdentifierType.INTERNAL, Collections.emptyList(), now,
          now + TOKEN_TTL_MILLIS));
      String encoded = Base64.getEncoder().encodeToString(localCodec.encode(signed));
      HttpResponse authResp = HttpRequests.execute(
          HttpRequest.get(new URL(localUrl, "/v1/namespaces/bankb/topics"))
              .addHeader(Constants.Security.Headers.USER_ID, "cdap")
              .addHeader(Constants.Security.Headers.RUNTIME_TOKEN,
                  Credential.CredentialType.INTERNAL.getQualifiedName() + " " + encoded)
              .build());
      Assert.assertEquals(200, authResp.getResponseCode());
    } finally {
      Services.stopAndWait(localService);
      Services.stopAndWait(localTokenManager);
    }
  }

  @Test
  public void testClientMessagingServiceClearsAndRestoresUserDetails() throws Exception {
    CALLER.set(signedInternalPrincipal("cdap"));

    AtomicReference<String> seenUserId = new AtomicReference<>("unset");
    AtomicReference<Credential> seenCredential = new AtomicReference<>(
        new Credential("unset", Credential.CredentialType.EXTERNAL));
    AtomicReference<String> seenUserIp = new AtomicReference<>("unset");

    RemoteAuthenticator capturingAuthenticator = new RemoteAuthenticator() {
      @Override
      public String getName() {
        return "capturing";
      }

      @Nullable
      @Override
      public Credential getCredentials() {
        seenUserId.set(SecurityRequestContext.getUserId());
        seenCredential.set(SecurityRequestContext.getUserCredential());
        seenUserIp.set(SecurityRequestContext.getUserIp());
        return null;
      }

      @Nullable
      @Override
      public Credential getCredentials(String scopes) {
        return getCredentials();
      }
    };

    RemoteClientFactory factory = new RemoteClientFactory(
        discoveryServiceClient,
        new DefaultInternalAuthenticator(CALLER::get),
        capturingAuthenticator);
    MessagingService inspectingClient = new DefaultClientMessagingService(factory, false);

    Credential userCred = new Credential("user-external-token", Credential.CredentialType.EXTERNAL);
    String prevUser = SecurityRequestContext.getUserId();
    Credential prevCred = SecurityRequestContext.getUserCredential();
    String prevIp = SecurityRequestContext.getUserIp();
    try {
      SecurityRequestContext.setUserId("alice");
      SecurityRequestContext.setUserCredential(userCred);
      SecurityRequestContext.setUserIp("10.0.0.1");

      // Success path (execute): cleared during call, restored after.
      inspectingClient.listTopics(USER_NS);
      Assert.assertNull(seenUserId.get());
      Assert.assertNull(seenCredential.get());
      Assert.assertNull(seenUserIp.get());
      Assert.assertEquals("alice", SecurityRequestContext.getUserId());
      Assert.assertEquals(userCred, SecurityRequestContext.getUserCredential());
      Assert.assertEquals("10.0.0.1", SecurityRequestContext.getUserIp());

      // Success path (openConnection via fetch): cleared during call, restored after.
      seenUserId.set("unset");
      seenCredential.set(userCred);
      seenUserIp.set("unset");
      try (CloseableIterator<RawMessage> it = inspectingClient.fetch(
          new DefaultMessageFetchRequest.Builder().setTopicId(USER_TOPIC).build())) {
        Assert.assertNotNull(it);
      }
      Assert.assertNull(seenUserId.get());
      Assert.assertNull(seenCredential.get());
      Assert.assertNull(seenUserIp.get());
      Assert.assertEquals("alice", SecurityRequestContext.getUserId());
      Assert.assertEquals(userCred, SecurityRequestContext.getUserCredential());
      Assert.assertEquals("10.0.0.1", SecurityRequestContext.getUserIp());

      // Failure path: restored even when server returns 401.
      CALLER.set(null);
      assertThrowsException(UnauthenticatedException.class,
          () -> inspectingClient.listTopics(USER_NS));
      Assert.assertEquals("alice", SecurityRequestContext.getUserId());
      Assert.assertEquals(userCred, SecurityRequestContext.getUserCredential());
      Assert.assertEquals("10.0.0.1", SecurityRequestContext.getUserIp());
    } finally {
      SecurityRequestContext.setUserId(prevUser);
      SecurityRequestContext.setUserCredential(prevCred);
      SecurityRequestContext.setUserIp(prevIp);
    }
  }

  private void assertAllEndpointsRejected(TopicId topic,
      Class<? extends AccessException> expectedClientException) throws Exception {
    NamespaceId ns = topic.getNamespaceId();
    assertThrowsException(expectedClientException,
        () -> client.createTopic(new DefaultTopicMetadata(ns.topic("new"))));
    HttpResponse update = HttpRequests.execute(
        HttpRequest.put(new URL(baseUrl, String.format("/v1/namespaces/%s/topics/%s/properties",
                ns.getNamespace(), topic.getTopic())))
            .withBody("{}")
            .build());
    Assert.assertEquals(401, update.getResponseCode());
    assertThrowsException(expectedClientException,
        () -> client.getTopicMetadataProperties(topic));
    assertThrowsException(expectedClientException, () -> client.listTopics(ns));
    assertThrowsException(expectedClientException, () -> client.deleteTopic(topic));
    assertThrowsException(expectedClientException, () ->
        client.publish(StoreRequestBuilder.of(topic).addPayload("msg").build()));
    assertThrowsException(expectedClientException, () ->
        client.storePayload(
            StoreRequestBuilder.of(topic).setTransaction(99L).addPayload("msg").build()));

    HttpResponse poll = HttpRequests.execute(
        HttpRequest.post(new URL(baseUrl, String.format("/v1/namespaces/%s/topics/%s/poll",
                ns.getNamespace(), topic.getTopic())))
            .withBody("")
            .build());
    Assert.assertEquals(401, poll.getResponseCode());

    HttpResponse rollback = HttpRequests.execute(
        HttpRequest.builder(HttpMethod.POST,
                new URL(baseUrl, String.format("/v1/namespaces/%s/topics/%s/rollback",
                    ns.getNamespace(), topic.getTopic())))
            .withBody("")
            .build());
    Assert.assertEquals(401, rollback.getResponseCode());
  }

  private static Principal signedInternalPrincipal(String username) throws IOException {
    long now = System.currentTimeMillis();
    return signedPrincipal(username, UserIdentity.IdentifierType.INTERNAL, now,
        now + TOKEN_TTL_MILLIS);
  }

  private static Principal signedPrincipal(String username, UserIdentity.IdentifierType type,
      long issueTime, long expireTime) throws IOException {
    return signedPrincipal(username, type, Collections.emptyList(), issueTime, expireTime,
        Credential.CredentialType.INTERNAL);
  }

  private static Principal signedPrincipal(String username, UserIdentity.IdentifierType type,
      long issueTime, long expireTime, Credential.CredentialType wireType) throws IOException {
    return signedPrincipal(username, type, Collections.emptyList(), issueTime, expireTime,
        wireType);
  }

  private static Principal signedPrincipal(String username, UserIdentity.IdentifierType type,
      List<String> groups, long issueTime, long expireTime) throws IOException {
    return signedPrincipal(username, type, groups, issueTime, expireTime,
        Credential.CredentialType.INTERNAL);
  }

  private static Principal signedPrincipal(String username, UserIdentity.IdentifierType type,
      List<String> groups, long issueTime, long expireTime,
      Credential.CredentialType wireType) throws IOException {
    UserIdentity identity = new UserIdentity(username, type, groups, issueTime, expireTime);
    AccessToken token = tokenManager.signIdentifier(identity);
    String encoded = Base64.getEncoder().encodeToString(accessTokenCodec.encode(token));
    return new Principal(username, Principal.PrincipalType.USER,
        new Credential(encoded, wireType));
  }

  private static int countTempFiles() {
    File[] files = tempDir.listFiles();
    return files == null ? 0 : files.length;
  }

  @FunctionalInterface
  private interface ThrowingRunnable {
    void run() throws Exception;
  }

  private static void assertThrowsException(Class<? extends AccessException> expectedType,
      ThrowingRunnable action) throws Exception {
    try {
      action.run();
      Assert.fail("Expected " + expectedType.getSimpleName());
    } catch (AccessException actual) {
      Assert.assertEquals(expectedType, actual.getClass());
    }
  }
}
