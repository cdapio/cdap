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

package io.cdap.cdap.security.auth.verifier;

import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.TypeLiteral;
import com.google.inject.name.Names;
import io.cdap.cdap.api.service.worker.RunnableTaskRequest;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.discovery.URIScheme;
import io.cdap.cdap.common.encryption.AeadCipher;
import io.cdap.cdap.common.encryption.AeadCredentialCipherService;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.NoOpAeadCipher;
import io.cdap.cdap.common.encryption.UnwrappedWorkerCredential;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.http.CommonNettyHttpServiceBuilder;
import io.cdap.cdap.common.internal.remote.DefaultRemoteTaskExecutorFactory;
import io.cdap.cdap.common.internal.remote.NoOpInternalAuthenticator;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.internal.remote.RemoteTaskExecutor;
import io.cdap.cdap.common.internal.remote.TaskDelegationSpec;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.common.security.auth.AuthenticationRequest;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.EndpointAuthRule;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.auth.context.SystemInternalTokenIssuer;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.authentication.UnauthenticatedException;
import io.cdap.cdap.security.spi.encryption.CipherException;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.Collections;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import javax.crypto.Cipher;
import javax.crypto.KeyGenerator;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import org.apache.hadoop.conf.Configuration;
import org.apache.twill.discovery.InMemoryDiscoveryService;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Security tests for {@link RemoteTaskExecutor} verifying {@code w1:TW:} wrapping, read-only
 * {@code TASK_DELEGATION} token minting with optional {@code key:<patName>} scope, zero
 * {@link SecurityRequestContext} mutation, and zero raw {@code SYSTEM} token leakage.
 */
public class RemoteTaskExecutorSecurityTest {

  private static final AtomicReference<String> CAPTURED_USER_ID = new AtomicReference<>();
  private static final AtomicReference<String> CAPTURED_TOKEN = new AtomicReference<>();
  private static final AtomicReference<String> CAPTURED_TASK_ID = new AtomicReference<>();
  private static final AtomicReference<String> CAPTURED_CLIENT_TOKEN = new AtomicReference<>();

  private static NettyHttpService workerServer;
  private static InMemoryDiscoveryService discoveryService;
  private static TokenManager tokenManager;
  private static Codec<AccessToken> accessTokenCodec;
  private static CredentialCipherService cipherService;
  private static DefaultTaskDelegationTokenIssuer delegationIssuer;
  private static StrictCredentialVerifier strictVerifier;
  private static CConfiguration cConf;

  @BeforeClass
  public static void setUpClass() throws Exception {
    cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.set(Constants.Security.Encryption.USER_CREDENTIAL_ENCRYPTION_CIPHER_NAME, "test-gcm");
    SConfiguration sConf = SConfiguration.create();
    sConf.setBoolean(Constants.Security.Authentication.USER_CREDENTIAL_ENCRYPTION_ENABLED, true);

    Injector secInjector = Guice.createInjector(
        new ConfigModule(cConf, new Configuration(), sConf),
        new IOModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new AbstractModule() {
          @Override
          protected void configure() {
            try {
              bind(AeadCipher.class)
                  .annotatedWith(Names.named(
                      UserCredentialAeadEncryptionModule.USER_CREDENTIAL_ENCRYPTION))
                  .toInstance(new AesGcmTestCipher());
            } catch (Exception e) {
              throw new RuntimeException(e);
            }
            bind(CredentialCipherService.class).to(AeadCredentialCipherService.class);
          }
        });
    tokenManager = secInjector.getInstance(TokenManager.class);
    Services.startAndWait(tokenManager);
    accessTokenCodec = secInjector.getInstance(Key.get(new TypeLiteral<Codec<AccessToken>>() {
    }));
    delegationIssuer = new DefaultTaskDelegationTokenIssuer(
        new SystemInternalTokenIssuer(cConf, accessTokenCodec, tokenManager),
        new TokenClaimsCodec());

    cipherService = secInjector.getInstance(CredentialCipherService.class);
    strictVerifier = new StrictCredentialVerifier(
        cConf, tokenManager, accessTokenCodec, cipherService, new TokenClaimsCodec());

    workerServer = new CommonNettyHttpServiceBuilder(
        cConf, "task-worker-security-test", new NoOpMetricsCollectionService(), false,
        auditLogContexts -> { }, new NoOpAeadCipher())
        .setHttpHandlers(new CapturingTaskWorkerHandler())
        .build();
    workerServer.start();

    discoveryService = new InMemoryDiscoveryService();
    discoveryService.register(URIScheme.createDiscoverable(
        Constants.Service.TASK_WORKER, workerServer));
  }

  @AfterClass
  public static void tearDownClass() throws Exception {
    if (workerServer != null) {
      workerServer.stop();
    }
    if (tokenManager != null) {
      Services.stopAndWait(tokenManager);
    }
  }

  @Before
  public void resetBefore() {
    CAPTURED_USER_ID.set(null);
    CAPTURED_TOKEN.set(null);
    CAPTURED_TASK_ID.set(null);
    CAPTURED_CLIENT_TOKEN.set(null);
    SecurityRequestContext.reset();
  }

  @After
  public void resetAfter() {
    SecurityRequestContext.reset();
  }

  @Test
  public void testExternalUserCredentialWrappedInW1EnvelopeWithoutContextMutation()
      throws Exception {
    Credential encryptedUserCred =
        cipherService.wrapExternalCredential("alice", "oauth-secret-bearer");
    SecurityRequestContext.setUserId("alice");
    SecurityRequestContext.setUserCredential(encryptedUserCred);
    SecurityRequestContext.setUserIp("10.1.2.3");

    RemoteTaskExecutor executor = createTaskWorkerExecutor();
    RunnableTaskRequest taskReq = RunnableTaskRequest.getBuilder("com.example.Task")
        .withNamespace("nsA")
        .build();
    byte[] result = executor.runTask(taskReq);
    Assert.assertEquals("ok", new String(result, StandardCharsets.UTF_8));

    // Context MUST remain completely untouched.
    Assert.assertEquals("alice", SecurityRequestContext.getUserId());
    Assert.assertEquals(encryptedUserCred.getValue(),
        SecurityRequestContext.getUserCredential().getValue());
    Assert.assertEquals("10.1.2.3", SecurityRequestContext.getUserIp());

    // Wire header MUST be w1:TW:... and unwrap cleanly back to the encrypted user credential
    // with nsA + taskId.
    Assert.assertEquals("alice", CAPTURED_USER_ID.get());
    Assert.assertNotNull(CAPTURED_TASK_ID.get());
    String wireHeader = CAPTURED_TOKEN.get();
    Assert.assertTrue(wireHeader.startsWith(
        Credential.CredentialType.EXTERNAL_ENCRYPTED.getQualifiedName() + " w1:TW:"));
    String wrappedValue = wireHeader.substring(
        Credential.CredentialType.EXTERNAL_ENCRYPTED.getQualifiedName().length() + 1);
    UnwrappedWorkerCredential unwrapped = cipherService.unwrapForWorker("alice", wrappedValue);
    Assert.assertEquals(WorkerScope.TASK_WORKER, unwrapped.getWorkerScope());
    Assert.assertEquals("nsA", unwrapped.getNamespace());
    Assert.assertEquals(CAPTURED_TASK_ID.get(), unwrapped.getTaskId());
    Assert.assertEquals(Credential.CredentialType.EXTERNAL_ENCRYPTED,
        unwrapped.getInnerCredential().getType());
    Assert.assertEquals("oauth-secret-bearer",
        cipherService.unwrapExternalCredential("alice", unwrapped.getInnerCredential()).getValue());
    assertValidScopedRunDispatchToken(
        CAPTURED_CLIENT_TOKEN.get(), null, CAPTURED_TASK_ID.get(), "nsA");
  }

  @Test
  public void testSystemCallerMintsReadOnlyTaskDelegationWithPatKeyAndNeverLeaksSystemToken()
      throws Exception {
    // Simulate a master-service SYSTEM caller on the thread (must NEVER be forwarded to TaskWorker!).
    long now = System.currentTimeMillis();
    AccessToken sysToken = tokenManager.signIdentifier(new UserIdentity(
        "cdap-master", UserIdentity.IdentifierType.INTERNAL,
        Collections.emptyList(), now, now + 60_000L));
    String rawSystemToken = Base64.getEncoder().encodeToString(accessTokenCodec.encode(sysToken));
    Credential sysCred = new Credential(rawSystemToken, Credential.CredentialType.INTERNAL);
    SecurityRequestContext.setUserId("cdap-master");
    SecurityRequestContext.setUserCredential(sysCred);

    RemoteTaskExecutor executor = createTaskWorkerExecutor();
    RunnableTaskRequest taskReq = RunnableTaskRequest.getBuilder("com.example.GitTask")
        .withNamespace("nsGit")
        .build();
    executor.runTask(taskReq, TaskDelegationSpec.of("nsGit", "github-pat-key", "alice"));

    // Thread context untouched.
    Assert.assertEquals("cdap-master", SecurityRequestContext.getUserId());
    Assert.assertEquals(rawSystemToken, SecurityRequestContext.getUserCredential().getValue());

    // Wire identity MUST be "task-delegation" (NEVER "cdap-master") with w1:TW: wrapped
    // IdentifierType.TASK_DELEGATION carrying ns:nsGit, scope:RO, obo:alice, key:github-pat-key.
    Assert.assertEquals(Constants.Security.Authentication.TASK_DELEGATION_IDENTITY,
        CAPTURED_USER_ID.get());
    String wireHeader = CAPTURED_TOKEN.get();
    Assert.assertFalse("Raw SYSTEM token must never appear on wire",
        wireHeader.contains(rawSystemToken));
    String prefix = Credential.CredentialType.INTERNAL.getQualifiedName() + " ";
    Assert.assertTrue(wireHeader.startsWith(prefix + "w1:TW:"));
    UnwrappedWorkerCredential unwrapped = cipherService.unwrapForWorker(
        Constants.Security.Authentication.TASK_DELEGATION_IDENTITY,
        wireHeader.substring(prefix.length()));
    Assert.assertEquals("nsGit", unwrapped.getNamespace());

    AccessToken delegatedToken = accessTokenCodec.decode(
        Base64.getDecoder().decode(unwrapped.getInnerCredential().getValue()));
    tokenManager.validateSecret(delegatedToken);
    Assert.assertEquals(UserIdentity.IdentifierType.TASK_DELEGATION,
        delegatedToken.getIdentifier().getIdentifierType());
    Assert.assertEquals(Constants.Security.Authentication.TASK_DELEGATION_IDENTITY,
        delegatedToken.getIdentifier().getUsername());
    TokenClaimsCodec.ParsedClaims claims = new TokenClaimsCodec()
        .parseClaims(delegatedToken.getIdentifier().getGroups());
    Assert.assertEquals(Optional.of("nsGit"), claims.getNamespace());
    Assert.assertEquals(Optional.of("github-pat-key"), claims.getAllowedSecureKey());
    Assert.assertEquals(Optional.of("alice"), claims.getOnBehalfOfUser());
    Assert.assertTrue(claims.isReadOnlyScope());
    assertValidScopedRunDispatchToken(
        CAPTURED_CLIENT_TOKEN.get(), rawSystemToken, CAPTURED_TASK_ID.get(), "nsGit");
  }

  @Test
  public void testSystemWorkerFailsClosedWithoutSystemAuthenticator() {
    RemoteClientFactory factory = new RemoteClientFactory(
        discoveryService, new NoOpInternalAuthenticator());
    DefaultRemoteTaskExecutorFactory taskExecFactory = new DefaultRemoteTaskExecutorFactory(
        cConf, new NoOpMetricsCollectionService(), factory, cipherService);
    try {
      taskExecFactory.create(RemoteTaskExecutor.Type.SYSTEM_WORKER);
      Assert.fail("Expected IllegalStateException when SYSTEM_WORKER lacks system authenticator");
    } catch (IllegalStateException expected) {
      Assert.assertTrue(expected.getMessage().contains("SYSTEM_WORKER"));
    }
  }

  @Test
  public void testExternalCredentialWithBlankUserIdFailsClosed() throws Exception {
    Credential encrypted = cipherService.wrapExternalCredential("alice", "oauth-secret-bearer");
    SecurityRequestContext.setUserId("   ");
    SecurityRequestContext.setUserCredential(encrypted);

    RemoteTaskExecutor executor = createTaskWorkerExecutor();
    RunnableTaskRequest taskReq = RunnableTaskRequest.getBuilder("com.example.Task")
        .withNamespace("nsA")
        .build();
    try {
      executor.runTask(taskReq);
      Assert.fail("Expected IllegalStateException when external credential has blank userId");
    } catch (IllegalStateException expected) {
      Assert.assertTrue(expected.getMessage().contains("User ID"));
    }
    Assert.assertNull("TaskWorker must not be invoked with blank userId", CAPTURED_TOKEN.get());
  }

  private RemoteTaskExecutor createTaskWorkerExecutor() {
    RemoteClientFactory factory = new RemoteClientFactory(
        discoveryService, new NoOpInternalAuthenticator());
    DefaultRemoteTaskExecutorFactory taskExecFactory = new DefaultRemoteTaskExecutorFactory(
        cConf, new NoOpMetricsCollectionService(), factory, cipherService);
    taskExecFactory.setTaskDelegationTokenIssuer(delegationIssuer);
    return taskExecFactory.create(RemoteTaskExecutor.Type.TASK_WORKER);
  }

  /**
   * Verifies that {@code X-CDAP-Worker-Client-Token} carries a valid, signed {@code op:run}
   * {@code TASK_DISPATCH} token bound to {@code expectedTaskId} and {@code expectedNamespace} with
   * a 60-second default TTL (never a raw {@code SYSTEM} token), and that replaying it in
   * {@code X-CDAP-Runtime-Token} against {@link StrictCredentialVerifier} fails closed with
   * {@link UnauthenticatedException}.
   */
  private void assertValidScopedRunDispatchToken(String clientTokenHeader,
      String forbiddenRawSystemToken, String expectedTaskId, String expectedNamespace)
      throws Exception {
    Assert.assertNotNull("X-CDAP-Worker-Client-Token must be set", clientTokenHeader);
    if (forbiddenRawSystemToken != null) {
      Assert.assertFalse("Raw SYSTEM token must never appear in X-CDAP-Worker-Client-Token",
          clientTokenHeader.contains(forbiddenRawSystemToken));
    }
    String prefix = Credential.CredentialType.INTERNAL.getQualifiedName() + " ";
    Assert.assertTrue(clientTokenHeader.startsWith(prefix));
    AccessToken dispatchToken = accessTokenCodec.decode(
        Base64.getDecoder().decode(clientTokenHeader.substring(prefix.length())));
    tokenManager.validateSecret(dispatchToken);
    UserIdentity dispatchIdentity = dispatchToken.getIdentifier();
    Assert.assertEquals(UserIdentity.IdentifierType.TASK_DISPATCH,
        dispatchIdentity.getIdentifierType());
    long ttlMs = dispatchIdentity.getExpireTimestamp() - dispatchIdentity.getIssueTimestamp();
    Assert.assertEquals(Constants.Security.Authentication.DEFAULT_TASK_DISPATCH_TOKEN_TTL_MS,
        ttlMs);
    TokenClaimsCodec.ParsedClaims dispatchClaims = new TokenClaimsCodec()
        .parseClaims(dispatchIdentity.getGroups());
    Assert.assertEquals(Optional.of(TokenClaimsCodec.TASK_DISPATCH_OP_RUN),
        dispatchClaims.getOperation());
    Assert.assertEquals(Optional.of(expectedTaskId), dispatchClaims.getTaskId());
    Assert.assertEquals(Optional.of(expectedNamespace), dispatchClaims.getNamespace());

    EndpointAuthRule allowAll = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER,
            CallerTrustTier.RUNTIME, CallerTrustTier.TASK_WORKER,
            CallerTrustTier.PREVIEW_RUNNER, CallerTrustTier.TASK_DELEGATION)
        .build();
    AuthenticationRequest replayReq = new AuthenticationRequest.Builder("GET", "/v3/test",
        "/v3/test")
        .setUserId(dispatchToken.getIdentifier().getUsername())
        .setRuntimeTokenHeader(clientTokenHeader)
        .build();
    try {
      strictVerifier.verify(replayReq, allowAll);
      Assert.fail("Replaying X-CDAP-Worker-Client-Token as caller credential must be rejected");
    } catch (UnauthenticatedException expected) {
      // expected
    }
  }

  @Path(Constants.Gateway.INTERNAL_API_VERSION_3 + "/worker")
  public static final class CapturingTaskWorkerHandler extends AbstractHttpHandler {

    @POST
    @Path("/run")
    public void run(FullHttpRequest request, HttpResponder responder) {
      CAPTURED_USER_ID.set(request.headers().get(Constants.Security.Headers.USER_ID));
      CAPTURED_TOKEN.set(request.headers().get(Constants.Security.Headers.RUNTIME_TOKEN));
      CAPTURED_TASK_ID.set(request.headers().get(Constants.Security.Headers.TASK_ID));
      CAPTURED_CLIENT_TOKEN.set(
          request.headers().get(Constants.Security.Headers.WORKER_CLIENT_TOKEN));
      responder.sendString(HttpResponseStatus.OK, "ok");
    }
  }

  private static final class AesGcmTestCipher implements AeadCipher {
    private final SecretKey key;

    private AesGcmTestCipher() throws Exception {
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
}
