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

import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.TypeLiteral;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.http.DefaultHttpRequestConfig;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.auth.context.AuthenticationContextModules;
import io.cdap.cdap.security.auth.context.SystemInternalTokenIssuer;
import io.cdap.cdap.security.auth.verifier.DefaultTaskDelegationTokenIssuer;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpRequests;
import io.cdap.common.http.HttpResponse;
import io.cdap.http.NettyHttpService;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.URL;
import java.security.PrivilegedExceptionAction;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Unit tests for {@link TaskWorkerClientAuthHttpHandler} and {@link TaskDispatchClientValidator}.
 */
public class TaskWorkerClientAuthHttpHandlerTest {

  private static final long ONE_MINUTE = TimeUnit.MINUTES.toMillis(1);
  private static final TokenClaimsCodec CLAIMS_CODEC = new TokenClaimsCodec();

  private CConfiguration cConf;
  private Injector injector;
  private TokenManager tokenManager;
  private Codec<AccessToken> accessTokenCodec;
  private DefaultTaskDelegationTokenIssuer dispatchIssuer;

  @Before
  public void setUp() {
    cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    injector = Guice.createInjector(new ConfigModule(cConf), new IOModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new AuthenticationContextModules().getMasterModule());
    tokenManager = injector.getInstance(TokenManager.class);
    accessTokenCodec = injector.getInstance(Key.get(new TypeLiteral<Codec<AccessToken>>() {
    }));
    Services.startAndWait(tokenManager);
    dispatchIssuer = new DefaultTaskDelegationTokenIssuer(
        new SystemInternalTokenIssuer(cConf, accessTokenCodec, tokenManager), CLAIMS_CODEC);
  }

  @After
  public void tearDown() {
    SecurityRequestContext.reset();
    if (tokenManager != null) {
      Services.stopAndWait(tokenManager);
    }
  }

  @Test
  public void testAcceptsScopedRunAndTokenDispatchAndRejectsCrossOperationReplay() throws Exception {
    TaskWorkerClientAuthHttpHandler handler =
        new TaskWorkerClientAuthHttpHandler(cConf, tokenManager, accessTokenCodec);
    withHttpService(handler, (runUrl, tokenUrl) -> {
      String runToken = toHeader(dispatchIssuer.mintTaskDispatchToken("task-1", "ns1", ONE_MINUTE));
      String tokenEndpointToken = toHeader(
          dispatchIssuer.mintWorkerTokenDispatchToken("req-1", ONE_MINUTE));

      // Valid op:run token succeeds on /validateClient/run with matching headers.
      Assert.assertEquals(HttpURLConnection.HTTP_OK,
          post(runUrl, runToken, "task-1", "ns1").getResponseCode());
      // Cross-operation replay: op:run rejected on /validateClient/token.
      Assert.assertEquals(HttpURLConnection.HTTP_FORBIDDEN,
          post(tokenUrl, runToken, null, null).getResponseCode());
      // Header claim mismatch or omission rejected on /validateClient/run.
      Assert.assertEquals(HttpURLConnection.HTTP_FORBIDDEN,
          post(runUrl, runToken, "task-other", "ns1").getResponseCode());
      Assert.assertEquals(HttpURLConnection.HTTP_FORBIDDEN,
          post(runUrl, runToken, "task-1", "ns2").getResponseCode());
      Assert.assertEquals(HttpURLConnection.HTTP_FORBIDDEN,
          post(runUrl, runToken, null, "ns1").getResponseCode());
      Assert.assertEquals(HttpURLConnection.HTTP_FORBIDDEN,
          post(runUrl, runToken, "task-1", null).getResponseCode());
      Assert.assertEquals(HttpURLConnection.HTTP_FORBIDDEN,
          post(runUrl, runToken, "task-1", "").getResponseCode());

      // Valid op:token succeeds on /validateClient/token and is rejected on /validateClient/run.
      Assert.assertEquals(HttpURLConnection.HTTP_OK,
          post(tokenUrl, tokenEndpointToken, null, null).getResponseCode());
      Assert.assertEquals(HttpURLConnection.HTTP_FORBIDDEN,
          post(runUrl, tokenEndpointToken, null, null).getResponseCode());
    });
  }

  @Test
  public void testRejectsDuplicateClientTokenHeaders() throws Exception {
    TaskDispatchClientValidator validator =
        new TaskDispatchClientValidator(cConf, tokenManager, accessTokenCodec);
    String runToken = toHeader(dispatchIssuer.mintTaskDispatchToken("task-1", "ns1", ONE_MINUTE));

    DefaultFullHttpRequest dupReq = new DefaultFullHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.POST, "/v3Internal/worker/run");
    dupReq.headers().add(Constants.Security.Headers.WORKER_CLIENT_TOKEN, runToken);
    dupReq.headers().add(Constants.Security.Headers.WORKER_CLIENT_TOKEN, runToken);
    dupReq.headers().add(Constants.Security.Headers.TASK_ID, "task-1");
    dupReq.headers().add(Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE, "ns1");
    Assert.assertEquals(HttpResponseStatus.FORBIDDEN, validator.checkClient(dupReq));

    DefaultFullHttpRequest paddedNsReq = new DefaultFullHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.POST, "/v3Internal/worker/run", false);
    paddedNsReq.headers().add(Constants.Security.Headers.WORKER_CLIENT_TOKEN, runToken);
    paddedNsReq.headers().add(Constants.Security.Headers.TASK_ID, "task-1");
    paddedNsReq.headers().add(Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE, " ns1");
    Assert.assertEquals(HttpResponseStatus.FORBIDDEN, validator.checkClient(paddedNsReq));
  }

  @Test
  public void testIgnoresMasterPrincipalWhenKerberosDisabled() throws Exception {
    cConf.setBoolean(Constants.Security.KERBEROS_ENABLED, false);
    cConf.set(Constants.Security.CFG_CDAP_MASTER_KRB_PRINCIPAL, "master-principal");

    String currentUser = UserGroupInformation.getCurrentUser().getShortUserName();
    Assert.assertEquals(currentUser,
        new SystemInternalTokenIssuer(cConf, accessTokenCodec, tokenManager)
            .resolveSystemUserId());

    TaskWorkerClientAuthHttpHandler handler =
        new TaskWorkerClientAuthHttpHandler(cConf, tokenManager, accessTokenCodec);
    withHttpService(handler, (runUrl, tokenUrl) -> {
      String runToken = toHeader(dispatchIssuer.mintTaskDispatchToken("task-1", "ns1", ONE_MINUTE));
      Assert.assertEquals(HttpURLConnection.HTTP_OK,
          post(runUrl, runToken, "task-1", "ns1").getResponseCode());
      if (!"master-principal".equals(currentUser)) {
        String principalToken = signedToken(tokenManager, "master-principal",
            UserIdentity.IdentifierType.TASK_DISPATCH,
            CLAIMS_CODEC.encodeTaskDispatchClaims("task-1", "ns1"), ONE_MINUTE);
        Assert.assertEquals(HttpURLConnection.HTTP_FORBIDDEN,
            post(runUrl, principalToken, "task-1", "ns1").getResponseCode());
      }
    });
  }

  @Test
  public void testAllowlistRejectsOtherIdentitiesAndTypes() throws Exception {
    TaskWorkerClientAuthHttpHandler handler = UserGroupInformation.createRemoteUser("cdap")
        .doAs((PrivilegedExceptionAction<TaskWorkerClientAuthHttpHandler>) () ->
            new TaskWorkerClientAuthHttpHandler(cConf, tokenManager, accessTokenCodec));
    List<String> runClaims = CLAIMS_CODEC.encodeTaskDispatchClaims("task-1", "ns1");
    withHttpService(handler, (runUrl, tokenUrl) -> {
      Assert.assertEquals(HttpURLConnection.HTTP_OK,
          post(runUrl, signedToken(tokenManager, "cdap",
              UserIdentity.IdentifierType.TASK_DISPATCH, runClaims, ONE_MINUTE),
              "task-1", "ns1").getResponseCode());

      List<String> rejectedTokens = Arrays.asList(
          signedToken(tokenManager, "cdap", UserIdentity.IdentifierType.INTERNAL,
              Collections.emptyList(), ONE_MINUTE),
          signedToken(tokenManager, "cdap", UserIdentity.IdentifierType.TASK_DISPATCH,
              Collections.emptyList(), ONE_MINUTE),
          signedToken(tokenManager, "other-service", UserIdentity.IdentifierType.TASK_DISPATCH,
              runClaims, ONE_MINUTE),
          signedToken(tokenManager, Constants.Security.Authentication.RUNTIME_IDENTITY,
              UserIdentity.IdentifierType.TASK_DISPATCH, runClaims, ONE_MINUTE),
          signedToken(tokenManager, "cdap", UserIdentity.IdentifierType.EXTERNAL,
              runClaims, ONE_MINUTE),
          signedToken(tokenManager, "cdap", UserIdentity.IdentifierType.RUNTIME,
              runClaims, ONE_MINUTE));
      for (String token : rejectedTokens) {
        Assert.assertEquals(HttpURLConnection.HTTP_FORBIDDEN,
            post(runUrl, token, "task-1", "ns1").getResponseCode());
      }
    });

    // Master OS user named "runtime" must fail fast during validator construction.
    try {
      UserGroupInformation.createRemoteUser(Constants.Security.Authentication.RUNTIME_IDENTITY)
          .doAs((PrivilegedExceptionAction<TaskWorkerClientAuthHttpHandler>) () ->
              new TaskWorkerClientAuthHttpHandler(cConf, tokenManager, accessTokenCodec));
      Assert.fail("Expected IllegalStateException when system user is 'runtime'");
    } catch (IllegalStateException expected) {
      // expected
    }
  }

  @Test
  public void testRejectsInvalidTokens() throws Exception {
    String expectedIdentity = UserGroupInformation.getCurrentUser().getShortUserName();
    TokenManager otherTokenManager = Guice.createInjector(new ConfigModule(cConf), new IOModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules()).getInstance(TokenManager.class);
    Services.startAndWait(otherTokenManager);
    try {
      TaskWorkerClientAuthHttpHandler handler =
          new TaskWorkerClientAuthHttpHandler(cConf, tokenManager, accessTokenCodec);
      List<String> runClaims = CLAIMS_CODEC.encodeTaskDispatchClaims("task-1", "ns1");
      String validToken = signedToken(tokenManager, expectedIdentity,
          UserIdentity.IdentifierType.TASK_DISPATCH, runClaims, ONE_MINUTE);
      List<String> invalidTokens = Arrays.asList(
          null,
          "",
          "CDAP-Internal",
          "CDAP-Internal not-base64!",
          "CDAP-Internal AAAA",
          // Crafted version-2 tokens with Integer.MAX_VALUE, -1, and Integer.MIN_VALUE lengths.
          "CDAP-Internal BP7///8P",
          "CDAP-Internal BAE=",
          "CDAP-Internal BP////8P",
          validToken.replace("CDAP-Internal", "CDAP-External"),
          signedToken(tokenManager, expectedIdentity,
              UserIdentity.IdentifierType.TASK_DISPATCH, runClaims, -ONE_MINUTE),
          signedToken(otherTokenManager, expectedIdentity,
              UserIdentity.IdentifierType.TASK_DISPATCH, runClaims, ONE_MINUTE));
      withHttpService(handler, (runUrl, tokenUrl) -> {
        for (String token : invalidTokens) {
          Assert.assertEquals(String.valueOf(token), HttpURLConnection.HTTP_FORBIDDEN,
              post(runUrl, token, "task-1", "ns1").getResponseCode());
        }
      });
    } finally {
      Services.stopAndWait(otherTokenManager);
    }
  }

  @Test
  public void testReturnsServiceUnavailableWhenTokenManagerNotRunning() throws Exception {
    TokenManager unstartedTokenManager = Guice.createInjector(new ConfigModule(cConf),
            new IOModule(), new CoreSecurityRuntimeModule().getInMemoryModules())
        .getInstance(TokenManager.class);
    TaskWorkerClientAuthHttpHandler handler = new TaskWorkerClientAuthHttpHandler(
        cConf, unstartedTokenManager, accessTokenCodec);
    withHttpService(handler, (runUrl, tokenUrl) -> {
      Assert.assertEquals(HttpURLConnection.HTTP_UNAVAILABLE,
          post(runUrl, "CDAP-Internal dummy", null, null).getResponseCode());
    });

    Services.stopAndWait(tokenManager);
    TaskWorkerClientAuthHttpHandler stoppedHandler =
        new TaskWorkerClientAuthHttpHandler(cConf, tokenManager, accessTokenCodec);
    withHttpService(stoppedHandler, (runUrl, tokenUrl) -> {
      Assert.assertEquals(HttpURLConnection.HTTP_UNAVAILABLE,
          post(runUrl, "CDAP-Internal dummy", null, null).getResponseCode());
    });
  }

  private static void withHttpService(TaskWorkerClientAuthHttpHandler handler,
      UrlPairConsumer consumer) throws Exception {
    NettyHttpService service = NettyHttpService.builder("client-auth-test")
        .setHost(InetAddress.getLoopbackAddress().getHostName())
        .setHttpHandlers(handler)
        .build();
    service.start();
    try {
      String host = InetAddress.getLoopbackAddress().getHostName();
      int port = service.getBindAddress().getPort();
      URL runUrl = new URL("http", host, port, "/v3Internal/worker/validateClient/run");
      URL tokenUrl = new URL("http", host, port, "/v3Internal/worker/validateClient/token");
      consumer.accept(runUrl, tokenUrl);
    } finally {
      service.stop();
    }
  }

  private static String toHeader(Credential credential) {
    return credential.getType().getQualifiedName() + " " + credential.getValue();
  }

  private String signedToken(TokenManager signer, String username,
      UserIdentity.IdentifierType identifierType, List<String> groups, long lifetimeMillis)
      throws IOException {
    long now = System.currentTimeMillis();
    UserIdentity identity = new UserIdentity(username, identifierType, groups,
        now, now + lifetimeMillis);
    return "CDAP-Internal " + Base64.getEncoder().encodeToString(
        accessTokenCodec.encode(signer.signIdentifier(identity)));
  }

  private static HttpResponse post(URL url, @Nullable String clientToken, @Nullable String taskId,
      @Nullable String namespace) throws IOException {
    HttpRequest.Builder builder = HttpRequest.post(url);
    if (clientToken != null) {
      builder.addHeader(Constants.Security.Headers.WORKER_CLIENT_TOKEN, clientToken);
    }
    if (taskId != null) {
      builder.addHeader(Constants.Security.Headers.TASK_ID, taskId);
    }
    if (namespace != null) {
      builder.addHeader(Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE, namespace);
    }
    return HttpRequests.execute(builder.build(), new DefaultHttpRequestConfig(false));
  }

  private interface UrlPairConsumer {
    void accept(URL runUrl, URL tokenUrl) throws Exception;
  }
}
