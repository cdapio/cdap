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
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.auth.context.AuthenticationContextModules;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpRequests;
import io.cdap.common.http.HttpResponse;
import io.cdap.http.NettyHttpService;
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
 * Unit tests for {@link TaskWorkerClientAuthHttpHandler}.
 */
public class TaskWorkerClientAuthHttpHandlerTest {

  private static final long ONE_MINUTE = TimeUnit.MINUTES.toMillis(1);

  private CConfiguration cConf;
  private Injector injector;
  private TokenManager tokenManager;
  private Codec<AccessToken> accessTokenCodec;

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
  }

  @After
  public void tearDown() {
    SecurityRequestContext.reset();
    if (tokenManager != null) {
      Services.stopAndWait(tokenManager);
    }
  }

  @Test
  public void testAcceptsExpectedSystemIdentity() throws Exception {
    TaskWorkerClientAuthHttpHandler handler =
        new TaskWorkerClientAuthHttpHandler(cConf, tokenManager, accessTokenCodec);
    String expectedIdentity = UserGroupInformation.getCurrentUser().getShortUserName();
    withHttpService(handler, validateUrl -> {
      String dispatchToken = internalToken(tokenManager, expectedIdentity,
          UserIdentity.IdentifierType.TASK_DISPATCH, ONE_MINUTE);
      Assert.assertEquals(HttpURLConnection.HTTP_OK,
          post(validateUrl, dispatchToken).getResponseCode());
      // Raw SYSTEM INTERNAL tokens must NEVER be accepted as TaskWorker client tokens.
      String rawSystemToken = getSystemToken(injector.getInstance(AuthenticationContext.class));
      Assert.assertEquals(HttpURLConnection.HTTP_FORBIDDEN,
          post(validateUrl, rawSystemToken).getResponseCode());
    });
  }

  @Test
  public void testIgnoresMasterPrincipalWhenKerberosDisabled() throws Exception {
    cConf.setBoolean(Constants.Security.KERBEROS_ENABLED, false);
    cConf.set(Constants.Security.CFG_CDAP_MASTER_KRB_PRINCIPAL, "master-principal");

    String currentUser = UserGroupInformation.getCurrentUser().getShortUserName();
    Assert.assertEquals(currentUser,
        TaskWorkerClientAuthHttpHandler.getExpectedSystemIdentity(cConf));

    TaskWorkerClientAuthHttpHandler handler =
        new TaskWorkerClientAuthHttpHandler(cConf, tokenManager, accessTokenCodec);
    withHttpService(handler, validateUrl -> {
      String dispatchToken = internalToken(tokenManager, currentUser,
          UserIdentity.IdentifierType.TASK_DISPATCH, ONE_MINUTE);
      Assert.assertEquals(HttpURLConnection.HTTP_OK,
          post(validateUrl, dispatchToken).getResponseCode());
      if (!"master-principal".equals(currentUser)) {
        String principalToken = internalToken(tokenManager, "master-principal",
            UserIdentity.IdentifierType.TASK_DISPATCH, ONE_MINUTE);
        Assert.assertEquals(HttpURLConnection.HTTP_FORBIDDEN,
            post(validateUrl, principalToken).getResponseCode());
      }
    });
  }

  @Test
  public void testAllowlistRejectsOtherIdentities() throws Exception {
    TaskWorkerClientAuthHttpHandler handler = UserGroupInformation.createRemoteUser("cdap")
        .doAs((PrivilegedExceptionAction<TaskWorkerClientAuthHttpHandler>) () ->
            new TaskWorkerClientAuthHttpHandler(cConf, tokenManager, accessTokenCodec));
    withHttpService(handler, validateUrl -> {
      Assert.assertEquals(HttpURLConnection.HTTP_OK,
          post(validateUrl, internalToken(tokenManager, "cdap",
              UserIdentity.IdentifierType.TASK_DISPATCH, ONE_MINUTE)).getResponseCode());

      List<String> rejectedTokens = Arrays.asList(
          internalToken(tokenManager, "other-service",
              UserIdentity.IdentifierType.TASK_DISPATCH, ONE_MINUTE),
          internalToken(tokenManager, Constants.Security.Authentication.RUNTIME_IDENTITY,
              UserIdentity.IdentifierType.TASK_DISPATCH, ONE_MINUTE),
          internalToken(tokenManager, "cdap",
              UserIdentity.IdentifierType.INTERNAL, ONE_MINUTE),
          internalToken(tokenManager, "cdap",
              UserIdentity.IdentifierType.TASK_DELEGATION, ONE_MINUTE),
          internalToken(tokenManager, "cdap",
              UserIdentity.IdentifierType.TASK_WORKER, ONE_MINUTE),
          internalToken(tokenManager, "cdap",
              UserIdentity.IdentifierType.EXTERNAL, ONE_MINUTE),
          internalToken(tokenManager, "cdap",
              UserIdentity.IdentifierType.RUNTIME, ONE_MINUTE));
      for (String token : rejectedTokens) {
        Assert.assertEquals(HttpURLConnection.HTTP_FORBIDDEN,
            post(validateUrl, token).getResponseCode());
      }
    });

    TaskWorkerClientAuthHttpHandler runtimeIdentityHandler =
        UserGroupInformation.createRemoteUser(Constants.Security.Authentication.RUNTIME_IDENTITY)
            .doAs((PrivilegedExceptionAction<TaskWorkerClientAuthHttpHandler>) () ->
                new TaskWorkerClientAuthHttpHandler(cConf, tokenManager, accessTokenCodec));
    withHttpService(runtimeIdentityHandler, validateUrl -> {
      String runtimeToken = internalToken(tokenManager,
          Constants.Security.Authentication.RUNTIME_IDENTITY,
          UserIdentity.IdentifierType.TASK_DISPATCH, ONE_MINUTE);
      Assert.assertEquals(HttpURLConnection.HTTP_FORBIDDEN,
          post(validateUrl, runtimeToken).getResponseCode());
    });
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
      String validToken = internalToken(tokenManager, expectedIdentity,
          UserIdentity.IdentifierType.TASK_DISPATCH, ONE_MINUTE);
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
          internalToken(tokenManager, expectedIdentity,
              UserIdentity.IdentifierType.INTERNAL, ONE_MINUTE),
          internalToken(tokenManager, expectedIdentity,
              UserIdentity.IdentifierType.TASK_DISPATCH, -ONE_MINUTE),
          internalToken(otherTokenManager, expectedIdentity,
              UserIdentity.IdentifierType.TASK_DISPATCH, ONE_MINUTE));
      withHttpService(handler, validateUrl -> {
        for (String token : invalidTokens) {
          Assert.assertEquals(String.valueOf(token), HttpURLConnection.HTTP_FORBIDDEN,
              post(validateUrl, token).getResponseCode());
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
    withHttpService(handler, validateUrl -> {
      Assert.assertEquals(HttpURLConnection.HTTP_UNAVAILABLE,
          post(validateUrl, "CDAP-Internal dummy").getResponseCode());
    });

    Services.stopAndWait(tokenManager);
    TaskWorkerClientAuthHttpHandler stoppedHandler =
        new TaskWorkerClientAuthHttpHandler(cConf, tokenManager, accessTokenCodec);
    withHttpService(stoppedHandler, validateUrl -> {
      Assert.assertEquals(HttpURLConnection.HTTP_UNAVAILABLE,
          post(validateUrl, "CDAP-Internal dummy").getResponseCode());
    });
  }

  private static void withHttpService(TaskWorkerClientAuthHttpHandler handler,
      UrlConsumer consumer) throws Exception {
    NettyHttpService service = NettyHttpService.builder("client-auth-test")
        .setHost(InetAddress.getLoopbackAddress().getHostName())
        .setHttpHandlers(handler)
        .build();
    service.start();
    try {
      URL validateUrl = new URL("http", InetAddress.getLoopbackAddress().getHostName(),
          service.getBindAddress().getPort(), "/v3Internal/worker/validateClient");
      consumer.accept(validateUrl);
    } finally {
      service.stop();
    }
  }

  private static String getSystemToken(AuthenticationContext authenticationContext) {
    SecurityRequestContext.reset();
    Credential credential = authenticationContext.getPrincipal().getFullCredential();
    Assert.assertNotNull(credential);
    return credential.getType().getQualifiedName() + " " + credential.getValue();
  }

  private String internalToken(TokenManager signer, String username,
      UserIdentity.IdentifierType identifierType, long lifetimeMillis) throws IOException {
    long now = System.currentTimeMillis();
    UserIdentity identity = new UserIdentity(username, identifierType, Collections.emptyList(),
        now, now + lifetimeMillis);
    return "CDAP-Internal " + Base64.getEncoder().encodeToString(
        accessTokenCodec.encode(signer.signIdentifier(identity)));
  }

  private static HttpResponse post(URL url, @Nullable String clientToken) throws IOException {
    HttpRequest.Builder builder = HttpRequest.post(url);
    if (clientToken != null) {
      builder.addHeader(Constants.Security.Headers.WORKER_CLIENT_TOKEN, clientToken);
    }
    return HttpRequests.execute(builder.build(), new DefaultHttpRequestConfig(false));
  }

  private interface UrlConsumer {
    void accept(URL validateUrl) throws Exception;
  }
}
