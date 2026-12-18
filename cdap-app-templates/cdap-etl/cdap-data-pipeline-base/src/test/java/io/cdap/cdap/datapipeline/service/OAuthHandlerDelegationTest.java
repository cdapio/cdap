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

package io.cdap.cdap.datapipeline.service;

import com.google.common.collect.ImmutableMap;
import io.cdap.cdap.api.security.store.SecureStore;
import io.cdap.cdap.api.security.store.SecureStoreManager;
import io.cdap.cdap.api.service.http.HttpServiceRequest;
import io.cdap.cdap.api.service.http.HttpServiceResponder;
import io.cdap.cdap.api.service.http.SystemHttpServiceContext;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.cdap.security.spi.authorization.ContextAccessEnforcer;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.cdap.spi.data.StructuredRow;
import io.cdap.cdap.spi.data.StructuredTable;
import io.cdap.cdap.spi.data.StructuredTableContext;
import io.cdap.cdap.spi.data.transaction.TxRunnable;
import java.net.HttpURLConnection;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

/**
 * Unit tests verifying {@link OAuthHandler} enforces {@code system}-namespace authorization for
 * both worker-delegated OAuth credential reads and direct REST calls.
 */
public class OAuthHandlerDelegationTest {

  private static final Map<String, String> OAUTH_CONF = ImmutableMap.of(
      "pkce.code.verifier.ttl.sec", "900",
      "rtr.access.token.refresh.buffer.ms", "60000",
      "rtr.refresh.wait.timeout.ms", "5000",
      "rtr.refresh.poll.interval.ms", "100",
      "rtr.lease.ttl.ms", "30000"
  );

  private SystemHttpServiceContext context;
  private ContextAccessEnforcer enforcer;
  private SecureStore systemSecureStore;
  private SecureStoreManager systemSecureStoreManager;
  private OAuthHandler handler;

  @Before
  public void setUp() throws Exception {
    context = Mockito.mock(SystemHttpServiceContext.class);
    enforcer = Mockito.mock(ContextAccessEnforcer.class);
    systemSecureStore = Mockito.mock(SecureStore.class);
    systemSecureStoreManager = Mockito.mock(SecureStoreManager.class);

    Mockito.when(context.getConfiguration("security.auth.oauth.")).thenReturn(OAUTH_CONF);
    Mockito.when(context.getContextAccessEnforcer()).thenReturn(enforcer);
    Mockito.when(context.getSystemSecureStore()).thenReturn(systemSecureStore);
    Mockito.when(context.getSystemSecureStoreManager()).thenReturn(systemSecureStoreManager);
    Mockito.when(context.getDelegatedNamespace()).thenReturn(Optional.empty());

    StructuredRow providerRow = Mockito.mock(StructuredRow.class);
    Mockito.when(providerRow.getString("oauthprovider")).thenReturn("github");
    Mockito.when(providerRow.getString("loginurl")).thenReturn("https://example.com/login");
    Mockito.when(providerRow.getString("tokenrefreshurl")).thenReturn("https://example.com/token");
    Mockito.when(providerRow.getString("credentialencodingstrategy")).thenReturn("FORM_BODY");
    Mockito.when(providerRow.getString("useragent")).thenReturn(null);
    Mockito.when(providerRow.getString("authtype")).thenReturn("STANDARD");
    Mockito.when(providerRow.getString("refreshtype")).thenReturn("STANDARD");

    StructuredTable table = Mockito.mock(StructuredTable.class);
    Mockito.when(table.read(Mockito.anyCollection())).thenReturn(Optional.of(providerRow));

    Mockito.doAnswer(invocation -> {
      TxRunnable runnable = invocation.getArgument(0);
      StructuredTableContext tableContext = Mockito.mock(StructuredTableContext.class);
      Mockito.when(tableContext.getTable(Mockito.any())).thenReturn(table);
      runnable.run(tableContext);
      return null;
    }).when(context).run(Mockito.any(TxRunnable.class));

    Mockito.when(systemSecureStore.getData(NamespaceId.SYSTEM.getNamespace(),
        "oauthclientcreds-github"))
        .thenReturn("{\"clientId\":\"cid\",\"clientSecret\":\"csec\"}"
            .getBytes(StandardCharsets.UTF_8));
    Mockito.when(systemSecureStore.getData(NamespaceId.SYSTEM.getNamespace(),
        "oauthaccesstoken-github-cred1"))
        .thenReturn("{\"accessToken\":\"tok-123\",\"expiresAt\":0}"
            .getBytes(StandardCharsets.UTF_8));

    handler = new OAuthHandler();
    handler.initialize(context);
  }

  @Test
  public void testDelegatedGetCredentialEnforcesSystemNamespaceSecureKey() {
    Mockito.when(context.getDelegatedNamespace()).thenReturn(Optional.of("ns1"));
    HttpServiceResponder responder = Mockito.mock(HttpServiceResponder.class);

    handler.getOAuthCredential(Mockito.mock(HttpServiceRequest.class), responder,
        "GitHub", "Cred1");

    Mockito.verify(enforcer).enforce(
        NamespaceId.SYSTEM.secureKey("oauthrefreshtoken-github-cred1"),
        StandardPermission.GET);
    Mockito.verify(enforcer, Mockito.never()).enforce(
        new NamespaceId("ns1").secureKey("oauthrefreshtoken-github-cred1"),
        StandardPermission.GET);

    ArgumentCaptor<String> bodyCaptor = ArgumentCaptor.forClass(String.class);
    Mockito.verify(responder).sendString(bodyCaptor.capture());
    Assert.assertTrue(bodyCaptor.getValue().contains("tok-123"));
  }

  @Test
  public void testDelegatedGetCredentialDeniedOnSystemNamespaceReturns403() {
    Mockito.when(context.getDelegatedNamespace()).thenReturn(Optional.of("ns1"));
    Mockito.doThrow(new UnauthorizedException(
        new Principal("alice", Principal.PrincipalType.USER),
        StandardPermission.GET,
        NamespaceId.SYSTEM.secureKey("oauthrefreshtoken-github-cred1")))
        .when(enforcer)
        .enforce(NamespaceId.SYSTEM.secureKey("oauthrefreshtoken-github-cred1"),
            StandardPermission.GET);
    HttpServiceResponder responder = Mockito.mock(HttpServiceResponder.class);

    handler.getOAuthCredential(Mockito.mock(HttpServiceRequest.class), responder,
        "github", "cred1");

    Mockito.verify(responder).sendError(
        Mockito.eq(HttpURLConnection.HTTP_FORBIDDEN), Mockito.anyString());
  }

  @Test
  public void testDirectAndSystemDelegatedGetCredentialEnforceSystemSecureKey() {
    List<Optional<String>> delegatedValues = Arrays.asList(
        Optional.empty(), Optional.of("system"), Optional.of("SYSTEM"));
    for (Optional<String> delegated : delegatedValues) {
      Mockito.reset(enforcer);
      Mockito.when(context.getDelegatedNamespace()).thenReturn(delegated);
      HttpServiceResponder responder = Mockito.mock(HttpServiceResponder.class);

      handler.getOAuthCredential(Mockito.mock(HttpServiceRequest.class), responder,
          "github", "cred1");

      Mockito.verify(enforcer).enforce(
          NamespaceId.SYSTEM.secureKey("oauthrefreshtoken-github-cred1"),
          StandardPermission.GET);
    }
  }

  @Test
  public void testOtherOAuthEndpointsAlwaysEnforceSystemNamespaceSecureKey() {
    Mockito.when(context.getDelegatedNamespace()).thenReturn(Optional.of("ns1"));
    HttpServiceRequest request = Mockito.mock(HttpServiceRequest.class);
    String putProviderBody = "{\"loginURL\":\"https://example.com/login\","
        + "\"tokenRefreshURL\":\"https://example.com/token\","
        + "\"clientId\":\"cid\",\"clientSecret\":\"csec\"}";
    Mockito.when(request.getContent()).thenReturn(
        ByteBuffer.wrap(putProviderBody.getBytes(StandardCharsets.UTF_8)));

    handler.getAuthURL(request, Mockito.mock(HttpServiceResponder.class), "github",
        "https://example.com/cb", null);
    Mockito.verify(enforcer).enforce(
        NamespaceId.SYSTEM.secureKey("oauthclientcreds-github"), StandardPermission.GET);

    handler.putOAuthProvider(request, Mockito.mock(HttpServiceResponder.class), "github", false);
    Mockito.verify(enforcer).enforce(
        NamespaceId.SYSTEM.secureKey("oauthclientcreds-github"), StandardPermission.UPDATE);

    handler.deleteOAuthProvider(request, Mockito.mock(HttpServiceResponder.class), "github", true);
    Mockito.verify(enforcer).enforce(
        NamespaceId.SYSTEM.secureKey("oauthclientcreds-github"), StandardPermission.DELETE);

    HttpServiceRequest putCredReq = Mockito.mock(HttpServiceRequest.class);
    Mockito.when(putCredReq.getContent()).thenReturn(ByteBuffer.wrap(
        "{\"oneTimeCode\":\"\",\"redirectURI\":\"https://example.com/cb\"}"
            .getBytes(StandardCharsets.UTF_8)));
    handler.putOAuthCredential(putCredReq, Mockito.mock(HttpServiceResponder.class),
        "github", "cred1");
    Mockito.verify(enforcer).enforce(
        NamespaceId.SYSTEM.secureKey("oauthrefreshtoken-github-cred1"),
        StandardPermission.UPDATE);

    handler.getOAuthCredentialValidity(request, Mockito.mock(HttpServiceResponder.class),
        "github", "cred1");
    Mockito.verify(enforcer).enforce(
        NamespaceId.SYSTEM.secureKey("oauthrefreshtoken-github-cred1"), StandardPermission.GET);
  }
}
