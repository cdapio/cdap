/*
 * Copyright © 2025 Cask Data, Inc.
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 *
 */

package io.cdap.cdap.datapipeline;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Optional;

import org.junit.Before;
import org.junit.Test;
import org.mockito.InOrder;

import io.cdap.cdap.api.security.store.SecureStore;
import io.cdap.cdap.api.security.store.SecureStoreManager;
import io.cdap.cdap.api.security.store.SecureStoreMetadata;
import io.cdap.cdap.datapipeline.oauth.OAuthAccessToken;
import io.cdap.cdap.datapipeline.oauth.OAuthClientCredentials;
import io.cdap.cdap.datapipeline.oauth.OAuthProvider;
import io.cdap.cdap.datapipeline.oauth.AuthType;
import io.cdap.cdap.datapipeline.oauth.RefreshType;
import io.cdap.cdap.datapipeline.oauth.OAuthRefreshToken;
import io.cdap.cdap.datapipeline.oauth.OAuthStore;
import io.cdap.cdap.datapipeline.oauth.OAuthStoreException;
import io.cdap.cdap.spi.data.InvalidFieldException;
import io.cdap.cdap.spi.data.StructuredRow;
import io.cdap.cdap.spi.data.StructuredTable;
import io.cdap.cdap.spi.data.StructuredTableContext;
import io.cdap.cdap.spi.data.TableNotFoundException;
import io.cdap.cdap.spi.data.transaction.TransactionException;
import io.cdap.cdap.spi.data.transaction.TransactionRunner;
import io.cdap.cdap.spi.data.transaction.TxRunnable;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyLong;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class OAuthStoreTest {
  private OAuthStore oauthStore;
  private TransactionRunner mockTransactionRunner;
  private SecureStore mockSecureStore;
  private SecureStoreManager mockSecureStoreManager;
  private StructuredTable mockTable;
  private StructuredRow mockRow;

  private static final String PROVIDER_NAME = "test-provider";
  private static final String TOKEN_REFRESH_URL = "http://token.example.com";
  private static final String LOGIN_URL = "http://login.example.com";
  private static final String USER_AGENT = "test-Agent";

  @Before
  public void setUp() {
    mockTransactionRunner = mock(TransactionRunner.class);
    mockSecureStore = mock(SecureStore.class);
    mockSecureStoreManager = mock(SecureStoreManager.class);
    mockTable = mock(StructuredTable.class);
    mockRow = mock(StructuredRow.class);

    oauthStore = new OAuthStore(mockTransactionRunner, mockSecureStore,
        mockSecureStoreManager, Collections.singletonMap("pkce.code.verifier.ttl.sec", "900"));
  }

  @Test
  public void testGetProviderWithNullCredentialStrategy() throws Exception {
    String clientCredsJson = "{\"clientId\":\"test-client\",\"clientSecret\":\"test-secret\"}";
    when(mockSecureStore.getData(any(), any())).thenReturn(
        clientCredsJson.getBytes(StandardCharsets.UTF_8));

    doAnswer(invocation -> {
      TxRunnable runnable = invocation.getArgument(0);
      StructuredTableContext mockContext = mock(StructuredTableContext.class);
      when(mockContext.getTable(any())).thenReturn(mockTable);
      runnable.run(mockContext);
      return null;
    }).when(mockTransactionRunner).run(any(TxRunnable.class));

    when(mockRow.getString("oauthprovider")).thenReturn(PROVIDER_NAME);
    when(mockRow.getString("loginurl")).thenReturn(LOGIN_URL);
    when(mockRow.getString("tokenrefreshurl")).thenReturn(TOKEN_REFRESH_URL);
    when(mockRow.getString("credentialencodingstrategy")).thenReturn(null);
    when(mockRow.getString("useragent")).thenReturn(USER_AGENT);

    when(mockTable.read(any())).thenReturn(Optional.of(mockRow));

    Optional<OAuthProvider> provider = oauthStore.getProvider(PROVIDER_NAME);

    assertTrue(provider.isPresent());
    assertEquals(provider.get().getCredentialEncodingStrategy(),
        OAuthProvider.CredentialEncodingStrategy.FORM_BODY);
    assertEquals(provider.get().getAuthType(), AuthType.STANDARD);
    assertEquals(provider.get().getRefreshType(), RefreshType.STANDARD);
  }

  @Test
  public void testGetProviderWithRefreshTokenRotationOAuthType() throws Exception {
    String clientCredsJson = "{\"clientId\":\"test-client\",\"clientSecret\":\"test-secret\"}";
    when(mockSecureStore.getData(any(), any())).thenReturn(
        clientCredsJson.getBytes(StandardCharsets.UTF_8));

    doAnswer(invocation -> {
      TxRunnable runnable = invocation.getArgument(0);
      StructuredTableContext mockContext = mock(StructuredTableContext.class);
      when(mockContext.getTable(any())).thenReturn(mockTable);
      runnable.run(mockContext);
      return null;
    }).when(mockTransactionRunner).run(any(TxRunnable.class));

    when(mockRow.getString("oauthprovider")).thenReturn(PROVIDER_NAME);
    when(mockRow.getString("loginurl")).thenReturn(LOGIN_URL);
    when(mockRow.getString("tokenrefreshurl")).thenReturn(TOKEN_REFRESH_URL);
    when(mockRow.getString("credentialencodingstrategy")).thenReturn("FORM_BODY");
    when(mockRow.getString("useragent")).thenReturn(USER_AGENT);
    when(mockRow.getString("refreshtype")).thenReturn("RTR");
    when(mockRow.getString("authtype")).thenReturn("PKCE");

    when(mockTable.read(any())).thenReturn(Optional.of(mockRow));

    Optional<OAuthProvider> provider = oauthStore.getProvider(PROVIDER_NAME);

    assertTrue(provider.isPresent());
    assertEquals(provider.get().getAuthType(), AuthType.PKCE);
    assertEquals(provider.get().getRefreshType(), RefreshType.RTR);
  }

  @Test
  public void testWriteRefreshToken() throws Exception {
    doNothing().when(mockSecureStoreManager).put(anyString(), anyString(), any(), anyString(), any());

    OAuthRefreshToken token = OAuthRefreshToken.newBuilder()
        .withRefreshToken("muhtoken")
        .withRedirectURI("uri")
        .build();
    oauthStore.writeRefreshToken("Provider", "ID0", token);

    verify(mockSecureStoreManager, times(1))
        .put(eq("system"), eq("oauthrefreshtoken-provider-id0"), any(), eq("OAuth refresh token"), any());
  }

  @Test
  public void testWriteAccessToken() throws Exception {
    doNothing().when(mockSecureStoreManager).put(anyString(), anyString(), any(), anyString(), any());

    OAuthAccessToken token = OAuthAccessToken.newBuilder()
        .withAccessToken("muhtoken")
        .build();
    oauthStore.writeAccessToken("Provider", "ID0", token);

    verify(mockSecureStoreManager, times(1))
        .put(eq("system"), eq("oauthaccesstoken-provider-id0"), any(), eq("OAuth access token"), any());
  }

  @Test
  public void testDeleteProvider() throws Exception {
    doNothing().when(mockSecureStoreManager).delete(any(), any());

    doAnswer(invocation -> {
      TxRunnable runnable = invocation.getArgument(0);
      StructuredTableContext mockContext = mock(StructuredTableContext.class);
      when(mockContext.getTable(any())).thenReturn(mockTable);
      runnable.run(mockContext);
      return null;
    }).when(mockTransactionRunner).run(any(TxRunnable.class));

    doNothing().when(mockTable).delete(any());

    oauthStore.deleteProvider(PROVIDER_NAME, false);
    verify(mockSecureStoreManager, times(1)).delete(any(), any());
  }

  @Test
  public void testDeleteProviderPreserveCredentials() throws Exception {
    doAnswer(invocation -> {
      TxRunnable runnable = invocation.getArgument(0);
      StructuredTableContext mockContext = mock(StructuredTableContext.class);
      when(mockContext.getTable(any())).thenReturn(mockTable);
      runnable.run(mockContext);
      return null;
    }).when(mockTransactionRunner).run(any(TxRunnable.class));

    doNothing().when(mockTable).delete(any());

    oauthStore.deleteProvider(PROVIDER_NAME, true);
    verify(mockSecureStoreManager, times(0)).delete(any(), any());
    verify(mockTable, times(1)).delete(any());
  }

  @Test
  public void testDeleteProviderWhenSecureKeyNotFound() throws Exception {
    class NotFoundException extends Exception {
      public NotFoundException(String message) {
        super(message);
      }
    }

    doAnswer(invocation -> {
      TxRunnable runnable = invocation.getArgument(0);
      StructuredTableContext mockContext = mock(StructuredTableContext.class);
      when(mockContext.getTable(any())).thenReturn(mockTable);
      runnable.run(mockContext);
      return null;
    }).when(mockTransactionRunner).run(any(TxRunnable.class));
    doNothing().when(mockTable).delete(any());

    // CASE 1 :  When Secure keys not found, the provider should be deleted.
    doThrow(new NotFoundException("Keys not found.")).when(mockSecureStoreManager).delete(any(), any());
    oauthStore.deleteProvider(PROVIDER_NAME, false);
    verify(mockSecureStoreManager, times(1)).delete(any(), any());
    verify(mockTable, times(1)).delete(any());

    // CASE 2 :  When secure keys were not deleted because of any reason, the provider should NOT be deleted.
    org.mockito.Mockito.clearInvocations(mockSecureStoreManager);
    org.mockito.Mockito.clearInvocations(mockTable);
    doThrow(new Exception("Unable to delete secure key")).when(mockSecureStoreManager).delete(any(), any());
    try {
      oauthStore.deleteProvider(PROVIDER_NAME, false);
    } catch (Exception e) {
      assertEquals(e.getClass(), OAuthStoreException.class);
    }
    verify(mockSecureStoreManager, times(1)).delete(any(), any());
    verify(mockTable, times(0)).delete(any());
  }

  @Test
  public void testAcquireAndReleaseSecretLease() throws Exception {
    when(mockSecureStoreManager.acquireLease(anyString(), anyString(), anyLong(), anyString()))
        .thenReturn(true);

    assertTrue(oauthStore.acquireLease(PROVIDER_NAME, "cred-1", 30000L, "worker-1"));

    oauthStore.releaseLease(PROVIDER_NAME, "cred-1", "worker-1");
    verify(mockSecureStoreManager, times(1)).releaseLease(anyString(), anyString(), eq("worker-1"));
  }

  @Test
  public void testWriteProviderReuseFailsBeforeMutatingTableWhenCredentialMissing() throws Exception {
    OAuthProvider provider = OAuthProvider.newBuilder()
        .withName(PROVIDER_NAME)
        .withLoginURL(LOGIN_URL)
        .withTokenRefreshURL(TOKEN_REFRESH_URL)
        .withUserAgent(USER_AGENT)
        .build();

    when(mockSecureStore.getMetadata("system", "oauthclientcreds-" + PROVIDER_NAME)).thenReturn(null);
    try {
      oauthStore.writeProvider(provider, true);
      fail("Expected IllegalArgumentException when credential metadata is null");
    } catch (IllegalArgumentException expected) {
      assertEquals("Client credential should be present in the secure store", expected.getMessage());
    }

    when(mockSecureStore.getMetadata("system", "oauthclientcreds-" + PROVIDER_NAME))
        .thenThrow(new MockKeyNotFoundException("not found"));
    try {
      oauthStore.writeProvider(provider, true);
      fail("Expected IllegalArgumentException when credential lookup fails");
    } catch (IllegalArgumentException expected) {
      assertTrue(expected.getMessage().contains("does not exist"));
    }

    verify(mockTransactionRunner, never()).run(any(TxRunnable.class));
    verify(mockTable, never()).upsert(any());
  }

  @Test
  public void testWriteProviderReuseTransientStoreErrorIsNotReportedAsMissing() throws Exception {
    OAuthProvider provider = OAuthProvider.newBuilder()
        .withName(PROVIDER_NAME)
        .withLoginURL(LOGIN_URL)
        .withTokenRefreshURL(TOKEN_REFRESH_URL)
        .withUserAgent(USER_AGENT)
        .build();
    when(mockSecureStore.getMetadata("system", "oauthclientcreds-" + PROVIDER_NAME))
        .thenThrow(new RuntimeException("secure store unavailable"));
    try {
      oauthStore.writeProvider(provider, true);
      fail("Expected OAuthStoreException when secure store is unavailable");
    } catch (OAuthStoreException expected) {
      assertEquals("Failed to check existence of client credential in secure storage", expected.getMessage());
    }
    verify(mockTransactionRunner, never()).run(any(TxRunnable.class));
  }

  @Test
  public void testWriteProviderTransientReadErrorDoesNotPutOrDeleteSecret() throws Exception {
    String secretKey = "oauthclientcreds-" + PROVIDER_NAME;
    when(mockSecureStore.getData("system", secretKey)).thenThrow(new RuntimeException("secure store unavailable"));

    OAuthProvider provider = OAuthProvider.newBuilder()
        .withName(PROVIDER_NAME)
        .withLoginURL(LOGIN_URL)
        .withTokenRefreshURL(TOKEN_REFRESH_URL)
        .withClientCredentials(OAuthClientCredentials.newBuilder()
            .withClientId("cid").withClientSecret("csecret").build())
        .withUserAgent(USER_AGENT)
        .build();

    try {
      oauthStore.writeProvider(provider, false);
      fail("Expected OAuthStoreException when reading existing credentials fails");
    } catch (OAuthStoreException expected) {
      assertEquals("Failed to read existing OAuth provider client credentials", expected.getMessage());
    }
    verify(mockSecureStoreManager, never()).put(anyString(), anyString(), anyString(), anyString(), any());
    verify(mockSecureStoreManager, never()).delete(anyString(), anyString());
    verify(mockTransactionRunner, never()).run(any(TxRunnable.class));
  }

  @Test
  public void testWriteProviderNullCredentialsRejected() throws Exception {
    OAuthProvider provider = OAuthProvider.newBuilder()
        .withName(PROVIDER_NAME)
        .withLoginURL(LOGIN_URL)
        .withTokenRefreshURL(TOKEN_REFRESH_URL)
        .withUserAgent(USER_AGENT)
        .build();
    try {
      oauthStore.writeProvider(provider, false);
      fail("Expected IllegalArgumentException when client credentials are null");
    } catch (IllegalArgumentException expected) {
      assertTrue(expected.getMessage().contains("Client credentials must be specified"));
    }
    verify(mockSecureStoreManager, never()).put(anyString(), anyString(), anyString(), anyString(), any());
    verify(mockTransactionRunner, never()).run(any(TxRunnable.class));
  }

  @Test
  public void testWriteProviderRollsBackNewSecretOnTableFailure() throws Exception {
    String secretKey = "oauthclientcreds-" + PROVIDER_NAME;
    when(mockSecureStore.getData("system", secretKey)).thenThrow(new MockKeyNotFoundException("not found"));
    doThrow(new TransactionException("table missing", new TableNotFoundException(OAuthStore.TABLE_ID)))
        .when(mockTransactionRunner).run(any(TxRunnable.class));

    OAuthProvider provider = OAuthProvider.newBuilder()
        .withName(PROVIDER_NAME)
        .withLoginURL(LOGIN_URL)
        .withTokenRefreshURL(TOKEN_REFRESH_URL)
        .withClientCredentials(OAuthClientCredentials.newBuilder()
            .withClientId("cid").withClientSecret("csecret").build())
        .withUserAgent(USER_AGENT)
        .build();

    try {
      oauthStore.writeProvider(provider, false);
      fail("Expected OAuthStoreException when table is missing");
    } catch (OAuthStoreException expected) {
      assertEquals("OAuth provider table not found", expected.getMessage());
    }
    verify(mockSecureStoreManager).delete("system", secretKey);
  }

  @Test
  public void testWriteProviderRestoresPreviousSecretOnTableFailure() throws Exception {
    String secretKey = "oauthclientcreds-" + PROVIDER_NAME;
    String oldCredsJson = "{\"clientId\":\"oldId\",\"clientSecret\":\"oldSecret\"}";
    when(mockSecureStore.getData("system", secretKey)).thenReturn(oldCredsJson.getBytes(StandardCharsets.UTF_8));
    doThrow(new TransactionException("invalid field", new InvalidFieldException(OAuthStore.TABLE_ID, "loginurl")))
        .when(mockTransactionRunner).run(any(TxRunnable.class));

    OAuthProvider provider = OAuthProvider.newBuilder()
        .withName(PROVIDER_NAME)
        .withLoginURL(LOGIN_URL)
        .withTokenRefreshURL(TOKEN_REFRESH_URL)
        .withClientCredentials(OAuthClientCredentials.newBuilder()
            .withClientId("newId").withClientSecret("newSecret").build())
        .withUserAgent(USER_AGENT)
        .build();

    try {
      oauthStore.writeProvider(provider, false);
      fail("Expected OAuthStoreException on invalid field");
    } catch (OAuthStoreException expected) {
      assertEquals("OAuth provider object fields do not match table", expected.getMessage());
    }
    verify(mockSecureStoreManager).put(eq("system"), eq(secretKey), eq(oldCredsJson), anyString(), any());
  }

  @Test
  public void testWriteProviderAttachesRollbackFailureAsSuppressed() throws Exception {
    String secretKey = "oauthclientcreds-" + PROVIDER_NAME;
    when(mockSecureStore.getData("system", secretKey)).thenReturn(null);
    doThrow(new RuntimeException("tx failed")).when(mockTransactionRunner).run(any(TxRunnable.class));
    doThrow(new IOException("delete failed")).when(mockSecureStoreManager).delete("system", secretKey);

    OAuthProvider provider = OAuthProvider.newBuilder()
        .withName(PROVIDER_NAME)
        .withLoginURL(LOGIN_URL)
        .withTokenRefreshURL(TOKEN_REFRESH_URL)
        .withClientCredentials(OAuthClientCredentials.newBuilder()
            .withClientId("cid").withClientSecret("csecret").build())
        .withUserAgent(USER_AGENT)
        .build();

    try {
      oauthStore.writeProvider(provider, false);
      fail("Expected RuntimeException when transaction fails");
    } catch (RuntimeException expected) {
      assertEquals("tx failed", expected.getMessage());
      assertEquals(1, expected.getSuppressed().length);
      assertEquals("delete failed", expected.getSuppressed()[0].getMessage());
    }
  }

  @Test
  public void testWriteProviderNewFailsBeforeMutatingTableWhenSecretWriteFails() throws Exception {
    OAuthClientCredentials creds = OAuthClientCredentials.newBuilder()
        .withClientId("cid")
        .withClientSecret("csecret")
        .build();
    OAuthProvider provider = OAuthProvider.newBuilder()
        .withName(PROVIDER_NAME)
        .withLoginURL(LOGIN_URL)
        .withTokenRefreshURL(TOKEN_REFRESH_URL)
        .withClientCredentials(creds)
        .withUserAgent(USER_AGENT)
        .build();

    doThrow(new IOException("kms unavailable"))
        .when(mockSecureStoreManager).put(eq("system"), anyString(), anyString(), anyString(), any());

    try {
      oauthStore.writeProvider(provider, false);
      fail("Expected OAuthStoreException when secure store put fails");
    } catch (OAuthStoreException expected) {
      assertEquals("Failed to write to OAuth provider secure storage", expected.getMessage());
    }

    verify(mockTransactionRunner, never()).run(any(TxRunnable.class));
    verify(mockTable, never()).upsert(any());
  }

  @Test
  public void testWriteProviderChecksOrWritesSecureStoreBeforeTableUpsert() throws Exception {
    doAnswer(invocation -> {
      TxRunnable runnable = invocation.getArgument(0);
      StructuredTableContext mockContext = mock(StructuredTableContext.class);
      when(mockContext.getTable(any())).thenReturn(mockTable);
      runnable.run(mockContext);
      return null;
    }).when(mockTransactionRunner).run(any(TxRunnable.class));

    OAuthClientCredentials creds = OAuthClientCredentials.newBuilder()
        .withClientId("cid")
        .withClientSecret("csecret")
        .build();
    OAuthProvider provider = OAuthProvider.newBuilder()
        .withName(PROVIDER_NAME)
        .withLoginURL(LOGIN_URL)
        .withTokenRefreshURL(TOKEN_REFRESH_URL)
        .withClientCredentials(creds)
        .withUserAgent(USER_AGENT)
        .build();

    oauthStore.writeProvider(provider, false);
    InOrder newOrder = inOrder(mockSecureStoreManager, mockTable);
    newOrder.verify(mockSecureStoreManager)
        .put(eq("system"), eq("oauthclientcreds-" + PROVIDER_NAME), anyString(), anyString(), any());
    newOrder.verify(mockTable).upsert(any());

    when(mockSecureStore.getMetadata("system", "oauthclientcreds-" + PROVIDER_NAME))
        .thenReturn(new SecureStoreMetadata("oauthclientcreds-" + PROVIDER_NAME, "desc", 0L, Collections.emptyMap()));
    oauthStore.writeProvider(provider, true);
    InOrder reuseOrder = inOrder(mockSecureStore, mockTable);
    reuseOrder.verify(mockSecureStore).getMetadata("system", "oauthclientcreds-" + PROVIDER_NAME);
    reuseOrder.verify(mockTable).upsert(any());
  }

  /**
   * Stands in for the secure store's key-not-found exceptions, which OAuthStore matches by class name.
   */
  private static final class MockKeyNotFoundException extends Exception {
    MockKeyNotFoundException(String message) {
      super(message);
    }
  }
}
