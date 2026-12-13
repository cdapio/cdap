/*
 * Copyright © 2021-2026 Cask Data, Inc.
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

package io.cdap.cdap.security.auth;

import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.TypeLiteral;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.security.auth.UserIdentity.IdentifierType;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.DefaultHttpRequest;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpVersion;
import java.io.IOException;
import java.util.Base64;
import java.util.Collections;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Tests for {@link ProxyUserIdentityExtractor} covering signed {@code CDAP-Internal}
 * cryptographic validation and trusted-proxy header extraction.
 */
public class ProxyUserIdentityExtractorTest {

  private static TokenManager tokenManager;
  private static TokenValidator tokenValidator;
  private static Codec<AccessToken> accessTokenCodec;

  @BeforeClass
  public static void setupClass() {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    Injector injector = Guice.createInjector(
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(CConfiguration.class).toInstance(cConf);
          }
        },
        new IOModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules()
    );
    tokenManager = injector.getInstance(TokenManager.class);
    tokenManager.startAsync().awaitRunning();
    tokenValidator = injector.getInstance(TokenValidator.class);
    tokenValidator.startAsync().awaitRunning();
    accessTokenCodec = injector.getInstance(Key.get(new TypeLiteral<Codec<AccessToken>>() {
    }));
  }

  @AfterClass
  public static void tearDownClass() {
    if (tokenValidator != null) {
      tokenValidator.stopAsync().awaitTerminated();
    }
    if (tokenManager != null) {
      tokenManager.stopAsync().awaitTerminated();
    }
  }

  private static String signToken(String username, IdentifierType type, long ttlMillis)
      throws IOException {
    long now = System.currentTimeMillis();
    UserIdentity identity = new UserIdentity(username, type, Collections.emptyList(), now,
        now + ttlMillis);
    AccessToken token = tokenManager.signIdentifier(identity);
    return Base64.getEncoder().encodeToString(accessTokenCodec.encode(token));
  }

  @Test
  public void testUserIdentityHeaderConfigMissingReturnsMissingIdentity()
      throws UserIdentityExtractionException {
    CConfiguration config = CConfiguration.create();
    config.unset(Constants.Security.Authentication.PROXY_USER_ID_HEADER);

    ProxyUserIdentityExtractor extractor = new ProxyUserIdentityExtractor(
        config, tokenValidator, accessTokenCodec);

    DefaultHttpHeaders headers = new DefaultHttpHeaders();
    headers.add(HttpHeaderNames.AUTHORIZATION, "Bearer test-auth-token");
    DefaultHttpRequest request = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET,
        "/v3/namespaces", headers);
    UserIdentityExtractionResponse response = extractor.extract(request);
    Assert.assertFalse(response.success());
    Assert.assertEquals(UserIdentityExtractionState.ERROR_MISSING_IDENTITY, response.getState());
  }

  @Test
  public void testEmptyUserReturnsMissingIdentity() throws UserIdentityExtractionException {
    CConfiguration config = CConfiguration.create();
    config.set(Constants.Security.Authentication.PROXY_USER_ID_HEADER, "X-User-Id");

    ProxyUserIdentityExtractor extractor = new ProxyUserIdentityExtractor(
        config, tokenValidator, accessTokenCodec);

    DefaultHttpHeaders headers = new DefaultHttpHeaders();
    headers.add(HttpHeaderNames.AUTHORIZATION, "Bearer test-auth-token");
    DefaultHttpRequest request = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET,
        "/v3/namespaces", headers);
    UserIdentityExtractionResponse response = extractor.extract(request);
    Assert.assertFalse(response.success());
    Assert.assertEquals(UserIdentityExtractionState.ERROR_MISSING_IDENTITY, response.getState());
  }

  @Test
  public void testBlankDuplicateAndCollidingProxyHeaderRejected()
      throws UserIdentityExtractionException {
    CConfiguration config = CConfiguration.create();
    config.set(Constants.Security.Authentication.PROXY_USER_ID_HEADER, "X-User-Id");
    ProxyUserIdentityExtractor extractor = new ProxyUserIdentityExtractor(
        config, tokenValidator, accessTokenCodec);

    // Whitespace-only proxy header (disable Netty header validation so blank values reach extractor)
    DefaultHttpHeaders blankHeaders = new DefaultHttpHeaders(false);
    blankHeaders.add("X-User-Id", "   ");
    UserIdentityExtractionResponse blankResp = extractor.extract(
        new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/namespaces",
            blankHeaders));
    Assert.assertFalse(blankResp.success());
    Assert.assertEquals(UserIdentityExtractionState.ERROR_MISSING_IDENTITY, blankResp.getState());

    // Duplicate proxy headers
    DefaultHttpHeaders dupHeaders = new DefaultHttpHeaders();
    dupHeaders.add("X-User-Id", "alice");
    dupHeaders.add("X-User-Id", "admin");
    UserIdentityExtractionResponse dupResp = extractor.extract(
        new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/namespaces", dupHeaders));
    Assert.assertFalse(dupResp.success());
    Assert.assertEquals(UserIdentityExtractionState.ERROR_INVALID_TOKEN, dupResp.getState());

    // Reserved internal header collision (CDAP-UserId)
    CConfiguration collidingConfig = CConfiguration.create();
    collidingConfig.set(Constants.Security.Authentication.PROXY_USER_ID_HEADER,
        Constants.Security.Headers.USER_ID);
    ProxyUserIdentityExtractor collidingExtractor = new ProxyUserIdentityExtractor(
        collidingConfig, tokenValidator, accessTokenCodec);
    DefaultHttpHeaders collidingHeaders = new DefaultHttpHeaders();
    collidingHeaders.add(Constants.Security.Headers.USER_ID, "alice");
    UserIdentityExtractionResponse collidingResp = collidingExtractor.extract(
        new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/namespaces",
            collidingHeaders));
    Assert.assertFalse(collidingResp.success());
    Assert.assertEquals(UserIdentityExtractionState.ERROR_MISSING_IDENTITY,
        collidingResp.getState());
  }

  @Test
  public void testValidUserReturnsExpectedIdentity() throws UserIdentityExtractionException {
    String testUserId = "test-user-id";
    String testUserIdHeader = "X-User-Id";
    String testAuthToken = "test-auth-token";
    CConfiguration config = CConfiguration.create();
    config.set(Constants.Security.Authentication.PROXY_USER_ID_HEADER, testUserIdHeader);

    ProxyUserIdentityExtractor extractor = new ProxyUserIdentityExtractor(
        config, tokenValidator, accessTokenCodec);

    DefaultHttpHeaders headers = new DefaultHttpHeaders();
    headers.add(HttpHeaderNames.AUTHORIZATION, String.format("Bearer %s", testAuthToken));
    headers.add(testUserIdHeader, testUserId);
    DefaultHttpRequest request = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET,
        "/v3/namespaces", headers);
    UserIdentityExtractionResponse response = extractor.extract(request);
    Assert.assertTrue(response.success());
    UserIdentityPair identity = response.getIdentityPair();

    Assert.assertEquals(testAuthToken, identity.getUserCredential());
    Assert.assertEquals(testUserId, identity.getUserIdentity().getUsername());
    Assert.assertEquals(IdentifierType.EXTERNAL, identity.getUserIdentity().getIdentifierType());
  }

  @Test
  public void testValidSignedInternalUserReturnsExpectedInternalIdentity()
      throws UserIdentityExtractionException, IOException {
    String testUserId = "cdap-master";
    String testUserIdHeader = "X-User-Id";
    String signedToken = signToken(testUserId, IdentifierType.INTERNAL, 60_000L);
    CConfiguration config = CConfiguration.create();
    config.setBoolean(Constants.Security.ENABLED, true);
    config.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    config.set(Constants.Security.Authentication.PROXY_USER_ID_HEADER, testUserIdHeader);

    ProxyUserIdentityExtractor extractor = new ProxyUserIdentityExtractor(
        config, tokenValidator, accessTokenCodec);

    // Succeeds with matching proxy header
    DefaultHttpHeaders headers = new DefaultHttpHeaders();
    headers.add(HttpHeaderNames.AUTHORIZATION, "CDAP-Internal " + signedToken);
    headers.add(testUserIdHeader, testUserId);
    UserIdentityExtractionResponse response = extractor.extract(
        new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/namespaces", headers));
    Assert.assertTrue(response.success());
    UserIdentityPair identity = response.getIdentityPair();
    Assert.assertEquals(signedToken, identity.getUserCredential());
    Assert.assertEquals(testUserId, identity.getUserIdentity().getUsername());
    Assert.assertEquals(IdentifierType.INTERNAL, identity.getUserIdentity().getIdentifierType());

    // Succeeds without proxy header at all (internal token path uses signed token subject)
    DefaultHttpHeaders noProxyHeader = new DefaultHttpHeaders();
    noProxyHeader.add(HttpHeaderNames.AUTHORIZATION, "CDAP-Internal " + signedToken);
    UserIdentityExtractionResponse noHeaderResp = extractor.extract(
        new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/namespaces",
            noProxyHeader));
    Assert.assertTrue(noHeaderResp.success());
    Assert.assertEquals(testUserId, noHeaderResp.getIdentityPair().getUserIdentity().getUsername());
  }

  @Test
  public void testInternalPathRejectsForgedExpiredRuntimeNonInternalAndMismatched()
      throws UserIdentityExtractionException, IOException {
    CConfiguration config = CConfiguration.create();
    config.setBoolean(Constants.Security.ENABLED, true);
    config.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    config.set(Constants.Security.Authentication.PROXY_USER_ID_HEADER, "X-User-Id");
    ProxyUserIdentityExtractor extractor = new ProxyUserIdentityExtractor(
        config, tokenValidator, accessTokenCodec);

    // 1. Forged / garbage base64 token
    assertInternalRejected(extractor, "not-valid-base64!!!", null);

    // 2. Expired INTERNAL token
    String expiredToken = signToken("cdap-master", IdentifierType.INTERNAL, -10_000L);
    assertInternalRejected(extractor, expiredToken, null);

    // 3. Legacy (INTERNAL, "runtime") token
    String legacyRuntime = signToken(Constants.Security.Authentication.RUNTIME_IDENTITY,
        IdentifierType.INTERNAL, 60_000L);
    assertInternalRejected(extractor, legacyRuntime, null);

    // 4. Non-INTERNAL signed tokens
    for (IdentifierType nonInternal : new IdentifierType[]{
        IdentifierType.EXTERNAL,
        IdentifierType.RUNTIME,
        IdentifierType.TASK_WORKER,
        IdentifierType.PREVIEW_RUNNER,
        IdentifierType.TASK_DELEGATION}) {
      String token = signToken("some-subject", nonInternal, 60_000L);
      assertInternalRejected(extractor, token, null);
    }

    // 5. Mismatched proxy identity header
    String validToken = signToken("cdap-master", IdentifierType.INTERNAL, 60_000L);
    assertInternalRejected(extractor, validToken, "other-user");

    // 6. Internal auth disabled rejects even validly signed token
    CConfiguration disabledConfig = CConfiguration.create();
    disabledConfig.setBoolean(Constants.Security.ENABLED, true);
    disabledConfig.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, false);
    ProxyUserIdentityExtractor disabledExtractor = new ProxyUserIdentityExtractor(
        disabledConfig, tokenValidator, accessTokenCodec);
    assertInternalRejected(disabledExtractor, validToken, null);
  }

  private void assertInternalRejected(ProxyUserIdentityExtractor extractor, String token,
      String proxyUserHeader) throws UserIdentityExtractionException {
    DefaultHttpHeaders headers = new DefaultHttpHeaders();
    headers.add(HttpHeaderNames.AUTHORIZATION, "CDAP-Internal " + token);
    if (proxyUserHeader != null) {
      headers.add("X-User-Id", proxyUserHeader);
    }
    UserIdentityExtractionResponse response = extractor.extract(
        new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/namespaces", headers));
    Assert.assertFalse("Expected rejection for token/header", response.success());
    Assert.assertEquals(UserIdentityExtractionState.ERROR_INVALID_TOKEN, response.getState());
  }

  @Test
  public void testValidUserWithoutCredentialReturnsExpectedIdentity()
      throws UserIdentityExtractionException {
    String testUserId = "test-user-id";
    String testUserIdHeader = "X-User-Id";
    CConfiguration config = CConfiguration.create();
    config.set(Constants.Security.Authentication.PROXY_USER_ID_HEADER, testUserIdHeader);
    config.setBoolean(Constants.Security.Authentication.PROXY_REQUIRE_CREDENTIAL, false);

    ProxyUserIdentityExtractor extractor = new ProxyUserIdentityExtractor(
        config, tokenValidator, accessTokenCodec);

    DefaultHttpHeaders headers = new DefaultHttpHeaders();
    headers.add(testUserIdHeader, testUserId);
    DefaultHttpRequest request = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET,
        "/v3/namespaces", headers);
    UserIdentityExtractionResponse response = extractor.extract(request);
    Assert.assertTrue(response.success());
    UserIdentityPair identity = response.getIdentityPair();

    Assert.assertNull(identity.getUserCredential());
    Assert.assertEquals(testUserId, identity.getUserIdentity().getUsername());
  }

  @Test
  public void testRequireCredentialAndMalformedAuthHeaderRejected()
      throws UserIdentityExtractionException {
    CConfiguration config = CConfiguration.create();
    config.set(Constants.Security.Authentication.PROXY_USER_ID_HEADER, "X-User-Id");
    config.setBoolean(Constants.Security.Authentication.PROXY_REQUIRE_CREDENTIAL, true);
    ProxyUserIdentityExtractor extractor = new ProxyUserIdentityExtractor(
        config, tokenValidator, accessTokenCodec);

    // Missing Authorization when require.credential=true
    DefaultHttpHeaders missingAuth = new DefaultHttpHeaders();
    missingAuth.add("X-User-Id", "alice");
    UserIdentityExtractionResponse missingResp = extractor.extract(
        new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/namespaces",
            missingAuth));
    Assert.assertFalse(missingResp.success());
    Assert.assertEquals(UserIdentityExtractionState.ERROR_MISSING_CREDENTIAL,
        missingResp.getState());

    // Malformed Authorization header (no scheme/space)
    DefaultHttpHeaders malformedAuth = new DefaultHttpHeaders();
    malformedAuth.add("X-User-Id", "alice");
    malformedAuth.add(HttpHeaderNames.AUTHORIZATION, "not-a-valid-header");
    UserIdentityExtractionResponse malformedResp = extractor.extract(
        new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/namespaces",
            malformedAuth));
    Assert.assertFalse(malformedResp.success());
    Assert.assertEquals(UserIdentityExtractionState.ERROR_INVALID_TOKEN, malformedResp.getState());

    // Duplicate Authorization header
    DefaultHttpHeaders dupAuth = new DefaultHttpHeaders();
    dupAuth.add("X-User-Id", "alice");
    dupAuth.add(HttpHeaderNames.AUTHORIZATION, "Bearer tok1");
    dupAuth.add(HttpHeaderNames.AUTHORIZATION, "Bearer tok2");
    UserIdentityExtractionResponse dupResp = extractor.extract(
        new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/namespaces", dupAuth));
    Assert.assertFalse(dupResp.success());
    Assert.assertEquals(UserIdentityExtractionState.ERROR_INVALID_TOKEN, dupResp.getState());
  }
}
