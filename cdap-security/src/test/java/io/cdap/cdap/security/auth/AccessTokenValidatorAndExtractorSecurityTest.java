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
 * Security regression tests for {@link AccessTokenValidator} (malformed Base64 handling) and
 * {@link AccessTokenIdentityExtractor} ({@code MANAGED} mode {@link IdentifierType#EXTERNAL}-only
 * and duplicate-header enforcement).
 */
public class AccessTokenValidatorAndExtractorSecurityTest {

  private static TokenManager tokenManager;
  private static TokenValidator tokenValidator;
  private static Codec<AccessToken> accessTokenCodec;
  private static AccessTokenIdentityExtractor extractor;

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
    extractor = new AccessTokenIdentityExtractor(tokenValidator, accessTokenCodec);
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
  public void testValidatorHandlesMalformedBase64WithoutThrowing() {
    for (String malformed : new String[]{
        "!!!not-base64!!!",
        "A",
        "====",
        "a b c",
        Base64.getEncoder().encodeToString(new byte[]{1, 2, 3}),
        "AgE="
    }) {
      TokenState state = tokenValidator.validate(malformed);
      Assert.assertFalse("Malformed token must not validate: " + malformed, state.isValid());
      Assert.assertEquals(TokenState.INVALID, state);
    }
  }

  @Test
  public void testManagedExtractorAcceptsExternalAndRejectsAllNonExternalTypes()
      throws Exception {
    String externalToken = signToken("alice", IdentifierType.EXTERNAL, 60_000L);
    DefaultHttpHeaders validHeaders = new DefaultHttpHeaders();
    validHeaders.add(HttpHeaderNames.AUTHORIZATION, "Bearer " + externalToken);
    UserIdentityExtractionResponse okResp = extractor.extract(
        new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/namespaces",
            validHeaders));
    Assert.assertTrue(okResp.success());
    Assert.assertEquals("alice", okResp.getIdentityPair().getUserIdentity().getUsername());
    Assert.assertEquals(IdentifierType.EXTERNAL,
        okResp.getIdentityPair().getUserIdentity().getIdentifierType());

    // Signed internal, runtime, worker, and delegation tokens must NEVER be accepted at MANAGED edge
    for (IdentifierType disallowed : new IdentifierType[]{
        IdentifierType.INTERNAL,
        IdentifierType.RUNTIME,
        IdentifierType.TASK_WORKER,
        IdentifierType.PREVIEW_RUNNER,
        IdentifierType.TASK_DELEGATION}) {
      String tok = signToken("subject", disallowed, 60_000L);
      DefaultHttpHeaders headers = new DefaultHttpHeaders();
      headers.add(HttpHeaderNames.AUTHORIZATION, "Bearer " + tok);
      UserIdentityExtractionResponse resp = extractor.extract(
          new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/namespaces", headers));
      Assert.assertFalse("Expected rejection for " + disallowed, resp.success());
      Assert.assertEquals(UserIdentityExtractionState.ERROR_INVALID_TOKEN, resp.getState());
    }
  }

  @Test
  public void testValidatorShutdownDoesNotStopSharedTokenManager() {
    AccessTokenValidator secondValidator =
        new AccessTokenValidator(tokenManager, accessTokenCodec);
    secondValidator.startAsync().awaitRunning();
    secondValidator.stopAsync().awaitTerminated();
    Assert.assertTrue("Stopping AccessTokenValidator must not stop shared TokenManager",
        tokenManager.isRunning());
  }

  @Test
  public void testManagedExtractorRejectsDuplicateAuthorizationHeaders() throws Exception {
    String externalToken = signToken("alice", IdentifierType.EXTERNAL, 60_000L);
    DefaultHttpHeaders headers = new DefaultHttpHeaders();
    headers.add(HttpHeaderNames.AUTHORIZATION, "Bearer " + externalToken);
    headers.add(HttpHeaderNames.AUTHORIZATION, "Bearer " + externalToken);
    UserIdentityExtractionResponse resp = extractor.extract(
        new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/namespaces", headers));
    Assert.assertFalse(resp.success());
    Assert.assertEquals(UserIdentityExtractionState.ERROR_INVALID_TOKEN, resp.getState());
  }

  @Test
  public void testManagedExtractorRejectsBlankUsername() throws Exception {
    for (String blank : new String[]{"", "   "}) {
      String blankUserToken = signToken(blank, IdentifierType.EXTERNAL, 60_000L);
      DefaultHttpHeaders headers = new DefaultHttpHeaders();
      headers.add(HttpHeaderNames.AUTHORIZATION, "Bearer " + blankUserToken);
      UserIdentityExtractionResponse resp = extractor.extract(
          new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/namespaces", headers));
      Assert.assertFalse("Expected rejection for blank username '" + blank + "'", resp.success());
      Assert.assertEquals(UserIdentityExtractionState.ERROR_INVALID_TOKEN, resp.getState());
    }
  }
}
