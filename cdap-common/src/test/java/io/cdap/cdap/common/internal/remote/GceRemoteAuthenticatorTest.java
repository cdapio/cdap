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

package io.cdap.cdap.common.internal.remote;

import com.google.gson.JsonObject;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nullable;
import javax.ws.rs.GET;
import javax.ws.rs.Path;
import javax.ws.rs.QueryParam;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Tests for {@link GceRemoteAuthenticator}.
 */
public class GceRemoteAuthenticatorTest {

  private static final Instant START = Instant.ofEpochSecond(1646358109);
  private static final String CLOUD_PLATFORM_SCOPE =
      "https://www.googleapis.com/auth/cloud-platform";
  private static final long EXPIRES_IN_SECS = 3599;
  // GceRemoteAuthenticator treats a token as expired 5 seconds before expires_in runs out.
  private static final long SAFETY_MARGIN_SECS = 5;

  private FakeMetadataServer metadataServer;
  private NettyHttpService httpService;
  private MutableClock clock;
  private GceRemoteAuthenticator authenticator;

  @Before
  public void setUp() throws Exception {
    metadataServer = new FakeMetadataServer();
    httpService = NettyHttpService.builder("fake-metadata-server")
        .setHttpHandlers(metadataServer)
        .build();
    httpService.start();
    InetSocketAddress address = httpService.getBindAddress();
    clock = new MutableClock(START);
    authenticator = new GceRemoteAuthenticator(
        URI.create(String.format("http://%s:%d", address.getHostName(), address.getPort())),
        clock);
  }

  @After
  public void tearDown() throws Exception {
    httpService.stop();
  }

  @Test
  public void testCredentialsReportExpiryInEpochSeconds() throws Exception {
    Credential credential = authenticator.getCredentials();

    Assert.assertEquals("token-1", credential.getValue());
    Assert.assertEquals(Credential.CredentialType.EXTERNAL_BEARER, credential.getType());
    Assert.assertEquals(Long.valueOf(expectedExpiry(START)), credential.getExpirationTimeSecs());
    Assert.assertEquals(1, metadataServer.requests.size());
    Assert.assertEquals("Google", metadataServer.requests.get(0).metadataFlavor);
    Assert.assertNull(metadataServer.requests.get(0).scopes);
  }

  @Test
  public void testScopedCredentialsReportExpiryInEpochSeconds() throws Exception {
    Credential credential = authenticator.getCredentials(CLOUD_PLATFORM_SCOPE);

    Assert.assertEquals("token-1", credential.getValue());
    Assert.assertEquals(Long.valueOf(expectedExpiry(START)), credential.getExpirationTimeSecs());
    Assert.assertEquals(1, metadataServer.requests.size());
    Assert.assertEquals(CLOUD_PLATFORM_SCOPE, metadataServer.requests.get(0).scopes);
  }

  @Test
  public void testCachedTokenKeepsItsExpiryUntilRefetched() throws Exception {
    authenticator.getCredentials();

    // Still valid: served from the cache with the expiry it was fetched with.
    clock.advance(Duration.ofMinutes(30));
    Credential cached = authenticator.getCredentials();
    Assert.assertEquals("token-1", cached.getValue());
    Assert.assertEquals(Long.valueOf(expectedExpiry(START)), cached.getExpirationTimeSecs());
    Assert.assertEquals(1, metadataServer.requests.size());

    // Past the expiry: refetched, and the new expiry counts from the time of the new fetch.
    Instant refetchTime = START.plusSeconds(EXPIRES_IN_SECS - SAFETY_MARGIN_SECS);
    clock.set(refetchTime);
    Credential refetched = authenticator.getCredentials();
    Assert.assertEquals("token-2", refetched.getValue());
    Assert.assertEquals(Long.valueOf(expectedExpiry(refetchTime)),
        refetched.getExpirationTimeSecs());
    Assert.assertEquals(2, metadataServer.requests.size());
  }

  @Test(expected = IOException.class)
  public void testMetadataServerErrorThrows() throws Exception {
    metadataServer.status = HttpResponseStatus.INTERNAL_SERVER_ERROR;
    authenticator.getCredentials();
  }

  private static long expectedExpiry(Instant fetchTime) {
    return fetchTime.getEpochSecond() + EXPIRES_IN_SECS - SAFETY_MARGIN_SECS;
  }

  /**
   * A request received by {@link FakeMetadataServer}.
   */
  private static final class TokenRequest {
    @Nullable
    private final String metadataFlavor;
    @Nullable
    private final String scopes;

    TokenRequest(@Nullable String metadataFlavor, @Nullable String scopes) {
      this.metadataFlavor = metadataFlavor;
      this.scopes = scopes;
    }
  }

  /**
   * Serves the GCE metadata server token endpoint, returning a new numbered token per request.
   */
  public static final class FakeMetadataServer extends AbstractHttpHandler {
    private final List<TokenRequest> requests = new ArrayList<>();
    private volatile HttpResponseStatus status = HttpResponseStatus.OK;

    @GET
    @Path("/computeMetadata/v1/instance/service-accounts/default/token")
    public synchronized void token(HttpRequest request, HttpResponder responder,
        @QueryParam("scopes") String scopes) {
      requests.add(new TokenRequest(request.headers().get("Metadata-Flavor"), scopes));
      if (!HttpResponseStatus.OK.equals(status)) {
        responder.sendStatus(status);
        return;
      }
      JsonObject body = new JsonObject();
      body.addProperty("token_type", "Bearer");
      body.addProperty("access_token", "token-" + requests.size());
      body.addProperty("expires_in", EXPIRES_IN_SECS);
      responder.sendJson(HttpResponseStatus.OK, body.toString());
    }
  }

  /**
   * A {@link Clock} that tests move forward explicitly.
   */
  private static final class MutableClock extends Clock {
    private volatile Instant now;

    MutableClock(Instant now) {
      this.now = now;
    }

    void advance(Duration duration) {
      now = now.plus(duration);
    }

    void set(Instant instant) {
      now = instant;
    }

    @Override
    public ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      throw new UnsupportedOperationException();
    }

    @Override
    public Instant instant() {
      return now;
    }
  }
}
