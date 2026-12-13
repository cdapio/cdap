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

package io.cdap.cdap.common.security.auth;

import com.google.gson.Gson;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.http.CommonNettyHttpServiceBuilder;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.net.InetAddress;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import javax.ws.rs.GET;
import javax.ws.rs.Path;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Unit tests for {@link SidecarWorkerRoleTokenSupplier} caching, proactive 80%-TTL refresh, and
 * fail-closed error handling.
 */
public class SidecarWorkerRoleTokenSupplierTest {

  private static final Gson GSON = new Gson();
  private static final AtomicLong CURRENT_TIME_MS = new AtomicLong(1_700_000_000_000L);
  private static final AtomicLong TOKEN_TTL_MS = new AtomicLong(100_000L);
  private static final AtomicInteger FETCH_COUNT = new AtomicInteger();
  private static final AtomicBoolean FAIL_NEXT = new AtomicBoolean(false);

  private static NettyHttpService httpService;
  private static String endpointUrl;

  @BeforeClass
  public static void setUpClass() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    httpService = new CommonNettyHttpServiceBuilder(
        cConf, "sidecar-supplier-test", new NoOpMetricsCollectionService(),
        ChannelAuthenticationMode.LOOPBACK_LOCAL, new ServiceEndpointAuthPolicy(),
        null, auditLogContexts -> { })
        .setHost(InetAddress.getLoopbackAddress().getHostAddress())
        .setHttpHandlers(new FakeSidecarHandler())
        .build();
    httpService.start();
    endpointUrl = String.format("http://%s:%d%s",
        InetAddress.getLoopbackAddress().getHostAddress(),
        httpService.getBindAddress().getPort(),
        SidecarWorkerRoleTokenSupplier.ROLE_TOKEN_PATH);
  }

  @AfterClass
  public static void tearDownClass() throws Exception {
    if (httpService != null) {
      httpService.stop();
    }
  }

  @Before
  public void reset() {
    CURRENT_TIME_MS.set(1_700_000_000_000L);
    TOKEN_TTL_MS.set(100_000L);
    FETCH_COUNT.set(0);
    FAIL_NEXT.set(false);
  }

  @Test
  public void testCachesAndRefreshesAt80PercentTtl() throws Exception {
    Clock mutableClock = new MutableClock(CURRENT_TIME_MS);
    SidecarWorkerRoleTokenSupplier supplier =
        new SidecarWorkerRoleTokenSupplier(endpointUrl, mutableClock);

    // Initial fetch (TTL = 100s -> refresh threshold at +80s).
    Principal first = supplier.getRolePrincipal();
    Assert.assertEquals(Constants.Security.Authentication.TASK_WORKER_IDENTITY, first.getName());
    Assert.assertEquals(Credential.CredentialType.INTERNAL, first.getFullCredential().getType());
    Assert.assertEquals("token-1", first.getFullCredential().getValue());
    Assert.assertEquals(1, FETCH_COUNT.get());

    // Advance 70s (below 80s threshold): must serve cached token without HTTP call.
    CURRENT_TIME_MS.addAndGet(70_000L);
    Principal cached = supplier.getRolePrincipal();
    Assert.assertEquals("token-1", cached.getFullCredential().getValue());
    Assert.assertEquals(1, FETCH_COUNT.get());

    // Advance past 80s threshold: must proactively refresh.
    CURRENT_TIME_MS.addAndGet(15_000L);
    Principal refreshed = supplier.getRolePrincipal();
    Assert.assertEquals("token-2", refreshed.getFullCredential().getValue());
    Assert.assertEquals(2, FETCH_COUNT.get());
  }

  @Test
  public void testLoopbackUrlFormattingBracketsIpv6() {
    Assert.assertEquals("http://127.0.0.1:11000/v3Internal/sidecar/role-token",
        SidecarWorkerRoleTokenSupplier.formatLoopbackUrl("127.0.0.1", 11000));
    Assert.assertEquals("http://[::1]:11000/v3Internal/sidecar/role-token",
        SidecarWorkerRoleTokenSupplier.formatLoopbackUrl("::1", 11000));
    Assert.assertEquals("http://[::1]:11000/v3Internal/sidecar/role-token",
        SidecarWorkerRoleTokenSupplier.formatLoopbackUrl("[::1]", 11000));
  }

  @Test
  public void testFailsClosedOnSidecarError() {
    FAIL_NEXT.set(true);
    SidecarWorkerRoleTokenSupplier supplier =
        new SidecarWorkerRoleTokenSupplier(endpointUrl, new MutableClock(CURRENT_TIME_MS));
    try {
      supplier.getRolePrincipal();
      Assert.fail("Expected IOException when sidecar returns HTTP 500");
    } catch (IOException expected) {
      // expected
    }
  }

  @Test
  public void testRoleTokenPayloadValidationAndExpiry() {
    Clock mutableClock = new MutableClock(CURRENT_TIME_MS);
    SidecarWorkerRoleTokenSupplier.RoleTokenPayload valid =
        new SidecarWorkerRoleTokenSupplier.RoleTokenPayload(
            Constants.Security.Authentication.TASK_WORKER_IDENTITY,
            "tok",
            CURRENT_TIME_MS.get() + 1_000L);
    Assert.assertTrue(valid.isValid(mutableClock));

    SidecarWorkerRoleTokenSupplier.RoleTokenPayload expired =
        new SidecarWorkerRoleTokenSupplier.RoleTokenPayload(
            Constants.Security.Authentication.TASK_WORKER_IDENTITY,
            "tok",
            CURRENT_TIME_MS.get());
    Assert.assertFalse(expired.isValid(mutableClock));

    SidecarWorkerRoleTokenSupplier.RoleTokenPayload emptyToken =
        new SidecarWorkerRoleTokenSupplier.RoleTokenPayload(
            Constants.Security.Authentication.TASK_WORKER_IDENTITY,
            "",
            CURRENT_TIME_MS.get() + 1_000L);
    Assert.assertFalse(emptyToken.isValid(mutableClock));
  }

  @Test
  public void testShortTtlNeverServesPastExpiry() throws Exception {
    TOKEN_TTL_MS.set(500L);
    Clock mutableClock = new MutableClock(CURRENT_TIME_MS);
    SidecarWorkerRoleTokenSupplier supplier =
        new SidecarWorkerRoleTokenSupplier(endpointUrl, mutableClock);

    Principal first = supplier.getRolePrincipal();
    Assert.assertEquals("token-1", first.getFullCredential().getValue());
    Assert.assertEquals(1, FETCH_COUNT.get());

    // Advance 450ms (past 80% of 500ms = 400ms, still before expiry): must refresh.
    CURRENT_TIME_MS.addAndGet(450L);
    Principal refreshed = supplier.getRolePrincipal();
    Assert.assertEquals("token-2", refreshed.getFullCredential().getValue());
    Assert.assertEquals(2, FETCH_COUNT.get());
  }

  @Test
  public void testTransientRefreshFailureFallsBackWhileCachedTokenStillValid() throws Exception {
    Clock mutableClock = new MutableClock(CURRENT_TIME_MS);
    SidecarWorkerRoleTokenSupplier supplier =
        new SidecarWorkerRoleTokenSupplier(endpointUrl, mutableClock);

    Principal first = supplier.getRolePrincipal();
    Assert.assertEquals("token-1", first.getFullCredential().getValue());

    // Advance past 80s proactive refresh threshold but still before 100s expiry.
    CURRENT_TIME_MS.addAndGet(85_000L);
    FAIL_NEXT.set(true);
    Principal fallback = supplier.getRolePrincipal();
    Assert.assertEquals("token-1", fallback.getFullCredential().getValue());

    // Once past 100s expiry, transient failure must not serve an expired token.
    CURRENT_TIME_MS.addAndGet(20_000L);
    try {
      supplier.getRolePrincipal();
      Assert.fail("Expected IOException once cached token has expired");
    } catch (IOException expected) {
      // expected
    }
  }

  @Path(Constants.Gateway.INTERNAL_API_VERSION_3 + "/sidecar")
  public static final class FakeSidecarHandler extends AbstractHttpHandler {

    @GET
    @Path("/role-token")
    public void getRoleToken(HttpRequest request, HttpResponder responder) {
      if (FAIL_NEXT.get()) {
        responder.sendString(HttpResponseStatus.INTERNAL_SERVER_ERROR, "unavailable");
        return;
      }
      int seq = FETCH_COUNT.incrementAndGet();
      long expiresAt = CURRENT_TIME_MS.get() + TOKEN_TTL_MS.get();
      SidecarWorkerRoleTokenSupplier.RoleTokenPayload payload =
          new SidecarWorkerRoleTokenSupplier.RoleTokenPayload(
              Constants.Security.Authentication.TASK_WORKER_IDENTITY,
              "token-" + seq,
              expiresAt);
      responder.sendJson(HttpResponseStatus.OK, GSON.toJson(payload));
    }
  }

  private static final class MutableClock extends Clock {
    private final AtomicLong millis;

    private MutableClock(AtomicLong millis) {
      this.millis = millis;
    }

    @Override
    public ZoneId getZone() {
      return ZoneId.of("UTC");
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return this;
    }

    @Override
    public Instant instant() {
      return Instant.ofEpochMilli(millis.get());
    }
  }
}
