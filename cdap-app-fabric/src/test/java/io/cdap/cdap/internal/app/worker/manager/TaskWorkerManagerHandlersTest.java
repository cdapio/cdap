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

package io.cdap.cdap.internal.app.worker.manager;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.internal.remote.ClientValidator;
import io.cdap.cdap.common.internal.remote.TaskWorkerState;
import io.netty.bootstrap.Bootstrap;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.channel.local.LocalAddress;
import io.netty.channel.local.LocalChannel;
import io.netty.channel.local.LocalServerChannel;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.DefaultHttpContent;
import io.netty.handler.codec.http.DefaultHttpRequest;
import io.netty.handler.codec.http.DefaultHttpResponse;
import io.netty.handler.codec.http.DefaultLastHttpContent;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpContent;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.LastHttpContent;
import io.netty.handler.ssl.SslHandshakeCompletionEvent;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.ResourceLeakDetector;
import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLHandshakeException;
import org.apache.twill.discovery.Discoverable;
import org.apache.twill.discovery.DiscoveryServiceClient;
import org.apache.twill.discovery.ServiceDiscovered;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

public class TaskWorkerManagerHandlersTest {

  @BeforeClass
  public static void setup() {
    ResourceLeakDetector.setLevel(ResourceLeakDetector.Level.PARANOID);
  }

  @Test
  public void testSaturationRejection() {
    DiscoveryServiceClient mockDiscovery = mock(DiscoveryServiceClient.class);
    Discoverable discoverable = mock(Discoverable.class);
    when(discoverable.getSocketAddress()).thenReturn(new InetSocketAddress("127.0.0.1", 8080));
    ServiceDiscovered serviceDiscovered = mock(ServiceDiscovered.class);
    when(serviceDiscovered.iterator())
        .thenReturn(Collections.singletonList(discoverable).iterator());
    when(mockDiscovery.discover(Mockito.anyString())).thenReturn(serviceDiscovered);

    CConfiguration cConf = CConfiguration.create();
    TaskWorkerLeaseManager leaseManager = new TaskWorkerLeaseManager(cConf, System::nanoTime);
    TaskWorkerStatus saturatedWorker = new TaskWorkerStatus("namespace-A", 10, null, 0L);
    leaseManager.getRegistry().put("127.0.0.1:8080", saturatedWorker);

    TaskWorkerManagerFrontendHandler frontendHandler =
        new TaskWorkerManagerFrontendHandler(
            leaseManager, mockDiscovery, true, ClientValidator.NO_OP);
    EmbeddedChannel channel = new EmbeddedChannel(frontendHandler);

    HttpRequest req = new DefaultHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.POST, "/v3Internal/worker/run");
    req.headers().set(Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE, "namespace-A");

    channel.writeInbound(req);

    FullHttpResponse response = channel.readOutbound();
    assertEquals(HttpResponseStatus.TOO_MANY_REQUESTS, response.status());
    response.release();

    channel.writeInbound(new DefaultLastHttpContent());
    assertFalse(channel.isActive());
  }

  @Test
  public void testConcurrencyCappingAndNamespaceIsolation() {
    TaskWorkerStatus worker1 = new TaskWorkerStatus(null, 0, null, 0L);
    TaskWorkerStatus worker2 = new TaskWorkerStatus(null, 0, null, 0L);

    // Tested on TaskWorkerStatus directly, since the handler's async connect can't run on an
    // EmbeddedChannel.
    boolean acquired = worker1.tryClaimFreshLease("namespace-A", 10, 1L);
    assertTrue(acquired);
    assertEquals("namespace-A", worker1.getLeasedNamespace());
    assertEquals(1, worker1.getInflightRequests());

    // Cap to 10
    for (int i = 2; i <= 10; i++) {
      assertTrue(worker1.tryAcquireWarmLease("namespace-A", 10, i));
    }
    assertEquals(10, worker1.getInflightRequests());

    // 11th request for namespace-A must fail on Worker 1, spill to Worker 2
    assertFalse(worker1.tryAcquireWarmLease("namespace-A", 10, 11L));
    assertTrue(worker2.tryClaimFreshLease("namespace-A", 10, 11L));
    assertEquals("namespace-A", worker2.getLeasedNamespace());

    // Namespace Isolation: namespace-B must go to an entirely new worker, but we don't have one!
    // It will fail because worker1 and worker2 are both leased by namespace-A.
    assertFalse(worker1.tryAcquireWarmLease("namespace-B", 10, 12L));
    assertFalse(worker2.tryAcquireWarmLease("namespace-B", 10, 12L));
    assertFalse(worker1.tryStealIdleLease("namespace-B", 10, 12L));
    assertFalse(worker2.tryStealIdleLease("namespace-B", 10, 12L));
  }

  @Test
  public void testRejectionAdoptsNamespaceAndReleasesSlot() {
    CConfiguration cConf = CConfiguration.create();
    cConf.setInt(Constants.TaskWorker.REQUEST_LIMIT, 10);
    AtomicLong clock = new AtomicLong(100L);
    TaskWorkerLeaseManager leaseManager = new TaskWorkerLeaseManager(cConf, clock::get);
    // The manager speculatively claimed this worker for namespace-A and has one request in flight.
    TaskWorkerStatus worker1 = new TaskWorkerStatus("namespace-A", 1, null, 50L);
    leaseManager.getRegistry().put("worker1:8080", worker1);

    EmbeddedChannel inboundClientChannel = new EmbeddedChannel();
    TaskWorkerManagerBackendHandler backendHandler =
        backendHandler(inboundClientChannel, leaseManager, "worker1:8080");
    EmbeddedChannel workerChannel = new EmbeddedChannel(backendHandler);

    // The worker rejects the request because it is leased to namespace-B.
    DefaultFullHttpResponse rejection =
        new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.TOO_MANY_REQUESTS);
    rejection.headers().set(
        Constants.TaskWorkerManager.HEADER_LEASED_NAMESPACE, "namespace-B");

    workerChannel.writeInbound(rejection);

    // Ownership is adopted, so retries stop treating this worker as a warm match for namespace-A.
    assertEquals("namespace-B", worker1.getLeasedNamespace());
    // The slot taken for the rejected request is released and activity uses the injected clock.
    assertEquals(0, worker1.getInflightRequests());
    assertEquals(100L, worker1.snapshot().lastActivityTime);
    // Rejected workers cool down for 5s (not the 10s unreachable backoff), then re-open.
    assertFalse(worker1.snapshot().isAvailableFor(null, clock.get()));
    assertTrue(worker1.snapshot().isAvailableFor(null, clock.get() + TaskWorkerStatus.REJECTION_SKIP_NANOS));

    FullHttpResponse relayedClientResponse = inboundClientChannel.readOutbound();
    assertNotNull(relayedClientResponse);
    relayedClientResponse.release();
  }

  @Test
  public void testSuccessResponseRelaysBodyAndReleasesSlotOnLastContent() {
    AtomicLong clock = new AtomicLong(200L);
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    TaskWorkerStatus worker = new TaskWorkerStatus("namespace-A", 1, null, 100L);
    leaseManager.getRegistry().put("worker1:8080", worker);

    EmbeddedChannel inboundClientChannel = new EmbeddedChannel();
    EmbeddedChannel workerChannel = new EmbeddedChannel(
        backendHandler(inboundClientChannel, leaseManager, "worker1:8080"));

    workerChannel.writeInbound(
        new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK));
    // Slot stays held until LastHttpContent arrives; response header stamps activity via clock.
    assertEquals(1, worker.getInflightRequests());
    assertEquals(200L, worker.snapshot().lastActivityTime);

    clock.set(300L);
    workerChannel.writeInbound(new DefaultHttpContent(
        Unpooled.copiedBuffer("hello ", StandardCharsets.UTF_8)));
    assertEquals(1, worker.getInflightRequests());

    workerChannel.writeInbound(new DefaultLastHttpContent(
        Unpooled.copiedBuffer("world", StandardCharsets.UTF_8)));
    assertEquals(0, worker.getInflightRequests());
    assertEquals(300L, worker.snapshot().lastActivityTime);
    assertEquals("namespace-A", worker.getLeasedNamespace());

    HttpResponse relayedHeader = inboundClientChannel.readOutbound();
    assertEquals(HttpResponseStatus.OK, relayedHeader.status());
    HttpContent chunk1 = inboundClientChannel.readOutbound();
    assertEquals("hello ", chunk1.content().toString(StandardCharsets.UTF_8));
    chunk1.release();
    LastHttpContent chunk2 = inboundClientChannel.readOutbound();
    assertEquals("world", chunk2.content().toString(StandardCharsets.UTF_8));
    chunk2.release();
  }

  @Test
  public void testFailedRelayToClientClosesCallerConnection() {
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), System::nanoTime);
    TaskWorkerStatus worker = new TaskWorkerStatus("namespace-A", 1, null, 0L);
    leaseManager.getRegistry().put("worker1:8080", worker);

    EmbeddedChannel inboundClientChannel = new EmbeddedChannel();
    // Closing the caller channel makes writeAndFlush fail, exercising the failure listener.
    inboundClientChannel.close();
    EmbeddedChannel workerChannel = new EmbeddedChannel(
        backendHandler(inboundClientChannel, leaseManager, "worker1:8080"));

    workerChannel.writeInbound(
        new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK));

    assertEquals(0, worker.getInflightRequests());
    assertFalse(inboundClientChannel.isActive());
    assertFalse(workerChannel.isActive());
  }

  @Test
  public void testSuccessfulRelayDoesNotForceReadWhenAutoReadDisabled() {
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), System::nanoTime);
    TaskWorkerStatus worker = new TaskWorkerStatus("namespace-A", 1, null, 0L);
    leaseManager.getRegistry().put("worker1:8080", worker);

    EmbeddedChannel inboundClientChannel = new EmbeddedChannel();
    AtomicInteger explicitReads = new AtomicInteger();
    EmbeddedChannel workerChannel = new EmbeddedChannel(
        new ChannelOutboundHandlerAdapter() {
          @Override
          public void read(ChannelHandlerContext ctx) throws Exception {
            explicitReads.incrementAndGet();
            super.read(ctx);
          }
        },
        backendHandler(inboundClientChannel, leaseManager, "worker1:8080"));
    workerChannel.config().setAutoRead(false);
    explicitReads.set(0);

    workerChannel.writeInbound(
        new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK));
    assertEquals(0, explicitReads.get());

    inboundClientChannel.finishAndReleaseAll();
    workerChannel.finishAndReleaseAll();
  }

  @Test
  public void testSelfHealedWorkerIsNotPinnedToRejectedNamespace() {
    TaskWorkerStatus worker = new TaskWorkerStatus("namespace-A", 1, null, 0L);

    worker.markRejected("namespace-B", "namespace-A", 10L);

    // Direct CAS attempts during the 5s cooldown must also skip the worker, except for its holder.
    assertFalse(worker.tryStealIdleLease("namespace-A", 10, 20L));
    assertFalse(worker.tryStealIdleLease("namespace-C", 10, 20L));
    assertTrue(worker.snapshot().isAvailableFor("namespace-B", 20L));
    // A worker that turned its own holder away is full, so the holder is skipped as well.
    TaskWorkerStatus fullWorker = new TaskWorkerStatus("namespace-B", 1, null, 0L);
    fullWorker.markRejected("namespace-B", "namespace-B", 10L);
    assertFalse(fullWorker.tryAcquireWarmLease("namespace-B", 10, 20L));
    assertFalse(fullWorker.tryClaimFreshLease("namespace-B", 10, 20L));
    assertFalse(fullWorker.tryStealIdleLease("namespace-B", 10, 20L));
    TaskWorkerStatus coolingFresh = new TaskWorkerStatus("namespace-A", 1, null, 0L);
    coolingFresh.markRejected(null, "namespace-A", 10L);
    assertFalse(coolingFresh.tryClaimFreshLease("namespace-B", 10, 20L));

    long afterCooldown = 10L + TaskWorkerStatus.REJECTION_SKIP_NANOS;
    // The rejected namespace must stop matching, otherwise the warm-match tier would send every
    // retry straight back to the worker that just rejected it.
    assertFalse(worker.tryAcquireWarmLease("namespace-A", 10, afterCooldown));
    // Nor is it claimable as an unleased worker, since it now has a known owner.
    assertFalse(worker.tryClaimFreshLease("namespace-A", 10, afterCooldown));

    // Once the cooldown expires, it stays a last-resort steal candidate for progress.
    assertTrue(worker.tryStealIdleLease("namespace-A", 10, afterCooldown));
  }

  @Test
  public void testSelfHealedWorkerKeepsFullCapacityForReportedOwner() {
    TaskWorkerStatus worker = new TaskWorkerStatus("namespace-A", 1, null, 0L);

    worker.markRejected("namespace-B", "namespace-A", 10L);

    long afterCooldown = 10L + TaskWorkerStatus.REJECTION_SKIP_NANOS;
    // No phantom occupancy was recorded, so the reported owner can use all ten slots after 5s.
    for (int i = 1; i <= 10; i++) {
      assertTrue(worker.tryAcquireWarmLease("namespace-B", 10, afterCooldown + i));
    }
    assertEquals(10, worker.getInflightRequests());
    assertFalse(worker.tryAcquireWarmLease("namespace-B", 10, afterCooldown + 20L));
  }

  @Test
  public void testSyncDiscoveryEvictsDroppedWorkersImmediately() {
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), System::nanoTime);

    TaskWorkerStatus busyWorker = new TaskWorkerStatus("namespace-A", 2, null, 0L);
    leaseManager.getRegistry().put("10.0.0.1:11015", busyWorker);

    leaseManager.syncDiscovery(Collections.singletonList(discoverableAt("10.0.0.2", 11015)));

    // Evicted even though requests are in flight.
    assertNull(leaseManager.getRegistry().get("10.0.0.1:11015"));
    assertNotNull(leaseManager.getRegistry().get("10.0.0.2:11015"));
    assertEquals("10.0.0.2:11015", leaseManager.acquireSlot("namespace-A"));

    // Late releases are no-ops.
    leaseManager.releaseSlot("10.0.0.1:11015");
    leaseManager.releaseSlot("10.0.0.1:11015");
    assertNull(leaseManager.getRegistry().get("10.0.0.1:11015"));
  }

  @Test
  public void testRediscoveredWorkerStartsFresh() {
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), System::nanoTime);
    TaskWorkerStatus oldState = new TaskWorkerStatus("namespace-A", 2, null, 0L);
    leaseManager.getRegistry().put("10.0.0.1:11015", oldState);

    leaseManager.syncDiscovery(Collections.emptyList());
    leaseManager.syncDiscovery(Collections.singletonList(discoverableAt("10.0.0.1", 11015)));

    // Old counts are not carried over.
    TaskWorkerStatus newState = leaseManager.getRegistry().get("10.0.0.1:11015");
    assertNotNull(newState);
    assertNotSame(oldState, newState);
    assertNull(newState.getLeasedNamespace());
    assertEquals(0, newState.getInflightRequests());

    // A late release for the old entry is floored at zero.
    leaseManager.releaseSlot("10.0.0.1:11015");
    assertEquals(0, newState.getInflightRequests());
  }

  @Test
  public void testReleaseSlotKeepsLeaseAndOtherCounts() {
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), System::nanoTime);

    // Three requests are routed to the same worker; one of them finishes.
    TaskWorkerStatus worker = new TaskWorkerStatus("namespace-A", 3, null, 0L);
    leaseManager.getRegistry().put("10.0.0.1:11015", worker);

    leaseManager.releaseSlot("10.0.0.1:11015");

    // Only that request's slot is released; the worker stays registered and leased.
    assertSame(worker, leaseManager.getRegistry().get("10.0.0.1:11015"));
    assertEquals(2, worker.getInflightRequests());
    assertEquals("namespace-A", worker.getLeasedNamespace());
  }

  @Test
  public void testWarmMatchPicksLeastLoadedWorker() {
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), System::nanoTime);
    TaskWorkerStatus busy = new TaskWorkerStatus("namespace-A", 7, null, 0L);
    TaskWorkerStatus light = new TaskWorkerStatus("namespace-A", 2, null, 0L);
    TaskWorkerStatus other = new TaskWorkerStatus("namespace-B", 0, null, 0L);
    leaseManager.getRegistry().put("10.0.0.1:11015", busy);
    leaseManager.getRegistry().put("10.0.0.2:11015", light);
    leaseManager.getRegistry().put("10.0.0.3:11015", other);

    assertEquals("10.0.0.2:11015", leaseManager.acquireSlot("namespace-A"));
    assertEquals(3, light.getInflightRequests());
    assertEquals(7, busy.getInflightRequests());
    assertEquals(0, other.getInflightRequests());
  }

  @Test
  public void testWarmMatchFillsEvenlyWithoutClaimingFreshWorkers() {
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), System::nanoTime);
    TaskWorkerStatus first = new TaskWorkerStatus("namespace-A", 0, null, 0L);
    TaskWorkerStatus second = new TaskWorkerStatus("namespace-A", 0, null, 0L);
    TaskWorkerStatus fresh = new TaskWorkerStatus(null, 0, null, 0L);
    leaseManager.getRegistry().put("10.0.0.1:11015", first);
    leaseManager.getRegistry().put("10.0.0.2:11015", second);
    leaseManager.getRegistry().put("10.0.0.3:11015", fresh);

    for (int i = 0; i < 10; i++) {
      assertNotNull(leaseManager.acquireSlot("namespace-A"));
    }

    // Spread over the two warm workers; the fresh worker stays free for other namespaces.
    assertEquals(5, first.getInflightRequests());
    assertEquals(5, second.getInflightRequests());
    assertNull(fresh.getLeasedNamespace());
    assertEquals(0, fresh.getInflightRequests());
  }

  @Test
  public void testMissingNamespaceHeaderIsRejectedBeforeLeasing() {
    DiscoveryServiceClient mockDiscovery = mock(DiscoveryServiceClient.class);
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), System::nanoTime);
    TaskWorkerStatus freshWorker = new TaskWorkerStatus(null, 0, null, 0L);
    leaseManager.getRegistry().put("10.0.0.1:11015", freshWorker);

    EmbeddedChannel channel = new EmbeddedChannel(
        new TaskWorkerManagerFrontendHandler(
            leaseManager, mockDiscovery, true, ClientValidator.NO_OP));
    channel.writeInbound(new DefaultHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.POST, "/v3Internal/worker/run"));

    FullHttpResponse response = channel.readOutbound();
    assertEquals(HttpResponseStatus.BAD_REQUEST, response.status());
    response.release();

    // Nothing leased and discovery never consulted.
    assertNull(freshWorker.getLeasedNamespace());
    assertEquals(0, freshWorker.getInflightRequests());
    Mockito.verify(mockDiscovery, Mockito.never()).discover(Mockito.anyString());

    // Closed only after the request body is drained.
    assertTrue(channel.isActive());
    channel.writeInbound(new DefaultLastHttpContent());
    assertFalse(channel.isActive());
  }

  @Test
  public void testPingIsAnsweredWithoutLeasing() {
    DiscoveryServiceClient mockDiscovery = mock(DiscoveryServiceClient.class);
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), System::nanoTime);
    TaskWorkerStatus freshWorker = new TaskWorkerStatus(null, 0, null, 0L);
    leaseManager.getRegistry().put("10.0.0.1:11015", freshWorker);

    EmbeddedChannel channel = new EmbeddedChannel(
        new TaskWorkerManagerFrontendHandler(
            leaseManager, mockDiscovery, true, ClientValidator.NO_OP));
    // The readiness probe sends no namespace header; a query string must not defeat the match.
    channel.writeInbound(new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET,
        "/ping?probe=readiness"));

    FullHttpResponse response = channel.readOutbound();
    assertEquals(HttpResponseStatus.OK, response.status());
    assertEquals(0, response.content().readableBytes());
    response.release();

    // Answered by the manager itself: nothing leased and discovery never consulted.
    assertNull(freshWorker.getLeasedNamespace());
    assertEquals(0, freshWorker.getInflightRequests());
    Mockito.verify(mockDiscovery, Mockito.never()).discover(Mockito.anyString());

    channel.writeInbound(new DefaultLastHttpContent());
    assertFalse(channel.isActive());
  }

  @Test
  public void testOnlyGetPingAndPostWorkerRunAreAllowed() {
    DiscoveryServiceClient mockDiscovery = mock(DiscoveryServiceClient.class);
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), System::nanoTime);

    EmbeddedChannel postPingChannel = new EmbeddedChannel(
        new TaskWorkerManagerFrontendHandler(
            leaseManager, mockDiscovery, true, ClientValidator.NO_OP));
    postPingChannel.writeInbound(new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST,
        "/ping"));

    FullHttpResponse postPingResponse = postPingChannel.readOutbound();
    assertEquals(HttpResponseStatus.FORBIDDEN, postPingResponse.status());
    postPingResponse.release();
    Mockito.verify(mockDiscovery, Mockito.never()).discover(Mockito.anyString());

    postPingChannel.writeInbound(new DefaultLastHttpContent());
    assertFalse(postPingChannel.isActive());

    // Worker token endpoint must never be proxied through the manager.
    EmbeddedChannel tokenChannel = new EmbeddedChannel(
        new TaskWorkerManagerFrontendHandler(
            leaseManager, mockDiscovery, true, ClientValidator.NO_OP));
    HttpRequest tokenReq = new DefaultHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3Internal/worker/token");
    tokenReq.headers().set(Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE, "namespace-A");
    tokenChannel.writeInbound(tokenReq);

    FullHttpResponse tokenResponse = tokenChannel.readOutbound();
    assertEquals(HttpResponseStatus.FORBIDDEN, tokenResponse.status());
    tokenResponse.release();
    Mockito.verify(mockDiscovery, Mockito.never()).discover(Mockito.anyString());

    tokenChannel.writeInbound(new DefaultLastHttpContent());
    assertFalse(tokenChannel.isActive());
  }

  @Test
  public void testDuplicateNamespaceHeaderIsRejectedBeforeLeasing() {
    DiscoveryServiceClient mockDiscovery = mock(DiscoveryServiceClient.class);
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), System::nanoTime);

    EmbeddedChannel channel = new EmbeddedChannel(
        new TaskWorkerManagerFrontendHandler(
            leaseManager, mockDiscovery, true, ClientValidator.NO_OP));
    HttpRequest req = new DefaultHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.POST, "/v3Internal/worker/run");
    req.headers().add(Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE, "namespace-A");
    req.headers().add(Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE, "namespace-B");
    channel.writeInbound(req);

    FullHttpResponse response = channel.readOutbound();
    assertEquals(HttpResponseStatus.BAD_REQUEST, response.status());
    response.release();
    Mockito.verify(mockDiscovery, Mockito.never()).discover(Mockito.anyString());

    channel.writeInbound(new DefaultLastHttpContent());
    assertFalse(channel.isActive());
  }

  @Test
  public void testMalformedWorkerAddressReturns502AndReleasesSlot() {
    TaskWorkerLeaseManager leaseManager = new TaskWorkerLeaseManager(
        CConfiguration.create(), System::nanoTime) {
      @Override
      public String acquireSlot(String namespace) {
        getRegistry().put("malformed-no-port", new TaskWorkerStatus(namespace, 1, null, 0L));
        return "malformed-no-port";
      }
    };
    EmbeddedChannel channel = new EmbeddedChannel(new TaskWorkerManagerFrontendHandler(
        leaseManager, discoveryOf(discoverableAt("127.0.0.1", 11015)), true,
        ClientValidator.NO_OP));
    HttpRequest req = new DefaultHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.POST, "/v3Internal/worker/run");
    req.headers().set(Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE, "namespace-A");

    channel.writeInbound(req);

    FullHttpResponse response = channel.readOutbound();
    assertEquals(HttpResponseStatus.BAD_GATEWAY, response.status());
    response.release();
    assertEquals(0, leaseManager.getRegistry().get("malformed-no-port").getInflightRequests());

    channel.writeInbound(new DefaultLastHttpContent());
    assertFalse(channel.isActive());
  }

  @Test
  public void testPipelinedSecondRequestIsRejectedWith400() {
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), System::nanoTime);
    EmbeddedChannel channel = new EmbeddedChannel(new TaskWorkerManagerFrontendHandler(
        leaseManager, discoveryOf(discoverableAt("127.0.0.1", 11015)), true,
        ClientValidator.NO_OP));

    HttpRequest first = new DefaultHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.POST, "/v3Internal/worker/run");
    first.headers().set(Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE, "namespace-A");
    channel.writeInbound(first);
    // Drain the 503 from the first request's failed EmbeddedChannel connect.
    assertWorkerUnreachableResponse(channel.readOutbound());
    assertTrue(channel.isActive());

    // A second pipelined HttpRequest on the same connection is rejected with 400 and closes.
    HttpRequest second = new DefaultHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.POST, "/v3Internal/worker/run");
    second.headers().set(Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE, "namespace-A");
    channel.writeInbound(second);

    FullHttpResponse secondResponse = channel.readOutbound();
    assertEquals(HttpResponseStatus.BAD_REQUEST, secondResponse.status());
    secondResponse.release();
    assertFalse(channel.isActive());
  }

  @Test
  public void testFrontendExceptionCaughtClosesConnection() {
    EmbeddedChannel channel = new EmbeddedChannel(new TaskWorkerManagerFrontendHandler(
        new TaskWorkerLeaseManager(CConfiguration.create(), System::nanoTime),
        mock(DiscoveryServiceClient.class), true, ClientValidator.NO_OP));

    channel.pipeline().fireExceptionCaught(new RuntimeException("boom"));

    assertFalse(channel.isActive());
  }

  @Test
  public void testSyncDiscoveryRecordsNodeName() {
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), System::nanoTime);

    leaseManager.syncDiscovery(Arrays.asList(
        discoverableAt("10.0.0.1", 11015, "node-a"),
        discoverableAt("10.0.0.2", 11015)));

    assertEquals("node-a", leaseManager.getRegistry().get("10.0.0.1:11015").getNodeName());
    assertNull(leaseManager.getRegistry().get("10.0.0.2:11015").getNodeName());
  }

  @Test
  public void testHotNamespaceSpreadsBusyWorkersAcrossNodes() {
    CConfiguration cConf = CConfiguration.create();
    cConf.setInt(Constants.TaskWorker.REQUEST_LIMIT, 10);
    TaskWorkerLeaseManager leaseManager = new TaskWorkerLeaseManager(cConf, System::nanoTime);
    // 10 / 10 / 5 workers, as on the benchmark cluster.
    Map<String, String> nodeByWorker = new HashMap<>();
    for (int i = 0; i < 25; i++) {
      String node = i < 10 ? "node-a" : i < 20 ? "node-b" : "node-c";
      String address = "10.0.0." + i + ":11015";
      nodeByWorker.put(address, node);
      leaseManager.getRegistry().put(address, new TaskWorkerStatus(null, 0, node, 0L));
    }

    for (int i = 0; i < 50; i++) {
      assertNotNull(leaseManager.acquireSlot("namespace-A"));
    }

    Map<String, Integer> busyWorkersPerNode = new HashMap<>();
    for (Map.Entry<String, TaskWorkerStatus> entry : leaseManager.getRegistry().entrySet()) {
      if (entry.getValue().getInflightRequests() > 0) {
        busyWorkersPerNode.merge(nodeByWorker.get(entry.getKey()), 1, Integer::sum);
      }
    }
    // Five full workers spread 2 / 2 / 1, never 4 / 0 / 1.
    Integer[] counts = busyWorkersPerNode.values().toArray(new Integer[0]);
    Arrays.sort(counts);
    assertEquals(Arrays.asList(1, 2, 2), Arrays.asList(counts));
  }

  @Test
  public void testFreshClaimAvoidsBusyNode() {
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), System::nanoTime);
    leaseManager.getRegistry().put(
        "10.0.0.1:11015", new TaskWorkerStatus("namespace-B", 8, "node-a", 0L));
    TaskWorkerStatus freshOnBusyNode = new TaskWorkerStatus(null, 0, "node-a", 0L);
    TaskWorkerStatus freshOnIdleNode = new TaskWorkerStatus(null, 0, "node-b", 0L);
    leaseManager.getRegistry().put("10.0.0.2:11015", freshOnBusyNode);
    leaseManager.getRegistry().put("10.0.0.3:11015", freshOnIdleNode);

    assertEquals("10.0.0.3:11015", leaseManager.acquireSlot("namespace-A"));
    assertNull(freshOnBusyNode.getLeasedNamespace());
  }

  @Test
  public void testWarmTieBreaksOnNodeLoad() {
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), System::nanoTime);
    leaseManager.getRegistry().put(
        "10.0.0.1:11015", new TaskWorkerStatus("namespace-B", 8, "node-a", 0L));
    TaskWorkerStatus warmOnBusyNode = new TaskWorkerStatus("namespace-A", 3, "node-a", 0L);
    TaskWorkerStatus warmOnIdleNode = new TaskWorkerStatus("namespace-A", 3, "node-b", 0L);
    leaseManager.getRegistry().put("10.0.0.2:11015", warmOnBusyNode);
    leaseManager.getRegistry().put("10.0.0.3:11015", warmOnIdleNode);

    assertEquals("10.0.0.3:11015", leaseManager.acquireSlot("namespace-A"));
    assertEquals(3, warmOnBusyNode.getInflightRequests());
    assertEquals(4, warmOnIdleNode.getInflightRequests());
  }

  @Test
  public void testIdleStealPrefersLeastLoadedNodeOverLru() {
    AtomicLong clock = new AtomicLong(300L);
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    leaseManager.getRegistry().put(
        "10.0.0.1:11015", new TaskWorkerStatus("namespace-B", 5, "node-a", 100L));
    // Older lastActivityTime (100ns < 200ns), so LRU alone would pick it.
    TaskWorkerStatus idleOnBusyNode = new TaskWorkerStatus("namespace-C", 0, "node-a", 100L);
    TaskWorkerStatus idleOnIdleNode = new TaskWorkerStatus("namespace-D", 0, "node-b", 200L);
    leaseManager.getRegistry().put("10.0.0.2:11015", idleOnBusyNode);
    leaseManager.getRegistry().put("10.0.0.3:11015", idleOnIdleNode);

    assertEquals("10.0.0.3:11015", leaseManager.acquireSlot("namespace-A"));
    assertEquals("namespace-C", idleOnBusyNode.getLeasedNamespace());
  }

  @Test
  public void testSyncDiscoveryAndAcquireSlotStampInjectedClockForLruSteal() {
    AtomicLong clock = new AtomicLong(100L);
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    leaseManager.syncDiscovery(Arrays.asList(
        discoverableAt("10.0.0.1", 11015, "node-a"),
        discoverableAt("10.0.0.2", 11015, "node-a")));

    TaskWorkerStatus worker1 = leaseManager.getRegistry().get("10.0.0.1:11015");
    TaskWorkerStatus worker2 = leaseManager.getRegistry().get("10.0.0.2:11015");
    assertNotNull(worker1);
    assertNotNull(worker2);
    assertEquals(100L, worker1.snapshot().lastActivityTime);
    assertEquals(100L, worker2.snapshot().lastActivityTime);

    clock.set(200L);
    String firstClaim = leaseManager.acquireSlot("namespace-A");
    assertNotNull(firstClaim);
    TaskWorkerStatus firstWorker = leaseManager.getRegistry().get(firstClaim);
    assertEquals(200L, firstWorker.snapshot().lastActivityTime);

    clock.set(250L);
    assertEquals(firstClaim, leaseManager.acquireSlot("namespace-A"));
    assertEquals(250L, firstWorker.snapshot().lastActivityTime);
    assertEquals(2, firstWorker.getInflightRequests());

    clock.set(300L);
    String secondClaim = leaseManager.acquireSlot("namespace-B");
    assertNotNull(secondClaim);
    assertNotEquals(firstClaim, secondClaim);
    TaskWorkerStatus secondWorker = leaseManager.getRegistry().get(secondClaim);
    assertEquals(300L, secondWorker.snapshot().lastActivityTime);

    clock.set(400L);
    leaseManager.releaseSlot(firstClaim);
    assertEquals(400L, firstWorker.snapshot().lastActivityTime);
    clock.set(450L);
    leaseManager.releaseSlot(firstClaim);
    assertEquals(450L, firstWorker.snapshot().lastActivityTime);
    assertEquals(0, firstWorker.getInflightRequests());

    clock.set(500L);
    leaseManager.releaseSlot(secondClaim);
    assertEquals(500L, secondWorker.snapshot().lastActivityTime);
    assertEquals(0, secondWorker.getInflightRequests());

    // Equal node load (0 vs 0 on node-a): LRU steals firstClaim (450ns < 500ns).
    clock.set(600L);
    assertEquals(firstClaim, leaseManager.acquireSlot("namespace-C"));
    assertEquals(600L, firstWorker.snapshot().lastActivityTime);

    // Release firstClaim at 700ns so secondClaim (500ns) becomes the older idle worker.
    clock.set(700L);
    leaseManager.releaseSlot(firstClaim);
    assertEquals(700L, firstWorker.snapshot().lastActivityTime);

    clock.set(800L);
    assertEquals(secondClaim, leaseManager.acquireSlot("namespace-D"));
    assertEquals(800L, secondWorker.snapshot().lastActivityTime);
  }

  @Test
  public void testLeaseManagerHonorsConfiguredRequestLimit() {
    CConfiguration cConf = CConfiguration.create();
    cConf.setInt(Constants.TaskWorker.REQUEST_LIMIT, 2);
    TaskWorkerLeaseManager leaseManager = new TaskWorkerLeaseManager(cConf, () -> 100L);
    TaskWorkerStatus worker1 = new TaskWorkerStatus(null, 0, null, 0L);
    leaseManager.getRegistry().put("10.0.0.1:11015", worker1);

    assertEquals("10.0.0.1:11015", leaseManager.acquireSlot("namespace-A"));
    assertEquals("10.0.0.1:11015", leaseManager.acquireSlot("namespace-A"));
    assertEquals(2, worker1.getInflightRequests());
    // Saturated at configured limit 2 (not 10).
    assertNull(leaseManager.acquireSlot("namespace-A"));

    TaskWorkerStatus worker2 = new TaskWorkerStatus(null, 0, null, 0L);
    leaseManager.getRegistry().put("10.0.0.2:11015", worker2);
    assertEquals("10.0.0.2:11015", leaseManager.acquireSlot("namespace-A"));
    assertEquals("10.0.0.2:11015", leaseManager.acquireSlot("namespace-A"));
    assertNull(leaseManager.acquireSlot("namespace-A"));

    leaseManager.releaseSlot("10.0.0.1:11015");
    assertEquals("10.0.0.1:11015", leaseManager.acquireSlot("namespace-A"));
  }

  @Test
  public void testTaskWorkerManagerWireHeaderNamesMatchProtocolContract() {
    assertEquals("X-CDAP-Namespace", Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE);
    assertEquals("X-CDAP-Leased-Namespace", Constants.TaskWorkerManager.HEADER_LEASED_NAMESPACE);
    assertEquals("X-CDAP-Task-Worker-Status",
        Constants.TaskWorkerManager.HEADER_TASK_WORKER_STATUS);
    assertEquals("RUNNING", TaskWorkerState.RUNNING.name());
    assertEquals("TERMINATING", TaskWorkerState.TERMINATING.name());
  }

  @Test
  public void testBackoffDoublesThenCaps() {
    TaskWorkerStatus worker = new TaskWorkerStatus(null, 0, null, 0L);
    long now = 0L;

    // Each failure lands exactly when the previous backoff ends, so it starts the next one.
    long backoff = worker.markUnavailable(now);
    assertEquals(TimeUnit.SECONDS.toNanos(10), backoff);
    now += backoff;
    backoff = worker.markUnavailable(now);
    assertEquals(TimeUnit.SECONDS.toNanos(20), backoff);

    // The third failure reaches the cap, and a long outage stays there without overflowing.
    for (int failure = 3; failure <= 100; failure++) {
      now += backoff;
      backoff = worker.markUnavailable(now);
      assertEquals(TimeUnit.SECONDS.toNanos(30), backoff);
    }
  }

  @Test
  public void testUnavailableWorkerIsSkippedUntilBackoffExpires() {
    AtomicLong clock = new AtomicLong();
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    // The restarting worker is idle, so least-loaded selection would otherwise pick it first.
    TaskWorkerStatus restarting = new TaskWorkerStatus("namespace-A", 1, null, 0L);
    leaseManager.getRegistry().put("10.0.0.1:11015", restarting);
    leaseManager.getRegistry(
        ).put("10.0.0.2:11015", new TaskWorkerStatus("namespace-B", 10, null, 0L));

    leaseManager.markUnavailable("10.0.0.1:11015", "a failed connect");

    // The slot is released and the lease dropped, since the worker restarts without one.
    assertEquals(0, restarting.getInflightRequests());
    assertNull(restarting.getLeasedNamespace());
    // Direct CAS attempts during a race after snapshotting must also reject a backing-off worker.
    assertFalse(restarting.tryAcquireWarmLease("namespace-A", 10, clock.get()));
    assertFalse(restarting.tryClaimFreshLease("namespace-A", 10, clock.get()));
    assertFalse(restarting.tryStealIdleLease("namespace-A", 10, clock.get()));
    // Neither a fresh claim nor a steal may pick it while it backs off.
    assertNull(leaseManager.acquireSlot("namespace-A"));
    assertNull(leaseManager.acquireSlot("namespace-C"));

    // Once the backoff expires, the next request probes it.
    clock.set(TimeUnit.SECONDS.toNanos(10));
    assertEquals("10.0.0.1:11015", leaseManager.acquireSlot("namespace-A"));
  }

  @Test
  public void testBackoffGrowsUntilConnectSucceeds() {
    AtomicLong clock = new AtomicLong();
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    TaskWorkerStatus worker = new TaskWorkerStatus(null, 0, null, 0L);
    leaseManager.getRegistry().put("worker1:8080", worker);

    leaseManager.markUnavailable("worker1:8080", "a failed connect");
    // The probe at 10s fails too, so the next backoff is 20s.
    clock.set(TimeUnit.SECONDS.toNanos(10));
    leaseManager.markUnavailable("worker1:8080", "a failed connect");
    assertFalse(worker.snapshot().isAvailableFor(null, TimeUnit.SECONDS.toNanos(29)));
    assertTrue(worker.snapshot().isAvailableFor(null, TimeUnit.SECONDS.toNanos(30)));

    // The probe at 30s completes its TLS handshake, which resets the backoff.
    clock.set(TimeUnit.SECONDS.toNanos(30));
    leaseManager.markReachable("worker1:8080");

    leaseManager.markUnavailable("worker1:8080", "a failed connect");
    assertFalse(worker.snapshot().isAvailableFor(null, TimeUnit.SECONDS.toNanos(39)));
    assertTrue(worker.snapshot().isAvailableFor(null, TimeUnit.SECONDS.toNanos(40)));
  }

  @Test
  public void testLateResponseKeepsBackoff() {
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), () -> 0L);
    TaskWorkerStatus worker = new TaskWorkerStatus("namespace-A", 2, null, 0L);
    leaseManager.getRegistry().put("worker1:8080", worker);
    leaseManager.markUnavailable("worker1:8080", "a TERMINATING status");

    // A task the terminating worker accepted earlier completes, without a status.
    EmbeddedChannel inboundClientChannel = new EmbeddedChannel();
    EmbeddedChannel workerChannel = new EmbeddedChannel(
        backendHandler(inboundClientChannel, leaseManager, "worker1:8080"));
    workerChannel.writeInbound(
        new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK));
    assertNotNull(inboundClientChannel.readOutbound());

    // The worker is still about to restart, so it stays skipped.
    assertFalse(worker.snapshot().isAvailableFor(null, TimeUnit.SECONDS.toNanos(9)));
  }

  @Test
  public void testConcurrentFailuresStartOneBackoff() {
    AtomicLong clock = new AtomicLong();
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    TaskWorkerStatus worker = new TaskWorkerStatus("namespace-A", 4, null, 0L);
    leaseManager.getRegistry().put("worker1:8080", worker);

    // Four requests were already connecting when the worker went down.
    for (int i = 0; i < 4; i++) {
      leaseManager.markUnavailable("worker1:8080", "a failed connect");
    }

    // Every slot is released, but the backoff is still the first one.
    assertEquals(0, worker.getInflightRequests());
    assertFalse(worker.snapshot().isAvailableFor(null, TimeUnit.SECONDS.toNanos(9)));
    assertTrue(worker.snapshot().isAvailableFor(null, TimeUnit.SECONDS.toNanos(10)));

    // The failed probe at 10s is the second failure, not the fifth.
    clock.set(TimeUnit.SECONDS.toNanos(10));
    leaseManager.markUnavailable("worker1:8080", "a failed connect");
    assertFalse(worker.snapshot().isAvailableFor(null, TimeUnit.SECONDS.toNanos(29)));
    assertTrue(worker.snapshot().isAvailableFor(null, TimeUnit.SECONDS.toNanos(30)));
  }

  @Test
  public void testBackingOffWorkerStillCountsTowardNodeLoad() {
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), () -> 0L);
    leaseManager.getRegistry().put(
        "10.0.0.1:11015", new TaskWorkerStatus("namespace-B", 4, "node-a", 0L));
    leaseManager.getRegistry().put("10.0.0.2:11015", new TaskWorkerStatus(null, 0, "node-a", 0L));
    leaseManager.getRegistry().put("10.0.0.3:11015", new TaskWorkerStatus(null, 0, "node-b", 0L));
    leaseManager.getRegistry().put(
        "10.0.0.4:11015", new TaskWorkerStatus("namespace-C", 2, "node-b", 0L));

    // Leaves three tasks still running on node-a, against two on node-b.
    leaseManager.markUnavailable("10.0.0.1:11015", "a TERMINATING status");

    assertEquals("10.0.0.3:11015", leaseManager.acquireSlot("namespace-A"));
  }

  @Test
  public void testTerminatingRejectionBacksOffWorker() {
    AtomicLong clock = new AtomicLong();
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    TaskWorkerStatus worker = new TaskWorkerStatus("namespace-A", 1, null, 0L);
    leaseManager.getRegistry().put("worker1:8080", worker);
    EmbeddedChannel inboundClientChannel = new EmbeddedChannel();
    EmbeddedChannel workerChannel = backendChannel(inboundClientChannel, leaseManager);

    writeResponse(workerChannel,
        workerResponse(HttpResponseStatus.TOO_MANY_REQUESTS, TaskWorkerState.TERMINATING.name()));

    assertFalse(worker.snapshot().isAvailableFor(null, clock.get()));
    assertEquals(0, worker.getInflightRequests());
    assertNull(worker.getLeasedNamespace());
    // The 429 still reaches AppFabric, which retries.
    HttpResponse relayedClientResponse = inboundClientChannel.readOutbound();
    assertEquals(HttpResponseStatus.TOO_MANY_REQUESTS, relayedClientResponse.status());
    inboundClientChannel.finishAndReleaseAll();
  }

  @Test
  public void testTerminatingSuccessBacksOffWorkerAndRelaysTheResult() {
    AtomicLong clock = new AtomicLong();
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    // Two tasks in flight: this one, and a sibling that is still running.
    TaskWorkerStatus worker = new TaskWorkerStatus("namespace-A", 2, null, 0L);
    leaseManager.getRegistry().put("worker1:8080", worker);
    EmbeddedChannel inboundClientChannel = new EmbeddedChannel();
    EmbeddedChannel workerChannel = backendChannel(inboundClientChannel, leaseManager);

    // An isolated worker answers its last task, then restarts.
    HttpResponse head = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
    head.headers().set(Constants.TaskWorkerManager.HEADER_TASK_WORKER_STATUS,
        TaskWorkerState.TERMINATING.name());
    workerChannel.writeInbound(head);

    // Out of rotation at once, not after the next request is rejected.
    assertFalse(worker.snapshot().isAvailableFor(null, clock.get()));
    assertNull(worker.getLeasedNamespace());
    assertEquals(1, worker.getInflightRequests());
    assertNull(leaseManager.acquireSlot("namespace-A"));

    // The end of the body doesn't release the slot a second time.
    ByteBuf body = Unpooled.copiedBuffer("result", StandardCharsets.UTF_8);
    workerChannel.writeInbound(new DefaultLastHttpContent(body));
    assertEquals(1, worker.getInflightRequests());

    // The caller still gets the task's result.
    HttpResponse relayedHead = inboundClientChannel.readOutbound();
    assertEquals(HttpResponseStatus.OK, relayedHead.status());
    LastHttpContent relayedBody = inboundClientChannel.readOutbound();
    assertEquals("result", relayedBody.content().toString(StandardCharsets.UTF_8));
    relayedBody.release();
  }

  @Test
  public void testTerminatingMismatchBacksOffInsteadOfAdoptingTheLease() {
    AtomicLong clock = new AtomicLong();
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    TaskWorkerStatus worker = new TaskWorkerStatus("namespace-A", 1, null, 0L);
    leaseManager.getRegistry().put("worker1:8080", worker);
    EmbeddedChannel inboundClientChannel = new EmbeddedChannel();
    EmbeddedChannel workerChannel = backendChannel(inboundClientChannel, leaseManager);
    HttpResponse rejection = workerResponse(
        HttpResponseStatus.TOO_MANY_REQUESTS, TaskWorkerState.TERMINATING.name());
    rejection.headers().set(Constants.TaskWorkerManager.HEADER_LEASED_NAMESPACE, "namespace-B");

    writeResponse(workerChannel, rejection);

    // The restart wipes the lease, so the worker's namespace isn't adopted, and the worker backs off
    // for a restart (10s) rather than cooling down for a rejection (5s).
    TaskWorkerStatusSnapshot state = worker.snapshot();
    assertFalse(state.getLeasedNamespace().isPresent());
    assertEquals(0, state.inflightRequests);
    assertEquals(1, state.failures);
    assertFalse(state.isCoolingDownFor("namespace-B", 0L));
    assertFalse(state.isAvailableFor("namespace-B", 0L));
    assertFalse(worker.snapshot().isAvailableFor(null, TaskWorkerStatus.REJECTION_SKIP_NANOS));
    assertTrue(worker.snapshot().isAvailableFor(null, TimeUnit.SECONDS.toNanos(10)));
    inboundClientChannel.finishAndReleaseAll();
  }

  @Test
  public void testTerminatingServerErrorBacksOffWorker() {
    AtomicLong clock = new AtomicLong();
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    TaskWorkerStatus worker = new TaskWorkerStatus("namespace-A", 1, null, 0L);
    leaseManager.getRegistry().put("worker1:8080", worker);
    EmbeddedChannel inboundClientChannel = new EmbeddedChannel();
    EmbeddedChannel workerChannel = backendChannel(inboundClientChannel, leaseManager);

    // A task that threw: the isolated worker restarts after answering 500.
    writeResponse(workerChannel, workerResponse(
        HttpResponseStatus.INTERNAL_SERVER_ERROR, TaskWorkerState.TERMINATING.name()));

    assertFalse(worker.snapshot().isAvailableFor(null, clock.get()));
    assertEquals(0, worker.getInflightRequests());
    HttpResponse relayed = inboundClientChannel.readOutbound();
    assertEquals(HttpResponseStatus.INTERNAL_SERVER_ERROR, relayed.status());
    inboundClientChannel.finishAndReleaseAll();
  }

  @Test
  public void testRunningRejectionCoolsDownAndAdoptsTheLease() {
    AtomicLong clock = new AtomicLong();
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    TaskWorkerStatus worker = new TaskWorkerStatus("namespace-A", 1, null, 0L);
    leaseManager.getRegistry().put("worker1:8080", worker);
    EmbeddedChannel inboundClientChannel = new EmbeddedChannel();
    EmbeddedChannel workerChannel = backendChannel(inboundClientChannel, leaseManager);
    HttpResponse rejection =
        workerResponse(HttpResponseStatus.TOO_MANY_REQUESTS, TaskWorkerState.RUNNING.name());
    rejection.headers().set(Constants.TaskWorkerManager.HEADER_LEASED_NAMESPACE, "namespace-B");

    writeResponse(workerChannel, rejection);

    TaskWorkerStatusSnapshot state = worker.snapshot();
    assertEquals(Optional.of("namespace-B"), state.getLeasedNamespace());
    assertEquals(0, state.inflightRequests);
    assertEquals(0, state.failures);
    assertTrue(state.isAvailableFor("namespace-B", 0L));
    assertFalse(state.isAvailableFor("namespace-A", TaskWorkerStatus.REJECTION_SKIP_NANOS - 1));
    assertFalse(worker.snapshot().isAvailableFor(null, TaskWorkerStatus.REJECTION_SKIP_NANOS - 1));
    assertTrue(worker.snapshot().isAvailableFor(null, TaskWorkerStatus.REJECTION_SKIP_NANOS));
    inboundClientChannel.finishAndReleaseAll();
  }

  @Test
  public void testRunningSuccessKeepsWorkerInRotation() {
    AtomicLong clock = new AtomicLong(100L);
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    TaskWorkerStatus worker = new TaskWorkerStatus("namespace-A", 1, null, 0L);
    leaseManager.getRegistry().put("worker1:8080", worker);
    EmbeddedChannel inboundClientChannel = new EmbeddedChannel();
    EmbeddedChannel workerChannel = backendChannel(inboundClientChannel, leaseManager);

    writeResponse(workerChannel,
        workerResponse(HttpResponseStatus.OK, TaskWorkerState.RUNNING.name()));

    TaskWorkerStatusSnapshot state = worker.snapshot();
    assertEquals(Optional.of("namespace-A"), state.getLeasedNamespace());
    assertEquals(0, state.inflightRequests);
    assertEquals(100L, state.lastActivityTime);
    assertTrue(worker.snapshot().isAvailableFor(null, clock.get()));
    inboundClientChannel.finishAndReleaseAll();
  }

  @Test
  public void testUnknownStatusIsTreatedAsRunning() {
    AtomicLong clock = new AtomicLong();
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    TaskWorkerStatus worker = new TaskWorkerStatus("namespace-A", 1, null, 0L);
    leaseManager.getRegistry().put("worker1:8080", worker);
    EmbeddedChannel inboundClientChannel = new EmbeddedChannel();
    EmbeddedChannel workerChannel = backendChannel(inboundClientChannel, leaseManager);

    // Only the exact TERMINATING name takes a worker out of rotation.
    writeResponse(workerChannel, workerResponse(HttpResponseStatus.OK, "terminating"));

    assertTrue(worker.snapshot().isAvailableFor(null, clock.get()));
    assertEquals("namespace-A", worker.getLeasedNamespace());
    assertEquals(0, worker.getInflightRequests());
    inboundClientChannel.finishAndReleaseAll();
  }

  @Test
  public void testServiceUnavailableBacksOffWorker() {
    AtomicLong clock = new AtomicLong();
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    TaskWorkerStatus worker = new TaskWorkerStatus("namespace-A", 1, null, 0L);
    leaseManager.getRegistry().put("worker1:8080", worker);
    EmbeddedChannel inboundClientChannel = new EmbeddedChannel();
    EmbeddedChannel workerChannel = backendChannel(inboundClientChannel, leaseManager);

    writeResponse(workerChannel,
        new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.SERVICE_UNAVAILABLE));

    HttpResponse relayed = inboundClientChannel.readOutbound();
    assertEquals(HttpResponseStatus.SERVICE_UNAVAILABLE, relayed.status());
    assertEquals(0, worker.getInflightRequests());
    assertNull(worker.getLeasedNamespace());
    assertFalse(worker.snapshot().isAvailableFor(null, clock.get()));
    assertFalse(worker.snapshot().isAvailableFor(null, TimeUnit.SECONDS.toNanos(10) - 1L));
    assertTrue(worker.snapshot().isAvailableFor(null, TimeUnit.SECONDS.toNanos(10)));
    clock.set(TimeUnit.SECONDS.toNanos(10) - 1L);
    assertNull(leaseManager.acquireSlot("namespace-A"));
    clock.set(TimeUnit.SECONDS.toNanos(10));
    assertEquals("worker1:8080", leaseManager.acquireSlot("namespace-A"));
    inboundClientChannel.finishAndReleaseAll();
    workerChannel.finishAndReleaseAll();
  }

  @Test
  public void testServiceUnavailableSendsRetryToAnotherWorker() {
    AtomicLong clock = new AtomicLong();
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    TaskWorkerStatus worker1 = new TaskWorkerStatus("namespace-A", 1, null, 0L);
    TaskWorkerStatus worker2 = new TaskWorkerStatus(null, 0, null, 0L);
    leaseManager.getRegistry().put("worker1:8080", worker1);
    leaseManager.getRegistry().put("worker2:8080", worker2);

    EmbeddedChannel firstCaller = new EmbeddedChannel();
    EmbeddedChannel firstWorkerChannel = backendChannel(firstCaller, leaseManager);
    writeResponse(firstWorkerChannel,
        new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.SERVICE_UNAVAILABLE));

    HttpResponse firstResponse = firstCaller.readOutbound();
    assertEquals(HttpResponseStatus.SERVICE_UNAVAILABLE, firstResponse.status());

    String retryWorker = leaseManager.acquireSlot("namespace-A");
    assertEquals("worker2:8080", retryWorker);

    EmbeddedChannel retryCaller = new EmbeddedChannel();
    EmbeddedChannel secondWorkerChannel = new EmbeddedChannel(
        backendHandler(retryCaller, leaseManager, retryWorker));
    writeResponse(secondWorkerChannel,
        new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK));

    HttpResponse retryResponse = retryCaller.readOutbound();
    assertEquals(HttpResponseStatus.OK, retryResponse.status());
    assertEquals("namespace-A", worker2.getLeasedNamespace());
    assertEquals(0, worker2.getInflightRequests());
    firstCaller.finishAndReleaseAll();
    firstWorkerChannel.finishAndReleaseAll();
    retryCaller.finishAndReleaseAll();
    secondWorkerChannel.finishAndReleaseAll();
  }

  @Test
  public void testServiceUnavailableReleasesOneSlot() {
    AtomicLong clock = new AtomicLong();
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    TaskWorkerStatus worker = new TaskWorkerStatus("namespace-A", 2, null, 0L);
    leaseManager.getRegistry().put("worker1:8080", worker);
    EmbeddedChannel inboundClientChannel = new EmbeddedChannel();
    EmbeddedChannel workerChannel = backendChannel(inboundClientChannel, leaseManager);

    workerChannel.writeInbound(
        new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.SERVICE_UNAVAILABLE));
    assertEquals(1, worker.getInflightRequests());
    assertFalse(worker.snapshot().isAvailableFor(null, clock.get()));
    assertNull(worker.getLeasedNamespace());

    // LastHttpContent and channel close must not decrement a second time.
    workerChannel.writeInbound(LastHttpContent.EMPTY_LAST_CONTENT);
    workerChannel.close();
    assertEquals(1, worker.getInflightRequests());

    HttpResponse relayed = inboundClientChannel.readOutbound();
    assertEquals(HttpResponseStatus.SERVICE_UNAVAILABLE, relayed.status());
    inboundClientChannel.finishAndReleaseAll();
  }

  @Test
  public void testForbiddenKeepsWorkerInRotation() {
    AtomicLong clock = new AtomicLong(100L);
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    TaskWorkerStatus worker = new TaskWorkerStatus("namespace-A", 1, null, 0L);
    leaseManager.getRegistry().put("worker1:8080", worker);
    EmbeddedChannel inboundClientChannel = new EmbeddedChannel();
    EmbeddedChannel workerChannel = backendChannel(inboundClientChannel, leaseManager);

    writeResponse(workerChannel,
        new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.FORBIDDEN));

    HttpResponse relayed = inboundClientChannel.readOutbound();
    assertEquals(HttpResponseStatus.FORBIDDEN, relayed.status());
    assertEquals("namespace-A", worker.getLeasedNamespace());
    assertEquals(0, worker.getInflightRequests());
    assertTrue(worker.snapshot().isAvailableFor("namespace-A", clock.get()));
    assertEquals("worker1:8080", leaseManager.acquireSlot("namespace-A"));
    inboundClientChannel.finishAndReleaseAll();
    workerChannel.finishAndReleaseAll();
  }

  @Test
  public void testServerErrorWithoutTerminatingKeepsWorkerInRotation() {
    AtomicLong clock = new AtomicLong(100L);
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    TaskWorkerStatus worker = new TaskWorkerStatus("namespace-A", 1, null, 0L);
    leaseManager.getRegistry().put("worker1:8080", worker);
    EmbeddedChannel inboundClientChannel = new EmbeddedChannel();
    EmbeddedChannel workerChannel = backendChannel(inboundClientChannel, leaseManager);

    writeResponse(workerChannel, workerResponse(
        HttpResponseStatus.INTERNAL_SERVER_ERROR, TaskWorkerState.RUNNING.name()));

    HttpResponse relayed = inboundClientChannel.readOutbound();
    assertEquals(HttpResponseStatus.INTERNAL_SERVER_ERROR, relayed.status());
    assertEquals("namespace-A", worker.getLeasedNamespace());
    assertEquals(0, worker.getInflightRequests());
    assertTrue(worker.snapshot().isAvailableFor("namespace-A", clock.get()));
    assertEquals("worker1:8080", leaseManager.acquireSlot("namespace-A"));
    inboundClientChannel.finishAndReleaseAll();
    workerChannel.finishAndReleaseAll();
  }

  private static EmbeddedChannel backendChannel(EmbeddedChannel inboundClientChannel,
      TaskWorkerLeaseManager leaseManager) {
    return new EmbeddedChannel(
        backendHandler(inboundClientChannel, leaseManager, "worker1:8080"));
  }

  /** Builds the handler for a namespace-A request sent to {@code workerAddress}. */
  private static TaskWorkerManagerBackendHandler backendHandler(Channel callerChannel,
      TaskWorkerLeaseManager leaseManager, String workerAddress) {
    return new TaskWorkerManagerBackendHandler(
        callerChannel, leaseManager, workerAddress, "namespace-A");
  }

  /** Builds the head of a worker response carrying {@code status} in the worker status header. */
  private static HttpResponse workerResponse(HttpResponseStatus code, String status) {
    HttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, code);
    response.headers().set(Constants.TaskWorkerManager.HEADER_TASK_WORKER_STATUS, status);
    return response;
  }

  /** Feeds a bodiless response the way HttpClientCodec decodes it: the head, then the end. */
  private static void writeResponse(EmbeddedChannel workerChannel, HttpResponse head) {
    workerChannel.writeInbound(head, LastHttpContent.EMPTY_LAST_CONTENT);
  }

  @Test
  public void testFailedConnectBacksOffWorkerAndAnswers503() {
    AtomicLong clock = new AtomicLong();
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    EmbeddedChannel channel = new EmbeddedChannel(new TaskWorkerManagerFrontendHandler(leaseManager,
        discoveryOf(discoverableAt("127.0.0.1", 11015)), true, ClientValidator.NO_OP));
    HttpRequest req = new DefaultHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.POST, "/v3Internal/worker/run");
    req.headers().set(Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE, "namespace-A");
    // An EmbeddedChannel's event loop can't register the NIO worker channel, so the connect
    // fails at once and runs the failure path.
    channel.writeInbound(req);

    TaskWorkerStatus worker = leaseManager.getRegistry().get("127.0.0.1:11015");
    assertNotNull(worker);
    assertFalse(worker.snapshot().isAvailableFor(null, clock.get()));
    assertEquals(0, worker.getInflightRequests());
    assertWorkerUnreachableResponse(channel.readOutbound());
    // Reads resume so the rest of the body drains, and the last chunk closes the connection.
    assertTrue(channel.config().isAutoRead());
    assertTrue(channel.isActive());
    ByteBuf body = Unpooled.wrappedBuffer(new byte[16]);
    channel.writeInbound(new DefaultLastHttpContent(body));
    assertEquals(0, body.refCnt());
    assertFalse(channel.isActive());
  }

  @Test
  public void testFailedConnectAfterFullRequestAnswers503AndCloses() {
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), System::nanoTime);
    EmbeddedChannel channel = new EmbeddedChannel(new TaskWorkerManagerFrontendHandler(leaseManager,
        discoveryOf(discoverableAt("127.0.0.1", 11015)), true, ClientValidator.NO_OP));
    DefaultFullHttpRequest req = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST,
        "/v3Internal/worker/run", Unpooled.wrappedBuffer(new byte[16]));
    req.headers().set(Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE, "namespace-A");

    channel.writeInbound(req);

    assertEquals(0, req.refCnt());
    assertWorkerUnreachableResponse(channel.readOutbound());
    assertFalse(channel.isActive());
  }

  @Test
  public void testWorkerUnreachableEventAnswers503Once() {
    EmbeddedChannel channel = new EmbeddedChannel(
        new TaskWorkerManagerFrontendHandler(
            new TaskWorkerLeaseManager(CConfiguration.create(), System::nanoTime),
            mock(DiscoveryServiceClient.class), true, ClientValidator.NO_OP));

    channel.pipeline(
        ).fireUserEventTriggered(TaskWorkerManagerFrontendHandler.WorkerUnreachableEvent.INSTANCE);
    channel.pipeline(
        ).fireUserEventTriggered(TaskWorkerManagerFrontendHandler.WorkerUnreachableEvent.INSTANCE);

    assertWorkerUnreachableResponse(channel.readOutbound());
    assertNull(channel.readOutbound());
  }

  @Test
  public void testForwardedRequestAsksWorkerToClose() {
    DiscoveryServiceClient mockDiscovery = mock(DiscoveryServiceClient.class);
    Discoverable worker = discoverableAt("127.0.0.1", 11015);
    ServiceDiscovered serviceDiscovered = mock(ServiceDiscovered.class);
    when(serviceDiscovered.iterator()).thenReturn(Collections.singletonList(worker).iterator());
    when(mockDiscovery.discover(Mockito.anyString())).thenReturn(serviceDiscovered);
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), System::nanoTime);

    EmbeddedChannel channel = new EmbeddedChannel(
        new TaskWorkerManagerFrontendHandler(
            leaseManager, mockDiscovery, true, ClientValidator.NO_OP));
    HttpRequest req = new DefaultHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.POST, "/v3Internal/worker/run");
    req.headers().set(Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE, "namespace-A");
    assertTrue(HttpUtil.isKeepAlive(req));

    channel.writeInbound(req);

    // The header is marked before it is queued for the worker, whatever the connect outcome.
    assertFalse(HttpUtil.isKeepAlive(req));
  }

  @Test
  public void testBackendPropagatesChannelInactive() {
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), System::nanoTime);
    TaskWorkerStatus worker = new TaskWorkerStatus("namespace-A", 1, null, 0L);
    leaseManager.getRegistry().put("worker1:8080", worker);
    AtomicBoolean nextHandlerSawInactive = new AtomicBoolean();

    EmbeddedChannel inboundClientChannel = new EmbeddedChannel();
    EmbeddedChannel workerChannel = new EmbeddedChannel(
        backendHandler(inboundClientChannel, leaseManager, "worker1:8080"),
        new ChannelInboundHandlerAdapter() {
          @Override
          public void channelInactive(ChannelHandlerContext ctx) {
            nextHandlerSawInactive.set(true);
          }
        });

    workerChannel.close();

    assertTrue(nextHandlerSawInactive.get());
    assertEquals(0, worker.getInflightRequests());
  }

  @Test
  public void testFreshClaimJoinsSameNamespaceWinner() {
    // Another request for namespace-A claimed the fresh worker after this request's snapshot.
    TaskWorkerStatus worker = new TaskWorkerStatus("namespace-A", 1, null, 0L);

    assertTrue(worker.tryClaimFreshLease("namespace-A", 10, 1L));
    assertEquals("namespace-A", worker.getLeasedNamespace());
    assertEquals(2, worker.getInflightRequests());

    // A different namespace or a full worker still fails.
    assertFalse(worker.tryClaimFreshLease("namespace-B", 10, 2L));
    TaskWorkerStatus fullWorker = new TaskWorkerStatus("namespace-A", 10, null, 0L);
    assertFalse(fullWorker.tryClaimFreshLease("namespace-A", 10, 2L));
  }

  @Test
  public void testIdleStealJoinsSameNamespaceWinner() {
    // Another request for namespace-A stole the idle worker after this request's snapshot.
    TaskWorkerStatus worker = new TaskWorkerStatus("namespace-A", 1, null, 0L);

    assertTrue(worker.tryStealIdleLease("namespace-A", 10, 1L));
    assertEquals("namespace-A", worker.getLeasedNamespace());
    assertEquals(2, worker.getInflightRequests());

    // A different namespace or a full worker still fails.
    assertFalse(worker.tryStealIdleLease("namespace-B", 10, 2L));
    TaskWorkerStatus fullWorker = new TaskWorkerStatus("namespace-A", 10, null, 0L);
    assertFalse(fullWorker.tryStealIdleLease("namespace-A", 10, 2L));
  }

  @Test
  public void testClientLeavingMidConnectReleasesSlotWithoutBackoff() throws Exception {
    NioEventLoopGroup group = new NioEventLoopGroup(1);
    try (ServerSocket worker = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
      DiscoveryServiceClient mockDiscovery = mock(DiscoveryServiceClient.class);
      Discoverable discoverable = discoverableAt("127.0.0.1", worker.getLocalPort());
      ServiceDiscovered serviceDiscovered = mock(ServiceDiscovered.class);
      when(serviceDiscovered.iterator())
          .thenReturn(Collections.singletonList(discoverable).iterator());
      when(mockDiscovery.discover(Mockito.anyString())).thenReturn(serviceDiscovered);
      AtomicLong clock = new AtomicLong();
      TaskWorkerLeaseManager leaseManager =
          new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);

      // A LocalChannel can run on a NIO event loop, so the frontend can open a real worker
      // connection.
      LocalAddress managerAddress = new LocalAddress("manager-mid-connect-test");
      CompletableFuture<Channel> accepted = new CompletableFuture<>();
      Channel server = new ServerBootstrap().group(group).channel(LocalServerChannel.class)
          .childHandler(new ChannelInitializer<LocalChannel>() {
            @Override
            protected void initChannel(LocalChannel ch) {
              ch.pipeline().addLast(
                  new TaskWorkerManagerFrontendHandler(
                      leaseManager, mockDiscovery, true, ClientValidator.NO_OP));
              accepted.complete(ch);
            }
          }).bind(managerAddress).sync().channel();
      Channel client = new Bootstrap().group(group).channel(LocalChannel.class)
          .handler(new ChannelInboundHandlerAdapter()).connect(managerAddress).sync().channel();
      Channel clientChannel = accepted.get(10, TimeUnit.SECONDS);

      HttpRequest req = new DefaultHttpRequest(
          HttpVersion.HTTP_1_1, HttpMethod.POST, "/v3Internal/worker/run");
      req.headers().set(Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE, "namespace-A");
      // One event loop task: the connect listener can't run until the client is already gone.
      clientChannel.eventLoop().submit(() -> {
        clientChannel.pipeline().fireChannelRead(req);
        clientChannel.close();
      }).sync();

      // The worker sees its connection closed rather than left open with no request on it.
      try (Socket workerSide = worker.accept()) {
        workerSide.setSoTimeout(10_000);
        InputStream in = workerSide.getInputStream();
        byte[] buf = new byte[4096];
        while (in.read(buf) >= 0) {
          // Discard the TLS ClientHello until the manager closes the connection.
        }
      }
      TaskWorkerStatus status =
          leaseManager.getRegistry().get("127.0.0.1:" + worker.getLocalPort());
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (status.getInflightRequests() != 0 && System.nanoTime() < deadline) {
        TimeUnit.MILLISECONDS.sleep(20);
      }
      assertEquals(0, status.getInflightRequests());
      assertTrue(status.snapshot().isAvailableFor(null, clock.get()));
      assertEquals("namespace-A", status.getLeasedNamespace());

      client.close().sync();
      server.close().sync();
    } finally {
      group.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
    }
  }

  @Test
  public void testConnectKeepsBackpressureWhenFlushFillsWorkerBuffer() throws Exception {
    NioEventLoopGroup group = new NioEventLoopGroup(1);
    try (ServerSocket worker = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
      DiscoveryServiceClient mockDiscovery = mock(DiscoveryServiceClient.class);
      Discoverable discoverable = discoverableAt("127.0.0.1", worker.getLocalPort());
      ServiceDiscovered serviceDiscovered = mock(ServiceDiscovered.class);
      when(serviceDiscovered.iterator())
          .thenReturn(Collections.singletonList(discoverable).iterator());
      when(mockDiscovery.discover(Mockito.anyString())).thenReturn(serviceDiscovered);
      TaskWorkerLeaseManager leaseManager =
          new TaskWorkerLeaseManager(CConfiguration.create(), System::nanoTime);

      LocalAddress managerAddress = new LocalAddress("manager-connect-backpressure-test");
      AtomicInteger callerReads = new AtomicInteger();
      CompletableFuture<Channel> accepted = new CompletableFuture<>();
      Channel server = new ServerBootstrap().group(group).channel(LocalServerChannel.class)
          .childHandler(new ChannelInitializer<LocalChannel>() {
            @Override
            protected void initChannel(LocalChannel ch) {
              ch.pipeline().addLast(new ChannelInboundHandlerAdapter() {
                @Override
                public void channelRead(ChannelHandlerContext ctx, Object msg) {
                  callerReads.incrementAndGet();
                  ctx.fireChannelRead(msg);
                }
              });
              ch.pipeline().addLast(
                  new TaskWorkerManagerFrontendHandler(
                      leaseManager, mockDiscovery, true, ClientValidator.NO_OP));
              accepted.complete(ch);
            }
          }).bind(managerAddress).sync().channel();
      Channel client = new Bootstrap().group(group).channel(LocalChannel.class)
          .handler(new ChannelInboundHandlerAdapter()).connect(managerAddress).sync().channel();
      Channel clientChannel = accepted.get(10, TimeUnit.SECONDS);

      HttpRequest req = new DefaultHttpRequest(
          HttpVersion.HTTP_1_1, HttpMethod.POST, "/v3Internal/worker/run");
      req.headers().set(Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE, "namespace-A");
      // One event loop task, so the whole body is queued before the worker connect completes.
      clientChannel.eventLoop().submit(() -> {
        // Sent through the transport, so the caller's pending read is used up by the header.
        client.writeAndFlush(req);
        // Twice the worker channel's default 64 KiB high write watermark.
        for (int i = 0; i < 4; i++) {
          clientChannel.pipeline().fireChannelRead(
              new DefaultHttpContent(Unpooled.wrappedBuffer(new byte[32 * 1024])));
        }
        // Stays in the caller's inbound buffer until the manager reads from the caller again.
        client.writeAndFlush(new DefaultLastHttpContent(Unpooled.wrappedBuffer(new byte[1024])));
      }).sync();

      // The worker never reads past the ClientHello, so the body stays queued on the manager.
      try (Socket workerSide = worker.accept()) {
        workerSide.setSoTimeout(10_000);
        // The ClientHello means the connect listener has already drained the queue.
        assertTrue(workerSide.getInputStream().read() >= 0);
        // Submitted after the listener and any writability event it queued, so both have run.
        boolean autoRead = clientChannel.eventLoop()
            .submit(() -> clientChannel.config().isAutoRead())
            .get(10, TimeUnit.SECONDS);
        int reads = clientChannel.eventLoop().submit(callerReads::get).get(10, TimeUnit.SECONDS);
        assertFalse(autoRead);
        assertEquals("The last chunk must wait while the worker is unwritable", 5, reads);

        client.close().sync();
        server.close().sync();
      }
    } finally {
      group.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
    }
  }

  @Test
  public void testHandshakeFailureBacksOffWorkerAndReleasesOneSlot() {
    AtomicLong clock = new AtomicLong();
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    TaskWorkerStatus worker = new TaskWorkerStatus("namespace-A", 2, null, 0L);
    leaseManager.getRegistry().put("worker1:8080", worker);
    EmbeddedChannel workerChannel = new EmbeddedChannel(
        backendHandler(new EmbeddedChannel(), leaseManager, "worker1:8080"));

    SSLHandshakeException cause = new SSLHandshakeException("bad certificate");
    workerChannel.pipeline().fireUserEventTriggered(new SslHandshakeCompletionEvent(cause));
    // SslHandler raises the same failure through exceptionCaught right after the event.
    workerChannel.pipeline().fireExceptionCaught(cause);

    assertFalse(worker.snapshot().isAvailableFor(null, clock.get()));
    assertEquals("Only this request's slot is released", 1, worker.getInflightRequests());
  }

  @Test
  public void testHandshakeSuccessClearsBackoff() {
    AtomicLong clock = new AtomicLong();
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    TaskWorkerStatus worker = new TaskWorkerStatus("namespace-A", 2, null, 0L);
    leaseManager.getRegistry().put("worker1:8080", worker);
    leaseManager.markUnavailable("worker1:8080", "a failed connect");
    assertFalse(worker.snapshot().isAvailableFor(null, clock.get()));
    EmbeddedChannel workerChannel = new EmbeddedChannel(
        backendHandler(new EmbeddedChannel(), leaseManager, "worker1:8080"));

    workerChannel.pipeline().fireUserEventTriggered(SslHandshakeCompletionEvent.SUCCESS);

    assertTrue(worker.snapshot().isAvailableFor(null, clock.get()));
    assertEquals("A handshake doesn't release the slot", 1, worker.getInflightRequests());
  }

  @Test
  public void testCallerLeavingDuringHandshakeDoesNotBackOff() {
    AtomicLong clock = new AtomicLong();
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    TaskWorkerStatus worker = new TaskWorkerStatus("namespace-A", 1, null, 0L);
    leaseManager.getRegistry().put("worker1:8080", worker);
    EmbeddedChannel inboundClientChannel = new EmbeddedChannel();
    EmbeddedChannel workerChannel = new EmbeddedChannel(
        backendHandler(inboundClientChannel, leaseManager, "worker1:8080"));

    // The caller left, so the frontend closes the worker mid-handshake and the handshake fails.
    inboundClientChannel.close();
    workerChannel.pipeline().fireUserEventTriggered(
        new SslHandshakeCompletionEvent(new SSLException("SSLEngine closed already")));
    workerChannel.close();

    assertTrue(worker.snapshot().isAvailableFor(null, clock.get()));
    assertEquals(0, worker.getInflightRequests());
    assertEquals("namespace-A", worker.getLeasedNamespace());
  }

  @Test
  public void testHandshakeFailureHandsTheReplyToTheFrontend() {
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), System::nanoTime);
    TaskWorkerStatus worker = new TaskWorkerStatus("namespace-A", 1, null, 0L);
    leaseManager.getRegistry().put("worker1:8080", worker);
    AtomicInteger unreachableEvents = new AtomicInteger();
    EmbeddedChannel inboundClientChannel = new EmbeddedChannel(new ChannelInboundHandlerAdapter() {
      @Override
      public void userEventTriggered(ChannelHandlerContext ctx, Object evt) {
        if (evt == TaskWorkerManagerFrontendHandler.WorkerUnreachableEvent.INSTANCE) {
          unreachableEvents.incrementAndGet();
        }
      }
    });
    EmbeddedChannel workerChannel = new EmbeddedChannel(
        backendHandler(inboundClientChannel, leaseManager, "worker1:8080"));

    workerChannel.pipeline().fireUserEventTriggered(
        new SslHandshakeCompletionEvent(new SSLHandshakeException("bad certificate")));
    workerChannel.close();

    assertEquals(1, unreachableEvents.get());
    assertTrue("The frontend closes the caller after its 503", inboundClientChannel.isActive());
    assertEquals(0, worker.getInflightRequests());
  }

  @Test
  public void testWorkerFailingTlsIsBackedOffAndAnswered503() throws Exception {
    NioEventLoopGroup group = new NioEventLoopGroup(1);
    try (ServerSocket worker = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
      DiscoveryServiceClient mockDiscovery =
          discoveryOf(discoverableAt("127.0.0.1", worker.getLocalPort()));
      AtomicLong clock = new AtomicLong();
      TaskWorkerLeaseManager leaseManager =
          new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);

      LocalAddress managerAddress = new LocalAddress("manager-tls-failure-test");
      CompletableFuture<Channel> accepted = new CompletableFuture<>();
      Channel server = new ServerBootstrap().group(group).channel(LocalServerChannel.class)
          .childHandler(new ChannelInitializer<LocalChannel>() {
            @Override
            protected void initChannel(LocalChannel ch) {
              ch.pipeline().addLast(
                  new TaskWorkerManagerFrontendHandler(
                      leaseManager, mockDiscovery, true, ClientValidator.NO_OP));
              accepted.complete(ch);
            }
          }).bind(managerAddress).sync().channel();
      CompletableFuture<Object> callerResponse = new CompletableFuture<>();
      Channel client = new Bootstrap().group(group).channel(LocalChannel.class)
          .handler(new ChannelInboundHandlerAdapter() {
            @Override
            public void channelRead(ChannelHandlerContext ctx, Object msg) {
              // The server pipeline has no codec, so the response arrives as an object.
              if (!callerResponse.complete(msg)) {
                ReferenceCountUtil.release(msg);
              }
            }
          }).connect(managerAddress).sync().channel();
      Channel clientChannel = accepted.get(10, TimeUnit.SECONDS);

      HttpRequest req = new DefaultHttpRequest(
          HttpVersion.HTTP_1_1, HttpMethod.POST, "/v3Internal/worker/run");
      req.headers().set(Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE, "namespace-A");
      clientChannel.eventLoop().submit(() -> {
        clientChannel.pipeline().fireChannelRead(req);
        clientChannel.pipeline().fireChannelRead(new DefaultLastHttpContent());
      }).sync();

      // The worker accepts TCP but answers the ClientHello in plaintext, so TLS fails.
      try (Socket workerSide = worker.accept()) {
        workerSide.setSoTimeout(10_000);
        InputStream in = workerSide.getInputStream();
        byte[] buf = new byte[4096];
        assertTrue(in.read(buf) > 0);
        workerSide.getOutputStream().write(
            "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n"
                .getBytes(StandardCharsets.US_ASCII));
        while (in.read(buf) >= 0) {
          // Wait for the manager to close the connection.
        }
      }

      assertWorkerUnreachableResponse(callerResponse.get(10, TimeUnit.SECONDS));
      assertTrue("The caller's connection is closed",
          client.closeFuture().await(10, TimeUnit.SECONDS));
      TaskWorkerStatus status =
          leaseManager.getRegistry().get("127.0.0.1:" + worker.getLocalPort());
      assertFalse(status.snapshot().isAvailableFor(null, clock.get()));
      assertEquals(0, status.getInflightRequests());

      server.close().sync();
    } finally {
      group.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
    }
  }

  @Test
  public void testPlainHttpWorkerModeForwardsRequestAndClearsBackoff() throws Exception {
    NioEventLoopGroup group = new NioEventLoopGroup(1);
    try (ServerSocket worker = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
      String workerAddress = "127.0.0.1:" + worker.getLocalPort();
      DiscoveryServiceClient mockDiscovery =
          discoveryOf(discoverableAt("127.0.0.1", worker.getLocalPort()));
      AtomicLong clock = new AtomicLong();
      TaskWorkerLeaseManager leaseManager =
          new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
      TaskWorkerStatus status = new TaskWorkerStatus(null, 0, null, 0L);
      leaseManager.getRegistry().put(workerAddress, status);
      // Put the worker in backoff and advance past the window so this request probes it.
      leaseManager.markUnavailable(workerAddress, "a failed connect");
      clock.set(TimeUnit.SECONDS.toNanos(10));

      LocalAddress managerAddress = new LocalAddress("manager-plain-http-test");
      CompletableFuture<Channel> accepted = new CompletableFuture<>();
      Channel server = new ServerBootstrap().group(group).channel(LocalServerChannel.class)
          .childHandler(new ChannelInitializer<LocalChannel>() {
            @Override
            protected void initChannel(LocalChannel ch) {
              ch.pipeline().addLast(new TaskWorkerManagerFrontendHandler(
                  leaseManager, mockDiscovery, false, ClientValidator.NO_OP));
              accepted.complete(ch);
            }
          }).bind(managerAddress).sync().channel();
      CompletableFuture<HttpResponse> callerHeader = new CompletableFuture<>();
      CompletableFuture<LastHttpContent> callerEnd = new CompletableFuture<>();
      Channel client = new Bootstrap().group(group).channel(LocalChannel.class)
          .handler(new ChannelInboundHandlerAdapter() {
            @Override
            public void channelRead(ChannelHandlerContext ctx, Object msg) {
              if (msg instanceof HttpResponse) {
                callerHeader.complete((HttpResponse) msg);
              } else if (msg instanceof LastHttpContent) {
                callerEnd.complete((LastHttpContent) msg);
              } else {
                ReferenceCountUtil.release(msg);
              }
            }
          }).connect(managerAddress).sync().channel();
      Channel clientChannel = accepted.get(10, TimeUnit.SECONDS);

      HttpRequest req = new DefaultHttpRequest(
          HttpVersion.HTTP_1_1, HttpMethod.POST, "/v3Internal/worker/run");
      req.headers().set(Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE, "namespace-A");
      clientChannel.eventLoop().submit(() -> {
        clientChannel.pipeline().fireChannelRead(req);
        clientChannel.pipeline().fireChannelRead(new DefaultLastHttpContent());
      }).sync();

      try (Socket workerSide = worker.accept()) {
        workerSide.setSoTimeout(10_000);
        BufferedReader reader = new BufferedReader(
            new InputStreamReader(workerSide.getInputStream(), StandardCharsets.US_ASCII));
        assertEquals("POST /v3Internal/worker/run HTTP/1.1", reader.readLine());
        workerSide.getOutputStream().write(
            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok"
                .getBytes(StandardCharsets.US_ASCII));
        workerSide.getOutputStream().flush();
      }

      assertEquals(HttpResponseStatus.OK, callerHeader.get(10, TimeUnit.SECONDS).status());
      LastHttpContent end = callerEnd.get(10, TimeUnit.SECONDS);
      end.release();
      // Backoff was cleared on TCP connect and slot released on LastHttpContent.
      clock.set(TimeUnit.SECONDS.toNanos(11));
      assertTrue(status.snapshot().isAvailableFor(null, clock.get()));
      assertEquals(0, status.getInflightRequests());

      client.close().sync();
      server.close().sync();
    } finally {
      group.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
    }
  }

  @Test
  public void testClientTokenReachesWorkerAndForbiddenReplyIsRelayed() throws Exception {
    NioEventLoopGroup group = new NioEventLoopGroup(1);
    try (ServerSocket worker = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
      String workerAddress = "127.0.0.1:" + worker.getLocalPort();
      DiscoveryServiceClient mockDiscovery =
          discoveryOf(discoverableAt("127.0.0.1", worker.getLocalPort()));
      AtomicLong clock = new AtomicLong();
      TaskWorkerLeaseManager leaseManager =
          new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
      TaskWorkerStatus status = new TaskWorkerStatus(null, 0, null, 0L);
      leaseManager.getRegistry().put(workerAddress, status);

      LocalAddress managerAddress = new LocalAddress("manager-client-token-test");
      CompletableFuture<Channel> accepted = new CompletableFuture<>();
      Channel server = new ServerBootstrap().group(group).channel(LocalServerChannel.class)
          .childHandler(new ChannelInitializer<LocalChannel>() {
            @Override
            protected void initChannel(LocalChannel ch) {
              ch.pipeline().addLast(new TaskWorkerManagerFrontendHandler(
                  leaseManager, mockDiscovery, false, ClientValidator.NO_OP));
              accepted.complete(ch);
            }
          }).bind(managerAddress).sync().channel();
      CompletableFuture<HttpResponse> callerHeader = new CompletableFuture<>();
      CompletableFuture<LastHttpContent> callerEnd = new CompletableFuture<>();
      Channel client = new Bootstrap().group(group).channel(LocalChannel.class)
          .handler(new ChannelInboundHandlerAdapter() {
            @Override
            public void channelRead(ChannelHandlerContext ctx, Object msg) {
              if (msg instanceof HttpResponse) {
                callerHeader.complete((HttpResponse) msg);
              } else if (msg instanceof LastHttpContent) {
                callerEnd.complete((LastHttpContent) msg);
              } else {
                ReferenceCountUtil.release(msg);
              }
            }
          }).connect(managerAddress).sync().channel();
      Channel clientChannel = accepted.get(10, TimeUnit.SECONDS);

      HttpRequest req = new DefaultHttpRequest(
          HttpVersion.HTTP_1_1, HttpMethod.POST, "/v3Internal/worker/run");
      req.headers().set(Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE, "namespace-A");
      req.headers().set(Constants.Security.Headers.WORKER_CLIENT_TOKEN, "client-token");
      clientChannel.eventLoop().submit(() -> {
        clientChannel.pipeline().fireChannelRead(req);
        clientChannel.pipeline().fireChannelRead(new DefaultLastHttpContent());
      }).sync();

      try (Socket workerSide = worker.accept()) {
        workerSide.setSoTimeout(10_000);
        BufferedReader reader = new BufferedReader(
            new InputStreamReader(workerSide.getInputStream(), StandardCharsets.US_ASCII));
        List<String> requestHead = new ArrayList<>();
        for (String line = reader.readLine(); line != null && !line.isEmpty();
            line = reader.readLine()) {
          requestHead.add(line);
        }
        // The worker checks its client with this header, so the manager must pass it on.
        assertTrue("Worker received " + requestHead, requestHead.contains(
            Constants.Security.Headers.WORKER_CLIENT_TOKEN + ": client-token"));
        // A worker answers a client it does not accept with 403 and no worker status header.
        workerSide.getOutputStream().write(
            "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                .getBytes(StandardCharsets.US_ASCII));
        workerSide.getOutputStream().flush();
      }

      assertEquals(HttpResponseStatus.FORBIDDEN, callerHeader.get(10, TimeUnit.SECONDS).status());
      callerEnd.get(10, TimeUnit.SECONDS).release();
      // The worker is healthy, so the slot is released and the worker stays in rotation.
      assertEquals(0, status.getInflightRequests());
      assertTrue(status.snapshot().isAvailableFor("namespace-A", clock.get()));

      client.close().sync();
      server.close().sync();
    } finally {
      group.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
    }
  }

  @Test
  public void testSameNamespaceRejectionSkipsFullWorker() {
    AtomicLong clock = new AtomicLong();
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    TaskWorkerStatus workerA = new TaskWorkerStatus("ns-A", 1, null, 0L);
    TaskWorkerStatus workerB = new TaskWorkerStatus(null, 0, null, 0L);
    leaseManager.getRegistry().put("10.0.0.1:11015", workerA);
    leaseManager.getRegistry().put("10.0.0.2:11015", workerB);

    relayRejection(leaseManager, "10.0.0.1:11015", "ns-A", "ns-A");

    assertEquals("ns-A", workerA.getLeasedNamespace());
    assertEquals(0, workerA.getInflightRequests());
    assertEquals("10.0.0.2:11015", leaseManager.acquireSlot("ns-A"));
  }

  @Test
  public void testRejectionCooldownExpiresAtExactBoundary() {
    AtomicLong clock = new AtomicLong(1_000L);
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    TaskWorkerStatus workerA = new TaskWorkerStatus("ns-A", 1, null, 500L);
    leaseManager.getRegistry().put("10.0.0.1:11015", workerA);

    relayRejection(leaseManager, "10.0.0.1:11015", "ns-A", "ns-A");

    clock.set(1_000L + TaskWorkerStatus.REJECTION_SKIP_NANOS - 1L);
    assertFalse(workerA.snapshot().isAvailableFor(null, clock.get()));
    assertNull(leaseManager.acquireSlot("ns-A"));

    clock.set(1_000L + TaskWorkerStatus.REJECTION_SKIP_NANOS);
    assertTrue(workerA.snapshot().isAvailableFor(null, clock.get()));
    assertEquals("10.0.0.1:11015", leaseManager.acquireSlot("ns-A"));
  }

  @Test
  public void testMismatchRejectionAdoptsNamespaceAndCoolsDownOnlyOthers() {
    AtomicLong clock = new AtomicLong();
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    TaskWorkerStatus workerA = new TaskWorkerStatus("ns-A", 1, null, 0L);
    leaseManager.getRegistry().put("10.0.0.1:11015", workerA);

    relayRejection(leaseManager, "10.0.0.1:11015", "ns-A", "ns-B");

    assertEquals("ns-B", workerA.getLeasedNamespace());
    assertEquals(0, workerA.getInflightRequests());
    // The worker turned ns-A away for ns-B, so only ns-B is let in before the 5s pass.
    assertNull(leaseManager.acquireSlot("ns-A"));
    assertEquals("10.0.0.1:11015", leaseManager.acquireSlot("ns-B"));
    leaseManager.releaseSlot("10.0.0.1:11015");
    clock.set(TaskWorkerStatus.REJECTION_SKIP_NANOS - 1L);
    assertNull(leaseManager.acquireSlot("ns-A"));

    clock.set(TaskWorkerStatus.REJECTION_SKIP_NANOS);
    assertEquals("10.0.0.1:11015", leaseManager.acquireSlot("ns-A"));
  }

  @Test
  public void testHeaderlessRejectionClearsUnconfirmedClaim() {
    AtomicLong clock = new AtomicLong();
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    TaskWorkerStatus unconfirmed = new TaskWorkerStatus("ns-B", 1, null, 0L);
    TaskWorkerStatus sharedInflight = new TaskWorkerStatus("ns-B", 2, null, 0L);
    TaskWorkerStatus backingOff = new TaskWorkerStatus("ns-B", 2, null, 0L);
    TaskWorkerStatus emptyHeaderShared = new TaskWorkerStatus("ns-B", 2, null, 0L);
    leaseManager.getRegistry().put("10.0.0.1:11015", unconfirmed);
    leaseManager.getRegistry().put("10.0.0.2:11015", sharedInflight);
    leaseManager.getRegistry().put("10.0.0.3:11015", backingOff);
    leaseManager.getRegistry().put("10.0.0.4:11015", emptyHeaderShared);

    // Headerless 429 when inflight drops to 0 clears the speculative claim.
    relayRejection(leaseManager, "10.0.0.1:11015", "ns-B", null);
    assertNull(unconfirmed.getLeasedNamespace());
    assertEquals(0, unconfirmed.getInflightRequests());
    assertFalse(unconfirmed.snapshot().isAvailableFor(null, clock.get()));

    // Headerless 429 when sibling requests remain in flight preserves the current lease.
    relayRejection(leaseManager, "10.0.0.2:11015", "ns-B", null);
    assertEquals("ns-B", sharedInflight.getLeasedNamespace());
    assertEquals(1, sharedInflight.getInflightRequests());
    assertFalse(sharedInflight.snapshot().isAvailableFor(null, clock.get()));

    // Empty X-CDAP-Leased-Namespace behaves identically to an omitted header across 2 -> 1 -> 0.
    relayRejection(leaseManager, "10.0.0.4:11015", "ns-B", "");
    assertEquals("ns-B", emptyHeaderShared.getLeasedNamespace());
    assertEquals(1, emptyHeaderShared.getInflightRequests());
    relayRejection(leaseManager, "10.0.0.4:11015", "ns-B", "");
    assertNull(emptyHeaderShared.getLeasedNamespace());
    assertEquals(0, emptyHeaderShared.getInflightRequests());

    // A rejection arriving while the worker is already backing off keeps leasedNamespace null and
    // preserves the longer 10s unreachable backoff past the 5s rejection cooldown.
    leaseManager.markUnavailable("10.0.0.3:11015", "a failed connect");
    relayRejection(leaseManager, "10.0.0.3:11015", "ns-A", "ns-B");
    assertNull(backingOff.getLeasedNamespace());
    assertEquals(0, backingOff.getInflightRequests());
    assertNull(leaseManager.acquireSlot("ns-B"));
    assertFalse(backingOff.snapshot().isAvailableFor(null, TaskWorkerStatus.REJECTION_SKIP_NANOS));
    assertFalse(backingOff.snapshot().isAvailableFor(null, TimeUnit.SECONDS.toNanos(10) - 1L));
    assertTrue(backingOff.snapshot().isAvailableFor(null, TimeUnit.SECONDS.toNanos(10)));
  }

  @Test
  public void testConcurrentBackoffDecrementDropsAdoptedNamespace() {
    TaskWorkerStatus worker = new TaskWorkerStatus("ns-A", 3, null, 0L);

    long expiry = worker.markUnavailable(0L);
    assertEquals(TimeUnit.SECONDS.toNanos(10), expiry);
    assertNull(worker.getLeasedNamespace());
    assertEquals(2, worker.getInflightRequests());

    // At expiry, a probe rejection adopts "ns-B" and starts a 5s rejection cooldown while
    // unavailableUntil is still stamped at expiry with failures == 1.
    worker.markRejected("ns-B", "ns-A", expiry);
    assertEquals("ns-B", worker.getLeasedNamespace());
    assertEquals(1, worker.getInflightRequests());

    // A concurrent failure timestamped 1ns before expiry enters the active-backoff CAS branch and
    // must drop the adopted "ns-B" lease while preserving the 5s rejection cooldown.
    assertEquals(0L, worker.markUnavailable(expiry - 1L));
    assertNull(worker.getLeasedNamespace());
    assertEquals(0, worker.getInflightRequests());
    assertFalse(worker.snapshot().isAvailableFor(null, expiry));
    assertFalse(worker.snapshot().isAvailableFor(null, expiry + TaskWorkerStatus.REJECTION_SKIP_NANOS - 1L));
    assertTrue(worker.snapshot().isAvailableFor(null, expiry + TaskWorkerStatus.REJECTION_SKIP_NANOS));
  }

  @Test
  public void testRejectionDuringCooldownRestartsWindow() {
    AtomicLong clock = new AtomicLong();
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    TaskWorkerStatus workerA = new TaskWorkerStatus("ns-A", 2, null, 0L);
    leaseManager.getRegistry().put("10.0.0.1:11015", workerA);

    relayRejection(leaseManager, "10.0.0.1:11015", "ns-A", "ns-A");
    clock.set(TimeUnit.SECONDS.toNanos(3));
    relayRejection(leaseManager, "10.0.0.1:11015", "ns-A", "ns-A");

    long restartedExpiry = TimeUnit.SECONDS.toNanos(3) + TaskWorkerStatus.REJECTION_SKIP_NANOS;
    clock.set(restartedExpiry - 1L);
    assertFalse(workerA.snapshot().isAvailableFor(null, clock.get()));
    assertNull(leaseManager.acquireSlot("ns-A"));

    clock.set(restartedExpiry);
    assertTrue(workerA.snapshot().isAvailableFor(null, clock.get()));
    assertEquals("10.0.0.1:11015", leaseManager.acquireSlot("ns-A"));
  }

  @Test
  public void testReachableDoesNotClearCooldown() {
    AtomicLong clock = new AtomicLong();
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    TaskWorkerStatus worker = new TaskWorkerStatus("ns-A", 1, null, 0L);
    leaseManager.getRegistry().put("worker1:8080", worker);

    // Start backoff at 0s (failures = 1, unavailableUntil = 10s).
    leaseManager.markUnavailable("worker1:8080", "a failed connect");

    // At 10s backoff expires while failures == 1; a probe gets rejected (cooldown until 15s).
    clock.set(TimeUnit.SECONDS.toNanos(10));
    relayRejection(leaseManager, "worker1:8080", "ns-A", "ns-A");

    // At 11s a concurrent connection finishes its TLS handshake (executes TaskWorkerStatusSnapshot.withoutBackoff).
    clock.set(TimeUnit.SECONDS.toNanos(11));
    EmbeddedChannel secondWorkerChannel = new EmbeddedChannel(
        backendHandler(new EmbeddedChannel(), leaseManager, "worker1:8080"));
    secondWorkerChannel.pipeline().fireUserEventTriggered(SslHandshakeCompletionEvent.SUCCESS);

    clock.set(TimeUnit.SECONDS.toNanos(14));
    assertFalse(worker.snapshot().isAvailableFor(null, clock.get()));
    assertNull(leaseManager.acquireSlot("ns-A"));

    clock.set(TimeUnit.SECONDS.toNanos(15));
    assertTrue(worker.snapshot().isAvailableFor(null, clock.get()));
    assertEquals("worker1:8080", leaseManager.acquireSlot("ns-A"));

    // Repeat with failures == 0: 429 on channel 1 at 15s, TLS handshake on channel 2 at 16s.
    relayRejection(leaseManager, "worker1:8080", "ns-A", "ns-A");
    clock.set(TimeUnit.SECONDS.toNanos(16));
    EmbeddedChannel thirdWorkerChannel = new EmbeddedChannel(
        backendHandler(new EmbeddedChannel(), leaseManager, "worker1:8080"));
    thirdWorkerChannel.pipeline().fireUserEventTriggered(SslHandshakeCompletionEvent.SUCCESS);
    assertFalse(worker.snapshot().isAvailableFor(null, TimeUnit.SECONDS.toNanos(19)));
    assertTrue(worker.snapshot().isAvailableFor(null, TimeUnit.SECONDS.toNanos(20)));
  }

  @Test
  public void testInFlightCompletionDoesNotClearCooldown() {
    AtomicLong clock = new AtomicLong();
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    TaskWorkerStatus worker = new TaskWorkerStatus("ns-A", 2, null, 0L);
    leaseManager.getRegistry().put("worker1:8080", worker);

    // Request 1 is rejected with 429 at 0s; request 2 is still running on the worker.
    relayRejection(leaseManager, "worker1:8080", "ns-A", "ns-A");
    assertEquals(1, worker.getInflightRequests());

    // At 1s request 2 finishes with 200 OK + LastHttpContent (recordActivity + releaseSlot).
    clock.set(TimeUnit.SECONDS.toNanos(1));
    EmbeddedChannel callerChannel = new EmbeddedChannel();
    EmbeddedChannel workerChannel = new EmbeddedChannel(
        backendHandler(callerChannel, leaseManager, "worker1:8080"));
    workerChannel.writeInbound(
        new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK));
    workerChannel.writeInbound(LastHttpContent.EMPTY_LAST_CONTENT);
    assertNotNull(callerChannel.readOutbound());
    assertNotNull(callerChannel.readOutbound());
    assertEquals(0, worker.getInflightRequests());

    clock.set(TaskWorkerStatus.REJECTION_SKIP_NANOS - 1L);
    assertFalse(worker.snapshot().isAvailableFor(null, clock.get()));
    assertNull(leaseManager.acquireSlot("ns-A"));

    clock.set(TaskWorkerStatus.REJECTION_SKIP_NANOS);
    assertTrue(worker.snapshot().isAvailableFor(null, clock.get()));
    assertEquals("worker1:8080", leaseManager.acquireSlot("ns-A"));
  }

  @Test
  public void testRejectionCooldownHandlesNegativeAndWrappingNanoTime() {
    // Fresh worker at negative System.nanoTime() must be available (no rejection deadline is set).
    long negStart = -TimeUnit.SECONDS.toNanos(100);
    TaskWorkerStatus worker = new TaskWorkerStatus("ns-A", 1, null, negStart);
    assertTrue(worker.snapshot().isAvailableFor(null, negStart));
    assertTrue(worker.snapshot().isAvailableFor(null, 0L));

    // Rejection at -5s sets the cooldown deadline to exactly 0L; unavailable at -1ns, available at 0ns.
    worker.markRejected("ns-A", "ns-A", -TaskWorkerStatus.REJECTION_SKIP_NANOS);
    assertFalse(worker.snapshot().isAvailableFor(null, -1L));
    assertTrue(worker.snapshot().isAvailableFor(null, 0L));

    // Rejection at Long.MAX_VALUE - 2s wraps the cooldown deadline into Long.MIN_VALUE + 3s - 1ns.
    long nearMax = Long.MAX_VALUE - TimeUnit.SECONDS.toNanos(2);
    worker.markRejected("ns-A", "ns-A", nearMax);
    assertFalse(worker.snapshot().isAvailableFor(null, Long.MAX_VALUE));
    assertFalse(worker.snapshot().isAvailableFor(null, nearMax + TaskWorkerStatus.REJECTION_SKIP_NANOS - 1L));
    assertTrue(worker.snapshot().isAvailableFor(null, nearMax + TaskWorkerStatus.REJECTION_SKIP_NANOS));
  }

  @Test
  public void testCoolingDownWorkerStillCountsTowardNodeLoad() {
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), () -> 0L);
    leaseManager.getRegistry().put(
        "10.0.0.1:11015", new TaskWorkerStatus("ns-B", 4, "node-a", 0L));
    leaseManager.getRegistry().put("10.0.0.2:11015", new TaskWorkerStatus(null, 0, "node-a", 0L));
    leaseManager.getRegistry().put("10.0.0.3:11015", new TaskWorkerStatus(null, 0, "node-b", 0L));
    leaseManager.getRegistry().put(
        "10.0.0.4:11015", new TaskWorkerStatus("ns-C", 2, "node-b", 0L));

    // Leaves three active tasks on node-a against two on node-b while 10.0.0.1 cools down.
    leaseManager.markRejected("10.0.0.1:11015", "ns-B", "ns-B");

    assertEquals("10.0.0.3:11015", leaseManager.acquireSlot("ns-A"));
  }

  @Test
  public void testEvictedWorkerRejectionAndFrontendAllCoolingDown429() {
    AtomicLong clock = new AtomicLong();
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);

    // Part 1: 429 and 200 responses from a worker already evicted from workerRegistry cause no NPE.
    relayRejection(leaseManager, "evicted:8080", "ns-A", "ns-A");
    EmbeddedChannel evictedCaller = new EmbeddedChannel();
    EmbeddedChannel evictedWorker = new EmbeddedChannel(
        backendHandler(evictedCaller, leaseManager, "evicted:8080"));
    evictedWorker.writeInbound(
        new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK));
    evictedWorker.writeInbound(LastHttpContent.EMPTY_LAST_CONTENT);
    evictedWorker.close();
    HttpResponse evictedOk = evictedCaller.readOutbound();
    assertNotNull(evictedOk);
    assertEquals(HttpResponseStatus.OK, evictedOk.status());
    LastHttpContent evictedEnd = evictedCaller.readOutbound();
    assertNotNull(evictedEnd);
    evictedEnd.release();

    // Part 2: When every discovered worker is cooling down, frontend answers 429.
    TaskWorkerStatus coolingWorker = new TaskWorkerStatus("ns-A", 1, null, 0L);
    leaseManager.getRegistry().put("127.0.0.1:8080", coolingWorker);
    leaseManager.markRejected("127.0.0.1:8080", "ns-A", "ns-A");

    EmbeddedChannel channel = new EmbeddedChannel(new TaskWorkerManagerFrontendHandler(
        leaseManager, discoveryOf(discoverableAt("127.0.0.1", 8080)), true,
        ClientValidator.NO_OP));
    HttpRequest req = new DefaultHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.POST, "/v3Internal/worker/run");
    req.headers().set(Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE, "ns-A");
    channel.writeInbound(req);

    FullHttpResponse response = channel.readOutbound();
    assertEquals(HttpResponseStatus.TOO_MANY_REQUESTS, response.status());
    response.release();

    channel.writeInbound(new DefaultLastHttpContent());
    assertFalse(channel.isActive());
  }

  @Test
  public void testMismatchLetsNamedHolderWarmMatchAtOnce() {
    AtomicLong clock = new AtomicLong(1_000L);
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    // The manager speculatively leased the worker to ns-B, but the worker is running for ns-A.
    TaskWorkerStatus worker = new TaskWorkerStatus("ns-B", 1, null, 500L);
    TaskWorkerStatus spare = new TaskWorkerStatus(null, 0, null, 500L);
    leaseManager.getRegistry().put("10.0.0.1:11015", worker);
    leaseManager.getRegistry().put("10.0.0.2:11015", spare);

    relayRejection(leaseManager, "10.0.0.1:11015", "ns-B", "ns-A");

    // With no time passed, the holder goes back to its own worker instead of claiming the spare one.
    assertEquals("10.0.0.1:11015", leaseManager.acquireSlot("ns-A"));
    assertEquals("ns-A", worker.getLeasedNamespace());
    assertEquals(1, worker.getInflightRequests());
    assertNull(spare.getLeasedNamespace());
    assertEquals(0, spare.getInflightRequests());
  }

  @Test
  public void testMismatchKeepsOtherNamespacesOutUntilCooldownExpires() {
    AtomicLong clock = new AtomicLong();
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    TaskWorkerStatus worker = new TaskWorkerStatus("ns-B", 1, null, 0L);
    leaseManager.getRegistry().put("10.0.0.1:11015", worker);

    relayRejection(leaseManager, "10.0.0.1:11015", "ns-B", "ns-A");

    // The worker is idle, so only the cooldown keeps the rejected namespace, and any other, off it.
    clock.set(TaskWorkerStatus.REJECTION_SKIP_NANOS - 1L);
    assertNull(leaseManager.acquireSlot("ns-B"));
    assertNull(leaseManager.acquireSlot("ns-C"));
    assertFalse(worker.tryClaimFreshLease("ns-B", 10, clock.get()));
    assertFalse(worker.tryStealIdleLease("ns-B", 10, clock.get()));

    // The holder using its worker in the meantime does not open it to the others.
    assertEquals("10.0.0.1:11015", leaseManager.acquireSlot("ns-A"));
    leaseManager.releaseSlot("10.0.0.1:11015");
    assertEquals(0, worker.getInflightRequests());
    assertNull(leaseManager.acquireSlot("ns-B"));

    // After 5s the idle worker is a steal candidate again.
    clock.set(TaskWorkerStatus.REJECTION_SKIP_NANOS);
    assertEquals("10.0.0.1:11015", leaseManager.acquireSlot("ns-B"));
    assertEquals("ns-B", worker.getLeasedNamespace());
  }

  @Test
  public void testRejectionNamingRequesterCoolsDownHolderAndOthers() {
    AtomicLong clock = new AtomicLong();
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    TaskWorkerStatus worker = new TaskWorkerStatus("ns-A", 1, null, 0L);
    leaseManager.getRegistry().put("10.0.0.1:11015", worker);

    // The worker turns away its own holder, so it is full rather than leased to someone else.
    relayRejection(leaseManager, "10.0.0.1:11015", "ns-A", "ns-A");

    assertEquals("ns-A", worker.getLeasedNamespace());
    assertNull(leaseManager.acquireSlot("ns-A"));
    assertNull(leaseManager.acquireSlot("ns-B"));
    clock.set(TaskWorkerStatus.REJECTION_SKIP_NANOS - 1L);
    assertNull(leaseManager.acquireSlot("ns-A"));
    assertNull(leaseManager.acquireSlot("ns-B"));

    clock.set(TaskWorkerStatus.REJECTION_SKIP_NANOS);
    assertEquals("10.0.0.1:11015", leaseManager.acquireSlot("ns-A"));
  }

  @Test
  public void testRejectionWithoutHolderCoolsDownEveryNamespace() {
    for (String header : Arrays.asList(null, "")) {
      AtomicLong clock = new AtomicLong();
      TaskWorkerLeaseManager leaseManager =
          new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
      TaskWorkerStatus worker = new TaskWorkerStatus("ns-B", 1, null, 0L);
      leaseManager.getRegistry().put("10.0.0.1:11015", worker);

      relayRejection(leaseManager, "10.0.0.1:11015", "ns-B", header);

      assertNull(worker.getLeasedNamespace());
      clock.set(TaskWorkerStatus.REJECTION_SKIP_NANOS - 1L);
      assertNull(leaseManager.acquireSlot("ns-A"));
      assertNull(leaseManager.acquireSlot("ns-B"));

      clock.set(TaskWorkerStatus.REJECTION_SKIP_NANOS);
      assertEquals("10.0.0.1:11015", leaseManager.acquireSlot("ns-B"));
    }

    // A speculative claim kept because a sibling request is still in flight is not a holder the
    // worker confirmed, so it waits out the cooldown too.
    AtomicLong clock = new AtomicLong();
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    TaskWorkerStatus shared = new TaskWorkerStatus("ns-B", 2, null, 0L);
    leaseManager.getRegistry().put("10.0.0.1:11015", shared);

    relayRejection(leaseManager, "10.0.0.1:11015", "ns-A", null);

    assertEquals("ns-B", shared.getLeasedNamespace());
    clock.set(TaskWorkerStatus.REJECTION_SKIP_NANOS - 1L);
    assertNull(leaseManager.acquireSlot("ns-B"));
    clock.set(TaskWorkerStatus.REJECTION_SKIP_NANOS);
    assertEquals("10.0.0.1:11015", leaseManager.acquireSlot("ns-B"));
  }

  @Test
  public void testFullWorkerRejectingHolderAfterMismatchRestoresFullCooldown() {
    AtomicLong clock = new AtomicLong();
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    TaskWorkerStatus worker = new TaskWorkerStatus("ns-B", 1, null, 0L);
    leaseManager.getRegistry().put("10.0.0.1:11015", worker);

    // The worker is full of ns-A's tasks, which the manager can't tell from a lease mismatch.
    relayRejection(leaseManager, "10.0.0.1:11015", "ns-B", "ns-A");

    // So ns-A gets one more attempt 1s later, which the worker rejects naming ns-A itself.
    clock.set(TimeUnit.SECONDS.toNanos(1));
    assertEquals("10.0.0.1:11015", leaseManager.acquireSlot("ns-A"));
    relayRejection(leaseManager, "10.0.0.1:11015", "ns-A", "ns-A");
    assertEquals(0, worker.getInflightRequests());

    // That restarts the window from 1s and no longer lets the holder through.
    assertNull(leaseManager.acquireSlot("ns-A"));
    long restartedExpiry = TimeUnit.SECONDS.toNanos(1) + TaskWorkerStatus.REJECTION_SKIP_NANOS;
    clock.set(restartedExpiry - 1L);
    assertNull(leaseManager.acquireSlot("ns-A"));
    assertNull(leaseManager.acquireSlot("ns-B"));

    clock.set(restartedExpiry);
    assertEquals("10.0.0.1:11015", leaseManager.acquireSlot("ns-A"));
  }

  @Test
  public void testLaterMismatchDoesNotReopenFullWorkerToHolder() {
    AtomicLong clock = new AtomicLong();
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
    // Two ns-B requests are in flight to a worker that is full of ns-A's tasks.
    TaskWorkerStatus worker = new TaskWorkerStatus("ns-B", 2, null, 0L);
    leaseManager.getRegistry().put("10.0.0.1:11015", worker);

    relayRejection(leaseManager, "10.0.0.1:11015", "ns-B", "ns-A");
    clock.set(TimeUnit.SECONDS.toNanos(1));
    assertEquals("10.0.0.1:11015", leaseManager.acquireSlot("ns-A"));
    relayRejection(leaseManager, "10.0.0.1:11015", "ns-A", "ns-A");
    assertNull(leaseManager.acquireSlot("ns-A"));

    // The second ns-B rejection arrives at 2s: it extends the cooldown but must not relax it.
    clock.set(TimeUnit.SECONDS.toNanos(2));
    relayRejection(leaseManager, "10.0.0.1:11015", "ns-B", "ns-A");
    assertEquals("ns-A", worker.getLeasedNamespace());
    assertEquals(0, worker.getInflightRequests());
    assertNull(leaseManager.acquireSlot("ns-A"));
    long extendedExpiry = TimeUnit.SECONDS.toNanos(2) + TaskWorkerStatus.REJECTION_SKIP_NANOS;
    clock.set(extendedExpiry - 1L);
    assertNull(leaseManager.acquireSlot("ns-A"));
    assertNull(leaseManager.acquireSlot("ns-B"));

    // Once the full cooldown is over, a mismatch lets the holder through again.
    clock.set(extendedExpiry);
    assertEquals("10.0.0.1:11015", leaseManager.acquireSlot("ns-B"));
    relayRejection(leaseManager, "10.0.0.1:11015", "ns-B", "ns-A");
    assertEquals("10.0.0.1:11015", leaseManager.acquireSlot("ns-A"));
  }

  @Test
  public void testRejectionRelayedByManagerOpensWorkerOnlyToAnotherHolder() throws Exception {
    NioEventLoopGroup group = new NioEventLoopGroup(1);
    try (ServerSocket worker = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
      // Fail rather than hang if the manager doesn't route a request to the worker.
      worker.setSoTimeout(10_000);
      String workerAddress = "127.0.0.1:" + worker.getLocalPort();
      DiscoveryServiceClient mockDiscovery =
          discoveryOf(discoverableAt("127.0.0.1", worker.getLocalPort()));
      AtomicLong clock = new AtomicLong();
      TaskWorkerLeaseManager leaseManager =
          new TaskWorkerLeaseManager(CConfiguration.create(), clock::get);
      LocalAddress managerAddress = new LocalAddress("manager-rejection-cooldown-test");
      Channel server = new ServerBootstrap().group(group).channel(LocalServerChannel.class)
          .childHandler(new ChannelInitializer<LocalChannel>() {
            @Override
            protected void initChannel(LocalChannel ch) {
              ch.pipeline().addLast(new TaskWorkerManagerFrontendHandler(
                  leaseManager, mockDiscovery, false, ClientValidator.NO_OP));
            }
          }).bind(managerAddress).sync().channel();

      // The worker is full of ns-A's tasks that this manager doesn't know of, so ns-B claims it.
      assertEquals(HttpResponseStatus.TOO_MANY_REQUESTS,
          sendRequestRejectedByWorker(group, managerAddress, worker, "ns-B", "ns-A"));
      TaskWorkerStatus status = leaseManager.getRegistry().get(workerAddress);
      assertEquals("ns-A", status.getLeasedNamespace());
      assertEquals(0, status.getInflightRequests());
      assertNull(leaseManager.acquireSlot("ns-B"));

      // ns-A is routed back to its worker at once, and the worker rejects it naming ns-A itself.
      assertEquals(HttpResponseStatus.TOO_MANY_REQUESTS,
          sendRequestRejectedByWorker(group, managerAddress, worker, "ns-A", "ns-A"));
      assertEquals("ns-A", status.getLeasedNamespace());
      assertEquals(0, status.getInflightRequests());

      // Now the worker is known to be full, so ns-A waits out the cooldown like everyone else.
      clock.set(TaskWorkerStatus.REJECTION_SKIP_NANOS - 1L);
      assertNull(leaseManager.acquireSlot("ns-A"));
      assertNull(leaseManager.acquireSlot("ns-B"));
      clock.set(TaskWorkerStatus.REJECTION_SKIP_NANOS);
      assertEquals(workerAddress, leaseManager.acquireSlot("ns-A"));

      server.close().sync();
    } finally {
      group.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
    }
  }

  /**
   * Sends a request for {@code namespace} through the manager and has the worker answer 429 with
   * {@code leasedNamespace} as its lease holder.
   *
   * @return the status the caller gets back
   */
  private static HttpResponseStatus sendRequestRejectedByWorker(NioEventLoopGroup group,
      LocalAddress managerAddress, ServerSocket worker, String namespace, String leasedNamespace)
      throws Exception {
    CompletableFuture<HttpResponseStatus> callerStatus = new CompletableFuture<>();
    Channel client = new Bootstrap().group(group).channel(LocalChannel.class)
        .handler(new ChannelInboundHandlerAdapter() {
          @Override
          public void channelRead(ChannelHandlerContext ctx, Object msg) {
            // The server pipeline has no codec, so the response arrives as objects.
            if (msg instanceof HttpResponse) {
              callerStatus.complete(((HttpResponse) msg).status());
            }
            ReferenceCountUtil.release(msg);
          }
        }).connect(managerAddress).sync().channel();
    HttpRequest req = new DefaultHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.POST, "/v3Internal/worker/run");
    req.headers().set(Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE, namespace);
    client.write(req);
    client.writeAndFlush(new DefaultLastHttpContent()).sync();

    try (Socket workerSide = worker.accept()) {
      workerSide.setSoTimeout(10_000);
      BufferedReader reader = new BufferedReader(
          new InputStreamReader(workerSide.getInputStream(), StandardCharsets.US_ASCII));
      assertEquals("POST /v3Internal/worker/run HTTP/1.1", reader.readLine());
      String rejection = "HTTP/1.1 429 Too Many Requests\r\n"
          + Constants.TaskWorkerManager.HEADER_LEASED_NAMESPACE + ": " + leasedNamespace + "\r\n"
          + "Content-Length: 0\r\nConnection: close\r\n\r\n";
      workerSide.getOutputStream().write(rejection.getBytes(StandardCharsets.US_ASCII));
      workerSide.getOutputStream().flush();
    }

    HttpResponseStatus status = callerStatus.get(10, TimeUnit.SECONDS);
    assertTrue("The caller's connection is closed",
        client.closeFuture().await(10, TimeUnit.SECONDS));
    return status;
  }

  @Test
  public void testAtomicSnapshotPreventsTornCandidateUnderConcurrentContention() throws Exception {
    TaskWorkerStatus worker = new TaskWorkerStatus(null, 0, null, 10L);
    TaskWorkerStatusSnapshot initial = worker.snapshot();
    assertTrue(worker.tryClaimFreshLease("ns-A", 10, 50L));
    assertFalse(initial.getLeasedNamespace().isPresent());
    assertEquals(0, initial.inflightRequests);
    assertEquals(10L, initial.lastActivityTime);
    TaskWorkerStatusSnapshot claimed = worker.snapshot();
    assertEquals(Optional.of("ns-A"), claimed.getLeasedNamespace());
    assertEquals(1, claimed.inflightRequests);
    assertEquals(50L, claimed.lastActivityTime);

    int threads = 8;
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    try {
      for (String initialOwner : Arrays.asList(null, "ns-B")) {
        for (int round = 0; round < 100; round++) {
          TaskWorkerLeaseManager leaseManager =
              new TaskWorkerLeaseManager(CConfiguration.create(), () -> 100L);
          TaskWorkerStatus contendedWorker = new TaskWorkerStatus(initialOwner, 0, null, 0L);
          leaseManager.getRegistry().put("10.0.0.1:11015", contendedWorker);

          CyclicBarrier startBarrier = new CyclicBarrier(threads);
          List<Future<String>> results = new ArrayList<>(threads);
          for (int t = 0; t < threads; t++) {
            results.add(pool.submit(() -> {
              startBarrier.await(5, TimeUnit.SECONDS);
              return leaseManager.acquireSlot("ns-A");
            }));
          }
          for (Future<String> result : results) {
            assertEquals("10.0.0.1:11015", result.get(5, TimeUnit.SECONDS));
          }
          assertEquals(threads, contendedWorker.getInflightRequests());
          assertEquals("ns-A", contendedWorker.getLeasedNamespace());
        }
      }
    } finally {
      pool.shutdownNow();
    }
  }

  /**
   * Relays a worker's 429 to a {@code requestNamespace} request, with {@code leasedNamespace} in
   * the leased namespace header unless it is {@code null}.
   */
  private static void relayRejection(TaskWorkerLeaseManager leaseManager, String workerAddress,
      String requestNamespace, String leasedNamespace) {
    HttpResponseStatus status = HttpResponseStatus.TOO_MANY_REQUESTS;
    EmbeddedChannel callerChannel = new EmbeddedChannel();
    EmbeddedChannel workerChannel = new EmbeddedChannel(new TaskWorkerManagerBackendHandler(
        callerChannel, leaseManager, workerAddress, requestNamespace));
    DefaultHttpResponse rejection = new DefaultHttpResponse(HttpVersion.HTTP_1_1, status);
    if (leasedNamespace != null) {
      rejection.headers().set(Constants.TaskWorkerManager.HEADER_LEASED_NAMESPACE, leasedNamespace);
    }
    workerChannel.writeInbound(rejection);
    workerChannel.writeInbound(LastHttpContent.EMPTY_LAST_CONTENT);
    workerChannel.close();

    HttpResponse relayedHeader = callerChannel.readOutbound();
    assertNotNull(relayedHeader);
    assertEquals(status, relayedHeader.status());
    assertEquals(
        leasedNamespace,
        relayedHeader.headers().get(Constants.TaskWorkerManager.HEADER_LEASED_NAMESPACE));
    LastHttpContent relayedEnd = callerChannel.readOutbound();
    assertNotNull(relayedEnd);
    relayedEnd.release();
  }

  private static void assertWorkerUnreachableResponse(Object msg) {
    assertTrue("Expected a full response, got " + msg, msg instanceof FullHttpResponse);
    FullHttpResponse response = (FullHttpResponse) msg;
    try {
      assertEquals(HttpResponseStatus.SERVICE_UNAVAILABLE, response.status());
      assertEquals(Constants.TaskWorkerManager.WORKER_UNREACHABLE_BODY,
          response.content().toString(StandardCharsets.UTF_8));
      assertEquals("close", response.headers().get("Connection"));
    } finally {
      response.release();
    }
  }

  @Test
  public void testMalformedHttpFramesReleaseSlotAndBuffersAndCloseConnections() {
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), System::nanoTime);
    TaskWorkerStatus worker = new TaskWorkerStatus("namespace-A", 1, null, 0L);
    leaseManager.getRegistry().put("worker1:8080", worker);

    // Frontend pre-connect decode failure answers 400, releases buffer, and closes.
    EmbeddedChannel preConnect = new EmbeddedChannel(new TaskWorkerManagerFrontendHandler(
        leaseManager, mock(DiscoveryServiceClient.class), true, ClientValidator.NO_OP));
    DefaultFullHttpRequest badReq = new DefaultFullHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.POST, "/v3Internal/worker/run",
        Unpooled.wrappedBuffer(new byte[8]));
    badReq.setDecoderResult(io.netty.handler.codec.DecoderResult.failure(
        new IllegalArgumentException("bad request")));
    preConnect.writeInbound(badReq);
    assertEquals(0, badReq.refCnt());
    FullHttpResponse badReqResp = preConnect.readOutbound();
    assertEquals(HttpResponseStatus.BAD_REQUEST, badReqResp.status());
    badReqResp.release();
    assertFalse(preConnect.isActive());

    // Backend decode failure releases buffer + worker slot and closes both channels without relay.
    EmbeddedChannel callerChannel = new EmbeddedChannel();
    EmbeddedChannel workerChannel = new EmbeddedChannel(
        backendHandler(callerChannel, leaseManager, "worker1:8080"));
    DefaultFullHttpResponse badResp = new DefaultFullHttpResponse(
        HttpVersion.HTTP_1_1, HttpResponseStatus.OK, Unpooled.wrappedBuffer(new byte[8]));
    badResp.setDecoderResult(io.netty.handler.codec.DecoderResult.failure(
        new IllegalArgumentException("bad response")));
    workerChannel.writeInbound(badResp);
    assertEquals(0, badResp.refCnt());
    assertEquals(0, worker.getInflightRequests());
    assertNull(callerChannel.readOutbound());
    assertFalse(workerChannel.isActive());
    assertFalse(callerChannel.isActive());
  }

  @Test
  public void testMalformedRequestHeaderAnswers400AndClosesConnection() {
    // Netty fails the head, then discards every later byte, so no LastHttpContent ever arrives.
    EmbeddedChannel channel = newCodecChannel();
    channel.writeInbound(Unpooled.copiedBuffer(
        "POST /v3Internal/worker/run HTTP/1.1\r\n"
            + "Bad Header: value\r\n"
            + "Content-Length: 1024\r\n\r\n",
        StandardCharsets.US_ASCII));

    assertEquals(HttpResponseStatus.BAD_REQUEST, readEncodedStatus(channel));
    assertFalse(channel.isOpen());
  }

  @Test
  public void testMalformedRequestLineAnswers400AndClosesConnection() {
    EmbeddedChannel channel = newCodecChannel();
    channel.writeInbound(Unpooled.copiedBuffer(
        "GET /v3Internal/worker/run NOT-HTTP/1.1\r\n\r\n", StandardCharsets.US_ASCII));

    assertEquals(HttpResponseStatus.BAD_REQUEST, readEncodedStatus(channel));
    assertFalse(channel.isOpen());
  }

  @Test
  public void testMalformedChunkAfterConnectClosesCallerAndWorker() throws Exception {
    NioEventLoopGroup group = new NioEventLoopGroup(1);
    try (ServerSocket worker = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
      // Fail rather than hang if the manager never routes the request or never closes the worker.
      worker.setSoTimeout(10_000);
      DiscoveryServiceClient mockDiscovery =
          discoveryOf(discoverableAt("127.0.0.1", worker.getLocalPort()));
      TaskWorkerLeaseManager leaseManager =
          new TaskWorkerLeaseManager(CConfiguration.create(), System::nanoTime);
      LocalAddress managerAddress = new LocalAddress("manager-malformed-chunk-test");
      CompletableFuture<Channel> accepted = new CompletableFuture<>();
      Channel server = new ServerBootstrap().group(group).channel(LocalServerChannel.class)
          .childHandler(new ChannelInitializer<LocalChannel>() {
            @Override
            protected void initChannel(LocalChannel ch) {
              ch.pipeline().addLast(new TaskWorkerManagerFrontendHandler(
                  leaseManager, mockDiscovery, false, ClientValidator.NO_OP));
              accepted.complete(ch);
            }
          }).bind(managerAddress).sync().channel();
      Channel client = new Bootstrap().group(group).channel(LocalChannel.class)
          .handler(new ChannelInboundHandlerAdapter() {
            @Override
            public void channelRead(ChannelHandlerContext ctx, Object msg) {
              ReferenceCountUtil.release(msg);
            }
          }).connect(managerAddress).sync().channel();
      Channel clientChannel = accepted.get(10, TimeUnit.SECONDS);

      HttpRequest req = new DefaultHttpRequest(
          HttpVersion.HTTP_1_1, HttpMethod.POST, "/v3Internal/worker/run");
      req.headers().set(Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE, "namespace-A");
      client.writeAndFlush(req).sync();

      try (Socket workerSide = worker.accept()) {
        workerSide.setSoTimeout(10_000);
        BufferedReader reader = new BufferedReader(
            new InputStreamReader(workerSide.getInputStream(), StandardCharsets.US_ASCII));
        // The head reached the worker, so the worker connection is established.
        assertEquals("POST /v3Internal/worker/run HTTP/1.1", reader.readLine());

        DefaultHttpContent badChunk = new DefaultHttpContent(Unpooled.wrappedBuffer(new byte[8]));
        badChunk.setDecoderResult(io.netty.handler.codec.DecoderResult.failure(
            new IllegalArgumentException("bad chunk")));
        clientChannel.eventLoop().submit(() -> clientChannel.pipeline().fireChannelRead(badChunk))
            .sync();

        assertEquals(0, badChunk.refCnt());
        assertTrue("The caller's connection is closed",
            clientChannel.closeFuture().await(10, TimeUnit.SECONDS));
        // Reaching end of stream, rather than timing out, shows the worker connection was closed.
        while (reader.readLine() != null) {
          // Discard the rest of the forwarded head.
        }
      }

      TaskWorkerStatus status =
          leaseManager.getRegistry().get("127.0.0.1:" + worker.getLocalPort());
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (status.getInflightRequests() != 0 && System.nanoTime() < deadline) {
        TimeUnit.MILLISECONDS.sleep(20);
      }
      assertEquals(0, status.getInflightRequests());

      client.close().sync();
      server.close().sync();
    } finally {
      group.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
    }
  }

  /** Returns a channel that decodes raw request bytes into the frontend, like the real pipeline. */
  private static EmbeddedChannel newCodecChannel() {
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), System::nanoTime);
    return new EmbeddedChannel(new HttpServerCodec(),
        new TaskWorkerManagerFrontendHandler(leaseManager, mock(DiscoveryServiceClient.class),
            false, ClientValidator.NO_OP));
  }

  /** Reads the status line of the encoded response written to {@code channel}. */
  private static HttpResponseStatus readEncodedStatus(EmbeddedChannel channel) {
    StringBuilder encoded = new StringBuilder();
    for (ByteBuf buf = channel.readOutbound(); buf != null; buf = channel.readOutbound()) {
      encoded.append(buf.toString(StandardCharsets.US_ASCII));
      buf.release();
    }
    String statusLine = encoded.toString().split("\r\n", 2)[0];
    assertTrue("Unexpected response: " + encoded, statusLine.startsWith("HTTP/1.1 "));
    return HttpResponseStatus.valueOf(Integer.parseInt(statusLine.split(" ")[1]));
  }

  @Test
  public void testBackendWritabilityTogglesCallerAutoReadBothWays() {
    TaskWorkerLeaseManager leaseManager =
        new TaskWorkerLeaseManager(CConfiguration.create(), System::nanoTime);
    EmbeddedChannel callerChannel = new EmbeddedChannel();
    EmbeddedChannel workerChannel = new EmbeddedChannel(
        backendHandler(callerChannel, leaseManager, "worker1:8080"));

    // Exceed high watermark without flushing -> unwritable pauses caller reads.
    ByteBuf queued = Unpooled.wrappedBuffer(new byte[128 * 1024]);
    workerChannel.write(queued);
    assertFalse(workerChannel.isWritable());
    assertFalse(callerChannel.config().isAutoRead());

    // Flushing drains outbound buffer below low watermark -> caller reads resume.
    workerChannel.flush();
    ByteBuf drained = workerChannel.readOutbound();
    drained.release();
    assertTrue(workerChannel.isWritable());
    assertTrue(callerChannel.config().isAutoRead());
  }

  private static DiscoveryServiceClient discoveryOf(Discoverable discoverable) {
    DiscoveryServiceClient discovery = mock(DiscoveryServiceClient.class);
    ServiceDiscovered serviceDiscovered = mock(ServiceDiscovered.class);
    when(serviceDiscovered.iterator()).thenAnswer(
        invocation -> Collections.singletonList(discoverable).iterator());
    when(discovery.discover(Mockito.anyString())).thenReturn(serviceDiscovered);
    return discovery;
  }

  private static Discoverable discoverableAt(String host, int port) {
    Discoverable discoverable = mock(Discoverable.class);
    when(discoverable.getSocketAddress()).thenReturn(new InetSocketAddress(host, port));
    return discoverable;
  }

  private static Discoverable discoverableAt(String host, int port, String nodeName) {
    Discoverable discoverable = discoverableAt(host, port);
    when(discoverable.getPayload()).thenReturn(nodeName.getBytes(StandardCharsets.UTF_8));
    return discoverable;
  }
}
