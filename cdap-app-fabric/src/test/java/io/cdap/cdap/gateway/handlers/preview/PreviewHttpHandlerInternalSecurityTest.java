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

package io.cdap.cdap.gateway.handlers.preview;

import static org.mockito.Matchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.gson.Gson;
import io.cdap.cdap.app.preview.PreviewManager;
import io.cdap.cdap.app.preview.PreviewRequest;
import io.cdap.cdap.app.preview.PreviewStatus;
import io.cdap.cdap.app.store.preview.PreviewStore;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.InternalCallAuthorizer;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.internal.app.runtime.k8s.PreviewRequestPollerInfo;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramId;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.http.HttpResponder;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Matchers;

/**
 * Security unit tests for {@link PreviewHttpHandlerInternal} covering caller trust-tier
 * enforcement, poller identity validation and pod-ordinal binding, per-pod concurrency limits,
 * {@link PreviewStore}-backed slot reclamation, and crash-recovery lease TTL eviction.
 */
public class PreviewHttpHandlerInternalSecurityTest {

  private static final Gson GSON = new Gson();

  private static FullHttpRequest pollerRequest(int instanceId, String uid) {
    byte[] body = GSON.toJson(new PreviewRequestPollerInfo(instanceId, uid, new byte[]{1, 2, 3}))
        .getBytes(StandardCharsets.UTF_8);
    return new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST,
        "/v3Internal/previews/requests/pull", Unpooled.wrappedBuffer(body));
  }

  private static Clock mutableClock(AtomicLong nowMillis) {
    return new Clock() {
      @Override
      public ZoneId getZone() {
        return ZoneOffset.UTC;
      }

      @Override
      public Clock withZone(ZoneId zone) {
        return this;
      }

      @Override
      public Instant instant() {
        return Instant.ofEpochMilli(nowMillis.get());
      }
    };
  }

  @Test
  public void testPreviewPollEnforcesTierPollerBindingConcurrencyCapAndSlotReclamation()
      throws Exception {
    PreviewManager previewManager = mock(PreviewManager.class);
    ProgramId previewProgram1 = new NamespaceId("ns1").app("preview-1").workflow("wf");
    ProgramId previewProgram2 = new NamespaceId("ns1").app("preview-2").workflow("wf");
    ProgramId previewProgram3 = new NamespaceId("ns1").app("preview-3").workflow("wf");
    PreviewRequest previewRequest1 = new PreviewRequest(previewProgram1, null, null);
    PreviewRequest previewRequest2 = new PreviewRequest(previewProgram2, null, null);
    PreviewRequest previewRequest3 = new PreviewRequest(previewProgram3, null, null);
    when(previewManager.poll(any()))
        .thenReturn(Optional.of(previewRequest1))
        .thenReturn(Optional.of(previewRequest2))
        .thenReturn(Optional.of(previewRequest3));

    // Simulate real DefaultPreviewManager.getStatus rejecting PREVIEW_RUNNER callers with 403!
    when(previewManager.getStatus(any())).thenThrow(new UnauthorizedException("Forbidden"));

    Map<ApplicationId, PreviewStatus> storeStatuses = new ConcurrentHashMap<>();
    storeStatuses.put(previewProgram1.getParent(),
        new PreviewStatus(PreviewStatus.Status.RUNNING, 0L, null, 0L, null));
    storeStatuses.put(previewProgram2.getParent(),
        new PreviewStatus(PreviewStatus.Status.RUNNING, 0L, null, 0L, null));
    PreviewStore previewStore = mock(PreviewStore.class);
    when(previewStore.getPreviewStatus(any())).thenAnswer(
        invocation -> storeStatuses.get(invocation.getArguments()[0]));

    AtomicReference<VerifiedCaller> activeCaller = new AtomicReference<>();
    InternalCallAuthorizer authorizer = allowedTiers -> {
      VerifiedCaller c = activeCaller.get();
      if (c == null || !allowedTiers.contains(c.getTrustTier())) {
        throw new UnauthorizedException("Forbidden");
      }
      return c;
    };

    AtomicLong nowMillis = new AtomicLong(1_000_000L);
    CConfiguration cConf = CConfiguration.create();
    cConf.setInt(Constants.Preview.MAX_ACTIVE_PREVIEWS_PER_POD, 1);
    cConf.setLong(Constants.Preview.RUNNER_LEASE_TIMEOUT_SECONDS, 60L);
    PreviewHttpHandlerInternal handler = new PreviewHttpHandlerInternal(
        previewManager, previewStore, authorizer, cConf, mutableClock(nowMillis));

    // Non-PREVIEW_RUNNER / non-SYSTEM tiers rejected
    for (CallerTrustTier denied : new CallerTrustTier[]{
        CallerTrustTier.EXTERNAL_USER,
        CallerTrustTier.TASK_WORKER,
        CallerTrustTier.RUNTIME,
        CallerTrustTier.TASK_DELEGATION}) {
      activeCaller.set(new VerifiedCaller.Builder(denied, "caller").build());
      try {
        handler.poll(pollerRequest(0, "uid-0"), mock(HttpResponder.class));
        Assert.fail("Expected UnauthorizedException for tier " + denied);
      } catch (UnauthorizedException expected) {
        // expected
      }
    }

    // Malformed pollerInfo JSON rejected with 400 BEFORE calling previewManager.poll()
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.PREVIEW_RUNNER, "preview-runner")
        .setPodId("preview-pod-1").build());
    try {
      handler.poll(new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST,
          "/v3Internal/previews/requests/pull",
          Unpooled.wrappedBuffer("{not-json".getBytes(StandardCharsets.UTF_8))),
          mock(HttpResponder.class));
      Assert.fail("Expected BadRequestException for malformed pollerInfo");
    } catch (BadRequestException expected) {
      // expected
    }
    verify(previewManager, never()).poll(any());

    // Spoofed instanceId mismatched against verified StatefulSet pod ordinal -> 403
    try {
      handler.poll(pollerRequest(2, "uid-other"), mock(HttpResponder.class));
      Assert.fail("Expected UnauthorizedException for mismatched pod ordinal");
    } catch (UnauthorizedException expected) {
      // expected
    }
    verify(previewManager, never()).poll(any());

    // PREVIEW_RUNNER pod-1 first poll succeeds and claims its 1 active slot
    HttpResponder firstResponder = mock(HttpResponder.class);
    handler.poll(pollerRequest(1, "uid-1"), firstResponder);
    verify(firstResponder).sendString(Matchers.eq(HttpResponseStatus.OK), Matchers.anyString());

    // Second concurrent poll from same pod-1 while preview-1 is still RUNNING -> 429
    HttpResponder secondResponder = mock(HttpResponder.class);
    handler.poll(pollerRequest(1, "uid-1-spoof"), secondResponder);
    verify(secondResponder).sendString(
        Matchers.eq(HttpResponseStatus.TOO_MANY_REQUESTS), Matchers.anyString());

    // Different pod-2 still gets its own slot -> 200
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.PREVIEW_RUNNER, "preview-runner")
        .setPodId("preview-pod-2").build());
    HttpResponder pod2Responder = mock(HttpResponder.class);
    handler.poll(pollerRequest(2, "uid-2"), pod2Responder);
    verify(pod2Responder).sendString(Matchers.eq(HttpResponseStatus.OK), Matchers.anyString());

    // Once preview-1 reaches COMPLETED in PreviewStore, pod-1 reclaims its slot (200)
    // WITHOUT hitting PreviewManager.getStatus (which throws UnauthorizedException for PREVIEW_RUNNER).
    storeStatuses.put(previewProgram1.getParent(),
        new PreviewStatus(PreviewStatus.Status.COMPLETED, 0L, null, 0L, null));
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.PREVIEW_RUNNER, "preview-runner")
        .setPodId("preview-pod-1").build());
    HttpResponder reclaimedResponder = mock(HttpResponder.class);
    handler.poll(pollerRequest(1, "uid-1"), reclaimedResponder);
    verify(reclaimedResponder).sendString(Matchers.eq(HttpResponseStatus.OK), Matchers.anyString());

    // Pod-2 crashes while preview-2 stays RUNNING in PreviewStore: still capped before lease TTL
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.PREVIEW_RUNNER, "preview-runner")
        .setPodId("preview-pod-2").build());
    HttpResponder stillCapped = mock(HttpResponder.class);
    handler.poll(pollerRequest(2, "uid-2-restarted"), stillCapped);
    verify(stillCapped).sendString(
        Matchers.eq(HttpResponseStatus.TOO_MANY_REQUESTS), Matchers.anyString());

    // Advance past lease timeout: pod-2 self-heals and reclaims its slot to lease preview-3
    nowMillis.addAndGet(TimeUnit.SECONDS.toMillis(61L));
    HttpResponder selfHealed = mock(HttpResponder.class);
    handler.poll(pollerRequest(2, "uid-2-restarted"), selfHealed);
    verify(selfHealed).sendString(
        Matchers.eq(HttpResponseStatus.OK), Matchers.contains("preview-3"));

    // Ephemeral pod name with non-ASCII Unicode digits is treated as non-StatefulSet (no crash)
    // and abandoned expired entries are swept without blocking subsequent pods
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.PREVIEW_RUNNER, "preview-runner")
        .setPodId("preview-pod-\u0661").build());
    when(previewManager.poll(any())).thenReturn(Optional.empty());
    HttpResponder unicodeResp = mock(HttpResponder.class);
    handler.poll(pollerRequest(0, "uid-ephemeral"), unicodeResp);
    verify(unicodeResp).sendStatus(HttpResponseStatus.OK);
  }

  @Test
  public void testRecreatedStatefulSetPodWithNewUidReclaimsSlotImmediately() throws Exception {
    PreviewManager previewManager = mock(PreviewManager.class);
    ProgramId previewProgram1 = new NamespaceId("ns1").app("preview-1").workflow("wf");
    ProgramId previewProgram2 = new NamespaceId("ns1").app("preview-2").workflow("wf");
    PreviewRequest previewRequest1 = new PreviewRequest(previewProgram1, null, null);
    PreviewRequest previewRequest2 = new PreviewRequest(previewProgram2, null, null);
    when(previewManager.poll(any()))
        .thenReturn(Optional.of(previewRequest1))
        .thenReturn(Optional.of(previewRequest2));

    Map<ApplicationId, PreviewStatus> storeStatuses = new ConcurrentHashMap<>();
    storeStatuses.put(previewProgram1.getParent(),
        new PreviewStatus(PreviewStatus.Status.RUNNING, 0L, null, 0L, null));
    PreviewStore previewStore = mock(PreviewStore.class);
    when(previewStore.getPreviewStatus(any())).thenAnswer(
        invocation -> storeStatuses.get(invocation.getArguments()[0]));

    AtomicReference<VerifiedCaller> activeCaller = new AtomicReference<>();
    InternalCallAuthorizer authorizer = allowedTiers -> activeCaller.get();

    AtomicLong nowMillis = new AtomicLong(1_000_000L);
    CConfiguration cConf = CConfiguration.create();
    cConf.setInt(Constants.Preview.MAX_ACTIVE_PREVIEWS_PER_POD, 1);
    cConf.setLong(Constants.Preview.RUNNER_LEASE_TIMEOUT_SECONDS, 900L);
    PreviewHttpHandlerInternal handler = new PreviewHttpHandlerInternal(
        previewManager, previewStore, authorizer, cConf, mutableClock(nowMillis));

    // Pod incarnation 1 (StatefulSet ordinal 0, K8s UID uid-1) claims its 1 active slot
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.PREVIEW_RUNNER, "preview-runner")
        .setPodId("cdap-preview-runner-0/uid-1").build());
    HttpResponder firstResponder = mock(HttpResponder.class);
    handler.poll(pollerRequest(0, "uid-1"), firstResponder);
    verify(firstResponder).sendString(Matchers.eq(HttpResponseStatus.OK),
        Matchers.contains("preview-1"));

    // Same pod incarnation polling again while preview-1 is RUNNING -> 429
    HttpResponder sameIncarnationResponder = mock(HttpResponder.class);
    handler.poll(pollerRequest(0, "uid-1"), sameIncarnationResponder);
    verify(sameIncarnationResponder).sendString(
        Matchers.eq(HttpResponseStatus.TOO_MANY_REQUESTS), Matchers.anyString());

    // Compromised pod incarnation 1 spoofing, omitting, or emptying instanceUid in JSON -> 403
    for (String badUid : new String[]{"uid-2", null, ""}) {
      try {
        handler.poll(pollerRequest(0, badUid), mock(HttpResponder.class));
        Assert.fail("Expected UnauthorizedException for invalid instanceUid: " + badUid);
      } catch (UnauthorizedException expected) {
        // expected
      }
    }

    // Compromised pod incarnation 1 spoofing a different StatefulSet ordinal -> 403
    try {
      handler.poll(pollerRequest(1, "uid-1"), mock(HttpResponder.class));
      Assert.fail("Expected UnauthorizedException for mismatched pod ordinal");
    } catch (UnauthorizedException expected) {
      // expected
    }

    // Pod is recreated by K8s after crash/OOM with same pod name but new verified UID uid-2:
    // immediately receives preview-2 without waiting for the 900s lease timeout.
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.PREVIEW_RUNNER, "preview-runner")
        .setPodId("cdap-preview-runner-0/uid-2").build());
    HttpResponder recreatedPodResponder = mock(HttpResponder.class);
    handler.poll(pollerRequest(0, "uid-2"), recreatedPodResponder);
    verify(recreatedPodResponder).sendString(Matchers.eq(HttpResponseStatus.OK),
        Matchers.contains("preview-2"));
  }

  @Test(expected = IllegalArgumentException.class)
  public void testNonPositiveMaxActivePerPodRejected() {
    CConfiguration cConf = CConfiguration.create();
    cConf.setInt(Constants.Preview.MAX_ACTIVE_PREVIEWS_PER_POD, 0);
    new PreviewHttpHandlerInternal(mock(PreviewManager.class), mock(PreviewStore.class),
        allowed -> new VerifiedCaller.Builder(CallerTrustTier.SYSTEM, "sys").build(), cConf);
  }
}
