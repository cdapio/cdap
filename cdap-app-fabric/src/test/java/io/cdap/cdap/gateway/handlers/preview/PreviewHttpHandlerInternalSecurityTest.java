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
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.cdap.cdap.app.preview.PreviewManager;
import io.cdap.cdap.app.preview.PreviewRequest;
import io.cdap.cdap.app.preview.PreviewStatus;
import io.cdap.cdap.app.store.preview.PreviewStore;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.InternalCallAuthorizer;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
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
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Matchers;

/**
 * Security unit tests for {@link PreviewHttpHandlerInternal} covering caller trust-tier
 * enforcement, per-pod active preview concurrency limits, and {@link PreviewStore}-backed slot
 * reclamation without invoking user RBAC on {@link PreviewManager#getStatus}.
 */
public class PreviewHttpHandlerInternalSecurityTest {

  @Test
  public void testPreviewPollEnforcesTierConcurrencyCapAndReclaimsFinishedSlotViaPreviewStore()
      throws Exception {
    PreviewManager previewManager = mock(PreviewManager.class);
    ProgramId previewProgram1 = new NamespaceId("ns1").app("preview-1").workflow("wf");
    ProgramId previewProgram2 = new NamespaceId("ns1").app("preview-2").workflow("wf");
    PreviewRequest previewRequest1 = new PreviewRequest(previewProgram1, null, null);
    PreviewRequest previewRequest2 = new PreviewRequest(previewProgram2, null, null);
    when(previewManager.poll(any()))
        .thenReturn(Optional.of(previewRequest1))
        .thenReturn(Optional.of(previewRequest2));

    // Simulate real DefaultPreviewManager.getStatus rejecting PREVIEW_RUNNER callers with 403!
    when(previewManager.getStatus(any())).thenThrow(new UnauthorizedException("Forbidden"));

    Map<ApplicationId, PreviewStatus> storeStatuses = new ConcurrentHashMap<>();
    storeStatuses.put(previewProgram1.getParent(),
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

    CConfiguration cConf = CConfiguration.create();
    cConf.setInt(Constants.Preview.MAX_ACTIVE_PREVIEWS_PER_POD, 1);
    PreviewHttpHandlerInternal handler = new PreviewHttpHandlerInternal(
        previewManager, previewStore, authorizer, cConf);

    // Non-PREVIEW_RUNNER / non-SYSTEM tiers rejected
    for (CallerTrustTier denied : new CallerTrustTier[]{
        CallerTrustTier.EXTERNAL_USER,
        CallerTrustTier.TASK_WORKER,
        CallerTrustTier.RUNTIME,
        CallerTrustTier.TASK_DELEGATION}) {
      activeCaller.set(new VerifiedCaller.Builder(denied, "caller").build());
      FullHttpRequest req = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST,
          "/v3Internal/previews/requests/pull", Unpooled.EMPTY_BUFFER);
      try {
        handler.poll(req, mock(HttpResponder.class));
        Assert.fail("Expected UnauthorizedException for tier " + denied);
      } catch (UnauthorizedException expected) {
        // expected
      }
    }

    // PREVIEW_RUNNER pod-1 first poll succeeds and claims its 1 active slot
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.PREVIEW_RUNNER, "preview-runner")
        .setPodId("preview-pod-1").build());
    HttpResponder firstResponder = mock(HttpResponder.class);
    handler.poll(new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST,
        "/v3Internal/previews/requests/pull", Unpooled.EMPTY_BUFFER), firstResponder);
    verify(firstResponder).sendString(Matchers.eq(HttpResponseStatus.OK),
        Matchers.anyString());

    // Second concurrent poll from same pod-1 while preview-1 is still RUNNING -> 429
    HttpResponder secondResponder = mock(HttpResponder.class);
    handler.poll(new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST,
        "/v3Internal/previews/requests/pull", Unpooled.EMPTY_BUFFER), secondResponder);
    verify(secondResponder).sendString(
        Matchers.eq(HttpResponseStatus.TOO_MANY_REQUESTS),
        Matchers.anyString());

    // Different pod-2 still gets its own slot -> 200
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.PREVIEW_RUNNER, "preview-runner")
        .setPodId("preview-pod-2").build());
    HttpResponder pod2Responder = mock(HttpResponder.class);
    handler.poll(new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST,
        "/v3Internal/previews/requests/pull", Unpooled.EMPTY_BUFFER), pod2Responder);
    verify(pod2Responder).sendString(Matchers.eq(HttpResponseStatus.OK),
        Matchers.anyString());

    // Once preview-1 reaches COMPLETED in PreviewStore, pod-1 reclaims its slot and succeeds (200)
    // WITHOUT hitting PreviewManager.getStatus (which throws UnauthorizedException for PREVIEW_RUNNER).
    storeStatuses.put(previewProgram1.getParent(),
        new PreviewStatus(PreviewStatus.Status.COMPLETED, 0L, null, 0L, null));
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.PREVIEW_RUNNER, "preview-runner")
        .setPodId("preview-pod-1").build());
    HttpResponder reclaimedResponder = mock(HttpResponder.class);
    handler.poll(new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST,
        "/v3Internal/previews/requests/pull", Unpooled.EMPTY_BUFFER), reclaimedResponder);
    verify(reclaimedResponder).sendString(Matchers.eq(HttpResponseStatus.OK),
        Matchers.anyString());
  }
}
