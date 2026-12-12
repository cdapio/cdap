/*
 * Copyright © 2020 Cask Data, Inc.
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

import com.google.gson.Gson;
import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.cdap.cdap.api.common.Bytes;
import io.cdap.cdap.app.preview.PreviewManager;
import io.cdap.cdap.app.preview.PreviewRequest;
import io.cdap.cdap.app.preview.PreviewStatus;
import io.cdap.cdap.app.store.preview.PreviewStore;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.EndpointAuth;
import io.cdap.cdap.common.security.auth.InternalCallAuthorizer;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.internal.app.runtime.k8s.PreviewRequestPollerInfo;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpHandler;
import io.cdap.http.HttpResponder;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Internal {@link HttpHandler} for Preview system.
 */
@Singleton
@Path(Constants.Gateway.INTERNAL_API_VERSION_3 + "/previews")
public class PreviewHttpHandlerInternal extends AbstractHttpHandler {

  private static final Logger LOG = LoggerFactory.getLogger(PreviewHttpHandlerInternal.class);
  private static final Gson GSON = new Gson();
  private static final Set<CallerTrustTier> ALLOWED_TIERS =
      EnumSet.of(CallerTrustTier.SYSTEM, CallerTrustTier.PREVIEW_RUNNER);

  private final PreviewManager previewManager;
  private final PreviewStore previewStore;
  private final InternalCallAuthorizer internalCallAuthorizer;
  private final int maxActivePerPod;
  private final Map<String, PodSlotState> podSlots = new HashMap<>();

  /**
   * Constructs a {@link PreviewHttpHandlerInternal}.
   *
   * @param previewManager preview manager owning the preview queue
   * @param previewStore preview store used to check terminal status without triggering user RBAC
   * @param internalCallAuthorizer authorizer restricting callers to {@code SYSTEM} or
   *     {@code PREVIEW_RUNNER}
   * @param cConf cluster configuration
   */
  @Inject
  PreviewHttpHandlerInternal(PreviewManager previewManager,
      PreviewStore previewStore,
      InternalCallAuthorizer internalCallAuthorizer,
      CConfiguration cConf) {
    this.previewManager = Objects.requireNonNull(previewManager, "previewManager");
    this.previewStore = Objects.requireNonNull(previewStore, "previewStore");
    this.internalCallAuthorizer = Objects.requireNonNull(internalCallAuthorizer,
        "internalCallAuthorizer");
    this.maxActivePerPod = Math.max(1,
        cConf.getInt(Constants.Preview.MAX_ACTIVE_PREVIEWS_PER_POD, 1));
  }

  /**
   * Polls the next queued preview request for a verified {@code PREVIEW_RUNNER} or {@code SYSTEM}
   * caller, enforcing a per-pod active preview concurrency cap for {@code PREVIEW_RUNNER} callers.
   */
  @POST
  @Path("/requests/pull")
  @EndpointAuth(tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.PREVIEW_RUNNER})
  public void poll(FullHttpRequest request, HttpResponder responder) throws Exception {
    VerifiedCaller caller = internalCallAuthorizer.requireTier(ALLOWED_TIERS);
    byte[] pollerInfo = Bytes.toBytes(request.content().nioBuffer());

    if (caller.getTrustTier() == CallerTrustTier.PREVIEW_RUNNER) {
      String podId = caller.getPodId().orElse(null);
      if (podId == null || podId.isEmpty()) {
        throw new UnauthorizedException("Forbidden");
      }
      if (!tryReservePodSlot(podId)) {
        LOG.debug("Preview runner pod {} reached active preview cap ({})", podId, maxActivePerPod);
        responder.sendString(HttpResponseStatus.TOO_MANY_REQUESTS,
            "Active preview limit reached for pod");
        return;
      }
      PreviewRequest previewRequest = null;
      try {
        previewRequest = previewManager.poll(pollerInfo).orElse(null);
      } finally {
        releasePodSlot(podId, previewRequest == null ? null : previewRequest.getProgram().getParent());
      }
      sendPreviewResponse(responder, pollerInfo, previewRequest);
      return;
    }

    PreviewRequest previewRequest = previewManager.poll(pollerInfo).orElse(null);
    sendPreviewResponse(responder, pollerInfo, previewRequest);
  }

  /**
   * Sends the polled {@link PreviewRequest} or an empty {@code 200 OK} if the queue is empty.
   */
  private void sendPreviewResponse(HttpResponder responder, byte[] pollerInfo,
      PreviewRequest previewRequest) {
    if (previewRequest != null) {
      if (LOG.isDebugEnabled()) {
        LOG.debug("Send preview request {} to poller {}", previewRequest.getProgram(),
            GSON.fromJson(Bytes.toString(pollerInfo), PreviewRequestPollerInfo.class));
      }
      responder.sendString(HttpResponseStatus.OK, GSON.toJson(previewRequest));
    } else {
      responder.sendStatus(HttpResponseStatus.OK);
    }
  }

  /**
   * Prunes completed preview runs for {@code podId} and atomically reserves a poll slot if the pod
   * has fewer than {@link #maxActivePerPod} active or in-flight previews.
   */
  private boolean tryReservePodSlot(String podId) {
    Set<ApplicationId> candidatesToCheck;
    synchronized (podSlots) {
      PodSlotState state = podSlots.computeIfAbsent(podId, k -> new PodSlotState());
      if (state.activePreviews.size() + state.inFlightPolls < maxActivePerPod) {
        state.inFlightPolls++;
        return true;
      }
      candidatesToCheck = new HashSet<>(state.activePreviews);
    }

    // Check status outside the lock so I/O cannot stall other preview pods.
    Set<ApplicationId> completed = new HashSet<>();
    for (ApplicationId appId : candidatesToCheck) {
      if (isFinished(appId)) {
        completed.add(appId);
      }
    }

    synchronized (podSlots) {
      PodSlotState state = podSlots.computeIfAbsent(podId, k -> new PodSlotState());
      state.activePreviews.removeAll(completed);
      if (state.activePreviews.size() + state.inFlightPolls >= maxActivePerPod) {
        return false;
      }
      state.inFlightPolls++;
      return true;
    }
  }

  /**
   * Releases an in-flight poll reservation for {@code podId} and records the newly leased preview run
   * if one was dequeued.
   */
  private void releasePodSlot(String podId, ApplicationId leasedPreviewAppId) {
    synchronized (podSlots) {
      PodSlotState state = podSlots.get(podId);
      if (state == null) {
        return;
      }
      if (state.inFlightPolls > 0) {
        state.inFlightPolls--;
      }
      if (leasedPreviewAppId != null) {
        state.activePreviews.add(leasedPreviewAppId);
      } else if (state.inFlightPolls == 0 && state.activePreviews.isEmpty()) {
        podSlots.remove(podId);
      }
    }
  }

  /**
   * Returns {@code true} if the tracked preview run has reached a terminal state or no longer
   * exists in {@link PreviewStore}.
   */
  private boolean isFinished(ApplicationId appId) {
    PreviewStatus status = previewStore.getPreviewStatus(appId);
    return status == null || status.getStatus() == null || status.getStatus().isEndState();
  }

  /**
   * Tracks active previews and in-flight poll calls for a single {@code PREVIEW_RUNNER} pod.
   */
  private static final class PodSlotState {
    private final Set<ApplicationId> activePreviews = new HashSet<>();
    private int inFlightPolls;
  }
}
