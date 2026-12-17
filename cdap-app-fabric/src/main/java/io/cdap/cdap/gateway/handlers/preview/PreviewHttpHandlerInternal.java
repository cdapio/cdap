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
import com.google.gson.JsonSyntaxException;
import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.cdap.cdap.api.common.Bytes;
import io.cdap.cdap.app.preview.PreviewManager;
import io.cdap.cdap.app.preview.PreviewRequest;
import io.cdap.cdap.app.preview.PreviewStatus;
import io.cdap.cdap.app.store.preview.PreviewStore;
import io.cdap.cdap.common.BadRequestException;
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
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Internal {@link HttpHandler} for Preview system.
 *
 * <p>Enforces per-pod active preview concurrency limits in memory per service instance for
 * {@link CallerTrustTier#PREVIEW_RUNNER} callers, binds poller instance IDs against the verified
 * pod identity, and reclaims slots both when {@link PreviewStore} records a terminal state and
 * when a pod lease exceeds {@link Constants.Preview#RUNNER_LEASE_TIMEOUT_SECONDS} (preventing
 * permanent slot leaks after crashed or evicted runner pods).
 */
@Singleton
@Path(Constants.Gateway.INTERNAL_API_VERSION_3 + "/previews")
public class PreviewHttpHandlerInternal extends AbstractHttpHandler {

  private static final Logger LOG = LoggerFactory.getLogger(PreviewHttpHandlerInternal.class);
  private static final Gson GSON = new Gson();
  private static final long DEFAULT_LEASE_TIMEOUT_SECONDS = 900L;
  private static final Set<CallerTrustTier> ALLOWED_TIERS =
      EnumSet.of(CallerTrustTier.SYSTEM, CallerTrustTier.PREVIEW_RUNNER);

  private final PreviewManager previewManager;
  private final PreviewStore previewStore;
  private final InternalCallAuthorizer internalCallAuthorizer;
  private final int maxActivePerPod;
  private final long leaseTimeoutMillis;
  private final Clock clock;
  private final Map<String, PodSlotState> podSlots = new HashMap<>();
  private long lastExpiredPodSweepMillis;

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
    this(previewManager, previewStore, internalCallAuthorizer, cConf, Clock.systemUTC());
  }

  /**
   * Package-private constructor allowing deterministic clock injection in tests.
   */
  PreviewHttpHandlerInternal(PreviewManager previewManager,
      PreviewStore previewStore,
      InternalCallAuthorizer internalCallAuthorizer,
      CConfiguration cConf,
      Clock clock) {
    this.previewManager = Objects.requireNonNull(previewManager, "previewManager");
    this.previewStore = Objects.requireNonNull(previewStore, "previewStore");
    this.internalCallAuthorizer = Objects.requireNonNull(internalCallAuthorizer,
        "internalCallAuthorizer");
    Objects.requireNonNull(cConf, "cConf");
    this.clock = Objects.requireNonNull(clock, "clock");

    int defaultMaxActive = cConf.getInt(Constants.Preview.POLLER_COUNT, 1);
    int configuredMaxActive = cConf.getInt(
        Constants.Preview.MAX_ACTIVE_PREVIEWS_PER_POD, defaultMaxActive);
    if (configuredMaxActive <= 0) {
      throw new IllegalArgumentException(Constants.Preview.MAX_ACTIVE_PREVIEWS_PER_POD
          + " must be positive, got " + configuredMaxActive);
    }
    this.maxActivePerPod = configuredMaxActive;

    long configuredLeaseSeconds = cConf.getLong(
        Constants.Preview.RUNNER_LEASE_TIMEOUT_SECONDS, DEFAULT_LEASE_TIMEOUT_SECONDS);
    if (configuredLeaseSeconds <= 0L) {
      throw new IllegalArgumentException(Constants.Preview.RUNNER_LEASE_TIMEOUT_SECONDS
          + " must be positive, got " + configuredLeaseSeconds);
    }
    this.leaseTimeoutMillis = TimeUnit.SECONDS.toMillis(configuredLeaseSeconds);
  }

  /**
   * Polls the next queued preview request for a verified {@code PREVIEW_RUNNER} or {@code SYSTEM}
   * caller, validating and binding poller metadata before enforcing the per-pod active preview cap.
   */
  @POST
  @Path("/requests/pull")
  @EndpointAuth(tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.PREVIEW_RUNNER})
  public void poll(FullHttpRequest request, HttpResponder responder) throws Exception {
    VerifiedCaller caller = internalCallAuthorizer.requireTier(ALLOWED_TIERS);
    byte[] pollerInfoBytes = Bytes.toBytes(request.content().nioBuffer());

    if (caller.getTrustTier() == CallerTrustTier.PREVIEW_RUNNER) {
      String podId = caller.getPodId().orElse(null);
      if (podId == null || podId.isEmpty()) {
        throw new UnauthorizedException("Preview runner caller is missing verified pod identity");
      }
      PreviewRequestPollerInfo parsedPollerInfo = parseAndBindPollerInfo(podId, pollerInfoBytes);
      if (!tryReservePodSlot(podId)) {
        LOG.debug("Preview runner pod {} reached active preview cap ({})", podId, maxActivePerPod);
        responder.sendString(HttpResponseStatus.TOO_MANY_REQUESTS,
            "Active preview limit reached for pod");
        return;
      }
      PreviewRequest previewRequest = null;
      try {
        previewRequest = previewManager.poll(pollerInfoBytes).orElse(null);
      } finally {
        releasePodSlot(podId, previewRequest == null ? null : previewRequest.getProgram().getParent());
      }
      sendPreviewResponse(responder, parsedPollerInfo, previewRequest);
      return;
    }

    PreviewRequestPollerInfo parsedPollerInfo = pollerInfoBytes.length == 0
        ? null
        : parsePollerInfo(pollerInfoBytes);
    PreviewRequest previewRequest = previewManager.poll(pollerInfoBytes).orElse(null);
    sendPreviewResponse(responder, parsedPollerInfo, previewRequest);
  }

  /**
   * Validates and parses {@code pollerInfoBytes} before leasing a preview and verifies that the
   * declared runner {@code instanceId} matches the trailing StatefulSet ordinal of {@code podId}
   * when present, and that {@code instanceUid} matches the verified pod UID suffix when present
   * ({@code <podName>/<podUid>}).
   */
  private PreviewRequestPollerInfo parseAndBindPollerInfo(String podId, byte[] pollerInfoBytes)
      throws BadRequestException, UnauthorizedException {
    if (pollerInfoBytes.length == 0) {
      throw new BadRequestException("Preview poller info request body must not be empty");
    }
    PreviewRequestPollerInfo parsed = parsePollerInfo(pollerInfoBytes);
    if (parsed.getInstanceId() < 0) {
      throw new BadRequestException("Preview poller instanceId must be non-negative");
    }
    int slashIdx = podId.indexOf('/');
    String podName = slashIdx > 0 ? podId.substring(0, slashIdx) : podId;
    String verifiedPodUid = (slashIdx > 0 && slashIdx < podId.length() - 1)
        ? podId.substring(slashIdx + 1)
        : null;
    Integer podOrdinal = extractPodOrdinal(podName);
    if (podOrdinal != null && parsed.getInstanceId() != podOrdinal) {
      throw new UnauthorizedException(String.format(
          "Preview runner poller instanceId %d does not match verified pod '%s'",
          parsed.getInstanceId(), podId));
    }
    if (verifiedPodUid != null && !verifiedPodUid.equals(parsed.getInstanceUid())) {
      throw new UnauthorizedException(String.format(
          "Preview runner poller instanceUid '%s' does not match verified pod '%s'",
          parsed.getInstanceUid(), podId));
    }
    return parsed;
  }

  /**
   * Parses JSON-serialized {@link PreviewRequestPollerInfo} upfront so malformed payloads fail with
   * HTTP {@code 400} before any preview lease is acquired.
   */
  private PreviewRequestPollerInfo parsePollerInfo(byte[] pollerInfoBytes)
      throws BadRequestException {
    try {
      PreviewRequestPollerInfo parsed = GSON.fromJson(
          new String(pollerInfoBytes, StandardCharsets.UTF_8), PreviewRequestPollerInfo.class);
      if (parsed == null) {
        throw new BadRequestException("Malformed preview poller info payload");
      }
      return parsed;
    } catch (JsonSyntaxException e) {
      throw new BadRequestException("Malformed preview poller info payload", e);
    }
  }

  /**
   * Extracts the trailing non-negative ASCII StatefulSet ordinal from {@code podId} (e.g.,
   * {@code 0} from {@code "cdap-preview-runner-0"}), or {@code null} when {@code podId} is not a
   * StatefulSet pod name (for example, an ephemeral Deployment pod suffix).
   */
  @Nullable
  private Integer extractPodOrdinal(String podId) {
    int dashIdx = podId.lastIndexOf('-');
    if (dashIdx < 0 || dashIdx == podId.length() - 1) {
      return null;
    }
    String suffix = podId.substring(dashIdx + 1);
    for (int i = 0; i < suffix.length(); i++) {
      char c = suffix.charAt(i);
      if (c < '0' || c > '9') {
        return null;
      }
    }
    try {
      return Integer.parseInt(suffix);
    } catch (NumberFormatException e) {
      return null;
    }
  }

  /**
   * Sends the polled {@link PreviewRequest} or an empty {@code 200 OK} if the queue is empty.
   */
  private void sendPreviewResponse(HttpResponder responder,
      @Nullable PreviewRequestPollerInfo pollerInfo,
      @Nullable PreviewRequest previewRequest) {
    if (previewRequest != null) {
      LOG.debug("Send preview request {} to poller {}", previewRequest.getProgram(), pollerInfo);
      responder.sendString(HttpResponseStatus.OK, GSON.toJson(previewRequest));
    } else {
      responder.sendStatus(HttpResponseStatus.OK);
    }
  }

  /**
   * Prunes completed and lease-expired preview runs for {@code podId} and atomically reserves a
   * poll slot if the pod has fewer than {@link #maxActivePerPod} active or in-flight previews.
   */
  private boolean tryReservePodSlot(String podId) {
    long nowMillis = clock.millis();
    Map<ApplicationId, Long> candidatesToCheck;
    synchronized (podSlots) {
      sweepIdleExpiredPodsLocked(nowMillis);
      PodSlotState state = podSlots.computeIfAbsent(podId, k -> new PodSlotState());
      if (state.activePreviews.size() + state.inFlightPolls < maxActivePerPod) {
        state.inFlightPolls++;
        return true;
      }
      candidatesToCheck = new HashMap<>(state.activePreviews);
    }

    // Check PreviewStore status and lease TTL outside the lock so I/O cannot stall other pods.
    nowMillis = clock.millis();
    Set<ApplicationId> reclaimable = new HashSet<>();
    for (Map.Entry<ApplicationId, Long> entry : candidatesToCheck.entrySet()) {
      boolean expired = (nowMillis - entry.getValue()) >= leaseTimeoutMillis;
      if (expired || isFinished(entry.getKey())) {
        if (expired) {
          LOG.debug("Reclaiming expired preview lease {} for pod {} after {} ms",
              entry.getKey(), podId, nowMillis - entry.getValue());
        }
        reclaimable.add(entry.getKey());
      }
    }

    synchronized (podSlots) {
      PodSlotState state = podSlots.computeIfAbsent(podId, k -> new PodSlotState());
      for (ApplicationId appId : reclaimable) {
        state.activePreviews.remove(appId);
      }
      if (state.activePreviews.size() + state.inFlightPolls >= maxActivePerPod) {
        return false;
      }
      state.inFlightPolls++;
      return true;
    }
  }

  /**
   * Releases an in-flight poll reservation for {@code podId} and records the newly leased preview run
   * timestamp if one was dequeued.
   */
  private void releasePodSlot(String podId, @Nullable ApplicationId leasedPreviewAppId) {
    synchronized (podSlots) {
      PodSlotState state = podSlots.get(podId);
      if (state == null) {
        return;
      }
      if (state.inFlightPolls > 0) {
        state.inFlightPolls--;
      }
      if (leasedPreviewAppId != null) {
        state.activePreviews.put(leasedPreviewAppId, clock.millis());
      } else if (state.inFlightPolls == 0 && state.activePreviews.isEmpty()) {
        podSlots.remove(podId);
      }
    }
  }

  /**
   * Periodically evicts abandoned pod entries whose leases have all expired and that have no
   * in-flight polls so ephemeral pod names do not accumulate indefinitely in memory.
   */
  private void sweepIdleExpiredPodsLocked(long nowMillis) {
    if (lastExpiredPodSweepMillis != 0L
        && (nowMillis - lastExpiredPodSweepMillis) < leaseTimeoutMillis) {
      return;
    }
    lastExpiredPodSweepMillis = nowMillis;
    Iterator<Map.Entry<String, PodSlotState>> iterator = podSlots.entrySet().iterator();
    while (iterator.hasNext()) {
      PodSlotState state = iterator.next().getValue();
      if (state.inFlightPolls > 0) {
        continue;
      }
      state.activePreviews.entrySet()
          .removeIf(entry -> (nowMillis - entry.getValue()) >= leaseTimeoutMillis);
      if (state.activePreviews.isEmpty()) {
        iterator.remove();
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
   * Tracks active preview lease timestamps and in-flight poll calls for a single
   * {@code PREVIEW_RUNNER} pod.
   */
  private static final class PodSlotState {
    private final Map<ApplicationId, Long> activePreviews = new HashMap<>();
    private int inFlightPolls;
  }
}
