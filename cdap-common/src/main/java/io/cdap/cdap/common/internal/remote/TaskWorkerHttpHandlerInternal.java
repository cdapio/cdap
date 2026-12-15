/*
 * Copyright © 2021-2023 Cask Data, Inc.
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

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.inject.Singleton;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.api.service.worker.RunnableTaskContext;
import io.cdap.cdap.api.service.worker.RunnableTaskRequest;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.ForbiddenException;
import io.cdap.cdap.common.NotFoundException;
import io.cdap.cdap.common.NotImplementedException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.Constants.TaskWorker;
import io.cdap.cdap.common.security.auth.EndpointAuth;
import io.cdap.cdap.common.security.auth.WorkerRoleTokenSupplier;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.common.utils.GcpMetadataTaskContextUtil;
import io.cdap.cdap.proto.BasicThrowable;
import io.cdap.cdap.proto.codec.BasicThrowableCodec;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpRequests;
import io.cdap.common.http.HttpResponse;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.BodyProducer;
import io.cdap.http.HandlerContext;
import io.cdap.http.HttpHandler;
import io.cdap.http.HttpResponder;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.EmptyHttpHeaders;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpHeaders;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import javax.annotation.Nullable;
import javax.ws.rs.GET;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import javax.ws.rs.core.MediaType;
import org.apache.twill.common.Threads;
import org.apache.twill.discovery.DiscoveryService;
import org.apache.twill.discovery.DiscoveryServiceClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Internal {@link HttpHandler} for Task worker.
 */
@Singleton
@Path(Constants.Gateway.INTERNAL_API_VERSION_3 + "/worker")
public class TaskWorkerHttpHandlerInternal extends AbstractHttpHandler {

  /**
   * Fraction of duration which will be used for calculating a range.
   */
  private static final double DURATION_FRACTION = 0.1;
  private static final Logger LOG = LoggerFactory.getLogger(
      TaskWorkerHttpHandlerInternal.class);
  private static final Gson GSON = new GsonBuilder().registerTypeAdapter(
      BasicThrowable.class, new BasicThrowableCodec()).create();

  private final RunnableTaskLauncher runnableTaskLauncher;
  private final BiConsumer<Boolean, TaskDetails> taskCompletionConsumer;
  private final Consumer<String> stopper;

  /**
   * Holds the total number of requests that have been executed by this handler
   * that should count toward max allowed.
   */
  private final AtomicInteger runningRequestCount = new AtomicInteger(0);
  private final AtomicInteger requestProcessedCount = new AtomicInteger(0);

  private final String metadataServiceEndpoint;
  private final MetricsCollectionService metricsCollectionService;
  private final CConfiguration cConf;
  private final ClientValidator clientValidator;

  /**
   * If true, worker will restart once an operation finish its execution.
   */
  private final AtomicBoolean mustRestart = new AtomicBoolean(false);
  /**
   * Set once a completing or rejected request has called the stopper, so those paths stop the worker
   * at most once.
   */
  private final AtomicBoolean stopTriggered = new AtomicBoolean(false);
  private final int concurrentRequestLimit;
  private final boolean userCodeIsolationEnabled;
  private final int killAfterRequestCount;

  /** Owns the namespace lease and credential when sticky leasing is enabled; null otherwise. */
  @Nullable
  private final LeaseManager leaseManager;

  /**
   * Runs post-response cleanup (metrics, lease release, sidecar clear, and deferred restart) off
   * the Netty I/O event loop so sidecar HTTP I/O never stalls {@code /ping} or other channels.
   */
  private final ExecutorService taskCompletionExecutor = Executors.newSingleThreadExecutor(
      Threads.createDaemonThreadFactory("task-worker-completion"));

  /**
   * Constructs the {@link TaskWorkerHttpHandlerInternal}.
   *
   * @param clientValidator returns {@link HttpResponseStatus#OK} if a task request may run,
   *     {@link HttpResponseStatus#SERVICE_UNAVAILABLE} to respond with 503, or any other status
   *     to respond with 403
   */
  public TaskWorkerHttpHandlerInternal(CConfiguration cConf,
      DiscoveryService discoveryService,
      DiscoveryServiceClient discoveryServiceClient, Consumer<String> stopper,
      MetricsCollectionService metricsCollectionService,
      ClientValidator clientValidator) {
    this(cConf, discoveryService, discoveryServiceClient, stopper, metricsCollectionService,
        clientValidator, null);
  }

  /**
   * Constructs the {@link TaskWorkerHttpHandlerInternal} sharing the pod's singleton
   * {@link WorkerRoleTokenSupplier}.
   *
   * @param cConf cluster configuration
   * @param discoveryService discovery service
   * @param discoveryServiceClient discovery service client
   * @param stopper shutdown callback
   * @param metricsCollectionService metrics collection service
   * @param clientValidator validator verifying caller client tokens before admitting tasks
   * @param workerRoleTokenSupplier optional singleton worker role token supplier
   */
  public TaskWorkerHttpHandlerInternal(CConfiguration cConf,
      DiscoveryService discoveryService,
      DiscoveryServiceClient discoveryServiceClient, Consumer<String> stopper,
      MetricsCollectionService metricsCollectionService,
      ClientValidator clientValidator,
      @Nullable WorkerRoleTokenSupplier workerRoleTokenSupplier) {
    this(cConf,
        new RunnableTaskLauncher(cConf, discoveryService, discoveryServiceClient,
            metricsCollectionService, workerRoleTokenSupplier),
        stopper, metricsCollectionService, clientValidator);
  }

  /**
   * Constructs the {@link TaskWorkerHttpHandlerInternal} with a custom
   * {@link RunnableTaskLauncher}.
   */
  public TaskWorkerHttpHandlerInternal(CConfiguration cConf,
      RunnableTaskLauncher runnableTaskLauncher, Consumer<String> stopper,
      MetricsCollectionService metricsCollectionService,
      ClientValidator clientValidator) {
    this.cConf = cConf;
    this.clientValidator = clientValidator;
    this.killAfterRequestCount = cConf.getInt(
        Constants.TaskWorker.CONTAINER_KILL_AFTER_REQUEST_COUNT, 0);
    this.runnableTaskLauncher = runnableTaskLauncher;
    this.stopper = stopper;
    this.metricsCollectionService = metricsCollectionService;
    this.metadataServiceEndpoint = cConf.get(
        Constants.TaskWorker.METADATA_SERVICE_END_POINT);
    this.userCodeIsolationEnabled = cConf.getBoolean(TaskWorker.USER_CODE_ISOLATION_ENABLED);
    boolean stickyLeaseEnabled = TaskWorkerManagerUtil.isLeaseEnabled(cConf);

    // Without sticky leasing, isolation runs one task at a time because nothing coordinates the
    // shared credential. With sticky leasing, the lease does, so the configured limit applies.
    if (userCodeIsolationEnabled && !stickyLeaseEnabled) {
      this.concurrentRequestLimit = 1;
    } else {
      this.concurrentRequestLimit = cConf.getInt(TaskWorker.REQUEST_LIMIT);
    }

    this.leaseManager = stickyLeaseEnabled
        ? new LeaseManager(concurrentRequestLimit,
            new SidecarCredentialContext(cConf, mustRestart), mustRestart::get)
        : null;

    // Restart the service to clean up and re-claim resources after user code
    // execution.
    this.taskCompletionConsumer = (succeeded, taskDetails) -> {
      final String className = taskDetails.getClassName();
      try {
        taskDetails.emitMetrics(succeeded);

        if (leaseManager != null) {
          // Release the lease before this task gives up its slot. While the slot is held,
          // runningRequestCount stays above zero, so no other thread can stop the worker until the
          // credential clear has finished.
          String namespace = getTaskNamespace(taskDetails.getRequest());
          if (namespace != null) {
            leaseManager.releaseTask(new NamespaceId(namespace));
          }
        }
      } finally {
        runningRequestCount.decrementAndGet();
      }

      stopIfRestartPendingAndIdle(className);
    };

    enablePeriodicRestart(cConf, stopper);
  }

  /**
   * If there is no ongoing request, task worker gets restarted after a random
   * duration is selected from the following range. Otherwise, task worker can
   * only get restarted once the ongoing request finishes. range = [Duration -
   * DURATION_FRACTION * Duration, Duration + DURATION_FRACTION * Duration]
   * Reason: by randomizing the duration, it is guaranteed that workers do not get
   * restarted at the same time.
   */
  private void enablePeriodicRestart(CConfiguration cConf,
      Consumer<String> stopper) {
    int duration = cConf.getInt(
        Constants.TaskWorker.CONTAINER_KILL_AFTER_DURATION_SECOND, 0);
    int lowerBound = (int) (duration - duration * DURATION_FRACTION);
    int upperBound = (int) (duration + duration * DURATION_FRACTION);

    if (duration <= 0) {
      return;
    }
    int waitTime = (new Random()).nextInt(upperBound - lowerBound) + lowerBound;
    int finalTaskDeadlineSeconds = calculateFinalTaskDeadlineSeconds(duration);

    ScheduledExecutorService executorService = Executors.newSingleThreadScheduledExecutor(
    Threads.createDaemonThreadFactory("task-worker-restart"));

    executorService.scheduleWithFixedDelay(() -> {
      // we restart once all ongoing requests finish, i.e. runningRequestCount is 0.
      mustRestart.set(true);
      LOG.debug(
          "Task worker service is about to restart in {} seconds, no new tasks will be accepted.",
          finalTaskDeadlineSeconds);
      if (runningRequestCount.get() == 0) {
        stopAndShutdown(executorService, stopper);
      }
      try {
        Thread.sleep(TimeUnit.SECONDS.toMillis(finalTaskDeadlineSeconds));
      } catch (InterruptedException e) {
        LOG.warn(
            "Interrupted while waiting for task completion. Stopping immediately",
            e);
      }
      stopAndShutdown(executorService, stopper);
    }, waitTime, finalTaskDeadlineSeconds, TimeUnit.SECONDS);
  }

  private void stopAndShutdown(ScheduledExecutorService executorService, Consumer<String> stopper) {
    stopper.accept("");
    executorService.shutdown();
    System.exit(0);
  }

  /**
   * Run a new {@link io.cdap.cdap.api.service.worker.RunnableTask}.
   *
   * @param request   Information about the task to run
   * @param responder Responder to send back a http response.
   */
  @POST
  @Path("/run")
  @EndpointAuth(
      workerExternal = {WorkerScope.TASK_WORKER},
      workerDelegation = {WorkerScope.TASK_WORKER})
  public void run(FullHttpRequest request, HttpResponder responder) {
    if (!validateClient(request, responder,
        "Only CDAP system services can run tasks on task workers")) {
      return;
    }
    if (leaseManager == null) {
      runUnleased(request, responder);
      return;
    }
    runLeased(request, responder);
  }

  /**
   * Runs a task on a worker without a sticky lease (when RBAC or the task worker manager feature flag
   * is off).
   */
  private void runUnleased(FullHttpRequest request, HttpResponder responder) {
    if (mustRestart.get()) {
      responder.sendStatus(HttpResponseStatus.TOO_MANY_REQUESTS);
      return;
    }
    int inFlight = runningRequestCount.incrementAndGet();
    if (mustRestart.get() || inFlight > concurrentRequestLimit) {
      rejectAndReleaseSlot(responder);
      return;
    }

    long startTime = System.currentTimeMillis();
    String taskId = request.headers().get(Constants.Security.Headers.TASK_ID);
    RunnableTaskRequest runnableTaskRequest;
    RunnableTaskContext runnableTaskContext;
    NamespaceId namespaceId;

    // Reading the request runs no user code, so a failure only needs to release the slot.
    try {
      runnableTaskRequest = GSON.fromJson(
          request.content().toString(StandardCharsets.UTF_8),
          RunnableTaskRequest.class);
      if (runnableTaskRequest == null) {
        throw new IllegalArgumentException("Missing RunnableTaskRequest payload");
      }
      runnableTaskContext = new RunnableTaskContext(runnableTaskRequest);
      namespaceId = new NamespaceId(getTaskNamespace(runnableTaskRequest));
      validateHeaderNamespaceMatchesBody(request, namespaceId);
    } catch (ForbiddenException ex) {
      LOG.debug("Rejected task {} due to namespace header/body mismatch: {}",
          taskId, ex.getMessage());
      failTask(responder, HttpResponseStatus.FORBIDDEN, ex, startTime, null, false);
      return;
    } catch (Exception ex) {
      LOG.error("Failed to parse task request (taskId={})", taskId, ex);
      failTask(responder, HttpResponseStatus.INTERNAL_SERVER_ERROR, ex, startTime, null, false);
      return;
    }

    try {
      launchAndRespond(request, responder, startTime, runnableTaskRequest, runnableTaskContext,
          () -> GcpMetadataTaskContextUtil.setGcpMetadataTaskContext(namespaceId, cConf, taskId));
    } finally {
      clearCredentialAfterUnleasedTask(namespaceId, taskId);
    }
  }

  /**
   * Runs a task on a worker leased to one namespace at a time. The lease manager provisions the
   * namespace's credential on admission and clears it when the last task releases the lease.
   */
  private void runLeased(FullHttpRequest request, HttpResponder responder) {
    if (mustRestart.get()) {
      // A TERMINATING status tells the manager to back off this worker instead of retrying it.
      responder.sendStatus(HttpResponseStatus.TOO_MANY_REQUESTS,
          withStatus(new DefaultHttpHeaders(), TaskWorkerState.TERMINATING));
      return;
    }
    int inFlight = runningRequestCount.incrementAndGet();
    if (mustRestart.get() || inFlight > concurrentRequestLimit) {
      rejectAndReleaseSlot(responder);
      return;
    }

    long startTime = System.currentTimeMillis();
    String taskId = request.headers().get(Constants.Security.Headers.TASK_ID);
    RunnableTaskRequest runnableTaskRequest;
    RunnableTaskContext runnableTaskContext;
    LeaseManager.AdmissionStatus status;

    // Admission: nothing here runs user code, so a failure only needs to release the slot.
    try {
      runnableTaskRequest = GSON.fromJson(
          request.content().toString(StandardCharsets.UTF_8),
          RunnableTaskRequest.class);
      if (runnableTaskRequest == null) {
        throw new IllegalArgumentException("Missing RunnableTaskRequest payload");
      }
      runnableTaskContext = new RunnableTaskContext(runnableTaskRequest);
      NamespaceId namespaceId = new NamespaceId(getTaskNamespace(runnableTaskRequest));
      validateHeaderNamespaceMatchesBody(request, namespaceId);
      // LeaseManager checks mustRestart atomically inside its short monitor before
      // transitioning to INITIALIZING/ACTIVE, while running sidecar HTTP I/O outside the lock.
      status = leaseManager.admitTask(namespaceId, taskId);
    } catch (ForbiddenException ex) {
      LOG.debug("Rejected leased task {} due to namespace header/body mismatch: {}",
          taskId, ex.getMessage());
      failTask(responder, HttpResponseStatus.FORBIDDEN, ex, startTime, null, false);
      return;
    } catch (Exception ex) {
      LOG.error("Failed to admit task (taskId={})", taskId, ex);
      // A null request tells the completion consumer there is no lease to release.
      failTask(responder, HttpResponseStatus.INTERNAL_SERVER_ERROR, ex, startTime, null, false);
      return;
    }

    if (status != LeaseManager.AdmissionStatus.SUCCESS) {
      // Report the lease holder (or a terminating status) so the manager can route away from this
      // worker.
      rejectAndReleaseSlot(responder);
      return;
    }

    launchAndRespond(request, responder, startTime, runnableTaskRequest, runnableTaskContext, null);
  }

  /**
   * Verifies that the authenticated {@code X-CDAP-Namespace} header matches the namespace declared
   * in the JSON {@link RunnableTaskRequest} body so an attacker cannot desynchronize dispatch
   * admission or lease routing from the executed task payload.
   */
  private void validateHeaderNamespaceMatchesBody(FullHttpRequest request,
      NamespaceId bodyNamespace) throws ForbiddenException {
    List<String> headerValues =
        request.headers().getAll(Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE);
    boolean internalAuthEnabled = cConf.getBoolean(Constants.Security.INTERNAL_AUTH_ENABLED);
    if (headerValues.isEmpty()) {
      if (internalAuthEnabled) {
        throw new ForbiddenException(
            "Missing required " + Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE + " header");
      }
      return;
    }
    if (headerValues.size() != 1) {
      throw new ForbiddenException(
          "Duplicate " + Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE + " header");
    }
    String headerNamespace = headerValues.get(0);
    if (headerNamespace == null || !headerNamespace.equals(bodyNamespace.getNamespace())) {
      throw new ForbiddenException(
          "Header " + Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE
              + " does not match task request namespace");
    }
  }

  @FunctionalInterface
  private interface PreLaunchStep {
    void run() throws IOException;
  }

  /**
   * Launches an admitted task and sends the response. Exactly one path calls
   * {@link #taskCompletionConsumer}, releasing the slot (and any lease) once the response finishes.
   */
  private void launchAndRespond(FullHttpRequest request, HttpResponder responder, long startTime,
      RunnableTaskRequest runnableTaskRequest, RunnableTaskContext runnableTaskContext,
      @Nullable PreLaunchStep preLaunchStep) {
    try {
      if (preLaunchStep != null) {
        preLaunchStep.run();
      }
      runnableTaskLauncher.launchRunnableTask(runnableTaskContext);
      TaskDetails taskDetails = newTaskDetails(startTime,
          runnableTaskContext.isTerminateOnComplete(), runnableTaskRequest);
      // Only a leased worker's completion can call the sidecar, so only it leaves Netty's thread.
      BiConsumer<Boolean, TaskDetails> completionCallback = leaseManager != null
          ? this::completeOffEventLoop : taskCompletionConsumer;
      responder.sendContent(HttpResponseStatus.OK,
          new RunnableTaskBodyProducer(runnableTaskContext, completionCallback, taskDetails),
          withStatus(new DefaultHttpHeaders().add(javax.ws.rs.core.HttpHeaders.CONTENT_TYPE,
              MediaType.APPLICATION_OCTET_STREAM), currentState()));
    } catch (ClassNotFoundException | ClassCastException ex) {
      // Since the user class is not even loaded, no user code ran, hence it's ok to not terminate
      // the runner.
      failTask(responder, HttpResponseStatus.BAD_REQUEST, ex, startTime, runnableTaskRequest,
          false);
    } catch (BadRequestException | NotFoundException ex) {
      // Potentially ran user code, hence terminate the runner.
      failTask(responder, HttpResponseStatus.BAD_REQUEST, ex, startTime, runnableTaskRequest, true);
    } catch (UnsupportedOperationException ex) {
      // Potentially ran user code, hence terminate the runner.
      failTask(responder, HttpResponseStatus.NOT_IMPLEMENTED,
          new NotImplementedException(ex.getMessage()), startTime, runnableTaskRequest, true);
    } catch (Exception ex) {
      LOG.error("Failed to run task class {} (taskId={})",
          runnableTaskRequest.getClassName(),
          request.headers().get(Constants.Security.Headers.TASK_ID), ex);
      // Potentially ran user code, hence terminate the runner.
      failTask(responder, HttpResponseStatus.INTERNAL_SERVER_ERROR, ex, startTime,
          runnableTaskRequest, true);
    } catch (Throwable t) {
      // An Error (e.g. NoClassDefFoundError): release the slot and any lease, then rethrow. A
      // failure while releasing is attached to the Error so it doesn't replace it.
      try {
        taskCompletionConsumer.accept(false, newTaskDetails(startTime, true, runnableTaskRequest));
      } catch (Throwable releaseFailure) {
        t.addSuppressed(releaseFailure);
      }
      throw t;
    }
  }

  /**
   * Runs {@link #taskCompletionConsumer} on {@link #taskCompletionExecutor}. Netty reports the end
   * of a response on its I/O thread, and releasing a lease may call the sidecar, which must not
   * block that thread.
   */
  private void completeOffEventLoop(boolean succeeded, TaskDetails taskDetails) {
    try {
      taskCompletionExecutor.execute(() -> taskCompletionConsumer.accept(succeeded, taskDetails));
    } catch (RejectedExecutionException e) {
      // The handler is shutting down; run inline so the lease and slot are still released.
      taskCompletionConsumer.accept(succeeded, taskDetails);
    }
  }

  private TaskDetails newTaskDetails(long startTime, boolean terminateOnComplete,
      @Nullable RunnableTaskRequest request) {
    int processedCount = requestProcessedCount.incrementAndGet();
    TaskDetails taskDetails = new TaskDetails(metricsCollectionService, startTime,
        terminateOnComplete, request);
    if (reachesKillCount(taskDetails, processedCount)) {
      mustRestart.set(true);
    }
    return taskDetails;
  }

  /**
   * Reports a failed task and releases its slot and lease, even if the response can't be sent.
   *
   * @param terminateOnComplete whether user code may have run
   * @param request the originating request, or null if it couldn't be read
   */
  private void failTask(HttpResponder responder, HttpResponseStatus status, Exception ex,
      long startTime, @Nullable RunnableTaskRequest request, boolean terminateOnComplete) {
    TaskDetails taskDetails = newTaskDetails(startTime, terminateOnComplete, request);
    try {
      responder.sendString(status, exceptionToJson(ex), withStatus(
          new DefaultHttpHeaders().set(javax.ws.rs.core.HttpHeaders.CONTENT_TYPE, "application/json"),
          currentState()));
    } finally {
      taskCompletionConsumer.accept(false, taskDetails);
    }
  }

  /**
   * Clears the namespace credential after a task on a worker without a sticky lease. If the clear
   * fails, the worker is restarted so the credential does not outlive the namespace that provisioned
   * it.
   */
  private void clearCredentialAfterUnleasedTask(NamespaceId namespaceId, @Nullable String taskId) {
    try {
      GcpMetadataTaskContextUtil.clearGcpMetadataTaskContext(cConf, taskId);
    } catch (IOException e) {
      // The task's completion releases its slot, possibly later; failing here must not release it
      // again.
      LOG.error("Failed to clear credential for namespace {}; restarting task worker.",
          namespaceId.getNamespace(), e);
      mustRestart.set(true);
      // Task completion may already have run (synchronously on failure, or on the I/O thread if
      // the response already flushed), so stop here unless a slot is still held.
      stopIfRestartPendingAndIdle("");
    }
  }

  /**
   * Stops the worker if a restart is pending and no task is running. Called on every slot release, so
   * the last task out stops the worker without cutting off a sibling task that is still in flight.
   */
  private void stopIfRestartPendingAndIdle(@Nullable String className) {
    if (mustRestart.get()
        && runningRequestCount.get() == 0
        && stopTriggered.compareAndSet(false, true)) {
      stopper.accept(className);
    }
  }

  private void rejectAndReleaseSlot(HttpResponder responder) {
    try {
      if (leaseManager == null) {
        responder.sendStatus(HttpResponseStatus.TOO_MANY_REQUESTS);
      } else {
        // Read the active lease before mustRestart so a concurrent transition to terminating
        // still answers TERMINATING rather than RUNNING with no lease header.
        HttpHeaders leaseHeaders = leaseRejectionHeaders();
        HttpHeaders headers = mustRestart.get()
            ? withStatus(new DefaultHttpHeaders(), TaskWorkerState.TERMINATING)
            : withStatus(leaseHeaders, TaskWorkerState.RUNNING);
        responder.sendStatus(HttpResponseStatus.TOO_MANY_REQUESTS, headers);
      }
    } finally {
      runningRequestCount.decrementAndGet();
      stopIfRestartPendingAndIdle("");
    }
  }

  /**
   * Returns whether finishing a task with these details brings the processed count to the
   * restart threshold of an isolated worker.
   *
   * @param processedCount the processed task count including this task
   */
  private boolean reachesKillCount(TaskDetails taskDetails, int processedCount) {
    return userCodeIsolationEnabled
        && taskDetails.isTerminateOnComplete()
        && taskDetails.getClassName() != null
        && killAfterRequestCount > 0
        && processedCount >= killAfterRequestCount;
  }

  /** Returns TERMINATING if a restart is pending, otherwise RUNNING. */
  private TaskWorkerState currentState() {
    return mustRestart.get() ? TaskWorkerState.TERMINATING : TaskWorkerState.RUNNING;
  }

  /**
   * Adds the worker state to {@code headers} on a leased worker; workers without a lease omit it.
   */
  private HttpHeaders withStatus(
      HttpHeaders headers, TaskWorkerState state) {
    if (leaseManager != null) {
      headers.set(Constants.TaskWorkerManager.HEADER_TASK_WORKER_STATUS, state.name());
    }
    return headers;
  }

  /** Builds the rejection headers naming the namespace actively running tasks on this worker. */
  private DefaultHttpHeaders leaseRejectionHeaders() {
    DefaultHttpHeaders headers = new DefaultHttpHeaders();
    NamespaceId leased = leaseManager.getActiveLease();
    if (leased != null) {
      headers.set(Constants.TaskWorkerManager.HEADER_LEASED_NAMESPACE, leased.getNamespace());
    }
    return headers;
  }

  /**
   * Returns a new token from metadata server.
   *
   * @param request   The {@link io.netty.handler.codec.http.HttpRequest}.
   * @param responder a {@link HttpResponder} for sending response.
   */
  @GET
  @Path("/token")
  // Verified below via clientValidator (X-CDAP-Worker-Client-Token TASK_DISPATCH token checked by
  // the ArtifactLocalizer sidecar), because TaskWorker has no TokenManager signing key and token
  // callers do not present w1: task-delegation X-CDAP-Runtime-Token headers.
  @EndpointAuth(allowAnonymous = true)
  public void token(io.netty.handler.codec.http.HttpRequest request,
      HttpResponder responder) {
    if (!validateClient(request, responder,
        "Only CDAP system services can request tokens from task workers")) {
      return;
    }
    if (metadataServiceEndpoint == null) {
      responder.sendString(HttpResponseStatus.NOT_IMPLEMENTED,
          String.format("%s has not been set",
              Constants.TaskWorker.METADATA_SERVICE_END_POINT));
      return;
    }

    try {
      URL url = new URL(metadataServiceEndpoint);
      HttpRequest tokenRequest = HttpRequest.get(url)
          .addHeader("Metadata-Flavor", "Google").build();
      HttpResponse tokenResponse = HttpRequests.execute(tokenRequest);
      responder.sendByteArray(HttpResponseStatus.OK,
          tokenResponse.getResponseBody(), EmptyHttpHeaders.INSTANCE);
    } catch (Exception ex) {
      LOG.warn("Failed to fetch token from metadata service", ex);
      responder.sendJson(HttpResponseStatus.INTERNAL_SERVER_ERROR,
          exceptionToJson(ex));
    }
  }

  /**
   * Validates inbound client credentials via {@link ClientValidator}, writing HTTP 503 or 403 and
   * returning {@code false} if the request is not admitted.
   */
  private boolean validateClient(io.netty.handler.codec.http.HttpRequest request,
      HttpResponder responder, String forbiddenMessage) {
    HttpResponseStatus clientStatus = clientValidator.checkClient(request);
    if (HttpResponseStatus.OK.equals(clientStatus)) {
      return true;
    }
    if (HttpResponseStatus.SERVICE_UNAVAILABLE.equals(clientStatus)) {
      responder.sendString(HttpResponseStatus.SERVICE_UNAVAILABLE,
          "Task worker client validation is unavailable");
    } else {
      responder.sendString(HttpResponseStatus.FORBIDDEN, forbiddenMessage);
    }
    return false;
  }


  /**
   * Return json representation of an exception. Used to propagate exception
   * across network for better surfacing errors and debuggability.
   */
  private String exceptionToJson(Exception ex) {
    BasicThrowable basicThrowable = new BasicThrowable(ex);
    return GSON.toJson(basicThrowable);
  }

  /**
   * Compute the final task Dead line in Seconds where if the config {@TaskWorker.TASK_EXECUTION_DEADLINE_SECOND}
   * is less than 0 which is not valid then use the duration instead.
   *
   * @param duration
   * @return
   */
  private int calculateFinalTaskDeadlineSeconds(int duration) {
    int taskDeadlineSeconds = cConf.getInt(
      TaskWorker.TASK_EXECUTION_DEADLINE_SECOND,
      0);

    if (taskDeadlineSeconds < 0) {
      LOG.info(
        "Task deadline is {}, using {} value {} as the deadline instead.",
        taskDeadlineSeconds,
        Constants.TaskWorker.CONTAINER_KILL_AFTER_DURATION_SECOND, duration);
      taskDeadlineSeconds = duration;
    }
    return taskDeadlineSeconds;
  }

  /** Returns the namespace the task runs as, or null if there is no request. */
  @Nullable
  private static String getTaskNamespace(@Nullable RunnableTaskRequest request) {
    if (request == null) {
      return null;
    }
    if (request.getParam() != null && request.getParam().getEmbeddedTaskRequest() != null) {
      // System app tasks carry the real namespace on the embedded request.
      return request.getParam().getEmbeddedTaskRequest().getNamespace();
    }
    return request.getNamespace();
  }

  /**
   * By using BodyProducer instead of simply sending out response bytes, the
   * handler can get notified (through finished method) when sending the
   * response is done, so it can safely call the stopper to stop the task worker.
   */
  private static class RunnableTaskBodyProducer extends BodyProducer {

    private final RunnableTaskContext context;
    private final BiConsumer<Boolean, TaskDetails> taskCompletionConsumer;
    private final TaskDetails taskDetails;
    private boolean done;

    RunnableTaskBodyProducer(RunnableTaskContext context,
        BiConsumer<Boolean, TaskDetails> taskCompletionConsumer,
        TaskDetails taskDetails) {
      this.context = context;
      this.taskCompletionConsumer = taskCompletionConsumer;
      this.taskDetails = taskDetails;
    }

    @Override
    public ByteBuf nextChunk() {
      if (done) {
        return Unpooled.EMPTY_BUFFER;
      }

      done = true;
      return Unpooled.wrappedBuffer(context.getResult());
    }

    @Override
    public void finished() {
      context.executeCleanupTask();
      taskCompletionConsumer.accept(true, taskDetails);
    }

    @Override
    public void handleError(@Nullable Throwable cause) {
      LOG.error("Error when sending chunks", cause);
      context.executeCleanupTask();
      taskCompletionConsumer.accept(false, taskDetails);
    }
  }

  @Override
  public void destroy(HandlerContext context) {
    taskCompletionExecutor.shutdown();
    super.destroy(context);
  }
}
