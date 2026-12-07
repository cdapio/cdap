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
import io.cdap.cdap.common.NotFoundException;
import io.cdap.cdap.common.NotImplementedException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.Constants.TaskWorker;
import io.cdap.cdap.common.utils.GcpMetadataTaskContextUtil;
import io.cdap.cdap.proto.BasicThrowable;
import io.cdap.cdap.proto.codec.BasicThrowableCodec;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpRequests;
import io.cdap.common.http.HttpResponse;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.BodyProducer;
import io.cdap.http.HttpHandler;
import io.cdap.http.HttpResponder;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.EmptyHttpHeaders;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Random;
import java.util.concurrent.Executors;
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
import javax.ws.rs.core.HttpHeaders;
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
   * If true, pod will restart once an operation finish its execution.
   */
  private final AtomicBoolean mustRestart = new AtomicBoolean(false);
  private final int concurrentRequestLimit;
  private final boolean userCodeIsolationEnabled;
  private final int killAfterRequestCount;
  /** Only the task worker manager reads the status header; without it, answer as before. */
  private final boolean sendStatusHeader;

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
    this.cConf = cConf;
    this.clientValidator = clientValidator;
    this.sendStatusHeader = TaskWorkerManagerUtil.isLeaseEnabled(cConf);
    this.killAfterRequestCount = cConf.getInt(
        Constants.TaskWorker.CONTAINER_KILL_AFTER_REQUEST_COUNT, 0);
    this.runnableTaskLauncher = new RunnableTaskLauncher(cConf,
        discoveryService, discoveryServiceClient, metricsCollectionService);
    this.metricsCollectionService = metricsCollectionService;
    this.metadataServiceEndpoint = cConf.get(
        Constants.TaskWorker.METADATA_SERVICE_END_POINT);
    this.userCodeIsolationEnabled = cConf.getBoolean(TaskWorker.USER_CODE_ISOLATION_ENABLED);
    if (userCodeIsolationEnabled) {
      // Run only one request at a time in user code isolation mode.
      this.concurrentRequestLimit = 1;
    } else {
      this.concurrentRequestLimit = cConf.getInt(TaskWorker.REQUEST_LIMIT);
    }

    // Restart the service to clean up and re-claim resources after user code
    // execution.
    this.taskCompletionConsumer = (succeeded, taskDetails) -> {
      taskDetails.emitMetrics(succeeded);
      boolean hitKillCount =
          reachesKillCount(taskDetails, requestProcessedCount.incrementAndGet());
      if (hitKillCount) {
        // Refuse new tasks before this task's slot is released, since the stop is asynchronous.
        mustRestart.set(true);
      }
      final int pendingRequests = runningRequestCount.decrementAndGet();

      String className = taskDetails.getClassName();
      if (hitKillCount || (mustRestart.get() && pendingRequests == 0)) {
        stopper.accept(className);
      }
    };

    enablePeriodicRestart(cConf, stopper);
  }

  /**
   * If there is no ongoing request, worker pod gets restarted after a random
   * duration is selected from the following range. Otherwise, worker pod can
   * only get restarted once the ongoing request finishes. range = [Duration -
   * DURATION_FRACTION * Duration, Duration + DURATION_FRACTION * Duration]
   * Reason: by randomizing the duration, it is guaranteed that pods do not get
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
  public void run(FullHttpRequest request, HttpResponder responder) {
    HttpResponseStatus clientStatus = clientValidator.checkClient(request);
    if (!HttpResponseStatus.OK.equals(clientStatus)) {
      if (HttpResponseStatus.SERVICE_UNAVAILABLE.equals(clientStatus)) {
        responder.sendString(HttpResponseStatus.SERVICE_UNAVAILABLE,
            "Task worker client validation is unavailable");
      } else {
        responder.sendString(HttpResponseStatus.FORBIDDEN,
            "Only CDAP system services can run tasks on task workers");
      }
      return;
    }
    if (mustRestart.get()) {
      // A TERMINATING status tells the manager to back off this worker instead of retrying it.
      responder.sendStatus(HttpResponseStatus.TOO_MANY_REQUESTS,
          withStatus(new DefaultHttpHeaders(), TaskWorkerState.TERMINATING));
      return;
    }
    // Check the restart flag again now that the slot is counted: a task that finished in between
    // may have reached the kill count.
    if (runningRequestCount.incrementAndGet() > concurrentRequestLimit || mustRestart.get()) {
      responder.sendStatus(HttpResponseStatus.TOO_MANY_REQUESTS,
          withStatus(new DefaultHttpHeaders(), currentState()));
      runningRequestCount.decrementAndGet();
      return;
    }

    long startTime = System.currentTimeMillis();
    try {
      RunnableTaskRequest runnableTaskRequest = GSON.fromJson(
          request.content().toString(StandardCharsets.UTF_8),
          RunnableTaskRequest.class);
      RunnableTaskContext runnableTaskContext = new RunnableTaskContext(
          runnableTaskRequest);
      try {
        NamespaceId namespaceId;
        if (runnableTaskRequest.getParam().getEmbeddedTaskRequest() != null) {
          // For system app tasks
          namespaceId = new NamespaceId(
              runnableTaskRequest.getParam().getEmbeddedTaskRequest()
                  .getNamespace());
        } else {
          namespaceId = new NamespaceId(runnableTaskRequest.getNamespace());
        }
        // set the GcpMetadataTaskContext before running the task.
        GcpMetadataTaskContextUtil.setGcpMetadataTaskContext(namespaceId,
            cConf);
        runnableTaskLauncher.launchRunnableTask(runnableTaskContext);
        TaskDetails taskDetails = new TaskDetails(metricsCollectionService,
            startTime, runnableTaskContext.isTerminateOnComplete(),
            runnableTaskRequest);
        responder.sendContent(HttpResponseStatus.OK,
            new RunnableTaskBodyProducer(runnableTaskContext,
                taskCompletionConsumer, taskDetails),
            withStatus(new DefaultHttpHeaders().add(HttpHeaders.CONTENT_TYPE,
                MediaType.APPLICATION_OCTET_STREAM), stateAfter(taskDetails)));
      } catch (ClassNotFoundException | ClassCastException ex) {
        // Since the user class is not even loaded, no user code ran, hence it's ok to not terminate the runner
        sendTaskErrorResponse(responder, HttpResponseStatus.BAD_REQUEST, ex, startTime,
            runnableTaskRequest, false);
      } catch (BadRequestException | NotFoundException ex) {
        // Potentially ran user code, hence terminate the runner.
        sendTaskErrorResponse(responder, HttpResponseStatus.BAD_REQUEST, ex, startTime,
            runnableTaskRequest, true);
      } catch (UnsupportedOperationException ex) {
        // Potentially ran user code, hence terminate the runner.
        sendTaskErrorResponse(responder, HttpResponseStatus.NOT_IMPLEMENTED,
            new NotImplementedException(ex.getMessage()), startTime, runnableTaskRequest, true);
      } finally {
        // clear the GcpMetadataTaskContext after the task is completed.
        GcpMetadataTaskContextUtil.clearGcpMetadataTaskContext(cConf);
      }
    } catch (Exception ex) {
      LOG.error("Failed to run task {}",
          request.content().toString(StandardCharsets.UTF_8), ex);
      // Potentially ran user code, hence terminate the runner.
      sendTaskErrorResponse(responder, HttpResponseStatus.INTERNAL_SERVER_ERROR, ex, startTime,
          null, true);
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

  /** Returns the worker state to report on a response that admits no task. */
  private TaskWorkerState currentState() {
    return mustRestart.get() ? TaskWorkerState.TERMINATING : TaskWorkerState.RUNNING;
  }

  /**
   * Returns the worker state to report on the response of a task that ran: TERMINATING if a restart is pending
   * or this task reaches the restart count.
   */
  private TaskWorkerState stateAfter(TaskDetails taskDetails) {
    if (reachesKillCount(taskDetails, requestProcessedCount.get() + 1)) {
      return TaskWorkerState.TERMINATING;
    }
    return currentState();
  }

  /** Adds the worker state to {@code headers} when the task worker manager reads it. */
  private io.netty.handler.codec.http.HttpHeaders withStatus(
      io.netty.handler.codec.http.HttpHeaders headers, TaskWorkerState state) {
    if (sendStatusHeader) {
      headers.set(Constants.TaskWorkerManager.HEADER_TASK_WORKER_STATUS, state.name());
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
  public void token(io.netty.handler.codec.http.HttpRequest request,
      HttpResponder responder) {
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

  private void sendTaskErrorResponse(HttpResponder responder, HttpResponseStatus status,
      Exception ex, long startTime, @Nullable RunnableTaskRequest runnableTaskRequest,
      boolean terminateOnComplete) {
    TaskDetails taskDetails = new TaskDetails(metricsCollectionService, startTime,
        terminateOnComplete, runnableTaskRequest);
    responder.sendString(status, exceptionToJson(ex),
        withStatus(new DefaultHttpHeaders().set(HttpHeaders.CONTENT_TYPE,
            MediaType.APPLICATION_JSON), stateAfter(taskDetails)));
    taskCompletionConsumer.accept(false, taskDetails);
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

  /**
   * By using BodyProducer instead of simply sending out response bytes, the
   * handler can get notified (through finished method) when sending the
   * response is done, so it can safely call the stopper to kill the worker
   * pod.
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
}
