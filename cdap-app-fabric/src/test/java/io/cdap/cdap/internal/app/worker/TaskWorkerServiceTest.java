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

package io.cdap.cdap.internal.app.worker;

import com.google.common.util.concurrent.Service;
import com.google.gson.Gson;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.api.service.worker.RunnableTask;
import io.cdap.cdap.api.service.worker.RunnableTaskContext;
import io.cdap.cdap.api.service.worker.RunnableTaskRequest;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.NotFoundException;
import io.cdap.cdap.common.NotImplementedException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.Constants.TaskWorker;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.encryption.AeadCipher;
import io.cdap.cdap.common.encryption.NoOpAeadCipher;
import io.cdap.cdap.common.http.CommonNettyHttpServiceFactory;
import io.cdap.cdap.common.http.DefaultHttpRequestConfig;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.common.utils.Tasks;
import io.cdap.cdap.features.Feature;
import io.cdap.cdap.proto.BasicThrowable;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpRequestConfig;
import io.cdap.common.http.HttpRequests;
import io.cdap.common.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.net.ConnectException;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import javax.annotation.Nullable;
import org.apache.twill.discovery.InMemoryDiscoveryService;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.ClassRule;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Unit test for {@link TaskWorkerService}.
 */
public class TaskWorkerServiceTest {

  @ClassRule
  public static final TemporaryFolder TEMP_FOLDER = new TemporaryFolder();

  private static final Gson GSON = new Gson();
  private static final MetricsCollectionService metricsCollectionService = new NoOpMetricsCollectionService();
  private static final AeadCipher aeadCipher = new NoOpAeadCipher();

  private TaskWorkerService taskWorkerService;
  private CompletableFuture<Service.State> serviceCompletionFuture;

  private SecurityManager securityManager;

  private CConfiguration createCConf() {
    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.TaskWorker.ADDRESS, "localhost");
    cConf.setInt(Constants.TaskWorker.PORT, 0);
    cConf.setBoolean(Constants.Security.SSL.INTERNAL_ENABLED, false);
    cConf.set(Constants.ArtifactLocalizer.PRELOAD_LIST, "");
    cConf.setInt(Constants.ArtifactLocalizer.PRELOAD_VERSION_LIMIT, 1);
    cConf.setInt(Constants.TaskWorker.CONTAINER_KILL_AFTER_REQUEST_COUNT, 1);
    return cConf;
  }

  private SConfiguration createSConf() {
    return SConfiguration.create();
  }

  @Before
  public void beforeTest() throws Exception {
    CConfiguration cConf = createCConf();
    SConfiguration sConf = createSConf();

    InMemoryDiscoveryService discoveryService = new InMemoryDiscoveryService();
    TaskWorkerService taskWorkerService = new TaskWorkerService(
        cConf, sConf, discoveryService, discoveryService,
        metricsCollectionService,
        new CommonNettyHttpServiceFactory(cConf, metricsCollectionService, auditLogContexts -> {}, aeadCipher));
    serviceCompletionFuture = TaskWorkerTestUtil.getServiceCompletionFuture(
        taskWorkerService);
    // start the service
    Services.startAndWait(taskWorkerService);
    this.taskWorkerService = taskWorkerService;
    securityManager = System.getSecurityManager();
    System.setSecurityManager(new NoExitSecurityManager());
  }

  @After
  public void afterTest() {
    if (taskWorkerService != null) {
      Services.stopAndWait(taskWorkerService);
      taskWorkerService = null;
    }
    System.setSecurityManager(securityManager);
  }

  @Test
  public void testPeriodicRestart() {
    CConfiguration cConf = createCConf();
    SConfiguration sConf = createSConf();
    cConf.setInt(Constants.TaskWorker.CONTAINER_KILL_AFTER_REQUEST_COUNT, 1);
    cConf.setInt(Constants.TaskWorker.CONTAINER_KILL_AFTER_DURATION_SECOND, 5);

    InMemoryDiscoveryService discoveryService = new InMemoryDiscoveryService();
    TaskWorkerService taskWorkerService = new TaskWorkerService(
        cConf, sConf, discoveryService, discoveryService,
        metricsCollectionService,
        new CommonNettyHttpServiceFactory(cConf, metricsCollectionService, auditLogContexts -> {}, aeadCipher));
    serviceCompletionFuture = TaskWorkerTestUtil.getServiceCompletionFuture(
        taskWorkerService);
    // start the service
    Services.startAndWait(taskWorkerService);

    TaskWorkerTestUtil.waitForServiceCompletion(serviceCompletionFuture);
    Assert.assertEquals(Service.State.TERMINATED, taskWorkerService.state());
  }

  @Test
  public void testPeriodicRestartWithInflightRequest() throws IOException {
    CConfiguration cConf = createCConf();
    SConfiguration sConf = createSConf();
    cConf.setInt(Constants.TaskWorker.CONTAINER_KILL_AFTER_REQUEST_COUNT, 10);
    cConf.setInt(Constants.TaskWorker.CONTAINER_KILL_AFTER_DURATION_SECOND, 4);

    InMemoryDiscoveryService discoveryService = new InMemoryDiscoveryService();
    TaskWorkerService taskWorkerService = new TaskWorkerService(
        cConf, sConf, discoveryService, discoveryService,
        metricsCollectionService,
        new CommonNettyHttpServiceFactory(cConf, metricsCollectionService, auditLogContexts -> {}, aeadCipher));
    serviceCompletionFuture = TaskWorkerTestUtil.getServiceCompletionFuture(
        taskWorkerService);
    // start the service
    Services.startAndWait(taskWorkerService);

    InetSocketAddress addr = taskWorkerService.getBindAddress();
    URI uri = URI.create(
        String.format("http://%s:%s", addr.getHostName(), addr.getPort()));

    // Post valid request
    String want = "5000";
    RunnableTaskRequest req = RunnableTaskRequest.getBuilder(
            TestRunnableClass.class.getName())
        .withParam(want).withNamespace("testNamespace").build();
    String reqBody = GSON.toJson(req);
    HttpResponse response = HttpRequests.execute(
        HttpRequest.post(uri.resolve("/v3Internal/worker/run").toURL())
            .withBody(reqBody).build(),
        new DefaultHttpRequestConfig(false));

    Assert.assertEquals(HttpURLConnection.HTTP_OK, response.getResponseCode());
    Assert.assertEquals(want, response.getResponseBodyAsString());
    TaskWorkerTestUtil.waitForServiceCompletion(serviceCompletionFuture);
    Assert.assertEquals(Service.State.TERMINATED, taskWorkerService.state());
  }

  @Test
  public void testPeriodicRestartWithNeverEndingInflightRequest() {
    CConfiguration cConf = createCConf();
    SConfiguration sConf = createSConf();
    cConf.setInt(Constants.TaskWorker.CONTAINER_KILL_AFTER_REQUEST_COUNT, 10);
    cConf.setInt(Constants.TaskWorker.CONTAINER_KILL_AFTER_DURATION_SECOND, 2);
    cConf.setInt(TaskWorker.TASK_EXECUTION_DEADLINE_SECOND, -1);

    InMemoryDiscoveryService discoveryService = new InMemoryDiscoveryService();
    TaskWorkerService taskWorkerService =
        new TaskWorkerService(
            cConf,
            sConf,
            discoveryService,
            discoveryService,
            metricsCollectionService,
            new CommonNettyHttpServiceFactory(cConf, metricsCollectionService, auditLogContexts -> {}, aeadCipher));
    serviceCompletionFuture = TaskWorkerTestUtil.getServiceCompletionFuture(
        taskWorkerService);
    // start the service
    Services.startAndWait(taskWorkerService);

    new Thread(
        () -> {
          InetSocketAddress addr = taskWorkerService.getBindAddress();
          URI uri = URI.create(String.format("http://%s:%s", addr.getHostName(),
              addr.getPort()));
          // Post valid request
          RunnableTaskRequest req =
              RunnableTaskRequest.getBuilder(TestRunnableClass.class.getName())
                  .withParam("200000")
                  .withNamespace("testNamespace")
                  .build();
          String reqBody = GSON.toJson(req);
          try {
            HttpRequests.execute(
                HttpRequest.post(uri.resolve("/v3Internal/worker/run").toURL())
                    .withBody(reqBody)
                    .build(),
                new DefaultHttpRequestConfig(false));
          } catch (IOException e) {
            throw new RuntimeException(e);
          }
        })
        .start();

    TaskWorkerTestUtil.waitForServiceCompletion(serviceCompletionFuture);
    Assert.assertEquals(Service.State.TERMINATED, taskWorkerService.state());
  }

  @Test
  public void testRestartAfterMultipleExecutions() throws IOException {
    CConfiguration cConf = createCConf();
    SConfiguration sConf = createSConf();
    cConf.setInt(Constants.TaskWorker.CONTAINER_KILL_AFTER_REQUEST_COUNT, 2);
    cConf.setInt(Constants.TaskWorker.CONTAINER_KILL_AFTER_DURATION_SECOND, 0);

    InMemoryDiscoveryService discoveryService = new InMemoryDiscoveryService();
    TaskWorkerService taskWorkerService = new TaskWorkerService(
        cConf, sConf, discoveryService, discoveryService,
        metricsCollectionService,
        new CommonNettyHttpServiceFactory(cConf, metricsCollectionService, auditLogContexts -> {}, aeadCipher));
    serviceCompletionFuture = TaskWorkerTestUtil.getServiceCompletionFuture(
        taskWorkerService);
    // start the service
    Services.startAndWait(taskWorkerService);

    InetSocketAddress addr = taskWorkerService.getBindAddress();
    URI uri = URI.create(
        String.format("http://%s:%s", addr.getHostName(), addr.getPort()));

    // Post valid request
    String want = "100";
    RunnableTaskRequest req = RunnableTaskRequest.getBuilder(
            TestRunnableClass.class.getName())
        .withParam(want).withNamespace("testNamespace").build();
    String reqBody = GSON.toJson(req);
    HttpRequests.execute(
        HttpRequest.post(uri.resolve("/v3Internal/worker/run").toURL())
            .withBody(reqBody).build(),
        new DefaultHttpRequestConfig(false));

    HttpRequests.execute(
        HttpRequest.post(uri.resolve("/v3Internal/worker/run").toURL())
            .withBody(reqBody).build(),
        new DefaultHttpRequestConfig(false));

    TaskWorkerTestUtil.waitForServiceCompletion(serviceCompletionFuture);
    Assert.assertEquals(Service.State.TERMINATED, taskWorkerService.state());
  }

  @Test
  public void testStartAndStopWithValidRequest() throws IOException {
    InetSocketAddress addr = taskWorkerService.getBindAddress();
    URI uri = URI.create(
        String.format("http://%s:%s", addr.getHostName(), addr.getPort()));

    // Post valid request
    String want = "100";
    RunnableTaskRequest req = RunnableTaskRequest.getBuilder(
            TestRunnableClass.class.getName())
        .withParam(want).withNamespace("testNamespace").build();
    String reqBody = GSON.toJson(req);
    HttpResponse response = HttpRequests.execute(
        HttpRequest.post(uri.resolve("/v3Internal/worker/run").toURL())
            .withBody(reqBody).build(),
        new DefaultHttpRequestConfig(false));
    TaskWorkerTestUtil.waitForServiceCompletion(serviceCompletionFuture);
    Assert.assertEquals(HttpURLConnection.HTTP_OK, response.getResponseCode());
    Assert.assertEquals(want, response.getResponseBodyAsString());
    Assert.assertEquals(Service.State.TERMINATED, taskWorkerService.state());
  }

  @Test
  public void testStartAndStopWithInvalidRequest() throws Exception {
    InetSocketAddress addr = taskWorkerService.getBindAddress();
    URI uri = URI.create(
        String.format("http://%s:%s", addr.getHostName(), addr.getPort()));

    // Post invalid request
    RunnableTaskRequest noClassReq = RunnableTaskRequest.getBuilder("NoClass")
        .withNamespace("testNamespace").withParam("100").build();
    String reqBody = GSON.toJson(noClassReq);
    HttpResponse response = HttpRequests.execute(
        HttpRequest.post(uri.resolve("/v3Internal/worker/run").toURL())
            .withBody(reqBody).build(),
        new DefaultHttpRequestConfig(false));
    Assert.assertEquals(HttpURLConnection.HTTP_BAD_REQUEST,
        response.getResponseCode());
    BasicThrowable basicThrowable;
    basicThrowable = GSON.fromJson(response.getResponseBodyAsString(),
        BasicThrowable.class);
    Assert.assertTrue(basicThrowable.getClassName()
        .contains("java.lang.ClassNotFoundException"));
    Assert.assertNotNull(basicThrowable.getMessage());
    Assert.assertTrue(basicThrowable.getMessage().contains("NoClass"));
    Assert.assertNotEquals(basicThrowable.getStackTraces().length, 0);
  }

  @Test
  public void testConcurrentRequestsWithIsolationEnabled() throws Exception {
    InetSocketAddress addr = taskWorkerService.getBindAddress();
    URI uri = URI.create(
        String.format("http://%s:%s", addr.getHostName(), addr.getPort()));

    RunnableTaskRequest request = RunnableTaskRequest.getBuilder(
            TestRunnableClass.class.getName())
        .withParam("1000").withNamespace("testNamespace").build();

    String reqBody = GSON.toJson(request);
    List<Callable<HttpResponse>> calls = new ArrayList<>();
    int concurrentRequests = 2;

    for (int i = 0; i < concurrentRequests; i++) {
      calls.add(
          () -> HttpRequests.execute(
              HttpRequest.post(uri.resolve("/v3Internal/worker/run").toURL())
                  .withBody(reqBody).build(),
              new DefaultHttpRequestConfig(false))
      );
    }

    List<Future<HttpResponse>> responses = Executors.newFixedThreadPool(
        concurrentRequests).invokeAll(calls);
    int okResponse = 0;
    int conflictResponse = 0;
    for (int i = 0; i < concurrentRequests; i++) {
      if (responses.get(i).get().getResponseCode()
          == HttpResponseStatus.OK.code()) {
        okResponse++;
      } else if (responses.get(i).get().getResponseCode()
                 == HttpResponseStatus.TOO_MANY_REQUESTS.code()) {
        conflictResponse++;
      }
    }
    TaskWorkerTestUtil.waitForServiceCompletion(serviceCompletionFuture);
    Assert.assertEquals(1, okResponse);
    Assert.assertEquals(concurrentRequests, okResponse + conflictResponse);
    Assert.assertEquals(Service.State.TERMINATED, taskWorkerService.state());
  }

  @Test
  public void testConcurrentRequestsWithIsolationDisabled() throws Exception {
    CConfiguration cConf = createCConf();
    cConf.setInt(TaskWorker.REQUEST_LIMIT, 2);
    cConf.setBoolean(TaskWorker.USER_CODE_ISOLATION_ENABLED, false);
    InMemoryDiscoveryService discoveryService = new InMemoryDiscoveryService();
    TaskWorkerService taskWorkerService = new TaskWorkerService(cConf,
        createSConf(), discoveryService, discoveryService,
        metricsCollectionService,
        new CommonNettyHttpServiceFactory(cConf, metricsCollectionService, auditLogContexts -> {}, aeadCipher));
    Services.startAndWait(taskWorkerService);
    InetSocketAddress addr = taskWorkerService.getBindAddress();
    URI uri = URI.create(
        String.format("http://%s:%s", addr.getHostName(), addr.getPort()));

    RunnableTaskRequest request = RunnableTaskRequest.getBuilder(
            TestRunnableClass.class.getName())
        .withParam("1000").withNamespace("testNamespace").build();

    String reqBody = GSON.toJson(request);
    List<Callable<HttpResponse>> calls = new ArrayList<>();
    int concurrentRequests = 3;

    for (int i = 0; i < concurrentRequests; i++) {
      calls.add(
          () -> HttpRequests.execute(
              HttpRequest.post(uri.resolve("/v3Internal/worker/run").toURL())
                  .withBody(reqBody).build(),
              new DefaultHttpRequestConfig(false))
      );
    }

    List<Future<HttpResponse>> responses = Executors.newFixedThreadPool(
        concurrentRequests).invokeAll(calls);
    int okResponse = 0;
    int conflictResponse = 0;
    for (int i = 0; i < concurrentRequests; i++) {
      if (responses.get(i).get().getResponseCode()
          == HttpResponseStatus.OK.code()) {
        okResponse++;
      } else if (responses.get(i).get().getResponseCode()
                 == HttpResponseStatus.TOO_MANY_REQUESTS.code()) {
        conflictResponse++;
      }
    }
    // Verify that the task worker service doesn't stop automatically.
    try {
      Tasks.waitFor(false, taskWorkerService::isRunning, 1,
          TimeUnit.SECONDS);
      Assert.fail();
    } catch (TimeoutException e) {
      // ignore.
    }
    Services.stopAndWait(taskWorkerService);
    Assert.assertEquals(2, okResponse);
    Assert.assertEquals(concurrentRequests, okResponse + conflictResponse);
    Assert.assertEquals(Service.State.TERMINATED, taskWorkerService.state());
  }

  @Test
  @Ignore("Flaky: intermittently fails with 'Unexpected end of file from server'")
  public void testRestartWithConcurrentRequests() throws Exception {
    CConfiguration cConf = createCConf();
    cConf.setInt(TaskWorker.REQUEST_LIMIT, 3);
    cConf.setBoolean(TaskWorker.USER_CODE_ISOLATION_ENABLED, false);
    cConf.setInt(Constants.TaskWorker.CONTAINER_KILL_AFTER_DURATION_SECOND, 2);
    cConf.setInt(Constants.TaskWorker.TASK_EXECUTION_DEADLINE_SECOND, 1);
    InMemoryDiscoveryService discoveryService = new InMemoryDiscoveryService();
    TaskWorkerService taskWorkerService = new TaskWorkerService(cConf,
        createSConf(), discoveryService, discoveryService,
        metricsCollectionService,
        new CommonNettyHttpServiceFactory(cConf, metricsCollectionService, auditLogContexts -> {}, aeadCipher));
    serviceCompletionFuture = TaskWorkerTestUtil.getServiceCompletionFuture(
        taskWorkerService);
    Services.startAndWait(taskWorkerService);
    InetSocketAddress addr = taskWorkerService.getBindAddress();
    URI uri = URI.create(
        String.format("http://%s:%s", addr.getHostName(), addr.getPort()));

    List<Callable<HttpResponse>> calls = new ArrayList<>();
    int concurrentRequests = 2;

    for (int i = 0; i < concurrentRequests; i++) {
      RunnableTaskRequest request = RunnableTaskRequest.getBuilder(
              TestRunnableClass.class.getName())
          .withParam("100").withNamespace("testNamespace").build();
      calls.add(
          () -> HttpRequests.execute(
              HttpRequest.post(uri.resolve("/v3Internal/worker/run").toURL())
                  .withBody(GSON.toJson(request)).build(),
              new DefaultHttpRequestConfig(false))
      );
    }

    // Send a request that never ends.
    RunnableTaskRequest slowRequest = RunnableTaskRequest.getBuilder(
            TestRunnableClass.class.getName())
        .withParam("1000000").withNamespace("testNamespace").build();

    calls.add(
        () -> HttpRequests.execute(
            HttpRequest.post(uri.resolve("/v3Internal/worker/run").toURL())
                .withBody(GSON.toJson(slowRequest)).build(),
            new DefaultHttpRequestConfig(false))
    );

    List<Future<HttpResponse>> responses = Executors.newFixedThreadPool(
        concurrentRequests).invokeAll(calls);

    int okResponse = 0;
    int connectionRefusedCount = 0;
    for (Future<HttpResponse> response : responses) {
      try {
        final int responseCode = response.get().getResponseCode();
        if (responseCode == HttpResponseStatus.OK.code()) {
          okResponse++;
        }
      } catch (ExecutionException ex) {
        if (ex.getCause() instanceof ConnectException) {
          connectionRefusedCount++;
        } else {
          throw ex;
        }
      }
    }

    // Verify that the task worker service has stopped automatically.
    Assert.assertEquals(2, okResponse);
    // The slow request will receive a "connection refused" response once the task
    // worker service stops.
    Assert.assertEquals(connectionRefusedCount, 1);
    TaskWorkerTestUtil.waitForServiceCompletion(serviceCompletionFuture);
    Assert.assertEquals(Service.State.TERMINATED, taskWorkerService.state());
  }

  @Test
  public void testBadRequestTerminatesWorker() throws Exception {
    assertErrorResponseAndTermination(BadRequestRunnableClass.class,
        HttpURLConnection.HTTP_BAD_REQUEST, BadRequestException.class.getName(),
        "bad request failure");
  }

  @Test
  public void testNotFoundTerminatesWorker() throws Exception {
    assertErrorResponseAndTermination(NotFoundRunnableClass.class,
        HttpURLConnection.HTTP_BAD_REQUEST, NotFoundException.class.getName(),
        "not found failure");
  }

  @Test
  public void testUnsupportedOperationTerminatesWorker() throws Exception {
    assertErrorResponseAndTermination(UnsupportedOpRunnableClass.class,
        HttpURLConnection.HTTP_NOT_IMPLEMENTED, NotImplementedException.class.getName(),
        "unsupported failure");
  }

  @Test
  public void testErrorResponsesDecrementRunningRequestCount() throws Exception {
    CConfiguration cConf = createCConf();
    cConf.setBoolean(TaskWorker.USER_CODE_ISOLATION_ENABLED, true);
    cConf.setInt(Constants.TaskWorker.CONTAINER_KILL_AFTER_REQUEST_COUNT, 0);
    InMemoryDiscoveryService discoveryService = new InMemoryDiscoveryService();
    TaskWorkerService reusableWorker = new TaskWorkerService(cConf, createSConf(),
        discoveryService, discoveryService, metricsCollectionService,
        new CommonNettyHttpServiceFactory(cConf, metricsCollectionService, auditLogContexts -> {},
            aeadCipher));
    Services.startAndWait(reusableWorker);
    try {
      InetSocketAddress addr = reusableWorker.getBindAddress();
      URI uri = URI.create(String.format("http://%s:%s", addr.getHostName(), addr.getPort()));

      HttpResponse badReqResp = executeTask(uri, BadRequestRunnableClass.class.getName(), "");
      Assert.assertEquals(HttpURLConnection.HTTP_BAD_REQUEST, badReqResp.getResponseCode());

      HttpResponse notFoundResp = executeTask(uri, NotFoundRunnableClass.class.getName(), "");
      Assert.assertEquals(HttpURLConnection.HTTP_BAD_REQUEST, notFoundResp.getResponseCode());

      HttpResponse notImplResp = executeTask(uri, UnsupportedOpRunnableClass.class.getName(), "");
      Assert.assertEquals(HttpURLConnection.HTTP_NOT_IMPLEMENTED, notImplResp.getResponseCode());

      // Verify runningRequestCount was decremented after each failure (no 429 slot leak).
      HttpResponse okResp = executeTask(uri, TestRunnableClass.class.getName(), "0");
      Assert.assertEquals(HttpURLConnection.HTTP_OK, okResp.getResponseCode());
      Assert.assertEquals("0", okResp.getResponseBodyAsString());
    } finally {
      Services.stopAndWait(reusableWorker);
    }
  }

  private void assertErrorResponseAndTermination(Class<? extends RunnableTask> taskClass,
      int expectedStatus, String expectedExceptionClass, String expectedMessage) throws Exception {
    InetSocketAddress addr = taskWorkerService.getBindAddress();
    URI uri = URI.create(String.format("http://%s:%s", addr.getHostName(), addr.getPort()));
    HttpResponse response = executeTask(uri, taskClass.getName(), "");
    Assert.assertEquals(expectedStatus, response.getResponseCode());
    BasicThrowable basicThrowable = GSON.fromJson(response.getResponseBodyAsString(),
        BasicThrowable.class);
    Assert.assertEquals(expectedExceptionClass, basicThrowable.getClassName());
    Assert.assertEquals(expectedMessage, basicThrowable.getMessage());
    TaskWorkerTestUtil.waitForServiceCompletion(serviceCompletionFuture);
    Assert.assertEquals(Service.State.TERMINATED, taskWorkerService.state());
  }

  private HttpResponse executeTask(URI uri, String className, String param) throws IOException {
    RunnableTaskRequest req = RunnableTaskRequest.getBuilder(className)
        .withParam(param).withNamespace("testNamespace").build();
    return HttpRequests.execute(
        HttpRequest.post(uri.resolve("/v3Internal/worker/run").toURL())
            .withBody(GSON.toJson(req)).build(),
        new DefaultHttpRequestConfig(false));
  }

  @Test
  public void testNoStatusHeaderWithoutTaskWorkerManager() throws IOException {
    HttpResponse response = runTask(taskWorkerService, "100");

    Assert.assertEquals(HttpURLConnection.HTTP_OK, response.getResponseCode());
    Assert.assertNull(statusHeader(response));
  }

  @Test
  public void testRunningStatusWhileTheWorkerKeepsRunning() throws Exception {
    CConfiguration cConf = createTaskWorkerManagerCConf();
    cConf.setInt(Constants.TaskWorker.CONTAINER_KILL_AFTER_REQUEST_COUNT, 10);
    TaskWorkerService service = startService(cConf);
    try {
      HttpResponse success = runTask(service, "100");
      Assert.assertEquals(HttpURLConnection.HTTP_OK, success.getResponseCode());
      Assert.assertEquals("RUNNING", statusHeader(success));

      // No user code ran, so the worker keeps running.
      HttpResponse badRequest = runTask(service, RunnableTaskRequest.getBuilder("NoClass")
          .withNamespace("testNamespace").withParam("100").build());
      Assert.assertEquals(HttpURLConnection.HTTP_BAD_REQUEST, badRequest.getResponseCode());
      Assert.assertEquals("RUNNING", statusHeader(badRequest));
    } finally {
      Services.stopAndWait(service);
    }
  }

  @Test
  public void testTerminatingStatusOnTheTaskThatRestartsTheWorker() throws Exception {
    CConfiguration cConf = createTaskWorkerManagerCConf();
    cConf.setInt(Constants.TaskWorker.CONTAINER_KILL_AFTER_REQUEST_COUNT, 2);
    TaskWorkerService service = startService(cConf);

    HttpResponse first = runTask(service, "100");
    Assert.assertEquals("RUNNING", statusHeader(first));

    // The second task reaches the kill count, so its own response says the worker is restarting.
    HttpResponse second = runTask(service, "100");
    Assert.assertEquals(HttpURLConnection.HTTP_OK, second.getResponseCode());
    Assert.assertEquals("100", second.getResponseBodyAsString());
    Assert.assertEquals("TERMINATING", statusHeader(second));
    TaskWorkerTestUtil.waitForServiceCompletion(serviceCompletionFuture);
    Assert.assertEquals(Service.State.TERMINATED, service.state());
  }

  @Test
  public void testCapacityRejectionReportsRunning() throws Exception {
    CConfiguration cConf = createTaskWorkerManagerCConf();
    cConf.setInt(Constants.TaskWorker.CONTAINER_KILL_AFTER_REQUEST_COUNT, 10);
    // With the task worker manager, isolation no longer forces one task at a time.
    cConf.setInt(TaskWorker.REQUEST_LIMIT, 1);
    TaskWorkerService service = startService(cConf);
    try {
      // One slot, so one of two concurrent tasks is rejected.
      List<Callable<HttpResponse>> calls = new ArrayList<>();
      for (int i = 0; i < 2; i++) {
        calls.add(() -> runTask(service, "1000"));
      }
      List<Future<HttpResponse>> responses = Executors.newFixedThreadPool(2).invokeAll(calls);

      List<Integer> codes = new ArrayList<>();
      for (Future<HttpResponse> response : responses) {
        codes.add(response.get().getResponseCode());
        // The rejected task was never admitted and the worker isn't restarting.
        Assert.assertEquals("RUNNING", statusHeader(response.get()));
      }
      Assert.assertTrue(codes.contains(HttpURLConnection.HTTP_OK));
      Assert.assertTrue(codes.contains(HttpResponseStatus.TOO_MANY_REQUESTS.code()));
    } finally {
      Services.stopAndWait(service);
    }
  }

  @Test
  public void testTerminatingStatusOnceARestartIsScheduled() throws Exception {
    CConfiguration cConf = createTaskWorkerManagerCConf();
    cConf.setInt(Constants.TaskWorker.CONTAINER_KILL_AFTER_REQUEST_COUNT, 10);
    // The restart is scheduled after a whole number of seconds drawn from [(int) 3.6, (int) 4.4),
    // so 3s in, while the long task below still runs.
    cConf.setInt(Constants.TaskWorker.CONTAINER_KILL_AFTER_DURATION_SECOND, 4);
    cConf.setInt(TaskWorker.REQUEST_LIMIT, 1);
    TaskWorkerService service = startService(cConf);

    Future<HttpResponse> longTask =
        Executors.newSingleThreadExecutor().submit(() -> runTask(service, "6000"));
    // Let the long task take the worker's only slot first, well before the restart is scheduled.
    TimeUnit.SECONDS.sleep(1);

    // Every other task is rejected while the long one runs: RUNNING at first, then TERMINATING
    // once the restart is scheduled.
    HttpResponse rejection = runTask(service, "0");
    long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(10);
    while (!"TERMINATING".equals(statusHeader(rejection))) {
      Assert.assertEquals(HttpResponseStatus.TOO_MANY_REQUESTS.code(),
          rejection.getResponseCode());
      Assert.assertEquals("RUNNING", statusHeader(rejection));
      Assert.assertTrue("No TERMINATING status after 10s", System.currentTimeMillis() < deadline);
      TimeUnit.MILLISECONDS.sleep(100);
      rejection = runTask(service, "0");
    }
    Assert.assertEquals(HttpResponseStatus.TOO_MANY_REQUESTS.code(), rejection.getResponseCode());

    // The long task still completes, and its response also reports the pending restart.
    HttpResponse longTaskResponse = longTask.get(15, TimeUnit.SECONDS);
    Assert.assertEquals(HttpURLConnection.HTTP_OK, longTaskResponse.getResponseCode());
    Assert.assertEquals("TERMINATING", statusHeader(longTaskResponse));
    TaskWorkerTestUtil.waitForServiceCompletion(serviceCompletionFuture);
    Assert.assertEquals(Service.State.TERMINATED, service.state());
  }

  /** Returns a configuration with the task worker manager, and so the status header, enabled. */
  private CConfiguration createTaskWorkerManagerCConf() {
    CConfiguration cConf = createCConf();
    cConf.setBoolean("feature." + Feature.TASK_WORKER_MANAGER.getFeatureFlagString(), true);
    cConf.setBoolean(Constants.Security.Authorization.ENABLED, true);
    return cConf;
  }

  /** Starts a task worker and points {@link #serviceCompletionFuture} at it. */
  private TaskWorkerService startService(CConfiguration cConf) {
    InMemoryDiscoveryService discoveryService = new InMemoryDiscoveryService();
    TaskWorkerService service = new TaskWorkerService(
        cConf, createSConf(), discoveryService, discoveryService,
        metricsCollectionService,
        new CommonNettyHttpServiceFactory(cConf, metricsCollectionService,
            auditLogContexts -> {}, aeadCipher));
    serviceCompletionFuture = TaskWorkerTestUtil.getServiceCompletionFuture(service);
    Services.startAndWait(service);
    return service;
  }

  private static HttpResponse runTask(TaskWorkerService service, String sleepMillis)
      throws IOException {
    return runTask(service, RunnableTaskRequest.getBuilder(TestRunnableClass.class.getName())
        .withParam(sleepMillis).withNamespace("testNamespace").build());
  }

  private static HttpResponse runTask(TaskWorkerService service, RunnableTaskRequest request)
      throws IOException {
    InetSocketAddress addr = service.getBindAddress();
    URI uri = URI.create(String.format("http://%s:%s", addr.getHostName(), addr.getPort()));
    return HttpRequests.execute(
        HttpRequest.post(uri.resolve("/v3Internal/worker/run").toURL())
            .withBody(GSON.toJson(request)).build(),
        new DefaultHttpRequestConfig(false));
  }

  /** Returns the worker status header of {@code response}, or null if it has none. */
  @Nullable
  private static String statusHeader(HttpResponse response) {
    for (Map.Entry<String, String> header : response.getHeaders().entries()) {
      if (Constants.TaskWorkerManager.HEADER_TASK_WORKER_STATUS.equalsIgnoreCase(
          header.getKey())) {
        return header.getValue();
      }
    }
    return null;
  }

  public static class TestRunnableClass implements RunnableTask {

    @Override
    public void run(RunnableTaskContext context) throws Exception {
      if (!context.getParam().equals("")) {
        Thread.sleep(Integer.parseInt(context.getParam()));
      }
      context.writeResult(context.getParam().getBytes(StandardCharsets.UTF_8));
    }
  }

  public static class BadRequestRunnableClass implements RunnableTask {
    @Override
    public void run(RunnableTaskContext context) throws Exception {
      throw new BadRequestException("bad request failure");
    }
  }

  public static class NotFoundRunnableClass implements RunnableTask {
    @Override
    public void run(RunnableTaskContext context) throws Exception {
      throw new NotFoundException("not found failure");
    }
  }

  public static class UnsupportedOpRunnableClass implements RunnableTask {
    @Override
    public void run(RunnableTaskContext context) throws Exception {
      throw new UnsupportedOperationException("unsupported failure");
    }
  }

  public class NoExitSecurityManager extends SecurityManager {

    @Override
    public void checkExit(int status) {
      throw new SecurityException("System.exit attempted, status=" + status);
    }

    @Override
    public void checkPermission(java.security.Permission perm) {
      // allow everything else
    }
  }
}
