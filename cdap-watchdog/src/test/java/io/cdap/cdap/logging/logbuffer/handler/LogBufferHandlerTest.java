/*
 * Copyright © 2019-2022 Cask Data, Inc.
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

package io.cdap.cdap.logging.logbuffer.handler;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.LoggingEvent;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.cdap.cdap.api.metrics.MetricsContext;
import io.cdap.cdap.api.metrics.NoopMetricsContext;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.HttpExceptionHandler;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.internal.remote.DefaultInternalAuthenticator;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.logging.LoggingContext;
import io.cdap.cdap.common.logging.ServiceLoggingContext;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.common.utils.Tasks;
import io.cdap.cdap.logging.appender.LogMessage;
import io.cdap.cdap.logging.appender.remote.RemoteLogAppender;
import io.cdap.cdap.logging.context.SparkLoggingContext;
import io.cdap.cdap.logging.context.WorkerLoggingContext;
import io.cdap.cdap.logging.context.WorkflowLoggingContext;
import io.cdap.cdap.logging.context.WorkflowProgramLoggingContext;
import io.cdap.cdap.logging.logbuffer.ConcurrentLogBufferWriter;
import io.cdap.cdap.logging.logbuffer.MockCheckpointManager;
import io.cdap.cdap.logging.pipeline.LogPipelineTestUtil;
import io.cdap.cdap.logging.pipeline.LogProcessorPipelineContext;
import io.cdap.cdap.logging.pipeline.MockAppender;
import io.cdap.cdap.logging.pipeline.logbuffer.LogBufferPipelineConfig;
import io.cdap.cdap.logging.pipeline.logbuffer.LogBufferProcessorPipeline;
import io.cdap.cdap.logging.serialize.LoggingEventSerializer;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.security.auth.context.AuthenticationTestContext;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.io.DatumWriter;
import org.apache.avro.io.Encoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.twill.discovery.Discoverable;
import org.apache.twill.discovery.InMemoryDiscoveryService;
import org.junit.Assert;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Mockito;

/**
 * Tests for {@link LogBufferHandler}.
 */
public class LogBufferHandlerTest {
  private static final MetricsContext NO_OP_METRICS_CONTEXT = new NoopMetricsContext();

  @ClassRule
  public static final TemporaryFolder TMP_FOLDER = new TemporaryFolder();

  @Test
  public void testHandler() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    String absolutePath = TMP_FOLDER.newFolder().getAbsolutePath();
    cConf.set(Constants.LogBuffer.LOG_BUFFER_BASE_DIR, absolutePath);
    cConf.setLong(Constants.LogBuffer.LOG_BUFFER_MAX_FILE_SIZE_BYTES, 100000);

    LoggerContext loggerContext = LogPipelineTestUtil
      .createLoggerContext("WARN", ImmutableMap.of("test.logger", "INFO"), MockAppender.class.getName());
    final MockAppender appender =
      LogPipelineTestUtil.getAppender(loggerContext.getLogger(ch.qos.logback.classic.Logger.ROOT_LOGGER_NAME),
                                      "Test", MockAppender.class);

    LogBufferProcessorPipeline pipeline = getLogPipeline(loggerContext);
    Services.startAndWait(pipeline);

    ConcurrentLogBufferWriter writer = new ConcurrentLogBufferWriter(cConf, ImmutableList.of(pipeline), () -> { });

    NettyHttpService httpService = NettyHttpService.builder("RemoteAppenderTest")
      .setHttpHandlers(new LogBufferHandler(writer,
          allowedTiers -> new VerifiedCaller.Builder(
              CallerTrustTier.SYSTEM, "test").build(),
          cConf.getInt(Constants.Logging.NUM_PARTITIONS)))
      .setExceptionHandler(new HttpExceptionHandler())
      .build();

    httpService.start();

    RemoteLogAppender remoteLogAppender = getRemoteAppender(cConf, httpService);
    remoteLogAppender.start();

    List<ILoggingEvent> events = getLoggingEvents();
    WorkerLoggingContext loggingContext =
      new WorkerLoggingContext("default", "app1", "worker1", "run1", "instance1");
    for (int i = 0; i < 1000; i++) {
      remoteLogAppender.append(new LogMessage(events.get(i % events.size()), loggingContext));
    }

    Tasks.waitFor(1000, () -> appender.getEvents().size(), 120, TimeUnit.SECONDS, 100, TimeUnit.MILLISECONDS);

    remoteLogAppender.stop();
    httpService.stop();
    Services.stopAndWait(pipeline);
    loggerContext.stop();
  }

  @Test(expected = IllegalArgumentException.class)
  public void testNonPositivePartitionsRejected() {
    new LogBufferHandler(Mockito.mock(ConcurrentLogBufferWriter.class),
        allowed -> new VerifiedCaller.Builder(CallerTrustTier.SYSTEM, "sys").build(), 0);
  }

  @Test
  public void testPublishEnforcesPartitionBoundsAndMdcContextOwnership() throws Exception {
    ConcurrentLogBufferWriter writer = Mockito.mock(ConcurrentLogBufferWriter.class);
    AtomicReference<VerifiedCaller> activeCaller = new AtomicReference<>();
    LogBufferHandler handler = new LogBufferHandler(writer, allowed -> {
      VerifiedCaller c = activeCaller.get();
      if (c == null || !allowed.contains(c.getTrustTier())) {
        throw new UnauthorizedException("Forbidden");
      }
      return c;
    }, 4);

    ProgramRunId boundSparkRun = new NamespaceId("ns1").app("app1").spark("sp1").run("run-1");
    ProgramRunId boundWorkflowRun = new NamespaceId("ns1").app("app1").workflow("wf1").run("run-w");

    // 1. Out-of-bounds partition rejected with 400
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.SYSTEM, "sys").build());
    assertThrows(BadRequestException.class, () -> handler.publish(
        encodeBatch(new ServiceLoggingContext("system", "services", "appfabric")),
        Mockito.mock(HttpResponder.class), -1));
    assertThrows(BadRequestException.class, () -> handler.publish(
        encodeBatch(new ServiceLoggingContext("system", "services", "appfabric")),
        Mockito.mock(HttpResponder.class), 4));

    // 2. RUNTIME caller allowed for its own bound run, rejected for foreign namespace/app/run/program/service
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.RUNTIME, "runtime")
        .setBoundRunId(boundSparkRun).build());
    HttpResponder okRuntime = Mockito.mock(HttpResponder.class);
    handler.publish(encodeBatch(new SparkLoggingContext("ns1", "app1", "sp1", "run-1")),
        okRuntime, 0);
    Mockito.verify(okRuntime).sendStatus(HttpResponseStatus.OK);

    assertThrows(UnauthorizedException.class, () -> handler.publish(
        encodeBatch(new SparkLoggingContext("ns2", "app1", "sp1", "run-1")),
        Mockito.mock(HttpResponder.class), 0));
    assertThrows(UnauthorizedException.class, () -> handler.publish(
        encodeBatch(new SparkLoggingContext("ns1", "app2", "sp1", "run-1")),
        Mockito.mock(HttpResponder.class), 0));
    assertThrows(UnauthorizedException.class, () -> handler.publish(
        encodeBatch(new SparkLoggingContext("ns1", "app1", "sp1", "run-other")),
        Mockito.mock(HttpResponder.class), 0));
    assertThrows(UnauthorizedException.class, () -> handler.publish(
        encodeBatch(new SparkLoggingContext("ns1", "app1", "sp-other", "run-1")),
        Mockito.mock(HttpResponder.class), 0));
    assertThrows(UnauthorizedException.class, () -> handler.publish(
        encodeBatch(new ServiceLoggingContext("system", "services", "appfabric")),
        Mockito.mock(HttpResponder.class), 0));

    // Spoofing another program type or WorkflowProgramLoggingContext from a SPARK RUNTIME token -> 403
    assertThrows(UnauthorizedException.class, () -> handler.publish(
        encodeBatch(new WorkerLoggingContext("ns1", "app1", "sp1", "run-1", "0")),
        Mockito.mock(HttpResponder.class), 0));
    assertThrows(UnauthorizedException.class, () -> handler.publish(
        encodeBatch(new WorkflowProgramLoggingContext(
            "ns1", "app1", "sp1", "run-1", ProgramType.SPARK, "victimSpark", "victimRun")),
        Mockito.mock(HttpResponder.class), 0));

    // Conflicting extra identity MDC key attached to a valid SPARK context -> 403
    Map<String, String> conflictingMdc = new HashMap<>(
        new SparkLoggingContext("ns1", "app1", "sp1", "run-1").getSystemTagsAsString());
    conflictingMdc.put(WorkflowLoggingContext.TAG_WORKFLOW_ID, "forgedWf");
    assertThrows(UnauthorizedException.class, () -> handler.publish(
        encodeRawMdcBatch(conflictingMdc), Mockito.mock(HttpResponder.class), 0));

    // Workflow RUNTIME caller may publish workflow and inner workflow-program logs for its own
    // workflow, but not for another workflow or standalone program
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.RUNTIME, "runtime")
        .setBoundRunId(boundWorkflowRun).build());
    HttpResponder okWorkflow = Mockito.mock(HttpResponder.class);
    handler.publish(encodeBatch(new WorkflowLoggingContext("ns1", "app1", "wf1", "run-w")),
        okWorkflow, 1);
    Mockito.verify(okWorkflow).sendStatus(HttpResponseStatus.OK);
    HttpResponder okWorkflowInner = Mockito.mock(HttpResponder.class);
    handler.publish(encodeBatch(new WorkflowProgramLoggingContext(
        "ns1", "app1", "wf1", "run-w", ProgramType.SPARK, "innerSp", "innerRun")),
        okWorkflowInner, 1);
    Mockito.verify(okWorkflowInner).sendStatus(HttpResponseStatus.OK);

    assertThrows(UnauthorizedException.class, () -> handler.publish(
        encodeBatch(new WorkflowLoggingContext("ns1", "app1", "wf-other", "run-w")),
        Mockito.mock(HttpResponder.class), 1));
    assertThrows(UnauthorizedException.class, () -> handler.publish(
        encodeBatch(new SparkLoggingContext("ns1", "app1", "wf1", "run-w")),
        Mockito.mock(HttpResponder.class), 1));

    // Malformed outer Avro bytes -> 400 BadRequestException (not 500)
    assertThrows(BadRequestException.class, () -> handler.publish(
        new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST,
            "/v1/logs/partitions/0/publish",
            Unpooled.wrappedBuffer(new byte[]{(byte) 0xFF, (byte) 0xFF, (byte) 0xFF})),
        Mockito.mock(HttpResponder.class), 0));

    // 3. TASK_WORKER caller may publish only task.worker system service logs
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.TASK_WORKER, "task.worker")
        .setPodId("tw-0").build());
    HttpResponder okTaskWorker = Mockito.mock(HttpResponder.class);
    handler.publish(encodeBatch(new ServiceLoggingContext("system", "services", "task.worker")),
        okTaskWorker, 0);
    Mockito.verify(okTaskWorker).sendStatus(HttpResponseStatus.OK);

    assertThrows(UnauthorizedException.class, () -> handler.publish(
        encodeBatch(new ServiceLoggingContext("system", "services", "appfabric")),
        Mockito.mock(HttpResponder.class), 0));
    assertThrows(UnauthorizedException.class, () -> handler.publish(
        encodeBatch(new SparkLoggingContext("ns1", "app1", "sp1", "run-1")),
        Mockito.mock(HttpResponder.class), 0));

    // 4. PREVIEW_RUNNER caller may publish only preview.runner / preview system service logs
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.PREVIEW_RUNNER, "preview.runner")
        .setPodId("pr-0").build());
    HttpResponder okPreview = Mockito.mock(HttpResponder.class);
    handler.publish(encodeBatch(new ServiceLoggingContext("system", "services", "preview.runner")),
        okPreview, 0);
    Mockito.verify(okPreview).sendStatus(HttpResponseStatus.OK);

    // Mixed batch containing a valid service log + a program log is rejected with 403
    assertThrows(UnauthorizedException.class, () -> handler.publish(
        encodeBatch(
            new ServiceLoggingContext("system", "services", "preview.runner"),
            new SparkLoggingContext("ns1", "app1", "sp1", "run-1")),
        Mockito.mock(HttpResponder.class), 0));

    assertThrows(UnauthorizedException.class, () -> handler.publish(
        encodeBatch(new ServiceLoggingContext("system", "services", "router")),
        Mockito.mock(HttpResponder.class), 0));
  }

  @Test
  public void testRemoteLogAppenderFiltersPreviewContextsAndDropsForbiddenBatches()
      throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.LogBuffer.LOG_BUFFER_BASE_DIR, TMP_FOLDER.newFolder().getAbsolutePath());
    cConf.setInt(Constants.Logging.NUM_PARTITIONS, 2);

    AtomicInteger acceptedEvents = new AtomicInteger();
    ConcurrentLogBufferWriter countingWriter = Mockito.mock(ConcurrentLogBufferWriter.class);
    Mockito.doAnswer(invocation -> {
      Iterable<?> req = (Iterable<?>) invocation.getArguments()[0];
      for (Object ignored : req) {
        acceptedEvents.incrementAndGet();
      }
      return null;
    }).when(countingWriter).process(Mockito.any());

    NettyHttpService httpService = NettyHttpService.builder("RemoteAppenderFilterTest")
        .setHttpHandlers(new LogBufferHandler(countingWriter,
            allowed -> new VerifiedCaller.Builder(CallerTrustTier.PREVIEW_RUNNER, "preview.runner")
                .setPodId("pr-0").build(),
            cConf.getInt(Constants.Logging.NUM_PARTITIONS)))
        .setExceptionHandler(new HttpExceptionHandler())
        .build();
    httpService.start();
    try {
      InMemoryDiscoveryService discoveryService = new InMemoryDiscoveryService();
      discoveryService.register(
          new Discoverable(Constants.Service.LOGSAVER, httpService.getBindAddress()));
      RemoteClientFactory remoteClientFactory = new RemoteClientFactory(
          discoveryService, new DefaultInternalAuthenticator(new AuthenticationTestContext()));

      // 1. Filtered appender drops preview program logs client-side and publishes service logs cleanly
      RemoteLogAppender filteredAppender = new RemoteLogAppender(cConf, remoteClientFactory, null,
          ctx -> ctx instanceof ServiceLoggingContext);
      filteredAppender.start();
      try {
        ILoggingEvent event = createLoggingEvent("test.logger", Level.INFO, "msg",
            System.currentTimeMillis());
        filteredAppender.append(new LogMessage(event,
            new SparkLoggingContext("ns1", "previewApp", "sp1", "run-1")));
        filteredAppender.append(new LogMessage(event,
            new ServiceLoggingContext("system", "services", "preview.runner")));
        Tasks.waitFor(1, acceptedEvents::get, 15, TimeUnit.SECONDS, 50, TimeUnit.MILLISECONDS);
      } finally {
        filteredAppender.stop();
      }

      // 2. Unfiltered appender hitting HTTP 403 drops the forbidden batch instead of wedging forever
      RemoteLogAppender unfilteredAppender = new RemoteLogAppender(cConf, remoteClientFactory);
      unfilteredAppender.start();
      try {
        ILoggingEvent event = createLoggingEvent("test.logger", Level.INFO, "msg",
            System.currentTimeMillis());
        unfilteredAppender.append(new LogMessage(event,
            new SparkLoggingContext("ns1", "app1", "sp1", "run-1")));
        // Give the publisher a moment to hit 403 and drop the bad batch, then send a valid batch
        TimeUnit.MILLISECONDS.sleep(200);
        unfilteredAppender.append(new LogMessage(event,
            new ServiceLoggingContext("system", "services", "preview.runner")));
        Tasks.waitFor(2, acceptedEvents::get, 15, TimeUnit.SECONDS, 50, TimeUnit.MILLISECONDS);
      } finally {
        unfilteredAppender.stop();
      }
    } finally {
      httpService.stop();
    }
  }

  private FullHttpRequest encodeBatch(LoggingContext... loggingContexts) throws Exception {
    LoggingEventSerializer serializer = new LoggingEventSerializer();
    ILoggingEvent event = createLoggingEvent("test.logger", Level.INFO, "msg",
        System.currentTimeMillis());
    List<ByteBuffer> encodedEvents = new ArrayList<>(loggingContexts.length);
    for (LoggingContext loggingContext : loggingContexts) {
      encodedEvents.add(ByteBuffer.wrap(serializer.toBytes(new LogMessage(event, loggingContext))));
    }
    return buildAvroBatchRequest(encodedEvents);
  }

  private FullHttpRequest encodeRawMdcBatch(Map<String, String> mdc) throws Exception {
    LoggingEventSerializer serializer = new LoggingEventSerializer();
    LoggingEvent event = (LoggingEvent) createLoggingEvent("test.logger", Level.INFO, "msg",
        System.currentTimeMillis());
    event.setMDCPropertyMap(mdc);
    byte[] encodedEvent = serializer.toBytes(event);
    return buildAvroBatchRequest(Collections.singletonList(ByteBuffer.wrap(encodedEvent)));
  }

  private FullHttpRequest buildAvroBatchRequest(List<ByteBuffer> encodedEvents) throws Exception {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    Encoder encoder = EncoderFactory.get().directBinaryEncoder(out, null);
    DatumWriter<List<ByteBuffer>> writer = new GenericDatumWriter<>(
        Schema.createArray(Schema.create(Schema.Type.BYTES)));
    writer.write(encodedEvents, encoder);
    encoder.flush();
    return new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST,
        "/v1/logs/partitions/0/publish", Unpooled.wrappedBuffer(out.toByteArray()));
  }

  private interface ThrowingAction {
    void run() throws Exception;
  }

  private void assertThrows(Class<? extends Throwable> expectedType, ThrowingAction action) {
    try {
      action.run();
      Assert.fail("Expected " + expectedType.getSimpleName());
    } catch (Throwable t) {
      Assert.assertTrue("Expected " + expectedType.getSimpleName() + ", got " + t,
          expectedType.isInstance(t));
    }
  }

  private RemoteLogAppender getRemoteAppender(CConfiguration cConf, NettyHttpService httpService) {
    InMemoryDiscoveryService discoveryService = new InMemoryDiscoveryService();
    discoveryService.register(new Discoverable(Constants.Service.LOGSAVER, httpService.getBindAddress()));
    RemoteClientFactory remoteClientFactory =
      new RemoteClientFactory(discoveryService, new DefaultInternalAuthenticator(new AuthenticationTestContext()));
    return new RemoteLogAppender(cConf, remoteClientFactory);
  }

  private LogBufferProcessorPipeline getLogPipeline(LoggerContext loggerContext) {
    MockCheckpointManager checkpointManager = new MockCheckpointManager();
    LogBufferPipelineConfig config = new LogBufferPipelineConfig(1024L, 300L, 500L, 4);
    loggerContext.start();
    return new LogBufferProcessorPipeline(
      new LogProcessorPipelineContext(CConfiguration.create(), "test", loggerContext, NO_OP_METRICS_CONTEXT, 0),
      config, checkpointManager, 0);
  }

  private ImmutableList<ILoggingEvent> getLoggingEvents() {
    long now = System.currentTimeMillis();
    return ImmutableList.of(
      createLoggingEvent("test.logger", Level.INFO, "0", now - 1000),
      createLoggingEvent("test.logger", Level.INFO, "1", now - 900),
      createLoggingEvent("test.logger", Level.INFO, "2", now - 700),
      createLoggingEvent("test.logger", Level.INFO, "4", now - 500),
      createLoggingEvent("test.logger", Level.INFO, "5", now - 100));
  }

  /**
   * Creates a new {@link ILoggingEvent} with the given information.
   */
  private static ILoggingEvent createLoggingEvent(String loggerName, Level level, String message, long timestamp) {
    LoggingEvent event = new LoggingEvent();
    event.setLevel(level);
    event.setLoggerName(loggerName);
    event.setMessage(message);
    event.setTimeStamp(timestamp);
    event.setCallerData(new StackTraceElement[]{
      new StackTraceElement("com.Class1", "methodName1", "fileName1", 10),
      null,
      new StackTraceElement("com.Class2", "methodName2", "fileName2", 20),
      new StackTraceElement("com.Class3",  "methodName3", null, 30),
      null
    });
    return event;
  }
}
