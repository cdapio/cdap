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

package io.cdap.cdap.internal.app.runtime.monitor;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.inject.Inject;
import io.cdap.cdap.api.common.Bytes;
import io.cdap.cdap.api.messaging.MessagingContext;
import io.cdap.cdap.api.messaging.TopicNotFoundException;
import io.cdap.cdap.api.security.AccessException;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.io.Closeables;
import io.cdap.cdap.internal.app.runtime.monitor.RuntimeProgramStatusValidator.Action;
import io.cdap.cdap.messaging.context.MultiThreadMessagingContext;
import io.cdap.cdap.messaging.spi.MessagingService;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.proto.id.TopicId;
import io.cdap.cdap.security.authorization.AuthorizationUtil;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.BodyConsumer;
import io.cdap.http.HandlerContext;
import io.cdap.http.HttpResponder;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufInputStream;
import io.netty.buffer.CompositeByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.EOFException;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Set;
import javax.annotation.Nullable;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import javax.ws.rs.core.MediaType;
import org.apache.avro.Schema;
import org.apache.avro.io.Decoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.twill.filesystem.Location;
import org.apache.twill.filesystem.LocationFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The http handler for handling runtime requests from the program runtime.
 */
@Path(Constants.Gateway.INTERNAL_API_VERSION_3
    + "/runtime/namespaces/{namespace}/apps/{app}/versions/{version}/{program-type}/{program}/runs/{run}")
public class RuntimeHandler extends AbstractHttpHandler {

  private static final Logger LOG = LoggerFactory.getLogger(RuntimeHandler.class);

  private final MessagingContext messagingContext;
  private final RuntimeRequestValidator requestValidator;
  private final RemoteExecutionLogProcessor logProcessor;
  private final RuntimeMessageValidator messageValidator;
  private final RuntimeProgramStatusValidator programStatusValidator;
  private final RuntimeValidationReporter validationReporter;
  private final String logsTopicPrefix;
  private final boolean eventLogsEnabled;
  private final Location eventLogsBaseLocation;
  private final Set<String> allowedTopics;

  /**
   * Constructs a {@link RuntimeHandler} with HTTP audit-log topics unconditionally excluded from
   * the allowed runtime relay topic set and per-message payload validation enabled.
   */
  @Inject
  RuntimeHandler(CConfiguration cConf, MessagingService messagingService,
      RemoteExecutionLogProcessor logProcessor, RuntimeRequestValidator requestValidator,
      LocationFactory locationFactory, RuntimeMessageValidator messageValidator,
      RuntimeProgramStatusValidator programStatusValidator,
      RuntimeValidationReporter validationReporter) {
    this.requestValidator = requestValidator;
    this.logProcessor = logProcessor;
    this.messageValidator = messageValidator;
    this.programStatusValidator = programStatusValidator;
    this.validationReporter = validationReporter;
    this.messagingContext = new MultiThreadMessagingContext(messagingService);
    this.logsTopicPrefix = cConf.get(Constants.Logging.TMS_TOPIC_PREFIX);
    this.eventLogsEnabled = cConf.getBoolean(Constants.AppFabric.SPARK_EVENT_LOGS_ENABLED);
    this.eventLogsBaseLocation = locationFactory.create(
        cConf.get(Constants.AppFabric.SPARK_EVENT_LOGS_DIR));
    this.allowedTopics = buildAllowedTopics(cConf);
  }

  /**
   * Builds the allowed runtime relay topics while unconditionally removing HTTP audit-log topics
   * (exact match or numeric partition suffixes {@code <topic><digits>}). Dataset access audit
   * messages on {@link Constants.Audit#TOPIC} remain gated by {@link RuntimeMessageValidator}.
   */
  private Set<String> buildAllowedTopics(CConfiguration cConf) {
    Set<String> topics = new HashSet<>(RuntimeMonitors.createTopicNameList(cConf));
    String auditLogEventTopic = cConf.getTrimmed(Constants.AuditLogging.AUDIT_LOG_EVENT_TOPIC);
    if (auditLogEventTopic != null && !auditLogEventTopic.isEmpty()) {
      topics.removeIf(t -> isAuditLogTopic(t, auditLogEventTopic));
    }
    return topics;
  }

  /**
   * Returns {@code true} if {@code topic} equals {@code baseTopic} or is a numeric partition
   * ({@code <baseTopic><digits>}) of {@code baseTopic}.
   */
  private static boolean isAuditLogTopic(String topic, String baseTopic) {
    if (!topic.startsWith(baseTopic)) {
      return false;
    }
    if (topic.length() == baseTopic.length()) {
      return true;
    }
    for (int i = baseTopic.length(); i < topic.length(); i++) {
      char c = topic.charAt(i);
      if (c < '0' || c > '9') {
        return false;
      }
    }
    return true;
  }

  @Override
  public void init(HandlerContext context) {
    super.init(context);

    // Make sure the schema is what we expected
    Schema schema = MonitorSchemas.V2.MonitorRequest.SCHEMA;
    if (schema == null) {
      throw new IllegalStateException("Missing MonitorRequest schema");
    }
    if (schema.getType() != Schema.Type.ARRAY
        || schema.getElementType().getType() != Schema.Type.BYTES) {
      throw new IllegalStateException("MonitorRequest schema should be an array of bytes");
    }

    if (eventLogsEnabled) {
      try {
        eventLogsBaseLocation.mkdirs();
      } catch (IOException e) {
        throw new RuntimeException(
            "Failed to create the spark event logs directory " + eventLogsBaseLocation, e);
      }
    }
  }

  /**
   * Handles call for writing to TMS from the program runtime for a given program run. The POST body
   * is an avro array of bytes.
   */
  @Path("/topics/{topic}")
  @POST
  public BodyConsumer writeMessages(HttpRequest request, HttpResponder responder,
      @PathParam("namespace") String namespace,
      @PathParam("app") String app,
      @PathParam("version") String version,
      @PathParam("program-type") String programType,
      @PathParam("program") String program,
      @PathParam("run") String run,
      @PathParam("topic") String topic) throws Exception {

    if (!"avro/binary".equals(request.headers().get(HttpHeaderNames.CONTENT_TYPE))) {
      throw new BadRequestException("Only avro/binary content type is supported.");
    }

    ApplicationId appId = new NamespaceId(namespace).app(app, version);
    ProgramRunId programRunId = new ProgramRunId(appId,
        ProgramType.valueOfCategoryName(programType, BadRequestException::new),
        program, run);
    ValidatedRuntimeRequest validated = requestValidator.validate(programRunId, request);

    if (!allowedTopics.contains(topic)) {
      throw new UnauthorizedException("Access denied for topic " + topic);
    }

    TopicId topicId = NamespaceId.SYSTEM.topic(topic);
    PayloadProcessor processor;
    if (topic.startsWith(logsTopicPrefix)) {
      processor = logProcessor::process;
    } else {
      processor = payloads -> publishAsSystem(topicId, payloads);
    }

    PayloadFilter payloadFilter = null;
    if (validated.isRuntimeToken()) {
      RuntimeMessageValidator.TopicKind topicKind = messageValidator.classifyTopic(topic);
      if (topicKind == RuntimeMessageValidator.TopicKind.PROGRAM_STATUS) {
        payloadFilter = new StatusPayloadFilter(
            programStatusValidator.newRequestValidator(validated.getTokenRunId(), topic));
      } else {
        payloadFilter = new MessagePayloadFilter(messageValidator, topicKind,
            validated.getTokenRunId(), topic, validationReporter);
      }
    }

    return new MessageBodyConsumer(topicId, processor, validated.getProgramRunInfo(),
        payloadFilter);
  }

  /**
   * Handles call for Spark event logs upload.
   */
  @Path("/spark-event-logs/{id}")
  @POST
  public BodyConsumer writeSparkEventLogs(HttpRequest request, HttpResponder responder,
      @PathParam("namespace") String namespace,
      @PathParam("app") String app,
      @PathParam("version") String version,
      @PathParam("program-type") String programType,
      @PathParam("program") String program,
      @PathParam("run") String run,
      @PathParam("id") String id) throws Exception {
    if (!eventLogsEnabled) {
      throw new UnsupportedOperationException("Spark event logs collection is not enabled");
    }

    if (!MediaType.APPLICATION_OCTET_STREAM.equals(
        request.headers().get(HttpHeaderNames.CONTENT_TYPE))) {
      throw new BadRequestException("Only application/octet-stream content type is supported.");
    }
    ApplicationId appId = new NamespaceId(namespace).app(app, version);
    ProgramRunId programRunId = new ProgramRunId(appId,
        ProgramType.valueOfCategoryName(programType, BadRequestException::new),
        program, run);
    requestValidator.validate(programRunId, request);

    Location location = eventLogsBaseLocation.append(
        String.format("%s-%s-%s-%s-%s", namespace, app, program, run, id));
    if (location.exists()) {
      LOG.debug("Deleting event logs location {} for program run {}", location, programRunId);
      location.delete(true);
    }
    OutputStream os = location.getOutputStream();

    return new BodyConsumer() {
      @Override
      public void chunk(ByteBuf request, HttpResponder responder) {
        try {
          request.readBytes(os, request.readableBytes());
        } catch (IOException e) {
          throw new RuntimeException("Failed to write spark event logs to " + location, e);
        }
      }

      @Override
      public void finished(HttpResponder responder) {
        try {
          os.close();
          responder.sendStatus(HttpResponseStatus.OK);
        } catch (IOException e) {
          throw new RuntimeException(
              "Failed to close spark event logs output stream for " + location, e);
        }
      }

      @Override
      public void handleError(Throwable cause) {
        LOG.error("Failed to write spark event logs for {}", programRunId, cause);
        Closeables.closeQuietly(os);
        try {
          location.delete();
        } catch (IOException e) {
          LOG.error("Failed to delete obsolete event logs location {}", location, e);
        }
      }
    };
  }

  private void publishAsSystem(TopicId topicId, Iterator<byte[]> payloads)
      throws IOException, BadRequestException, AccessException {
    try {
      AuthorizationUtil.<Void, Exception>callAsSystem(() -> {
        messagingContext.getDirectMessagePublisher().publish(
            topicId.getNamespace(), topicId.getTopic(), payloads);
        return null;
      });
    } catch (TopicNotFoundException e) {
      throw new BadRequestException(e);
    } catch (IOException | RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  /**
   * A {@link BodyConsumer} to consume request from program runtime for writing messages to TMS. It
   * decodes and write messages to TMS in a streaming micro-batching fashion.
   */
  private static final class MessageBodyConsumer extends BodyConsumer {

    private final TopicId topicId;
    private final PayloadProcessor payloadProcessor;
    @Nullable
    private final PayloadFilter payloadFilter;
    private final CompositeByteBuf buffer;
    private final DelegatingInputStream inputStream;
    private final Decoder decoder;
    private final List<byte[]> payloads;
    private ByteBuffer payload;
    private long items;
    private boolean waiting;
    private final ProgramRunInfo programRunInfo;
    private static final Gson GSON = new GsonBuilder()
        .create();

    MessageBodyConsumer(TopicId topicId, PayloadProcessor payloadProcessor,
        ProgramRunInfo programRunInfo, @Nullable PayloadFilter payloadFilter) {
      this.topicId = topicId;
      this.payloadProcessor = payloadProcessor;
      this.payloadFilter = payloadFilter;
      this.buffer = Unpooled.compositeBuffer();
      this.inputStream = new DelegatingInputStream(new ByteBufInputStream(buffer));
      this.decoder = DecoderFactory.get().directBinaryDecoder(inputStream, null);
      this.payloads = new LinkedList<>();
      this.items = -1L;
      this.programRunInfo = programRunInfo;
    }

    @Override
    public void chunk(ByteBuf request, HttpResponder responder) {
      if (waiting) {
        return;
      }
      buffer.discardReadComponents();
      buffer.addComponent(true, request.retain());
      inputStream.setDelegate(new ByteBufInputStream(buffer));
      try {
        try {
          while (inputStream.available() > 0) {
            if (items < 0) {
              // Read the initial array block
              inputStream.mark(buffer.readableBytes());
              items = decoder.readArrayStart();
            }

            // Decode element in the current array block
            while (items > 0) {
              inputStream.mark(buffer.readableBytes());

              // Read the payload size. If the buffer doesn't have that many bytes available, skip the decoding since
              // more bytes need to be received.
              long len = decoder.readLong();
              try {
                if (inputStream.available() < len) {
                  return;
                }
              } finally {
                inputStream.reset();
              }

              payload = decoder.readBytes(payload);
              byte[] bytes = Bytes.toBytes(payload);
              Action action = payloadFilter == null
                  ? Action.FORWARD : payloadFilter.filter(bytes);
              if (action == Action.WAIT) {
                waiting = true;
                break;
              }
              if (action == Action.FORWARD) {
                payloads.add(bytes);
              }
              items--;
            }

            if (!payloads.isEmpty()) {
              try {
                payloadProcessor.process(payloads.iterator());
                payloads.clear();
              } catch (IOException e) {
                // If we cannot process, just continue to keep buffering messages and retry at the next/finished called.
                LOG.debug("Failed to process payload for topic {}. Will be retried", topicId, e);
              }
            }

            if (waiting) {
              return;
            }

            // Read the next array block
            inputStream.mark(buffer.readableBytes());
            items = decoder.arrayNext();
          }
        } catch (EOFException e) {
          inputStream.reset();
        }
      } catch (IOException | BadRequestException | AccessException e) {
        if (payloadFilter != null) {
          payloadFilter.flushReport();
        }
        responder.sendString(HttpResponseStatus.BAD_REQUEST,
            "Failed to process request due to exception " + e.getMessage());
        throw new RuntimeException(e);
      }
    }

    @Override
    public void finished(HttpResponder responder) {
      try {
        if (payloadFilter != null) {
          payloadFilter.flushReport();
        }
        if (waiting) {
          if (!payloads.isEmpty()) {
            try {
              payloadProcessor.process(payloads.iterator());
              payloads.clear();
            } catch (IOException | BadRequestException | AccessException e) {
              LOG.debug("Failed to publish buffered payloads before waiting for topic {}",
                  topicId, e);
            }
          }
          responder.sendString(HttpResponseStatus.SERVICE_UNAVAILABLE,
              "Waiting for inner program run record");
          return;
        }
        if (payloads.isEmpty()) {
          responder.sendJson(HttpResponseStatus.OK,
              GSON.toJson(programRunInfo, ProgramRunInfo.class));
          return;
        }
        try {
          payloadProcessor.process(payloads.iterator());
          responder.sendJson(HttpResponseStatus.OK,
              GSON.toJson(programRunInfo, ProgramRunInfo.class));
        } catch (BadRequestException e) {
          responder.sendString(HttpResponseStatus.BAD_REQUEST, e.getMessage());
        } catch (UnauthorizedException e) {
          responder.sendString(HttpResponseStatus.FORBIDDEN, e.getMessage());
        } catch (IOException | AccessException e) {
          responder.sendString(HttpResponseStatus.SERVICE_UNAVAILABLE,
              "Failed to process all messages due to " + e.getMessage());
        }
      } finally {
        Closeables.closeQuietly(inputStream);
        buffer.release();
      }
    }

    @Override
    public void handleError(Throwable cause) {
      if (payloadFilter != null) {
        payloadFilter.flushReport();
      }
      LOG.error("Exception raised when processing message body for publishing to topic {}", topicId,
          cause);
    }
  }

  /**
   * Per-request filter for decoded TMS payloads from {@code RUNTIME}-token requests.
   */
  private interface PayloadFilter {

    Action filter(byte[] payload);

    /**
     * Finalizes per-request state and reports any aggregated validation drops.
     */
    void flushReport();
  }

  /**
   * Per-request payload filter that applies {@link RuntimeMessageValidator} and aggregates drop
   * counts so that drops are reported once per request.
   */
  private static final class MessagePayloadFilter implements PayloadFilter {

    private final RuntimeMessageValidator validator;
    private final RuntimeMessageValidator.TopicKind topicKind;
    private final ProgramRunId tokenRunId;
    private final String topic;
    private final RuntimeValidationReporter reporter;
    private final boolean enforcing;
    private long droppedCount;

    MessagePayloadFilter(RuntimeMessageValidator validator,
        RuntimeMessageValidator.TopicKind topicKind, ProgramRunId tokenRunId,
        String topic, RuntimeValidationReporter reporter) {
      this.validator = validator;
      this.topicKind = topicKind;
      this.tokenRunId = tokenRunId;
      this.topic = topic;
      this.reporter = reporter;
      this.enforcing = reporter.isValidationEnabled();
    }

    @Override
    public Action filter(byte[] payload) {
      RuntimeMessageValidator.Decision decision =
          validator.validate(topicKind, payload, tokenRunId);
      switch (decision) {
        case ACCEPT:
          return Action.FORWARD;
        case DROP_SILENTLY:
          return enforcing ? Action.SKIP : Action.FORWARD;
        case DROP_AND_COUNT:
        default:
          droppedCount++;
          return enforcing ? Action.SKIP : Action.FORWARD;
      }
    }

    @Override
    public void flushReport() {
      RuntimeValidationFailure failure = topicKind.getFailure();
      if (droppedCount > 0L && failure != null) {
        long count = droppedCount;
        droppedCount = 0L;
        reporter.reportMessageDrops(failure, tokenRunId, topic, count);
      }
    }
  }

  /**
   * Per-request payload filter delegating program-status topics to
   * {@link RuntimeProgramStatusValidator.RequestValidator}.
   */
  private static final class StatusPayloadFilter implements PayloadFilter {

    private final RuntimeProgramStatusValidator.RequestValidator requestValidator;

    StatusPayloadFilter(RuntimeProgramStatusValidator.RequestValidator requestValidator) {
      this.requestValidator = requestValidator;
    }

    @Override
    public Action filter(byte[] payload) {
      return requestValidator.apply(payload);
    }

    @Override
    public void flushReport() {
      requestValidator.finish();
    }
  }

  /**
   * An {@link InputStream} that delegates all operations to another {@link InputStream}.
   */
  private static final class DelegatingInputStream extends FilterInputStream {

    DelegatingInputStream(InputStream delegate) {
      super(delegate);
    }

    void setDelegate(InputStream delegate) {
      Closeables.closeQuietly(in);
      in = delegate;
    }
  }

  /**
   * An internal interface for processing payloads received from the {@link
   * #writeMessages(HttpRequest, HttpResponder, String, String, String, String, String, String,
   * String)} call.
   */
  private interface PayloadProcessor {

    /**
     * Process the given payload.
     *
     * @throws IOException if there is error when processing the payload
     * @throws BadRequestException if the request is invalid
     */
    void process(Iterator<byte[]> payloads)
        throws IOException, BadRequestException, AccessException;
  }
}
