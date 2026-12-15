/*
 * Copyright © 2016-2019 Cask Data, Inc.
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

package io.cdap.cdap.messaging.server;

import com.google.common.collect.ImmutableSet;
import com.google.inject.Inject;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.http.SpillableBodyConsumer;
import io.cdap.cdap.common.io.ByteBuffers;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.EndpointAuth;
import io.cdap.cdap.common.security.auth.InternalCallAuthorizer;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.common.utils.DirUtils;
import io.cdap.cdap.messaging.DefaultStoreRequest;
import io.cdap.cdap.messaging.MessagingServiceUtils;
import io.cdap.cdap.messaging.Schemas;
import io.cdap.cdap.messaging.spi.MessagingService;
import io.cdap.cdap.messaging.spi.RollbackDetail;
import io.cdap.cdap.messaging.spi.StoreRequest;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.TopicId;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.BodyConsumer;
import io.cdap.http.HttpResponder;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufInputStream;
import io.netty.buffer.ByteBufOutputStream;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DatumReader;
import org.apache.avro.io.DatumWriter;
import org.apache.avro.io.Decoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.Encoder;
import org.apache.avro.io.EncoderFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A netty http handler for handling message storage REST API for the messaging system.
 */
@Path("/v1/namespaces/{namespace}/topics/{topic}")
public final class StoreHandler extends AbstractHttpHandler {

  private static final Logger LOG = LoggerFactory.getLogger(StoreHandler.class);
  private static final String REMOVED_WORKER_TOPICS_KEY = "system.worker.messaging.topics";

  private final java.nio.file.Path tempDir;
  private final int bufferSize;
  private final MessagingService messagingService;
  private final InternalCallAuthorizer internalCallAuthorizer;
  private final Set<String> taskWorkerPublishTopics;
  private final Set<String> previewRunnerPublishTopics;

  /**
   * Creates a {@link StoreHandler} for TMS publish, store, and rollback endpoints enforcing
   * {@link InternalCallAuthorizer} tier checks and per-role worker topic allowlists (excluding
   * control-plane audit topics).
   */
  @Inject
  public StoreHandler(CConfiguration cConf, MessagingService messagingService,
      InternalCallAuthorizer internalCallAuthorizer) {
    this.tempDir = new File(cConf.get(Constants.CFG_LOCAL_DATA_DIR),
        cConf.get(Constants.AppFabric.TEMP_DIR)).toPath();
    this.bufferSize =
        cConf.getInt(Constants.MessagingSystem.HTTP_SERVER_MAX_REQUEST_SIZE_MB) * 1024 * 1024;
    this.messagingService = messagingService;
    this.internalCallAuthorizer = Objects.requireNonNull(internalCallAuthorizer,
        "internalCallAuthorizer");
    if (cConf.get(REMOVED_WORKER_TOPICS_KEY) != null) {
      LOG.warn("Configuration property '{}' has been removed and is ignored; configure '{}' and "
              + "'{}' instead.", REMOVED_WORKER_TOPICS_KEY,
          Constants.SystemWorker.TASK_MESSAGING_TOPICS,
          Constants.SystemWorker.PREVIEW_MESSAGING_TOPICS);
    }
    Set<String> excludedAuditTopics = resolveExcludedAuditTopics(cConf);
    this.taskWorkerPublishTopics = resolveWorkerTopics(
        cConf, Constants.SystemWorker.TASK_MESSAGING_TOPICS,
        Arrays.asList(
            cConf.get(Constants.Metrics.TOPIC_PREFIX) + ":"
                + cConf.getInt(Constants.Metrics.MESSAGING_TOPIC_NUM)),
        excludedAuditTopics);
    this.previewRunnerPublishTopics = resolveWorkerTopics(
        cConf, Constants.SystemWorker.PREVIEW_MESSAGING_TOPICS,
        Arrays.asList(
            cConf.get(Constants.Preview.MESSAGING_TOPIC),
            Constants.Preview.LOG_TOPIC,
            cConf.get(Constants.Metrics.TOPIC_PREFIX) + ":"
                + cConf.getInt(Constants.Metrics.MESSAGING_TOPIC_NUM)),
        excludedAuditTopics);

    DirUtils.mkdirs(tempDir.toFile());
  }

  /**
   * Publishes messages to the specified TMS topic after enforcing caller trust tier and per-role
   * topic restrictions.
   */
  @POST
  @Path("/publish")
  @EndpointAuth(
      tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.TASK_WORKER, CallerTrustTier.PREVIEW_RUNNER},
      allowSystemNamespace = true)
  public BodyConsumer publish(HttpRequest request, HttpResponder responder,
      @PathParam("namespace") String namespace,
      @PathParam("topic") String topic) throws Exception {
    VerifiedCaller caller = internalCallAuthorizer.requireTier(
        CallerTrustTier.SYSTEM, CallerTrustTier.TASK_WORKER, CallerTrustTier.PREVIEW_RUNNER);
    enforceWorkerTopicScope(caller, namespace, topic);
    TopicId topicId = new NamespaceId(namespace).topic(topic);
    return new SpillableBodyConsumer(Files.createTempFile(tempDir, "tms.publish", ".tmp"),
        bufferSize) {
      @Override
      protected void processInput(InputStream inputStream, HttpResponder responder)
          throws Exception {
        StoreRequest storeRequest = createStoreRequest(topicId, request, inputStream);
        // Empty payload is only allowed for transactional publish
        if (!storeRequest.isTransactional() && !storeRequest.hasPayload()) {
          throw new BadRequestException(
              "Empty payload is only allowed for publishing transactional message. Topic: "
                  + topicId);
        }
        // Publish the message and response with the rollback information
        RollbackDetail rollbackInfo = messagingService.publish(storeRequest);
        if (rollbackInfo == null) {
          // Non-tx publish doesn't have rollback info.
          responder.sendStatus(HttpResponseStatus.OK);
        } else {
          ByteBuf response = encodeRollbackDetail(rollbackInfo);
          responder.sendContent(HttpResponseStatus.OK, response,
              new DefaultHttpHeaders().set(HttpHeaderNames.CONTENT_TYPE, "avro/binary"));
        }
      }
    };
  }

  /**
   * Stores transactional message payloads; restricted strictly to {@link CallerTrustTier#SYSTEM}.
   */
  @POST
  @Path("/store")
  public BodyConsumer store(HttpRequest request, HttpResponder responder,
      @PathParam("namespace") String namespace,
      @PathParam("topic") String topic) throws Exception {
    internalCallAuthorizer.requireTier(CallerTrustTier.SYSTEM);
    TopicId topicId = new NamespaceId(namespace).topic(topic);
    return new SpillableBodyConsumer(Files.createTempFile(tempDir, "tms.store", ".tmp"),
        bufferSize) {
      @Override
      protected void processInput(InputStream inputStream, HttpResponder responder)
          throws Exception {
        StoreRequest storeRequest = createStoreRequest(topicId, request, inputStream);

        // It must be transactional with payload for store request
        if (!storeRequest.isTransactional() || !storeRequest.hasPayload()) {
          throw new BadRequestException(
              "Store request must be transactional with payload. Topic: " + topicId);
        }

        messagingService.storePayload(storeRequest);
        responder.sendStatus(HttpResponseStatus.OK);
      }
    };
  }

  /**
   * Rolls back transactional message payloads; restricted strictly to
   * {@link CallerTrustTier#SYSTEM}.
   */
  @POST
  @Path("/rollback")
  public void rollback(FullHttpRequest request, HttpResponder responder,
      @PathParam("namespace") String namespace,
      @PathParam("topic") String topic) throws Exception {
    internalCallAuthorizer.requireTier(CallerTrustTier.SYSTEM);
    TopicId topicId = new NamespaceId(namespace).topic(topic);

    Decoder decoder = DecoderFactory.get()
        .directBinaryDecoder(new ByteBufInputStream(request.content()), null);
    DatumReader<GenericRecord> datumReader = new GenericDatumReader<>(
        Schemas.V1.PublishResponse.SCHEMA);
    messagingService.rollback(topicId,
        new GenericRecordRollbackDetail(datumReader.read(null, decoder)));
    responder.sendStatus(HttpResponseStatus.OK);
  }

  /**
   * Enforces per-role system-namespace topic allowlists for {@code TASK_WORKER} and
   * {@code PREVIEW_RUNNER} callers (control-plane audit topics are unconditionally excluded).
   */
  private void enforceWorkerTopicScope(VerifiedCaller caller, String namespace, String topic)
      throws UnauthorizedException {
    Set<String> allowedTopics;
    switch (caller.getTrustTier()) {
      case SYSTEM:
        return;
      case TASK_WORKER:
        allowedTopics = taskWorkerPublishTopics;
        break;
      case PREVIEW_RUNNER:
        allowedTopics = previewRunnerPublishTopics;
        break;
      default:
        throw new UnauthorizedException(String.format(
            "Caller tier %s is not permitted to publish TMS messages", caller.getTrustTier()));
    }
    if (!NamespaceId.SYSTEM.getNamespace().equals(namespace)) {
      throw new UnauthorizedException(String.format(
          "Caller tier %s is not permitted to publish TMS messages to non-system namespace '%s'",
          caller.getTrustTier(), namespace));
    }
    if (!allowedTopics.contains(topic)) {
      throw new UnauthorizedException(String.format(
          "Caller tier %s is not permitted to publish TMS messages to topic '%s'",
          caller.getTrustTier(), topic));
    }
  }

  /**
   * Resolves the set of control-plane audit topic names that worker roles must never publish to.
   */
  private Set<String> resolveExcludedAuditTopics(CConfiguration cConf) {
    ImmutableSet.Builder<String> excluded = ImmutableSet.builder();
    String auditTopic = cConf.getTrimmed(Constants.Audit.TOPIC);
    if (auditTopic != null && !auditTopic.isEmpty()) {
      excluded.add(auditTopic);
    }
    String auditLogEventTopic = cConf.getTrimmed(Constants.AuditLogging.AUDIT_LOG_EVENT_TOPIC);
    int auditLogPartitions = cConf.getInt(Constants.AuditLogging.AUDIT_LOG_EVENT_NUM_PARTITIONS);
    if (auditLogEventTopic != null && !auditLogEventTopic.isEmpty()) {
      excluded.add(auditLogEventTopic);
      if (auditLogPartitions > 0) {
        for (TopicId topicId : MessagingServiceUtils.getSystemTopics(
            Arrays.asList(auditLogEventTopic + ":" + auditLogPartitions), true)) {
          excluded.add(topicId.getTopic());
        }
      }
    }
    return excluded.build();
  }

  /**
   * Resolves the allowlisted system topics for a worker role while stripping audit topics.
   */
  private Set<String> resolveWorkerTopics(CConfiguration cConf, String configKey,
      Collection<String> fallbackSpecs, Set<String> excludedAuditTopics) {
    Collection<String> configured = cConf.get(configKey) != null
        ? cConf.getTrimmedStringCollection(configKey)
        : fallbackSpecs;
    return MessagingServiceUtils.getSystemTopics(configured, true)
        .stream()
        .map(TopicId::getTopic)
        .filter(t -> !excludedAuditTopics.contains(t))
        .collect(ImmutableSet.toImmutableSet());
  }

  /**
   * Creates a {@link StoreRequest} instance based on the given {@link HttpRequest}.
   */
  private StoreRequest createStoreRequest(TopicId topicId,
      HttpRequest request, InputStream is) throws BadRequestException, IOException {
    // Currently only support avro
    if (!"avro/binary".equals(request.headers().get(HttpHeaderNames.CONTENT_TYPE))) {
      throw new BadRequestException("Only avro/binary content type is supported.");
    }

    Decoder decoder = DecoderFactory.get().directBinaryDecoder(is, null);
    DatumReader<GenericRecord> datumReader = new GenericDatumReader<>(
        Schemas.V1.PublishRequest.SCHEMA);
    return new GenericRecordStoreRequest(topicId, datumReader.read(null, decoder));
  }

  /**
   * Encodes the {@link RollbackDetail} object as avro record based on the {@link
   * Schemas.V1.PublishResponse#SCHEMA}.
   */
  private ByteBuf encodeRollbackDetail(RollbackDetail rollbackDetail) throws IOException {
    Schema schema = Schemas.V1.PublishResponse.SCHEMA;

    // Constructs the response object as GenericRecord
    GenericRecord response = new GenericData.Record(schema);
    response.put("transactionWritePointer", rollbackDetail.getTransactionWritePointer());

    GenericRecord rollbackRange = new GenericData.Record(schema.getField("rollbackRange").schema());
    rollbackRange.put("startTimestamp", rollbackDetail.getStartTimestamp());
    rollbackRange.put("startSequenceId", rollbackDetail.getStartSequenceId());
    rollbackRange.put("endTimestamp", rollbackDetail.getEndTimestamp());
    rollbackRange.put("endSequenceId", rollbackDetail.getEndSequenceId());

    response.put("rollbackRange", rollbackRange);

    // For V1 PublishResponse, it contains an union(long, null) and then 2 longs and 2 integers,
    // hence the max size is 38
    // (union use 1 byte, long max size is 9 bytes, integer max size is 5 bytes in avro binary encoding)
    ByteBuf buffer = Unpooled.buffer(38);
    Encoder encoder = EncoderFactory.get()
        .directBinaryEncoder(new ByteBufOutputStream(buffer), null);
    DatumWriter<GenericRecord> datumWriter = new GenericDatumWriter<>(schema);
    datumWriter.write(response, encoder);
    return buffer;
  }

  /**
   * A {@link StoreRequest} that gets the request information from {@link GenericRecord}.
   */
  private static final class GenericRecordStoreRequest extends DefaultStoreRequest {

    private final List<ByteBuffer> payloads;

    @SuppressWarnings("unchecked")
    GenericRecordStoreRequest(TopicId topicId, GenericRecord record) {
      super(topicId,
          record.get("transactionWritePointer") != null,
          record.get("transactionWritePointer") == null
              ? -1L
              : Long.parseLong(record.get("transactionWritePointer").toString()));

      this.payloads = ((List<ByteBuffer>) record.get("messages"));
    }

    @Override
    public boolean hasPayload() {
      return !payloads.isEmpty();
    }

    @Override
    public Iterator<byte[]> iterator() {
      return payloads.stream().map(ByteBuffers::getByteArray).iterator();
    }
  }

  /**
   * A {@link RollbackDetail} implementation that is backed by a {@link GenericRecord} with the
   * {@link Schemas.V1.PublishResponse#SCHEMA}.
   */
  private static final class GenericRecordRollbackDetail implements RollbackDetail {

    private final GenericRecord record;

    private GenericRecordRollbackDetail(GenericRecord record) {
      this.record = record;
    }

    @Override
    public long getTransactionWritePointer() {
      return (Long) record.get("transactionWritePointer");
    }

    @Override
    public long getStartTimestamp() {
      return (Long) ((GenericRecord) record.get("rollbackRange")).get("startTimestamp");
    }

    @Override
    public int getStartSequenceId() {
      return (Integer) ((GenericRecord) record.get("rollbackRange")).get("startSequenceId");
    }

    @Override
    public long getEndTimestamp() {
      return (Long) ((GenericRecord) record.get("rollbackRange")).get("endTimestamp");
    }

    @Override
    public int getEndSequenceId() {
      return (Integer) ((GenericRecord) record.get("rollbackRange")).get("endSequenceId");
    }
  }
}
