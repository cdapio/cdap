/*
 * Copyright © 2019 Cask Data, Inc.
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

import ch.qos.logback.classic.spi.ILoggingEvent;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableSet;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.io.ByteBuffers;
import io.cdap.cdap.common.logging.ComponentLoggingContext;
import io.cdap.cdap.common.logging.LoggingContext;
import io.cdap.cdap.common.logging.NamespaceLoggingContext;
import io.cdap.cdap.common.logging.ServiceLoggingContext;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.EndpointAuth;
import io.cdap.cdap.common.security.auth.InternalCallAuthorizer;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.logging.context.ApplicationLoggingContext;
import io.cdap.cdap.logging.context.LoggingContextHelper;
import io.cdap.cdap.logging.context.MapReduceLoggingContext;
import io.cdap.cdap.logging.context.SparkLoggingContext;
import io.cdap.cdap.logging.context.UserServiceLoggingContext;
import io.cdap.cdap.logging.context.WorkerLoggingContext;
import io.cdap.cdap.logging.context.WorkflowLoggingContext;
import io.cdap.cdap.logging.context.WorkflowProgramLoggingContext;
import io.cdap.cdap.logging.logbuffer.ConcurrentLogBufferWriter;
import io.cdap.cdap.logging.logbuffer.LogBufferRequest;
import io.cdap.cdap.logging.serialize.LoggingEventSerializer;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HandlerContext;
import io.cdap.http.HttpResponder;
import io.netty.buffer.ByteBufInputStream;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.io.DatumReader;
import org.apache.avro.io.Decoder;
import org.apache.avro.io.DecoderFactory;

/**
 * A netty http handler to receive logs from clients.
 */
@Path("/v1/logs")
public class LogBufferHandler extends AbstractHttpHandler {

  private static final String PREVIEW_RUNNER_SERVICE_NAME = "preview.runner";
  private static final Set<String> PREVIEW_RUNNER_ALLOWED_SERVICES = Collections.unmodifiableSet(
      new HashSet<>(Arrays.asList(PREVIEW_RUNNER_SERVICE_NAME, Constants.Service.PREVIEW_HTTP)));
  private static final Set<String> IDENTITY_MDC_KEYS = ImmutableSet.of(
      NamespaceLoggingContext.TAG_NAMESPACE_ID,
      ServiceLoggingContext.TAG_SYSTEM_ID,
      ".accountId",
      ApplicationLoggingContext.TAG_APPLICATION_ID,
      ComponentLoggingContext.TAG_COMPONENT_ID,
      ServiceLoggingContext.TAG_SERVICE_ID,
      ApplicationLoggingContext.TAG_RUN_ID,
      ApplicationLoggingContext.TAG_INSTANCE_ID,
      WorkflowLoggingContext.TAG_WORKFLOW_ID,
      WorkflowProgramLoggingContext.TAG_WORKFLOW_MAP_REDUCE_ID,
      WorkflowProgramLoggingContext.TAG_WORKFLOW_SPARK_ID,
      WorkflowProgramLoggingContext.TAG_WORKFLOW_PROGRAM_RUN_ID,
      MapReduceLoggingContext.TAG_MAP_REDUCE_JOB_ID,
      SparkLoggingContext.TAG_SPARK_JOB_ID,
      UserServiceLoggingContext.TAG_USER_SERVICE_ID,
      UserServiceLoggingContext.TAG_HANDLER_ID,
      WorkerLoggingContext.TAG_WORKER_ID);

  private static final Set<CallerTrustTier> ALLOWED_TIERS = EnumSet.of(
      CallerTrustTier.SYSTEM,
      CallerTrustTier.RUNTIME,
      CallerTrustTier.TASK_WORKER,
      CallerTrustTier.PREVIEW_RUNNER);

  private final ConcurrentLogBufferWriter writer;
  private final InternalCallAuthorizer internalCallAuthorizer;
  private final int numPartitions;

  /**
   * Constructs a {@link LogBufferHandler}.
   *
   * @param writer concurrent log buffer writer
   * @param internalCallAuthorizer authorizer restricting callers to service/worker/runtime tiers
   * @param numPartitions configured upper bound (exclusive) for valid partition IDs (must be
   *     positive)
   */
  public LogBufferHandler(ConcurrentLogBufferWriter writer,
      InternalCallAuthorizer internalCallAuthorizer, int numPartitions) {
    this.writer = Objects.requireNonNull(writer, "writer");
    this.internalCallAuthorizer = Objects.requireNonNull(internalCallAuthorizer,
        "internalCallAuthorizer");
    if (numPartitions <= 0) {
      throw new IllegalArgumentException("numPartitions must be positive, got " + numPartitions);
    }
    this.numPartitions = numPartitions;
  }

  /**
   * Publishes serialized log events to the specified partition after validating caller trust tier,
   * partition bounds, and MDC {@link LoggingContext} ownership for non-system callers.
   */
  @POST
  @Path("/partitions/{partition-id}/publish")
  @EndpointAuth(
      tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.RUNTIME,
          CallerTrustTier.TASK_WORKER, CallerTrustTier.PREVIEW_RUNNER})
  public void publish(FullHttpRequest request, HttpResponder responder,
      @PathParam("partition-id") int partitionId) throws Exception {
    VerifiedCaller caller = internalCallAuthorizer.requireTier(ALLOWED_TIERS);
    if (partitionId < 0 || partitionId >= numPartitions) {
      throw new BadRequestException("Invalid partition id: " + partitionId);
    }
    LogBufferRequest bufferRequest = createLogBufferRequest(request, partitionId);
    validateEventsForCaller(caller, bufferRequest);
    writer.process(bufferRequest);
    responder.sendStatus(HttpResponseStatus.OK);
  }

  /**
   * Validates that every serialized Avro {@link ILoggingEvent} in {@code encodedEvents} carries
   * MDC {@link LoggingContext} tags permitted for {@code caller}'s verified trust tier and bound
   * identity.
   */
  private void validateEventsForCaller(VerifiedCaller caller, Iterable<byte[]> encodedEvents)
      throws BadRequestException, UnauthorizedException {
    if (caller.getTrustTier() == CallerTrustTier.SYSTEM) {
      return;
    }
    LoggingEventSerializer serializer = new LoggingEventSerializer();
    for (byte[] eventBytes : encodedEvents) {
      ILoggingEvent event;
      try {
        event = serializer.fromBytes(ByteBuffer.wrap(eventBytes));
      } catch (IOException | RuntimeException e) {
        throw new BadRequestException("Malformed Avro logging event payload", e);
      }
      Map<String, String> mdc = event.getMDCPropertyMap();
      LoggingContext context;
      try {
        context = LoggingContextHelper.getLoggingContext(mdc);
      } catch (IllegalArgumentException e) {
        throw new UnauthorizedException("Log event is missing a valid logging context", e);
      }
      if (context == null) {
        throw new UnauthorizedException("Log event is missing a valid logging context");
      }
      switch (caller.getTrustTier()) {
        case RUNTIME:
          validateRuntimeLoggingContext(caller, context, mdc);
          break;
        case TASK_WORKER:
          validateWorkerServiceLoggingContext(caller.getTrustTier(), context,
              Collections.singleton(Constants.Service.TASK_WORKER));
          break;
        case PREVIEW_RUNNER:
          validateWorkerServiceLoggingContext(caller.getTrustTier(), context,
              PREVIEW_RUNNER_ALLOWED_SERVICES);
          break;
        default:
          throw new UnauthorizedException("Caller tier " + caller.getTrustTier()
              + " is not authorized to publish log events");
      }
    }
  }

  /**
   * Validates that a {@link CallerTrustTier#RUNTIME} caller only publishes program logs bound to
   * its verified {@link ProgramRunId}, matching the resolved {@link LoggingContext} program type,
   * rejecting conflicting identity MDC keys, and validating inner workflow-launched program tags.
   */
  private void validateRuntimeLoggingContext(VerifiedCaller caller, LoggingContext context,
      Map<String, String> mdc) throws BadRequestException, UnauthorizedException {
    ProgramRunId boundRun = caller.getBoundRunId()
        .orElseThrow(() -> new UnauthorizedException(
            "Runtime caller is missing bound program run identity"));
    if (programTypeForContext(context) != boundRun.getType()) {
      throw new UnauthorizedException(String.format(
          "Runtime caller bound to %s is not authorized to publish logs with context %s",
          boundRun, context.getClass().getSimpleName()));
    }
    Map<String, LoggingContext.SystemTag> tags = context.getSystemTagsMap();
    for (Map.Entry<String, String> entry : mdc.entrySet()) {
      String key = entry.getKey();
      if (IDENTITY_MDC_KEYS.contains(key)) {
        String value = entry.getValue();
        if (value == null || !tagEquals(tags.get(key), value)) {
          throw new UnauthorizedException(String.format(
              "Runtime caller bound to %s submitted conflicting identity MDC key '%s'",
              boundRun, key));
        }
      }
    }
    String namespace = resolveNamespaceOrBadRequest(context);
    LoggingContext.SystemTag entityTag = LoggingContextHelper.getEntityId(context);
    boolean matches = boundRun.getNamespace().equals(namespace)
        && tagEquals(tags.get(ApplicationLoggingContext.TAG_APPLICATION_ID),
            boundRun.getApplication())
        && tagEquals(entityTag, boundRun.getProgram())
        && tagEquals(tags.get(ApplicationLoggingContext.TAG_RUN_ID), boundRun.getRun());
    if (!matches) {
      throw new UnauthorizedException(String.format(
          "Runtime caller bound to %s is not authorized to publish logs for %s/%s/%s/%s",
          boundRun, namespace,
          tags.get(ApplicationLoggingContext.TAG_APPLICATION_ID),
          entityTag,
          tags.get(ApplicationLoggingContext.TAG_RUN_ID)));
    }
    if (context instanceof WorkflowProgramLoggingContext
        && !isValidWorkflowProgramTags(tags, boundRun)) {
      throw new UnauthorizedException(String.format(
          "Runtime caller bound to %s submitted invalid workflow inner program tags", boundRun));
    }
  }

  /**
   * Validates that inner program tags on a {@link WorkflowProgramLoggingContext} specify a
   * well-formed single inner MapReduce or Spark program and run ID.
   */
  private boolean isValidWorkflowProgramTags(Map<String, LoggingContext.SystemTag> tags,
      ProgramRunId boundRun) {
    LoggingContext.SystemTag innerRunTag =
        tags.get(WorkflowProgramLoggingContext.TAG_WORKFLOW_PROGRAM_RUN_ID);
    if (innerRunTag == null || Strings.isNullOrEmpty(innerRunTag.getValue())) {
      return false;
    }
    LoggingContext.SystemTag mrTag =
        tags.get(WorkflowProgramLoggingContext.TAG_WORKFLOW_MAP_REDUCE_ID);
    LoggingContext.SystemTag sparkTag =
        tags.get(WorkflowProgramLoggingContext.TAG_WORKFLOW_SPARK_ID);
    ProgramType innerType;
    String innerProgram;
    if (mrTag != null && sparkTag == null) {
      innerType = ProgramType.MAPREDUCE;
      innerProgram = mrTag.getValue();
    } else if (sparkTag != null && mrTag == null) {
      innerType = ProgramType.SPARK;
      innerProgram = sparkTag.getValue();
    } else {
      return false;
    }
    if (Strings.isNullOrEmpty(innerProgram)) {
      return false;
    }
    try {
      new ProgramRunId(boundRun.getParent().getParent(), innerType, innerProgram,
          innerRunTag.getValue());
      return true;
    } catch (IllegalArgumentException e) {
      return false;
    }
  }

  /**
   * Maps a program {@link LoggingContext} subclass to its CDAP {@link ProgramType}, or
   * {@code null} for service or unrecognized logging contexts.
   */
  @Nullable
  private ProgramType programTypeForContext(LoggingContext context) {
    if (context instanceof WorkflowLoggingContext) {
      return ProgramType.WORKFLOW;
    }
    if (context instanceof MapReduceLoggingContext) {
      return ProgramType.MAPREDUCE;
    }
    if (context instanceof SparkLoggingContext) {
      return ProgramType.SPARK;
    }
    if (context instanceof UserServiceLoggingContext) {
      return ProgramType.SERVICE;
    }
    if (context instanceof WorkerLoggingContext) {
      return ProgramType.WORKER;
    }
    return null;
  }

  /**
   * Returns {@code true} when {@code tag} is non-null and its value equals {@code expected}.
   */
  private boolean tagEquals(@Nullable LoggingContext.SystemTag tag, String expected) {
    return tag != null && expected.equals(tag.getValue());
  }

  /**
   * Resolves the namespace from {@code context}, translating malformed namespace identifiers into
   * HTTP 400.
   */
  private String resolveNamespaceOrBadRequest(LoggingContext context) throws BadRequestException {
    try {
      return LoggingContextHelper.getNamespaceId(context).getNamespace();
    } catch (IllegalArgumentException e) {
      throw new BadRequestException("Malformed namespace in logging context", e);
    }
  }

  /**
   * Validates that a worker role caller ({@code TASK_WORKER} or {@code PREVIEW_RUNNER}) only
   * publishes {@link ServiceLoggingContext} events in {@code system} namespace for its own
   * allowlisted service identifier(s).
   */
  private void validateWorkerServiceLoggingContext(CallerTrustTier tier, LoggingContext context,
      Set<String> allowedServices) throws BadRequestException, UnauthorizedException {
    if (!(context instanceof ServiceLoggingContext)) {
      throw new UnauthorizedException(
          "Worker tier " + tier + " can only publish its own system service logs");
    }
    String systemId = resolveNamespaceOrBadRequest(context);
    LoggingContext.SystemTag serviceTag =
        context.getSystemTagsMap().get(ServiceLoggingContext.TAG_SERVICE_ID);
    String serviceId = serviceTag != null ? serviceTag.getValue() : null;
    if (!NamespaceId.SYSTEM.getNamespace().equals(systemId)
        || serviceId == null
        || !allowedServices.contains(serviceId)) {
      throw new UnauthorizedException(String.format(
          "Worker tier %s is not authorized to publish logs for system='%s', service='%s'",
          tier, systemId, serviceId));
    }
  }

  /**
   * Creates a {@link LogBufferRequest} instance based on the given {@link HttpRequest}.
   */
  @SuppressWarnings("unchecked")
  private LogBufferRequest createLogBufferRequest(FullHttpRequest request, int partitionId)
      throws BadRequestException {
    List<ByteBuffer> events;
    try {
      Decoder decoder = DecoderFactory.get()
          .directBinaryDecoder(new ByteBufInputStream(request.content()), null);
      DatumReader<List<ByteBuffer>> datumReader = new GenericDatumReader<>(
          Schema.createArray(Schema.create(Schema.Type.BYTES)));
      events = datumReader.read(null, decoder);
    } catch (IOException | RuntimeException e) {
      throw new BadRequestException("Malformed Avro log buffer payload", e);
    }
    if (events == null) {
      throw new BadRequestException("Malformed Avro log buffer payload");
    }
    return new LogBufferRequest(partitionId,
        events.stream().map(ByteBuffers::getByteArray).collect(Collectors.toList()));
  }

  @Override
  public void destroy(HandlerContext context) {
    try {
      writer.close();
    } catch (IOException e) {
      // close quietly
    }
  }
}
