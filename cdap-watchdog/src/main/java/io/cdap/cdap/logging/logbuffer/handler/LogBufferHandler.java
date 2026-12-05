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

import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.io.ByteBuffers;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.EndpointAuth;
import io.cdap.cdap.common.security.auth.InternalCallAuthorizer;
import io.cdap.cdap.logging.logbuffer.ConcurrentLogBufferWriter;
import io.cdap.cdap.logging.logbuffer.LogBufferRequest;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HandlerContext;
import io.cdap.http.HttpResponder;
import io.netty.buffer.ByteBufInputStream;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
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
   * @param numPartitions configured upper bound (exclusive) for valid partition IDs
   */
  public LogBufferHandler(ConcurrentLogBufferWriter writer,
      InternalCallAuthorizer internalCallAuthorizer, int numPartitions) {
    this.writer = Objects.requireNonNull(writer, "writer");
    this.internalCallAuthorizer = Objects.requireNonNull(internalCallAuthorizer,
        "internalCallAuthorizer");
    this.numPartitions = numPartitions;
  }

  /**
   * Publishes serialized log events to the specified partition.
   */
  @POST
  @Path("/partitions/{partition-id}/publish")
  @EndpointAuth(
      tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.RUNTIME,
          CallerTrustTier.TASK_WORKER, CallerTrustTier.PREVIEW_RUNNER})
  public void publish(FullHttpRequest request, HttpResponder responder,
      @PathParam("partition-id") int partitionId) throws Exception {
    internalCallAuthorizer.requireTier(ALLOWED_TIERS);
    if (partitionId < 0 || partitionId >= numPartitions) {
      throw new BadRequestException("Invalid partition id: " + partitionId);
    }
    LogBufferRequest bufferRequest = createLogBufferRequest(request, partitionId);
    writer.process(bufferRequest);
    responder.sendStatus(HttpResponseStatus.OK);
  }

  /**
   * Creates a {@link LogBufferRequest} instance based on the given {@link HttpRequest}.
   */
  @SuppressWarnings("unchecked")
  private LogBufferRequest createLogBufferRequest(FullHttpRequest request, int partitionId)
      throws Exception {
    Decoder decoder = DecoderFactory.get()
        .directBinaryDecoder(new ByteBufInputStream(request.content()), null);
    DatumReader<List<ByteBuffer>> datumReader = new GenericDatumReader<>(
        Schema.createArray(Schema.create(Schema.Type
            .BYTES)));
    List<ByteBuffer> events = datumReader.read(null, decoder);
    //return new LogBufferRequest(partitionId, events);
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
