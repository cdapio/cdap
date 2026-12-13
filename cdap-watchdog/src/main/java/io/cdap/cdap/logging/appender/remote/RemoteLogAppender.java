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

package io.cdap.cdap.logging.appender.remote;


import com.google.common.hash.Hashing;
import com.google.common.net.HttpHeaders;
import com.google.inject.Inject;
import com.google.inject.name.Named;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.http.DefaultHttpRequestConfig;
import io.cdap.cdap.common.internal.remote.InternalAuthenticator;
import io.cdap.cdap.common.internal.remote.RemoteClient;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.logging.LoggingContext;
import io.cdap.cdap.common.service.RetryStrategies;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.logging.appender.AbstractLogPublisher;
import io.cdap.cdap.logging.appender.LogAppender;
import io.cdap.cdap.logging.appender.LogMessage;
import io.cdap.cdap.logging.appender.kafka.LogPartitionType;
import io.cdap.cdap.logging.serialize.LoggingEventSerializer;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.common.http.HttpMethod;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpResponse;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.nio.ByteBuffer;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import javax.annotation.Nullable;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.io.DatumWriter;
import org.apache.avro.io.Encoder;
import org.apache.avro.io.EncoderFactory;

/**
 * Remote log appender to push logs to log saver.
 */
public class RemoteLogAppender extends LogAppender {

  public static final String LOGGING_CONTEXT_FILTER = "remote.log.appender.context.filter";

  private static final String APPENDER_NAME = "RemoteLogAppender";
  private static final long REJECTED_LOG_INTERVAL_MILLIS = TimeUnit.SECONDS.toMillis(30L);

  private final CConfiguration cConf;
  private final AtomicReference<RemoteLogPublisher> publisher;
  private final RemoteClientFactory remoteClientFactory;
  @Nullable
  private final InternalAuthenticator serviceInternalAuthenticator;
  private final Predicate<LoggingContext> loggingContextFilter;

  /**
   * Creates a {@link RemoteLogAppender} authenticated with the host process's service-internal
   * authenticator (system in master services, worker-role in workers, runtime in program
   * containers).
   */
  @Inject
  public RemoteLogAppender(CConfiguration cConf, RemoteClientFactory remoteClientFactory,
      @Named(Constants.Security.Authentication.SERVICE_INTERNAL_AUTHENTICATOR)
      InternalAuthenticator serviceInternalAuthenticator) {
    this(cConf, remoteClientFactory, serviceInternalAuthenticator, context -> true);
  }

  /**
   * Creates a {@link RemoteLogAppender} using the default authenticator on
   * {@code remoteClientFactory}.
   */
  public RemoteLogAppender(CConfiguration cConf, RemoteClientFactory remoteClientFactory) {
    this(cConf, remoteClientFactory, null, context -> true);
  }

  /**
   * Creates a {@link RemoteLogAppender} with an explicit {@link LoggingContext} predicate so
   * multi-tenant worker JVMs (such as preview runners and task workers) only forward their own
   * permitted service logs to the log saver.
   *
   * @param cConf cluster configuration
   * @param remoteClientFactory remote client factory
   * @param serviceInternalAuthenticator optional service-internal authenticator
   * @param loggingContextFilter predicate selecting which logging contexts this appender publishes
   */
  public RemoteLogAppender(CConfiguration cConf, RemoteClientFactory remoteClientFactory,
      @Nullable InternalAuthenticator serviceInternalAuthenticator,
      Predicate<LoggingContext> loggingContextFilter) {
    this.remoteClientFactory = remoteClientFactory;
    this.serviceInternalAuthenticator = serviceInternalAuthenticator;
    this.loggingContextFilter = Objects.requireNonNull(loggingContextFilter,
        "loggingContextFilter");
    setName(APPENDER_NAME);
    this.cConf = cConf;
    this.publisher = new AtomicReference<>();
  }

  @Override
  public void start() {
    RemoteLogPublisher publisher = new RemoteLogPublisher(cConf, remoteClientFactory,
        serviceInternalAuthenticator);
    Optional.ofNullable(this.publisher.getAndSet(publisher))
        .ifPresent(Services::stopAndWait);
    Services.startAndWait(publisher);
    addInfo("Successfully started " + APPENDER_NAME);
    super.start();
  }

  @Override
  public void stop() {
    super.stop();
    Optional.ofNullable(this.publisher.getAndSet(null)).ifPresent(Services::stopAndWait);
    addInfo("Successfully stopped " + APPENDER_NAME);
  }

  @Override
  protected void appendEvent(LogMessage logMessage) {
    if (!loggingContextFilter.test(logMessage.getLoggingContext())) {
      return;
    }
    logMessage.prepareForDeferredProcessing();
    logMessage.getCallerData();

    RemoteLogPublisher activePublisher = publisher.get();
    if (activePublisher == null) {
      return;
    }
    try {
      activePublisher.addMessage(logMessage);
    } catch (InterruptedException e) {
      addInfo("Interrupted when adding log message to queue: " + logMessage.getFormattedMessage());
    }
  }

  /**
   * Publisher service to publish logs to log saver. The publisher can be called by multiple threads
   * so it is thread safe.
   */
  private final class RemoteLogPublisher extends
      AbstractLogPublisher<Map.Entry<Integer, ByteBuffer>> {

    private final int numPartitions;
    private final ThreadLocal<LoggingEventSerializer> loggingEventSerializer;
    private final LogPartitionType logPartitionType;
    private final DatumWriter<List<ByteBuffer>> datumWriter;
    private final RemoteClient remoteClient;
    private long lastRejectedLogTimeMillis;

    private RemoteLogPublisher(CConfiguration cConf, RemoteClientFactory remoteClientFactory,
        @Nullable InternalAuthenticator serviceInternalAuthenticator) {
      super(cConf.getInt(Constants.Logging.APPENDER_QUEUE_SIZE, 512),
          RetryStrategies.fromConfiguration(cConf, "system.log.process."));
      this.numPartitions = cConf.getInt(Constants.Logging.NUM_PARTITIONS);
      this.loggingEventSerializer = ThreadLocal.withInitial(LoggingEventSerializer::new);
      this.logPartitionType =
          LogPartitionType.valueOf(
              cConf.get(Constants.Logging.LOG_PUBLISH_PARTITION_KEY).toUpperCase());
      // DatumWriter stores schema in non final variable. However, this schem will not change per thread. So we are
      // not using ThreadLocal for datumWriter
      this.datumWriter = new GenericDatumWriter<>(
          Schema.createArray(Schema.create(Schema.Type.BYTES)));
      this.remoteClient = serviceInternalAuthenticator == null
          ? remoteClientFactory.createRemoteClient(Constants.Service.LOGSAVER,
              new DefaultHttpRequestConfig(false), "/v1/logs")
          : remoteClientFactory.createRemoteClient(Constants.Service.LOGSAVER,
              new DefaultHttpRequestConfig(false), "/v1/logs", serviceInternalAuthenticator);
    }

    @Override
    protected Map.Entry<Integer, ByteBuffer> createMessage(LogMessage logMessage) {
      String partitionKey = logPartitionType.getPartitionKey(logMessage.getLoggingContext());
      int partition = partition(partitionKey, numPartitions);
      return new AbstractMap.SimpleEntry<>(partition,
          ByteBuffer.wrap(loggingEventSerializer.get().toBytes(logMessage)));
    }

    @Override
    protected void publish(List<Map.Entry<Integer, ByteBuffer>> logMessages) throws Exception {
      // Group the log messages by partition and then publish all messages to their respective partitions
      Map<Integer, List<ByteBuffer>> partitionedMessages = new HashMap<>();
      for (Map.Entry<Integer, ByteBuffer> logMessage : logMessages) {
        List<ByteBuffer> messages = partitionedMessages.computeIfAbsent(logMessage.getKey(),
            k -> new ArrayList<>());
        messages.add(logMessage.getValue());
      }

      try (ByteArrayOutputStream os = new ByteArrayOutputStream()) {
        for (Map.Entry<Integer, List<ByteBuffer>> partition : partitionedMessages.entrySet()) {
          encodeEvents(os, datumWriter, partition.getValue());
          HttpRequest request = remoteClient.requestBuilder(HttpMethod.POST,
                  "/partitions/" + partition.getKey() + "/publish")
              .addHeader(HttpHeaders.CONTENT_TYPE, "avro/binary")
              .withBody(ByteBuffer.wrap(os.toByteArray())).build();
          try {
            HttpResponse response = remoteClient.execute(request);
            int responseCode = response.getResponseCode();
            if (responseCode == HttpURLConnection.HTTP_BAD_REQUEST
                || responseCode == HttpURLConnection.HTTP_FORBIDDEN) {
              logRejectedBatch(partition.getKey(), responseCode,
                  response.getResponseBodyAsString());
              os.reset();
              continue;
            }
            // if something went wrong, throw exception to retry
            if (responseCode != HttpURLConnection.HTTP_OK) {
              throw new IOException(
                  String.format("Could not append logs for partition %s (status %d)",
                      partition.getKey(), responseCode));
            }
          } catch (UnauthorizedException e) {
            // HTTP 403 from LogBufferHandler is non-retryable for this batch; drop it so valid
            // service logs continue publishing and the buffer does not wedge.
            logRejectedBatch(partition.getKey(), HttpURLConnection.HTTP_FORBIDDEN, e.getMessage());
          }
          os.reset();
        }
      }
    }

    /**
     * Records a rate-limited status manager error when the log buffer rejects a batch with a
     * non-retryable client or authorization status code.
     */
    private void logRejectedBatch(int partition, int statusCode, @Nullable String detail) {
      long now = System.currentTimeMillis();
      if (now - lastRejectedLogTimeMillis >= REJECTED_LOG_INTERVAL_MILLIS) {
        lastRejectedLogTimeMillis = now;
        addError(String.format(
            "Dropping rejected log batch for partition %d (HTTP %d): %s",
            partition, statusCode, detail));
      }
    }

    @Override
    protected void logError(String errorMessage, Exception exception) {
      // Log using the status manager
      addError(errorMessage, exception);
    }
  }

  /**
   * Similar to StringPartitioner, but StringPartitioner class implements kafka Partitioner. As we
   * do not want kafka dependencies in this class, this method is added here.
   */
  @SuppressWarnings("java:S4790")
  private static int partition(String key, int numPartitions) {
    return Math.abs(Hashing.md5().hashUnencodedChars(key).asInt()) % numPartitions;
  }

  private void encodeEvents(OutputStream os, DatumWriter<List<ByteBuffer>> datumWriter,
      List<ByteBuffer> events) throws IOException {
    Encoder encoder = EncoderFactory.get().directBinaryEncoder(os, null);
    datumWriter.write(events, encoder);
  }
}
