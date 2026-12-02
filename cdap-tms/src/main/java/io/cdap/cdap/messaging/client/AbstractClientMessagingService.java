/*
 * Copyright © 2016-2018 Cask Data, Inc.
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

package io.cdap.cdap.messaging.client;

import com.google.common.base.Throwables;
import com.google.common.collect.Iterables;
import com.google.common.io.ByteStreams;
import com.google.common.io.Closeables;
import com.google.common.net.HttpHeaders;
import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;
import io.cdap.cdap.api.common.Bytes;
import io.cdap.cdap.api.dataset.lib.AbstractCloseableIterator;
import io.cdap.cdap.api.dataset.lib.CloseableIterator;
import io.cdap.cdap.api.messaging.TopicAlreadyExistsException;
import io.cdap.cdap.api.messaging.TopicNotFoundException;
import io.cdap.cdap.api.service.ServiceUnavailableException;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.http.DefaultHttpRequestConfig;
import io.cdap.cdap.common.internal.remote.RemoteClient;
import io.cdap.cdap.common.service.Retries;
import io.cdap.cdap.internal.io.ExposedByteArrayOutputStream;
import io.cdap.cdap.messaging.Schemas;
import io.cdap.cdap.messaging.spi.MessageFetchRequest;
import io.cdap.cdap.messaging.spi.MessagingService;
import io.cdap.cdap.messaging.spi.MessagingServiceContext;
import io.cdap.cdap.messaging.spi.RawMessage;
import io.cdap.cdap.messaging.spi.RollbackDetail;
import io.cdap.cdap.messaging.spi.StoreRequest;
import io.cdap.cdap.messaging.spi.TopicMetadata;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.TopicId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.authentication.UnauthenticatedException;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.common.http.HttpMethod;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpRequestConfig;
import io.cdap.common.http.HttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Type;
import java.net.HttpURLConnection;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import java.util.zip.DeflaterInputStream;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;
import javax.annotation.Nullable;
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
import org.apache.tephra.TransactionCodec;

/**
 * The abstract client implementation of {@link MessagingService}. This client is intended for
 * internal higher level API implementation only.
 * <p>
 * NOTE: This class shouldn't expose to end user (e.g. cdap-client module).
 */
public abstract class AbstractClientMessagingService implements MessagingService {

  protected static final HttpRequestConfig HTTP_REQUEST_CONFIG = new DefaultHttpRequestConfig(
      false);
  private static final TransactionCodec TRANSACTION_CODEC = new TransactionCodec();
  private static final Gson GSON = new Gson();
  // These types for only for Gson to use, hence using the gson TypeToken instead of guava one
  private static final Type TOPIC_PROPERTY_TYPE = new TypeToken<Map<String, String>>() {
  }.getType();
  private static final Type TOPIC_LIST_TYPE = new TypeToken<List<String>>() {
  }.getType();

  private final RemoteClient remoteClient;
  private final boolean compressPayload;

  public AbstractClientMessagingService(RemoteClient remoteClient, boolean compressPayload) {
    this.remoteClient = remoteClient;
    this.compressPayload = compressPayload;
  }

  @Override
  public void initialize(MessagingServiceContext context) throws IOException {
  }

  @Override
  public String getName() {
    return this.getClass().getSimpleName();
  }

  @Override
  public void createTopic(TopicMetadata topicMetadata)
      throws TopicAlreadyExistsException, IOException, UnauthorizedException {
    TopicId topicId = topicMetadata.getTopicId();

    HttpRequest request = remoteClient.requestBuilder(HttpMethod.PUT, createTopicPath(topicId))
        .withBody(GSON.toJson(topicMetadata.getProperties())).build();
    HttpResponse response = execute(request);

    if (response.getResponseCode() == HttpURLConnection.HTTP_CONFLICT) {
      throw new TopicAlreadyExistsException(topicId.getNamespace(), topicId.getTopic());
    }
    handleError(response, "Failed to create topic " + topicId);
  }

  @Override
  public void updateTopic(TopicMetadata topicMetadata)
      throws TopicNotFoundException, IOException, UnauthorizedException {
    TopicId topicId = topicMetadata.getTopicId();

    HttpRequest request = remoteClient.requestBuilder(HttpMethod.PUT,
            createTopicPath(topicId) + "/properties")
        .withBody(GSON.toJson(topicMetadata.getProperties())).build();
    HttpResponse response = execute(request);

    if (response.getResponseCode() == HttpURLConnection.HTTP_NOT_FOUND) {
      throw new TopicNotFoundException(topicId.getNamespace(), topicId.getTopic());
    }
    handleError(response, "Failed to update topic " + topicId);
  }

  @Override
  public void deleteTopic(TopicId topicId)
      throws TopicNotFoundException, IOException, UnauthorizedException {
    HttpRequest request = remoteClient.requestBuilder(HttpMethod.DELETE, createTopicPath(topicId))
        .build();
    HttpResponse response = execute(request);

    if (response.getResponseCode() == HttpURLConnection.HTTP_NOT_FOUND) {
      throw new TopicNotFoundException(topicId.getNamespace(), topicId.getTopic());
    }
    handleError(response, "Failed to update topic " + topicId);
  }

  @Override
  public Map<String, String> getTopicMetadataProperties(TopicId topicId)
      throws TopicNotFoundException, IOException, UnauthorizedException {
    HttpRequest request = remoteClient.requestBuilder(HttpMethod.GET, createTopicPath(topicId))
        .build();
    HttpResponse response = execute(request);

    if (response.getResponseCode() == HttpURLConnection.HTTP_NOT_FOUND) {
      throw new TopicNotFoundException(topicId.getNamespace(), topicId.getTopic());
    }
    handleError(response, "Failed to update topic " + topicId);

    Map<String, String> properties = GSON.fromJson(response.getResponseBodyAsString(),
        TOPIC_PROPERTY_TYPE);
    return properties;
  }

  @Override
  public List<TopicId> listTopics(NamespaceId namespaceId)
      throws IOException, UnauthorizedException {
    HttpRequest request = remoteClient.requestBuilder(HttpMethod.GET,
        namespaceId.getNamespace() + "/topics").build();
    HttpResponse response = execute(request);

    handleError(response, "Failed to list topics in namespace " + namespaceId);
    List<String> topics = GSON.fromJson(response.getResponseBodyAsString(), TOPIC_LIST_TYPE);
    List<TopicId> result = new ArrayList<>(topics.size());
    for (String topic : topics) {
      result.add(namespaceId.topic(topic));
    }

    return Collections.unmodifiableList(result);
  }

  @Nullable
  @Override
  public RollbackDetail publish(StoreRequest request)
      throws TopicNotFoundException, IOException, UnauthorizedException {
    HttpResponse response = performWriteRequest(request, true);

    byte[] body = response.getResponseBody();
    if (body.length == 0) {
      return null;
    }

    // It has rollback detail, verify the content-type and decode it
    verifyContentType(response.getHeaders().asMap(), "avro/binary");
    return new ClientRollbackDetail(body);
  }

  @Override
  public void storePayload(StoreRequest request)
      throws TopicNotFoundException, IOException, UnauthorizedException {
    performWriteRequest(request, false);
  }

  @Override
  public void rollback(TopicId topicId, RollbackDetail rollbackDetail)
      throws TopicNotFoundException, IOException, UnauthorizedException {
    ByteBuffer requestBody = (rollbackDetail instanceof ClientRollbackDetail) ? ByteBuffer.wrap(
        ((ClientRollbackDetail) rollbackDetail).getEncoded())
        : encodeRollbackDetail(rollbackDetail);

    HttpRequest httpRequest = remoteClient.requestBuilder(HttpMethod.POST,
            createTopicPath(topicId) + "/rollback").addHeader(HttpHeaders.CONTENT_TYPE, "avro/binary")
        .withBody(requestBody).build();

    HttpResponse response = execute(httpRequest);

    if (response.getResponseCode() == HttpURLConnection.HTTP_NOT_FOUND) {
      throw new TopicNotFoundException(topicId.getNamespace(), topicId.getTopic());
    }
    handleError(response,
        "Failed to rollback message in topic " + topicId + " with rollback detail "
            + rollbackDetail);
  }
  /**
   * Makes a request to the server for writing to the messaging system
   *
   * @param request contains information about what to write
   * @param publish {@code true} to make publish call, {@code false} to make store call.
   * @return the response from the server
   * @throws IOException            if failed to perform the write operation
   * @throws TopicNotFoundException if the topic to write to does not exist
   */
  private HttpResponse performWriteRequest(StoreRequest request,
      boolean publish)
      throws IOException, TopicNotFoundException, UnauthorizedException {
    GenericRecord record = new GenericData.Record(Schemas.V1.PublishRequest.SCHEMA);
    if (request.isTransactional()) {
      record.put("transactionWritePointer", request.getTransactionWritePointer());
    }
    record.put("messages", convertPayloads(request));

    // Encode the request as avro
    ExposedByteArrayOutputStream os = new ExposedByteArrayOutputStream();
    try (OutputStream encoderOutput = compressOutputStream(os)) {
      Encoder encoder = EncoderFactory.get().directBinaryEncoder(encoderOutput, null);

      DatumWriter<GenericRecord> datumWriter = new GenericDatumWriter<>(
          Schemas.V1.PublishRequest.SCHEMA);
      datumWriter.write(record, encoder);
      encoder.flush();
    }

    // Make the publish request
    String writeType = publish ? "publish" : "store";
    TopicId topicId = request.getTopicId();
    Map<String, String> headers = new HashMap<>();
    headers.put(HttpHeaders.CONTENT_TYPE, "avro/binary");
    if (compressPayload) {
      headers.put(HttpHeaders.CONTENT_ENCODING, "gzip");
    }

    HttpRequest httpRequest = remoteClient.requestBuilder(HttpMethod.POST,
            createTopicPath(topicId) + "/" + writeType)
        .addHeaders(headers)
        .withBody(os.toByteBuffer())
        .build();

    HttpResponse response = execute(httpRequest);

    if (response.getResponseCode() == HttpURLConnection.HTTP_NOT_FOUND) {
      throw new TopicNotFoundException(topicId.getNamespace(), topicId.getTopic());
    }
    handleError(response, "Failed to " + writeType + " message to topic " + topicId);
    return response;
  }

  /**
   * Wraps the given output stream with {@link GZIPOutputStream} if payload compression is enabled.
   */
  private OutputStream compressOutputStream(OutputStream outputStream) throws IOException {
    return compressPayload ? new GZIPOutputStream(outputStream) : outputStream;
  }

  /**
   * Creates the URL path for making HTTP requests for the given topic.
   */
  private String createTopicPath(TopicId topicId) {
    return topicId.getNamespace() + "/topics/" + topicId.getTopic();
  }

  /**
   * Handles error response from the given {@link HttpResponse}.
   */
  private void handleError(final HttpResponse response, String errorPrefix) throws IOException {
    handleError(response.getResponseCode(), response::toString, errorPrefix);
  }

  /**
   * Handles error response based on the given response code.
   */
  private void handleError(int responseCode, Supplier<String> responseBodySupplier,
      String errorPrefix) throws IOException {
    switch (responseCode) {
      case HttpURLConnection.HTTP_OK:
        return;
      case HttpURLConnection.HTTP_UNAUTHORIZED:
        throw new UnauthenticatedException(
            errorPrefix + ". Reason: " + responseBodySupplier.get());
      case HttpURLConnection.HTTP_FORBIDDEN:
        throw new UnauthorizedException(
            errorPrefix + ". Reason: " + responseBodySupplier.get());
      case HttpURLConnection.HTTP_BAD_REQUEST:
        throw new IllegalArgumentException(errorPrefix + ". Reason: " + responseBodySupplier.get());
      case HttpURLConnection.HTTP_UNAVAILABLE:
        throw new ServiceUnavailableException(Constants.Service.MESSAGING_SERVICE);
      default:
        throw new IOException(errorPrefix + ". Reason: " + responseBodySupplier.get());
    }
  }

  /**
   * Converts the payloads carried by the given {@link StoreRequest} into a {@link List} of
   * {@link ByteBuffer}, which is needed by the avro record.
   */
  private List<ByteBuffer> convertPayloads(StoreRequest request) {
    return StreamSupport.stream(request.spliterator(), false).map(ByteBuffer::wrap)
        .collect(Collectors.toList());
  }

  /**
   * Encodes the given {@link RollbackDetail} as expected by the rollback call. This method is
   * rarely used as the call to {@link #rollback(TopicId, RollbackDetail)} expects a
   * {@link ClientRollbackDetail} which already contains the encoded bytes.
   * <p>
   * This method looks very similar to the {@code StoreHandler.encodeRollbackDetail} method, but is
   * intended to have them separated. This is to allow client side classes be moved to separate
   * module without any dependency on the server side (this can also be done with a util method in a
   * common module, but it is kind of overkill for a simple method like this for now).
   */
  private ByteBuffer encodeRollbackDetail(RollbackDetail rollbackDetail) throws IOException {
    // Constructs the response object as GenericRecord
    Schema schema = Schemas.V1.PublishResponse.SCHEMA;
    GenericRecord record = new GenericData.Record(schema);
    record.put("transactionWritePointer", rollbackDetail.getTransactionWritePointer());

    GenericRecord rollbackRange = new GenericData.Record(schema.getField("rollbackRange").schema());
    rollbackRange.put("startTimestamp", rollbackDetail.getStartTimestamp());
    rollbackRange.put("startSequenceId", rollbackDetail.getStartSequenceId());
    rollbackRange.put("endTimestamp", rollbackDetail.getEndTimestamp());
    rollbackRange.put("endSequenceId", rollbackDetail.getEndSequenceId());

    record.put("rollbackRange", rollbackRange);

    ExposedByteArrayOutputStream os = new ExposedByteArrayOutputStream();
    Encoder encoder = EncoderFactory.get().directBinaryEncoder(os, null);

    DatumWriter<GenericRecord> datumWriter = new GenericDatumWriter<>(
        Schemas.V1.PublishRequest.SCHEMA);
    datumWriter.write(record, encoder);

    return os.toByteBuffer();
  }

  /**
   * Verifies the content-type in the header matches with the required type.
   */
  private void verifyContentType(Map<String, ? extends Collection<String>> headers,
      String requiredContentType) {
    // Netty 4.1 has all headers set with lower case name
    // However, the cdap-http library doesn't handle it well, hence we iterate all headers instead of lookup in here
    boolean passed = false;
    for (Map.Entry<String, ? extends Collection<String>> entry : headers.entrySet()) {
      if (HttpHeaders.CONTENT_TYPE.equalsIgnoreCase(entry.getKey())) {
        passed = requiredContentType.equalsIgnoreCase(Iterables.getFirst(entry.getValue(), null));
        break;
      }
    }
    if (!passed) {
      throw new IllegalArgumentException(
          "Only " + requiredContentType + " content type is support.");
    }
  }

  @Override
  public CloseableIterator<RawMessage> fetch(MessageFetchRequest messageFetchRequest)
      throws IOException, TopicNotFoundException {
    GenericRecord record = new GenericData.Record(Schemas.V1.ConsumeRequest.SCHEMA);

    if (messageFetchRequest.getStartOffset() != null) {
      record.put("startFrom", ByteBuffer.wrap(messageFetchRequest.getStartOffset()));
    }
    if (messageFetchRequest.getStartTime() != null) {
      record.put("startFrom", messageFetchRequest.getStartTime());
    }
    record.put("inclusive", messageFetchRequest.isIncludeStart());
    record.put("limit", messageFetchRequest.getLimit());

    if (messageFetchRequest.getTransaction() != null) {
      record.put(
          "transaction",
          ByteBuffer.wrap(TRANSACTION_CODEC.encode(messageFetchRequest.getTransaction())));
    }

    // The cask common http library doesn't support read streaming, and we don't want to buffer all
    // messages
    // in memory, hence we use the HttpURLConnection directly instead.
    HttpURLConnection urlConn =
        openConnection(
            HttpMethod.POST, createTopicPath(messageFetchRequest.getTopicId()) + "/poll");
    urlConn.setRequestProperty(HttpHeaders.CONTENT_TYPE, "avro/binary");
    if (compressPayload) {
      urlConn.setRequestProperty(HttpHeaders.ACCEPT_ENCODING, "gzip, deflate");
    }

    // Send the request
    Encoder encoder = EncoderFactory.get().directBinaryEncoder(urlConn.getOutputStream(), null);
    DatumWriter<GenericRecord> datumWriter =
        new GenericDatumWriter<>(Schemas.V1.ConsumeRequest.SCHEMA);
    datumWriter.write(record, encoder);

    int responseCode = urlConn.getResponseCode();
    if (responseCode == HttpURLConnection.HTTP_NOT_FOUND) {
      throw new TopicNotFoundException(
          messageFetchRequest.getTopicId().getNamespace(),
          messageFetchRequest.getTopicId().getTopic());
    }

    handleError(
        responseCode,
        () -> {
          // If there is any error, read the response body from the error stream
          try (InputStream errorStream = decompressIfNeeded(urlConn, urlConn.getErrorStream())) {
            return errorStream == null
                ? ""
                : urlConn.getResponseMessage()
                    + new String(ByteStreams.toByteArray(errorStream), StandardCharsets.UTF_8);
          } catch (IOException e) {
            return "";
          } finally {
            urlConn.disconnect();
          }
        },
        "Failed to update topic " + messageFetchRequest.getTopicId());
    verifyContentType(urlConn.getHeaderFields(), "avro/binary");

    // Decode the avro array manually instead of using DatumReader in order to support streaming
    // decode.
    final InputStream inputStream = decompressIfNeeded(urlConn, urlConn.getInputStream());
    final Decoder decoder = DecoderFactory.get().binaryDecoder(inputStream, null);
    final long initialItemCount = decoder.readArrayStart();
    return new AbstractCloseableIterator<RawMessage>() {

      // These are for reading individual message (response is an array of messages)
      final DatumReader<GenericRecord> messageReader =
          new GenericDatumReader<>(Schemas.V1.ConsumeResponse.SCHEMA.getElementType());
      GenericRecord messageRecord =
          new GenericData.Record(Schemas.V1.ConsumeResponse.SCHEMA.getElementType());
      private long itemCount = initialItemCount;

      @Override
      protected RawMessage computeNext() {
        if (initialItemCount == 0) {
          return endOfData();
        }

        try {
          if (itemCount == 0) {
            itemCount = decoder.arrayNext();
            if (itemCount == 0) {
              // The zero item count signals the end of the array
              return endOfData();
            }
          }

          itemCount--;

          // Use DatumReader to decode individual message
          // This provides greater flexibility on schema evolution.
          // The response will likely always be an array, but the element schema can evolve.
          messageRecord = messageReader.read(messageRecord, decoder);

          return new RawMessage.Builder()
              .setId(Bytes.toBytes((ByteBuffer) messageRecord.get("id")))
              .setPayload(Bytes.toBytes((ByteBuffer) messageRecord.get("payload")))
              .build();
        } catch (IOException e) {
          throw Throwables.propagate(e);
        }
      }

      @Override
      public void close() {
        Closeables.closeQuietly(inputStream);
        urlConn.disconnect();
      }
    };
  }

  private HttpResponse execute(HttpRequest request) throws IOException, UnauthorizedException {
    return executeWithoutUserDetails(() -> remoteClient.execute(request));
  }

  private HttpURLConnection openConnection(HttpMethod method, String resource)
      throws IOException {
    return executeWithoutUserDetails(() -> remoteClient.openConnection(method, resource));
  }

  /**
   * Runs a call to the messaging service as this service rather than as the user on the current
   * thread, and restores the user details afterwards.
   *
   * <p>On a thread serving a user request, {@link SecurityRequestContext} holds the user's
   * credential, and the authentication context would send that credential with this call. The
   * messaging service only accepts internal credentials, so internal calls made while serving a
   * user request, such as program status events, would be rejected.
   */
  private static <T> T executeWithoutUserDetails(Retries.Callable<T, IOException> callable)
      throws IOException {
    String userId = SecurityRequestContext.getUserId();
    Credential userCredential = SecurityRequestContext.getUserCredential();
    String userIp = SecurityRequestContext.getUserIp();
    SecurityRequestContext.resetUserDetails();
    try {
      return callable.call();
    } finally {
      if (userId != null) {
        SecurityRequestContext.setUserId(userId);
      }
      if (userCredential != null) {
        SecurityRequestContext.setUserCredential(userCredential);
      }
      if (userIp != null) {
        SecurityRequestContext.setUserIp(userIp);
      }
    }
  }

  /**
   * Based on the given {@link HttpURLConnection} content encoding, optionally wrap the given
   * {@link InputStream} with either gzip or deflate decompression.
   */
  private InputStream decompressIfNeeded(HttpURLConnection urlConn, InputStream is)
      throws IOException {
    String contentEncoding = urlConn.getHeaderField(HttpHeaderNames.CONTENT_ENCODING.toString());
    if (contentEncoding == null) {
      return is;
    }

    if ("gzip".equalsIgnoreCase(contentEncoding)) {
      return new GZIPInputStream(is);
    }
    if ("deflate".equalsIgnoreCase(contentEncoding)) {
      return new DeflaterInputStream(is);
    }

    throw new IllegalArgumentException("Unsupported content encoding " + contentEncoding);
  }
}
