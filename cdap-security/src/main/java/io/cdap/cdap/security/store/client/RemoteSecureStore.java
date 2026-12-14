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

package io.cdap.cdap.security.store.client;

import com.google.common.annotations.VisibleForTesting;
import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;
import com.google.inject.Inject;
import io.cdap.cdap.api.retry.Idempotency;
import io.cdap.cdap.api.security.store.SecureStore;
import io.cdap.cdap.api.security.store.SecureStoreData;
import io.cdap.cdap.api.security.store.SecureStoreInfo;
import io.cdap.cdap.api.security.store.SecureStoreManager;
import io.cdap.cdap.api.security.store.SecureStoreMetadata;
import io.cdap.cdap.common.SecureKeyAlreadyExistsException;
import io.cdap.cdap.common.SecureKeyNotFoundException;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.http.DefaultHttpRequestConfig;
import io.cdap.cdap.common.internal.remote.RemoteClient;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.SecureKeyId;
import io.cdap.cdap.proto.security.SecureKeyCreateRequest;
import io.cdap.common.http.HttpMethod;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpResponse;
import java.io.IOException;
import java.lang.reflect.Type;
import java.net.HttpURLConnection;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

/**
 * The client side implementation of {@link SecureStore} and {@link SecureStoreManager} which uses
 * rest apis to get sensitive data. This class is meant to be used internally and should not be
 * exposed to end user.
 */
public class RemoteSecureStore implements SecureStoreManager, SecureStore {

  private static final Type LIST_TYPE = new TypeToken<List<SecureStoreMetadata>>() {
  }.getType();
  private static final Gson GSON = new Gson();
  private volatile SecureStoreInfo storeInfo;
  private final RemoteClient remoteClient;
  private final RemoteClient internalRemoteClient;

  @VisibleForTesting
  @Inject
  RemoteSecureStore(RemoteClientFactory remoteClientFactory) {
    this.remoteClient = remoteClientFactory.createRemoteClient(
        Constants.Service.SECURE_STORE_SERVICE, new DefaultHttpRequestConfig(false),
        "/v3/namespaces/");
    this.internalRemoteClient = remoteClientFactory.createRemoteClient(
        Constants.Service.SECURE_STORE_SERVICE, new DefaultHttpRequestConfig(false),
        Constants.Gateway.INTERNAL_API_VERSION_3 + "/namespaces/");
  }

  @Override
  public List<SecureStoreMetadata> list(String namespace) throws Exception {
    HttpRequest request = remoteClient.requestBuilder(HttpMethod.GET, createPath(namespace))
        .build();
    HttpResponse response = remoteClient.execute(request, Idempotency.IDEMPOTENT);
    handleResponse(response, namespace, "", "Error occurred while listing keys");
    return GSON.fromJson(response.getResponseBodyAsString(), LIST_TYPE);
  }

  @Override
  public SecureStoreData get(String namespace, String name) throws Exception {
    return new SecureStoreData(getMetadata(namespace, name), getData(namespace, name));
  }

  @Override
  public SecureStoreMetadata getMetadata(String namespace, String name) throws Exception {
    HttpRequest request = remoteClient.requestBuilder(HttpMethod.GET,
        createPath(namespace, name) + "/metadata").build();
    HttpResponse response = remoteClient.execute(request, Idempotency.IDEMPOTENT);
    handleResponse(response, namespace, name,
        String.format("Error occurred while getting metadata for key %s:%s",
            namespace, name));
    return GSON.fromJson(response.getResponseBodyAsString(), SecureStoreMetadata.class);
  }

  @Override
  public byte[] getData(String namespace, String name) throws Exception {
    HttpRequest request = remoteClient.requestBuilder(HttpMethod.GET,
        createPath(namespace, name)).build();
    HttpResponse response = remoteClient.execute(request, Idempotency.IDEMPOTENT);
    handleResponse(response, namespace, name,
        String.format("Error occurred while getting key %s:%s",
            namespace, name));
    return response.getResponseBody();
  }

  @Override
  public void put(String namespace, String name, String data, @Nullable String description,
      Map<String, String> properties) throws Exception {
    SecureKeyCreateRequest createRequest = new SecureKeyCreateRequest(description, data, properties);
    putInternal(namespace, name, createRequest);
  }

  @Override
  public void put(String namespace, String name, String data, @Nullable String description,
      Map<String, String> properties, long ttlInSeconds) throws Exception {
    SecureKeyCreateRequest createRequest = new SecureKeyCreateRequest(description, data, properties, ttlInSeconds);
    putInternal(namespace, name, createRequest);
  }

  private void putInternal(String namespace, String name, SecureKeyCreateRequest createRequest) throws Exception {
    HttpRequest request = remoteClient.requestBuilder(HttpMethod.PUT, createPath(namespace, name))
        .withBody(GSON.toJson(createRequest)).build();
    HttpResponse response = remoteClient.execute(request, Idempotency.IDEMPOTENT);
    handleResponse(response, namespace, name,
        String.format("Error occurred while putting key %s:%s", namespace, name));
  }

  @Override
  public void delete(String namespace, String name) throws Exception {
    HttpRequest request = remoteClient.requestBuilder(HttpMethod.DELETE,
        createPath(namespace, name)).build();
    HttpResponse response = remoteClient.execute(request, Idempotency.IDEMPOTENT);
    handleResponse(response, namespace, name,
        String.format("Error occurred while deleting key %s:%s",
            namespace, name));
  }

  @Override
  public SecureStoreInfo getStoreInfo() throws IOException {
    if (storeInfo != null) {
      return storeInfo;
    }

    synchronized (this) {
      if (storeInfo == null) {
        String path = String.format("%s/securekeys/storeInfo", NamespaceId.SYSTEM.getNamespace());
        HttpRequest request = internalRemoteClient.requestBuilder(HttpMethod.GET, path).build();
        HttpResponse response = internalRemoteClient.execute(request, Idempotency.IDEMPOTENT);
        storeInfo = GSON.fromJson(response.getResponseBodyAsString(), SecureStoreInfo.class);
      }
    }
    return storeInfo;
  }

  @Override
  public boolean acquireLease(final String namespace, final String name,
                                      final long timeoutMs, final String leaseHolder) throws Exception {
    String path = new StringBuilder(createPath(namespace, name))
      .append("/acquireLease?timeoutMs=").append(timeoutMs)
      .append("&leaseHolder=").append(leaseHolder)
      .toString();
    HttpRequest request = internalRemoteClient.requestBuilder(HttpMethod.POST, path).build();
    HttpResponse response = internalRemoteClient.execute(request, Idempotency.NONE);
    handleResponse(response, namespace, name,
        String.format("Error occurred while acquiring lease for key %s:%s", namespace, name));
    return GSON.fromJson(response.getResponseBodyAsString(), Boolean.class);
  }

  @Override
  public boolean releaseLease(final String namespace, final String name,
                           final String leaseHolder) throws Exception {
    String path = new StringBuilder(createPath(namespace, name))
      .append("/releaseLease?leaseHolder=").append(leaseHolder)
      .toString();
    HttpRequest request = internalRemoteClient.requestBuilder(HttpMethod.POST, path).build();
    HttpResponse response = internalRemoteClient.execute(request, Idempotency.NONE);
    handleResponse(response, namespace, name,
        String.format("Error occurred while releasing lease for key %s:%s", namespace, name));
    return GSON.fromJson(response.getResponseBodyAsString(), Boolean.class);
  }

  /**
   * Handles error based on response code.
   */
  private void handleResponse(final HttpResponse response, String namespace, String name,
      String errorPrefix) throws Exception {
    int responseCode = response.getResponseCode();
    switch (responseCode) {
      case HttpURLConnection.HTTP_OK:
        return;
      case HttpURLConnection.HTTP_NOT_FOUND:
        throw new SecureKeyNotFoundException(new SecureKeyId(namespace, name));
      case HttpURLConnection.HTTP_CONFLICT:
        throw new SecureKeyAlreadyExistsException(new SecureKeyId(namespace, name));
      case HttpURLConnection.HTTP_BAD_REQUEST:
        throw new IllegalArgumentException(
            errorPrefix + ". Reason: " + response.getResponseBodyAsString());
      default:
        throw new IOException(errorPrefix + ". Reason: " + response.getResponseBodyAsString());
    }
  }

  /**
   * Creates the URL path for making HTTP requests for the given key name in provided namespace.
   * The namespace and key name are validated before the path is built.
   *
   * @throws IllegalArgumentException if the namespace or key name is not valid
   */
  private String createPath(String namespace, String name) {
    SecureKeyId secureKeyId = new SecureKeyId(namespace, name);
    return secureKeyId.getNamespace() + "/securekeys/" + secureKeyId.getName();
  }

  /**
   * Creates the URL path for making HTTP requests for the given namespace.
   * The namespace is validated before the path is built.
   *
   * @throws IllegalArgumentException if the namespace is not valid
   */
  private String createPath(String namespace) {
    return new NamespaceId(namespace).getNamespace() + "/securekeys";
  }
}
