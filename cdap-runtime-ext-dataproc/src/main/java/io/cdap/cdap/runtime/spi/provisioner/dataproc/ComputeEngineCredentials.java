/*
 * Copyright © 2021-2026 Cask Data, Inc.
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

package io.cdap.cdap.runtime.spi.provisioner.dataproc;

import com.google.api.client.util.BackOff;
import com.google.api.client.util.ExponentialBackOff;
import com.google.api.client.util.GenericData;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.common.io.CharStreams;
import com.google.gson.Gson;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.util.Collections;
import java.util.Date;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Supplier;
import javax.annotation.Nullable;
import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Provides ComputeEngineCredentials either locally if no endpoint is provided, or remotely if
 * an endpoint is provided.
 */
public final class ComputeEngineCredentials extends GoogleCredentials {

  private static final long serialVersionUID = 1L;
  private static final Logger LOG = LoggerFactory.getLogger(ComputeEngineCredentials.class);
  private static final Gson GSON = new Gson();
  private static final String ACCESS_TOKEN_KEY = "access_token";
  private static final String EXPIRES_IN_KEY = "expires_in";
  private static final int MIN_WAIT_TIME_MILLISECOND = 1000;
  private static final int MAX_WAIT_TIME_MILLISECOND = 20000;
  private static final int CONNECT_TIMEOUT_MILLISECOND = 10000;
  private static final int READ_TIMEOUT_MILLISECOND = 20000;
  private static final SecureRandom SECURE_RANDOM = new SecureRandom();
  private static final Supplier<Map<String, String>> NO_AUTH_HEADERS = Collections::emptyMap;
  private static final ConcurrentMap<CacheKey, ComputeEngineCredentials> CACHED_CREDENTIALS =
      new ConcurrentHashMap<>();

  @Nullable
  private final String endPoint;
  private final int maxRetries;
  private final transient Supplier<Map<String, String>> authHeadersSupplier;

  private ComputeEngineCredentials(@Nullable String endPoint, int maxRetries,
      Supplier<Map<String, String>> authHeadersSupplier) {
    this.endPoint = endPoint;
    this.maxRetries = maxRetries;
    this.authHeadersSupplier = Objects.requireNonNull(authHeadersSupplier, "authHeadersSupplier");
  }

  /**
   * Returns a cached (or freshly created and refreshed) {@link ComputeEngineCredentials} instance
   * for {@code endpoint}.
   *
   * @param endpoint endpoint for fetching the token from; {@code null} fetches locally
   * @param maxRetries maximum number of token fetch attempts
   * @return refreshed {@link ComputeEngineCredentials}
   * @throws IOException if the initial token fetch fails
   */
  public static ComputeEngineCredentials getOrCreate(@Nullable String endpoint,
      int maxRetries) throws IOException {
    return getOrCreate(endpoint, maxRetries, NO_AUTH_HEADERS);
  }

  /**
   * Returns a cached (or freshly created and refreshed) {@link ComputeEngineCredentials} instance
   * for {@code endpoint}, attaching HTTP headers from {@code authHeadersSupplier} on each remote
   * token request. Entries are inserted into the cache only after an initial {@link #refresh()}
   * succeeds so failed/unauthenticated probes can never poison cached instances.
   *
   * @param endpoint endpoint for fetching the token from; {@code null} fetches locally
   * @param maxRetries maximum number of token fetch attempts
   * @param authHeadersSupplier supplier returning fresh HTTP authentication headers per token
   *     fetch
   * @return refreshed {@link ComputeEngineCredentials}
   * @throws IOException if the initial token fetch fails
   */
  public static ComputeEngineCredentials getOrCreate(@Nullable String endpoint, int maxRetries,
      Supplier<Map<String, String>> authHeadersSupplier) throws IOException {
    Objects.requireNonNull(authHeadersSupplier, "authHeadersSupplier");
    CacheKey key = new CacheKey(endpoint, maxRetries, authHeadersSupplier);
    ComputeEngineCredentials cached = CACHED_CREDENTIALS.get(key);
    if (cached != null) {
      return cached;
    }
    ComputeEngineCredentials credentials =
        new ComputeEngineCredentials(endpoint, maxRetries, authHeadersSupplier);
    credentials.refresh();
    ComputeEngineCredentials existing = CACHED_CREDENTIALS.putIfAbsent(key, credentials);
    return existing != null ? existing : credentials;
  }

  private AccessToken getAccessTokenLocally() throws IOException {
    try {
      GoogleCredentials googleCredentials = com.google.auth.oauth2.ComputeEngineCredentials.create();
      return googleCredentials.refreshAccessToken();
    } catch (IOException e) {
      throw new IOException("Unable to get credentials from the environment. "
          + "Please explicitly set the account key.", e);
    }
  }

  private void disableVerifySsl(HttpsURLConnection connection) throws IOException {
    try {
      SSLContext sslContextWithNoVerify = SSLContext.getInstance("SSL");
      TrustManager[] trustAllCerts = new TrustManager[]{ new X509TrustManager() {
        public X509Certificate[] getAcceptedIssuers() {
          return null;
        }

        @Override
        public void checkClientTrusted(X509Certificate[] arg0, String arg1) {
          // No-op
        }

        @Override
        public void checkServerTrusted(X509Certificate[] arg0, String arg1) {
          // No-op
        }
      } };
      sslContextWithNoVerify.init(null, trustAllCerts, SECURE_RANDOM);
      connection.setSSLSocketFactory(sslContextWithNoVerify.getSocketFactory());
      connection.setHostnameVerifier((s, sslSession) -> true);
    } catch (Exception e) {
      LOG.error("Unable to initialize SSL context", e);
      throw new IOException(e.getMessage());
    }
  }

  private AccessToken getAccessTokenRemotely(String endPoint) throws IOException {
    URL url = new URL(endPoint);
    HttpURLConnection connection = (HttpURLConnection) url.openConnection();
    connection.setInstanceFollowRedirects(false);
    connection.setConnectTimeout(CONNECT_TIMEOUT_MILLISECOND);
    connection.setReadTimeout(READ_TIMEOUT_MILLISECOND);
    if (connection instanceof HttpsURLConnection) {
      // TODO (CDAP-18047) enable ssl verification
      disableVerifySsl(((HttpsURLConnection) connection));
    }
    Supplier<Map<String, String>> headerSupplier = authHeadersSupplier;
    if (headerSupplier != null) {
      Map<String, String> headers = headerSupplier.get();
      if (headers != null) {
        for (Map.Entry<String, String> entry : headers.entrySet()) {
          if (entry.getKey() != null && entry.getValue() != null) {
            connection.setRequestProperty(entry.getKey(), entry.getValue());
          }
        }
      }
    }
    try {
      connection.connect();
      int responseCode = connection.getResponseCode();
      if (responseCode != HttpResponseStatus.OK.code()) {
        String errorMessage = readErrorBody(connection, responseCode);
        if (responseCode == HttpResponseStatus.UNAUTHORIZED.code()
            || responseCode == HttpResponseStatus.FORBIDDEN.code()) {
          throw new NonRetryableTokenFetchException(
              "Token endpoint rejected request with status " + responseCode + ": " + errorMessage);
        }
        throw new IOException(errorMessage);
      }
      try (Reader reader = new InputStreamReader(connection.getInputStream(),
          StandardCharsets.UTF_8)) {
        GenericData token = GSON.fromJson(reader, GenericData.class);

        if (token == null || !token.containsKey(ACCESS_TOKEN_KEY)
            || !token.containsKey(EXPIRES_IN_KEY)) {
          throw new IOException("Received invalid token");
        }

        String key = token.get(ACCESS_TOKEN_KEY).toString();
        Double expiration = Double.parseDouble(token.get(EXPIRES_IN_KEY).toString());
        long expiresAtMilliseconds = System.currentTimeMillis()
            + expiration.longValue() * 1000;

        return new AccessToken(key, new Date(expiresAtMilliseconds));
      }
    } finally {
      connection.disconnect();
    }
  }

  /**
   * Reads a non-200 error body safely when {@link HttpURLConnection#getErrorStream()} is present.
   */
  private String readErrorBody(HttpURLConnection connection, int responseCode) throws IOException {
    InputStream errorStream = connection.getErrorStream();
    if (errorStream == null) {
      return "HTTP " + responseCode;
    }
    try (Reader reader = new InputStreamReader(errorStream, StandardCharsets.UTF_8)) {
      return CharStreams.toString(reader);
    }
  }

  @Override
  public AccessToken refreshAccessToken() throws IOException {
    ExponentialBackOff backOff = new ExponentialBackOff.Builder()
        .setInitialIntervalMillis(MIN_WAIT_TIME_MILLISECOND)
        .setMaxIntervalMillis(MAX_WAIT_TIME_MILLISECOND).build();

    Exception exception = null;
    int counter = 0;
    while (counter < maxRetries) {
      counter++;

      try {
        if (endPoint != null) {
          return getAccessTokenRemotely(endPoint);
        }
        return getAccessTokenLocally();

      } catch (NonRetryableTokenFetchException ex) {
        throw ex;
      } catch (IllegalStateException ex) {
        throw new IOException(ex.getMessage(), ex);
      } catch (Exception ex) {
        // exception does not get logged since it might get too chatty.
        exception = ex;
      }

      long nextBackOffMillis = backOff.nextBackOffMillis();
      if (nextBackOffMillis == BackOff.STOP) {
        break;
      }
      try {
        Thread.sleep(nextBackOffMillis);
      } catch (InterruptedException ex) {
        Thread.currentThread().interrupt();
        exception = ex;
        break;
      }
    }
    throw new IOException(
        exception == null ? "Failed to refresh access token" : exception.getMessage(), exception);
  }

  /**
   * Cache key isolating cached credentials by endpoint, retry count, and header supplier identity.
   */
  private static final class CacheKey {
    @Nullable
    private final String endpoint;
    private final int maxRetries;
    private final Supplier<Map<String, String>> authHeadersSupplier;

    private CacheKey(@Nullable String endpoint, int maxRetries,
        Supplier<Map<String, String>> authHeadersSupplier) {
      this.endpoint = endpoint;
      this.maxRetries = maxRetries;
      this.authHeadersSupplier = authHeadersSupplier;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof CacheKey)) {
        return false;
      }
      CacheKey other = (CacheKey) o;
      return maxRetries == other.maxRetries
          && Objects.equals(endpoint, other.endpoint)
          && Objects.equals(authHeadersSupplier, other.authHeadersSupplier);
    }

    @Override
    public int hashCode() {
      return Objects.hash(endpoint, maxRetries, authHeadersSupplier);
    }
  }

  /**
   * Marker exception for permanent 401/403 authentication rejections that must not be retried.
   */
  private static final class NonRetryableTokenFetchException extends IOException {
    private NonRetryableTokenFetchException(String message) {
      super(message);
    }
  }
}
