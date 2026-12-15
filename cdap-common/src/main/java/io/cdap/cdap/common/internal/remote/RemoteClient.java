/*
 * Copyright © 2017-2022 Cask Data, Inc.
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

package io.cdap.cdap.common.internal.remote;

import com.google.common.base.Joiner;
import com.google.common.collect.HashMultimap;
import com.google.common.collect.Multimap;
import com.google.common.net.HttpHeaders;
import io.cdap.cdap.api.retry.Idempotency;
import io.cdap.cdap.api.retry.RetryableException;
import io.cdap.cdap.api.service.ServiceUnavailableException;
import io.cdap.cdap.common.ServiceException;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.discovery.EndpointStrategy;
import io.cdap.cdap.common.discovery.RandomEndpointStrategy;
import io.cdap.cdap.common.discovery.URIScheme;
import io.cdap.cdap.common.http.HttpCodes;
import io.cdap.cdap.common.security.HttpsEnabler;
import io.cdap.cdap.common.service.ServiceDiscoverable;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.spi.authentication.UnauthenticatedException;
import io.cdap.cdap.security.spi.authenticator.RemoteAuthenticator;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.common.http.HttpContentConsumer;
import io.cdap.common.http.HttpMethod;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpRequestConfig;
import io.cdap.common.http.HttpRequests;
import io.cdap.common.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ConnectException;
import java.net.HttpURLConnection;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URL;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import javax.annotation.Nullable;
import javax.net.ssl.HttpsURLConnection;
import org.apache.twill.discovery.Discoverable;
import org.apache.twill.discovery.DiscoveryServiceClient;

/**
 * Discovers a remote service and resolves URLs to that service.
 */
public class RemoteClient {

  public static final String RUNTIME_SERVICE_ROUTING_BASE_URI = "cdap.runtime.service.routing.base.uri";

  private final InternalAuthenticator internalAuthenticator;
  private final EndpointStrategy endpointStrategy;
  private final HttpRequestConfig httpRequestConfig;
  private final String discoverableServiceName;
  private final String targetServiceName;
  private final String basePath;
  private final RemoteAuthenticator remoteAuthenticator;

  /**
   * Package-private constructor where the discoverable service name equals the logical target
   * service name.
   *
   * @param internalAuthenticator authenticator attaching internal identity headers
   * @param discoveryClient service discovery client
   * @param discoverableServiceName discoverable name to pick endpoints from
   * @param httpRequestConfig HTTP timeout and TLS settings
   * @param basePath base URL path prefix
   * @param remoteAuthenticator optional external remote authenticator
   */
  RemoteClient(InternalAuthenticator internalAuthenticator, DiscoveryServiceClient discoveryClient,
      String discoverableServiceName, HttpRequestConfig httpRequestConfig, String basePath,
      RemoteAuthenticator remoteAuthenticator) {
    this(internalAuthenticator, discoveryClient, discoverableServiceName, discoverableServiceName,
        httpRequestConfig, basePath, remoteAuthenticator);
  }

  /**
   * Package-private constructor allowing a distinct logical {@code targetServiceName} when traffic
   * is routed through a relay (such as the internal router).
   *
   * @param internalAuthenticator authenticator attaching internal identity headers
   * @param discoveryClient service discovery client
   * @param discoverableServiceName discoverable name to pick endpoints from
   * @param targetServiceName logical destination service name
   * @param httpRequestConfig HTTP timeout and TLS settings
   * @param basePath base URL path prefix
   * @param remoteAuthenticator optional external remote authenticator
   */
  RemoteClient(InternalAuthenticator internalAuthenticator, DiscoveryServiceClient discoveryClient,
      String discoverableServiceName, String targetServiceName,
      HttpRequestConfig httpRequestConfig, String basePath,
      RemoteAuthenticator remoteAuthenticator) {
    this.internalAuthenticator = internalAuthenticator;
    this.discoverableServiceName = discoverableServiceName;
    this.targetServiceName = targetServiceName;
    this.httpRequestConfig = httpRequestConfig;
    this.endpointStrategy = new RandomEndpointStrategy(
        () -> discoveryClient.discover(discoverableServiceName));
    String cleanBasePath = basePath.startsWith("/") ? basePath.substring(1) : basePath;
    this.basePath = cleanBasePath.endsWith("/") ? cleanBasePath : cleanBasePath + "/";
    this.remoteAuthenticator = remoteAuthenticator;
  }

  /**
   * Create a {@link HttpRequest.Builder} using the specified http method and resource. This client
   * will discover the service address and combine the specified resource in order to set a URL for
   * the builder.
   *
   * @param method the request method
   * @param resource the request resource
   * @return a builder to create the http request, with method and URL already set
   */
  public HttpRequest.Builder requestBuilder(HttpMethod method, String resource) {
    return HttpRequest.builder(method, resolve(resource));
  }

  private void setAuthHeader(BiConsumer<String, String> headerSetter, String header,
      String credentialType,
      String credentialValue) {
    headerSetter.accept(header, String.format("%s %s", credentialType, credentialValue));
  }

  /**
   * Perform the request, returning the response. If there was a ConnectException while making the
   * request, a ServiceUnavailableException is thrown. Wraps exceptions from {@link
   * RemoteClient#execute(HttpRequest)} into {@link RetryableException} that are retryable for
   * idempotent methods (GET/PUT/DELETE).
   *
   * @param request the request to perform
   * @return the response
   * @throws IOException if there was an IOException while performing the request
   * @throws UnauthenticatedException if the remote service returned HTTP 401
   * @throws UnauthorizedException if the remote service returned HTTP 403
   * @throws ServiceUnavailableException if there was a ConnectException while making the
   *     request, or if the response was a 503
   * @throws RetryableException if there was an exception while performing an idempotent
   *     request
   */
  public HttpResponse execute(HttpRequest request) throws IOException, UnauthorizedException {
    return execute(request, Idempotency.AUTO);
  }

  /**
   * Perform the request, returning the response. Wraps exceptions from {@link
   * RemoteClient#execute(HttpRequest)} into {@link RetryableException} that are retryable for
   * idempotent operations.
   *
   * @param request the request to perform
   * @param idempotency the type of idempotency
   * @return the response
   * @throws IOException if there was an IOException while performing the non-idempotent
   *     request
   * @throws RetryableException if there was an exception while performing an idempotent
   *     request
   */
  public HttpResponse execute(HttpRequest request, Idempotency idempotency) throws IOException {
    switch (idempotency) {
      case IDEMPOTENT:
        return executeIdempotent(request);
      case AUTO:
        HttpMethod method = request.getMethod();
        if (method == HttpMethod.GET || method == HttpMethod.PUT || method == HttpMethod.DELETE) {
          return executeIdempotent(request);
        } // fall through
      default:
        return executeNonIdempotent(request);
    }
  }

  /**
   * Package-private execution hook allowing {@link RemoteTaskExecutor} to supply a per-request
   * {@link InternalAuthenticator} (for worker-wrapped or {@code TASK_DELEGATION} credentials)
   * without mutating {@code SecurityRequestContext}.
   *
   * @param request outbound HTTP request
   * @param authenticatorOverride per-request internal authenticator
   * @return HTTP response
   * @throws IOException on I/O failure
   */
  HttpResponse executeWithAuthenticator(HttpRequest request,
      InternalAuthenticator authenticatorOverride) throws IOException {
    return executeNonIdempotent(request, authenticatorOverride);
  }

  private HttpResponse executeIdempotent(HttpRequest request) {
    try {
      return executeNonIdempotent(request, internalAuthenticator);
    } catch (IOException | ServiceException e) {
      throw new RetryableException(e);
    }
  }

  private HttpResponse executeNonIdempotent(HttpRequest request) throws IOException, UnauthorizedException {
    return executeNonIdempotent(request, internalAuthenticator);
  }

  /**
   * Executes a single HTTP request attempt using the supplied {@link InternalAuthenticator},
   * mapping HTTP 401/503 responses to typed exceptions.
   */
  private HttpResponse executeNonIdempotent(HttpRequest request,
      InternalAuthenticator authenticator) throws IOException, UnauthorizedException {
    URL rewrittenUrl = rewriteUrl(request.getURL());
    Multimap<String, String> headers;
    try {
      headers = setHeader(request, authenticator);
    } catch (UncheckedIOException e) {
      throw e.getCause();
    }

    HttpRequest httpRequest = new HttpRequest(request.getMethod(), rewrittenUrl,
        headers, request.getBody(), request.getBodyLength());

    try {
      HttpResponse response = HttpRequests.execute(httpRequest, httpRequestConfig);
      int responseCode = response.getResponseCode();
      // 503 is always retryable. Other 5xx errors are retryable if the request is idempotent (handled in
      // RemoteClient#executeIdempotent(HttpRequest)
      if (responseCode == HttpURLConnection.HTTP_UNAVAILABLE) {
        throw new ServiceUnavailableException(discoverableServiceName,
            response.getResponseBodyAsString());
      }
      if (HttpCodes.isRetryable(responseCode)) {
        String contentType = response.getHeaders().get(HttpHeaders.CONTENT_TYPE).stream()
            .findFirst().orElse(null);
        String message;
        String jsonDetails = null;
        if ("application/json".equals(contentType)) {
          message = String.format("Service %s is not available with response code (%d)",
              discoverableServiceName, responseCode);
          jsonDetails = response.getResponseBodyAsString();
        } else {
          message = String.format("Service %s is not available with response code (%d): %s",
              discoverableServiceName, responseCode, response.getResponseBodyAsString());
        }
        throw new ServiceException(message, null,
            jsonDetails, HttpResponseStatus.valueOf(responseCode));
      }
      if (responseCode == HttpURLConnection.HTTP_UNAUTHORIZED) {
        throw new UnauthenticatedException(response.getResponseBodyAsString());
      }
      if (responseCode == HttpURLConnection.HTTP_FORBIDDEN) {
        throw new UnauthorizedException(response.getResponseBodyAsString());
      }
      return response;
    } catch (ConnectException e) {
      throw new ServiceUnavailableException(discoverableServiceName, e);
    }
  }

  /**
   * Makes a streaming {@link HttpRequest} and consumes the response using the {@link
   * HttpContentConsumer} provided in the request. It retries on failure.
   */
  public void executeStreamingRequest(HttpRequest request)
      throws IOException, UnauthorizedException {
    URL rewrittenUrl = rewriteUrl(request.getURL());
    Multimap<String, String> headers = setHeader(request, internalAuthenticator);

    HttpRequest httpRequest = new HttpRequest(request.getMethod(), rewrittenUrl, headers,
        request.getBody(), request.getBodyLength(), request.getConsumer());
    HttpResponse httpResponse = HttpRequests.execute(httpRequest, httpRequestConfig);

    if (httpResponse.getResponseCode() == HttpURLConnection.HTTP_UNAUTHORIZED) {
      throw new UnauthenticatedException(httpResponse.getResponseBodyAsString());
    }
    if (httpResponse.getResponseCode() == HttpURLConnection.HTTP_FORBIDDEN) {
      throw new UnauthorizedException(httpResponse.getResponseBodyAsString());
    }
    if (httpResponse.getResponseCode() != HttpURLConnection.HTTP_OK) {
      throw new IOException(
          String.format("Request failed %s with code %d ", httpResponse.getResponseBodyAsString(),
              httpResponse.getResponseCode()));
    }
    httpResponse.consumeContent();
  }

  /**
   * Opens a {@link HttpURLConnection} for the given resource path.
   */
  public HttpURLConnection openConnection(String resource) throws IOException {
    URL url = resolve(resource);
    HttpURLConnection urlConn = (HttpURLConnection) url.openConnection();
    if (urlConn instanceof HttpsURLConnection && !httpRequestConfig.isVerifySSLCert()) {
      new HttpsEnabler().setTrustAll(true).enable((HttpsURLConnection) urlConn);
    }
    urlConn.setConnectTimeout(httpRequestConfig.getConnectTimeout());
    urlConn.setReadTimeout(httpRequestConfig.getReadTimeout());
    urlConn.setInstanceFollowRedirects(false);
    urlConn.setDoInput(true);
    boolean stripUserServiceCredentials = isUserProgramService(targetServiceName);
    boolean untrustedWorkerService = isUntrustedWorkerService(targetServiceName);
    if (!stripUserServiceCredentials && !untrustedWorkerService && remoteAuthenticator != null) {
      Credential credential = remoteAuthenticator.getCredentials();
      if (credential != null) {
        setAuthHeader(urlConn::setRequestProperty, HttpHeaders.AUTHORIZATION,
            credential.getType().getQualifiedName(),
            credential.getValue());
      }
    }

    internalAuthenticator.applyInternalAuthenticationHeaders((name, value) -> {
      if (stripUserServiceCredentials && isSensitiveCredentialHeader(name)) {
        return;
      }
      urlConn.setRequestProperty(name, value);
    });

    return urlConn;
  }

  /**
   * Opens a {@link HttpURLConnection} for the given request method on the given resource path.
   */
  public HttpURLConnection openConnection(HttpMethod method, String resource) throws IOException {
    HttpURLConnection urlConn = openConnection(resource);
    if (EnumSet.of(HttpMethod.POST, HttpMethod.PUT).contains(method)) {
      urlConn.setDoOutput(true);
    }
    urlConn.setRequestMethod(method.name());
    return urlConn;
  }

  /**
   * Discover the service address, then append the base path and specified resource to get the URL.
   *
   * @param resource the resource to use
   * @return the resolved URL
   * @throws ServiceUnavailableException if the service could not be discovered
   */
  public URL resolve(String resource) {
    Discoverable discoverable = endpointStrategy.pick(1L, TimeUnit.SECONDS);
    if (discoverable == null) {
      throw new ServiceUnavailableException(discoverableServiceName);
    }

    String cleanResource = resource.startsWith("/") ? resource.substring(1) : resource;
    URI uri = URIScheme.createURI(discoverable, "%s%s", basePath, cleanResource);
    try {
      return rewriteUrl(uri.toURL());
    } catch (MalformedURLException e) {
      // shouldn't happen. If it does, it means there is some bug in the service announcer
      throw new IllegalStateException(
          String.format("Discovered service %s, but it announced malformed URL %s",
              discoverableServiceName, uri), e);
    }
  }

  /**
   * Create a generic error message about a failure to make a specified request.
   *
   * @param request the request made
   * @param body the request body if it should be in the error message
   * @return a generic error message about the failure
   */
  public String createErrorMessage(HttpRequest request, @Nullable String body) {
    String headers = request.getHeaders() == null ? "null" : Joiner.on(",")
        .withKeyValueSeparator("=")
        .join(request.getHeaders().entries());
    return String.format(
        "Error making request to %s service at %s while doing %s with headers %s%s.",
        discoverableServiceName, request.getURL(), request.getMethod(), headers,
        body == null ? "" : " and body " + body);
  }

  /**
   * Rewrites the given URL based on the runtime service.
   */
  private URL rewriteUrl(URL url) {
    if (url.getPort() != 0) {
      return url;
    }

    String baseUri = System.getProperty(RUNTIME_SERVICE_ROUTING_BASE_URI);
    if (baseUri == null) {
      return url;
    }
    try {
      String path = url.getFile();
      // Trim all the leading "/"
      while (!path.isEmpty() && path.charAt(0) == '/') {
        path = path.substring(1);
      }
      return URI.create(baseUri).resolve(discoverableServiceName + "/").resolve(path).toURL();
    } catch (IllegalArgumentException | MalformedURLException e) {
      return url;
    }
  }

  /**
   * Builds outbound request headers, rejecting caller-supplied identity headers, enforcing
   * single-valued replacement for authentication headers, and stripping credentials when targeting
   * non-system user program services.
   */
  private Multimap<String, String> setHeader(HttpRequest request,
      InternalAuthenticator authenticator) throws IOException {
    Multimap<String, String> headers = request.getHeaders();
    headers = headers == null ? HashMultimap.create() : HashMultimap.create(headers);

    if (containsHeaderCaseInsensitive(headers, Constants.Security.Headers.USER_ID)) {
      throw new IllegalArgumentException(
          "Callers must not supply " + Constants.Security.Headers.USER_ID
              + " manually; identity headers are managed by InternalAuthenticator");
    }
    if (containsHeaderCaseInsensitive(headers, Constants.Security.Headers.RUNTIME_TOKEN)) {
      throw new IllegalArgumentException(
          "Callers must not supply " + Constants.Security.Headers.RUNTIME_TOKEN
              + " manually; credentials are managed by InternalAuthenticator");
    }

    boolean stripUserServiceCredentials = isUserProgramService(targetServiceName);
    boolean untrustedWorkerService = isUntrustedWorkerService(targetServiceName);
    if (containsHeaderCaseInsensitive(headers, Constants.Security.Headers.WORKER_CLIENT_TOKEN)) {
      throw new IllegalArgumentException(
          "Callers must not manually set " + Constants.Security.Headers.WORKER_CLIENT_TOKEN
              + " on RemoteClient requests");
    }
    // Add Authorization header only for trusted non-user, non-untrusted-worker services.
    if (!stripUserServiceCredentials && !untrustedWorkerService && remoteAuthenticator != null
        && !containsHeaderCaseInsensitive(headers, HttpHeaders.AUTHORIZATION)) {
      Credential credential = remoteAuthenticator.getCredentials();
      if (credential != null) {
        setAuthHeader(headers::put, HttpHeaders.AUTHORIZATION,
            credential.getType().getQualifiedName(),
            credential.getValue());
      }
    }

    Multimap<String, String> finalHeaders = headers;
    authenticator.applyInternalAuthenticationHeaders((name, value) -> {
      if (stripUserServiceCredentials && isSensitiveCredentialHeader(name)) {
        return;
      }
      removeHeaderCaseInsensitive(finalHeaders, name);
      finalHeaders.put(name, value);
    });
    if (stripUserServiceCredentials) {
      removeHeaderCaseInsensitive(finalHeaders, Constants.Security.Headers.RUNTIME_TOKEN);
      removeHeaderCaseInsensitive(finalHeaders, Constants.Security.Headers.WORKER_CLIENT_TOKEN);
      removeHeaderCaseInsensitive(finalHeaders, Constants.Security.Headers.IMPERSONATION_USER);
      removeHeaderCaseInsensitive(finalHeaders, HttpHeaders.AUTHORIZATION);
    }
    return finalHeaders;
  }

  /**
   * Returns {@code true} if {@code headerName} carries credentials that must never be forwarded
   * to user-written program services.
   */
  private boolean isSensitiveCredentialHeader(String headerName) {
    return Constants.Security.Headers.RUNTIME_TOKEN.equalsIgnoreCase(headerName)
        || Constants.Security.Headers.WORKER_CLIENT_TOKEN.equalsIgnoreCase(headerName)
        || Constants.Security.Headers.IMPERSONATION_USER.equalsIgnoreCase(headerName)
        || HttpHeaders.AUTHORIZATION.equalsIgnoreCase(headerName);
  }

  /**
   * Returns {@code true} if {@code serviceName} targets an untrusted worker dispatch service
   * ({@code task.worker} or {@code task.worker.manager}) that must never receive master
   * {@link RemoteAuthenticator} {@code Authorization} bearer tokens.
   */
  private boolean isUntrustedWorkerService(@Nullable String serviceName) {
    if (serviceName == null || serviceName.isEmpty()) {
      return true;
    }
    return Constants.Service.TASK_WORKER.equalsIgnoreCase(serviceName)
        || Constants.Service.TASK_WORKER_MANAGER.equalsIgnoreCase(serviceName);
  }

  /**
   * Returns {@code true} if the target discoverable service is a user-written program service
   * (either {@code svc.*} or {@code spk.*} per {@link ServiceDiscoverable})
   * outside {@link NamespaceId#SYSTEM}. Fails closed (returns {@code true}) if the service name
   * is null/empty or a user-service name cannot be parsed.
   */
  private boolean isUserProgramService(@Nullable String serviceName) {
    if (serviceName == null || serviceName.isEmpty()) {
      return true;
    }
    String normalized = serviceName.toLowerCase(Locale.ROOT);
    if (!ServiceDiscoverable.isUserService(normalized)) {
      return false;
    }
    try {
      return !NamespaceId.SYSTEM.equals(
          ServiceDiscoverable.getId(serviceName).getNamespaceId());
    } catch (RuntimeException e) {
      return true;
    }
  }

  /**
   * Case-insensitive check for header presence in a Guava {@link Multimap}.
   */
  private boolean containsHeaderCaseInsensitive(Multimap<String, String> headers,
      String headerName) {
    for (String key : headers.keySet()) {
      if (headerName.equalsIgnoreCase(key)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Removes all case-insensitive variants of {@code headerName} before setting a single value.
   */
  private void removeHeaderCaseInsensitive(Multimap<String, String> headers, String headerName) {
    List<String> toRemove = new ArrayList<>();
    for (String key : headers.keySet()) {
      if (headerName.equalsIgnoreCase(key)) {
        toRemove.add(key);
      }
    }
    for (String key : toRemove) {
      headers.removeAll(key);
    }
  }
}
