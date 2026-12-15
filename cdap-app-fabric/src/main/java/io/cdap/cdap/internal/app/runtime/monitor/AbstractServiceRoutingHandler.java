/*
 * Copyright © 2023 Cask Data, Inc.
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

import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import io.cdap.cdap.api.security.AccessException;
import io.cdap.cdap.api.service.ServiceUnavailableException;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.ServiceException;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.discovery.EndpointStrategy;
import io.cdap.cdap.common.discovery.RandomEndpointStrategy;
import io.cdap.cdap.common.discovery.URIScheme;
import io.cdap.cdap.common.http.HttpRequestTargetValidator;
import io.cdap.cdap.common.io.Closeables;
import io.cdap.cdap.common.logging.LogSamplers;
import io.cdap.cdap.common.logging.Loggers;
import io.cdap.cdap.common.security.HttpsEnabler;
import io.cdap.cdap.common.service.ServiceDiscoverable;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.BodyConsumer;
import io.cdap.http.BodyProducer;
import io.cdap.http.HttpResponder;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.HttpHeaders;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.MalformedURLException;
import java.net.ProtocolException;
import java.net.URI;
import java.net.URL;
import java.net.UnknownServiceException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import javax.net.ssl.HttpsURLConnection;
import org.apache.twill.discovery.Discoverable;
import org.apache.twill.discovery.DiscoveryServiceClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@link AbstractServiceRoutingHandler} forwards requests to allowlisted CDAP services and relays
 * the response. Subclasses enforce service allowlists and explicit outbound identity header
 * construction before discovery lookup.
 */
public abstract class AbstractServiceRoutingHandler extends AbstractHttpHandler {

  private static final Logger LOG = LoggerFactory.getLogger(
      AbstractServiceRoutingHandler.class);
  private static final Logger SAMPLED_LOG = Loggers.sampling(
      LOG, LogSamplers.limitRate(TimeUnit.SECONDS.toMillis(10L)));
  private static final long MAX_ENDPOINT_STRATEGY_CACHE_SIZE = 1024L;
  private static final int DEFAULT_CONNECT_TIMEOUT_MS = (int) TimeUnit.SECONDS.toMillis(30L);
  private static final int DEFAULT_READ_TIMEOUT_MS = (int) TimeUnit.SECONDS.toMillis(60L);

  private static final HttpRequestTargetValidator TARGET_VALIDATOR =
      new HttpRequestTargetValidator();
  private static final Pattern SAFE_SERVICE_NAME = Pattern.compile("^[A-Za-z0-9_.-]+$");

  private static final Set<String> ALLOWED_FORWARDED_HEADERS = Collections.unmodifiableSet(
      new HashSet<>(Arrays.asList(
          "accept",
          "accept-encoding",
          "accept-language",
          "cache-control",
          "content-encoding",
          "content-length",
          "content-type",
          "if-modified-since",
          "if-none-match",
          "user-agent",
          "callerid",
          "x-class-name",
          "x-archive-name",
          "artifact-extends",
          "artifact-plugins",
          "artifact-version",
          Constants.Security.Headers.TASK_ID.toLowerCase(Locale.ROOT)
      )));

  private final LoadingCache<String, EndpointStrategy> endpointStrategyLoadingCache;

  /**
   * Handles requests for CDAP services by forwarding them to the correct destinations and relaying
   * the response.
   *
   * @param discoveryServiceClient Discovery client for getting CDAP service addresses.
   */
  protected AbstractServiceRoutingHandler(
      DiscoveryServiceClient discoveryServiceClient) {
    this.endpointStrategyLoadingCache = CacheBuilder.newBuilder()
        .maximumSize(MAX_ENDPOINT_STRATEGY_CACHE_SIZE)
        .expireAfterAccess(1, TimeUnit.HOURS)
        .build(new CacheLoader<String, EndpointStrategy>() {
          @Override
          public EndpointStrategy load(String key) {
            return new RandomEndpointStrategy(
                () -> discoveryServiceClient.discover(key));
          }
        });
  }

  /**
   * Validates that the caller is permitted to route requests to {@code service}. Invoked before
   * touching {@link #endpointStrategyLoadingCache}.
   *
   * @param request inbound HTTP request
   * @param service target CDAP service name
   * @throws AccessException if routing to {@code service} is forbidden
   * @throws BadRequestException if {@code service} is malformed
   */
  protected abstract void validateTargetService(HttpRequest request, String service)
      throws AccessException, BadRequestException;

  /**
   * Builds the explicit identity headers to attach to the outbound request. Any inbound identity
   * headers are stripped prior to applying this map.
   *
   * @param request inbound HTTP request
   * @param service target CDAP service name
   * @return map of outbound identity headers (possibly empty)
   * @throws AccessException if identity headers cannot be authorized or minted
   * @throws BadRequestException if inbound identity headers are malformed
   */
  protected abstract Map<String, String> buildOutboundIdentityHeaders(HttpRequest request,
      String service) throws AccessException, BadRequestException;

  /**
   * Returns {@code true} if {@code service} contains only safe discovery-name characters.
   */
  protected boolean isSafeServiceName(@Nullable String service) {
    return service != null && SAFE_SERVICE_NAME.matcher(service).matches();
  }

  /**
   * Returns {@code true} if {@code service} is a valid discoverable system-namespace program
   * service ({@code svc.system.<app>.<service>} or {@code spk.system.<app>.<spark>}). Fails closed
   * on unsafe or malformed discoverable names.
   */
  protected boolean isSystemAppService(@Nullable String service) {
    if (!isSafeServiceName(service) || !ServiceDiscoverable.isUserService(service)) {
      return false;
    }
    try {
      return NamespaceId.SYSTEM.equals(ServiceDiscoverable.getId(service).getNamespaceId());
    } catch (RuntimeException e) {
      return false;
    }
  }

  /**
   * Returns {@code true} if the subclass has already validated inbound identity headers and target
   * service access on {@code request} prior to invoking {@link #routeService} or
   * {@link #routeServiceWithBody}.
   */
  protected boolean isRequestPreValidated(HttpRequest request) {
    return false;
  }

  /**
   * Extracts and canonicalizes the suffix path after {@code expectedPrefix}, collapsing duplicate
   * internal slashes, preserving any query string, and rejecting path traversal or authority
   * injection via {@link HttpRequestTargetValidator}.
   *
   * @param rawUri raw request URI
   * @param expectedPrefix expected route prefix up to and including the service segment
   * @return canonicalized suffix starting with {@code '/'}
   * @throws BadRequestException if the URI is malformed or escapes {@code expectedPrefix}
   */
  protected String extractCanonicalServicePath(String rawUri, String expectedPrefix)
      throws BadRequestException {
    String normalizedPath = TARGET_VALIDATOR.extractRawPath(rawUri);
    if (normalizedPath == null) {
      throw new BadRequestException("Invalid request URI");
    }
    if (!normalizedPath.startsWith(expectedPrefix)) {
      throw new BadRequestException("Request path escapes service routing prefix");
    }
    String suffix = normalizedPath.substring(expectedPrefix.length());
    if (suffix.isEmpty()) {
      suffix = "/";
    } else if (!suffix.startsWith("/")) {
      throw new BadRequestException("Invalid service suffix path");
    }
    int queryIdx = rawUri.indexOf('?');
    return queryIdx < 0 ? suffix : suffix + rawUri.substring(queryIdx);
  }

  /**
   * Rejects duplicate values on any reserved internal security header.
   *
   * @param request inbound HTTP request
   * @throws BadRequestException if duplicate identity headers are present
   */
  protected void rejectDuplicateIdentityHeaders(HttpRequest request) throws BadRequestException {
    HttpHeaders headers = request.headers();
    for (String headerName : Constants.Security.Headers.RESERVED_INTERNAL_HEADERS) {
      if (headers.getAll(headerName).size() > 1) {
        throw new BadRequestException("Duplicate identity header: " + headerName);
      }
    }
  }

  /**
   * Handles calls without request body to access CDAP services. It forwards the call to internal
   * CDAP service.
   *
   * @param request the incoming request.
   * @param service the CDAP service to which the call is to be forwarded.
   * @param path the url path for the service to forward the call to.
   */
  public void routeService(HttpRequest request, HttpResponder responder,
      String service, String path) throws Exception {
    LOG.trace("Got request to route to service '{}'", service);
    HttpURLConnection urlConn = openConnection(request, service, path);
    try {
      ResponseInfo responseInfo = new ResponseInfo(service, urlConn);
      responder.sendContent(
          HttpResponseStatus.valueOf(responseInfo.getResponseCode()),
          new RelayBodyProducer(urlConn.getURL(), responseInfo),
          responseInfo.getHeaders());
    } catch (Throwable t) {
      urlConn.disconnect();
      throw t;
    }
  }

  /**
   * Handles http calls with a request body to access CDAP services. It forwards the call to internal
   * CDAP services.
   *
   * @param request the incoming request.
   * @param service the CDAP service to which the call is to be forwarded.
   * @param path the url path for the service to forward the call to.
   */
  public BodyConsumer routeServiceWithBody(HttpRequest request,
      HttpResponder responder, String service, String path) throws Exception {
    LOG.trace("Got request to route to service '{}'", service);
    HttpURLConnection urlConn = openConnection(request, service, path);
    urlConn.setDoOutput(true);
    OutputStream output;
    try {
      output = urlConn.getOutputStream();
    } catch (UnknownServiceException e) {
      urlConn.disconnect();
      throw new BadRequestException(e.getMessage(), e);
    } catch (IOException e) {
      urlConn.disconnect();
      // If fails to get output stream, treat it as service unavailable so that the client can retry
      throw new ServiceUnavailableException(service, e);
    } catch (Throwable t) {
      urlConn.disconnect();
      throw t;
    }

    return new BodyConsumer() {

      @Override
      public void chunk(ByteBuf byteBuf, HttpResponder httpResponder) {
        try {
          byteBuf.readBytes(output, byteBuf.readableBytes());
        } catch (IOException e) {
          Closeables.closeQuietly(output);
          urlConn.disconnect();
          throw new ServiceUnavailableException(service, e);
        }
      }

      @Override
      public void finished(HttpResponder httpResponder) {
        try {
          output.close();
        } catch (IOException e) {
          urlConn.disconnect();
          throw new ServiceUnavailableException(service, e);
        }
        LOG.trace("Finished sending data to {}", urlConn.getURL());
        try {
          ResponseInfo responseInfo = new ResponseInfo(service, urlConn);
          responder.sendContent(
              HttpResponseStatus.valueOf(responseInfo.getResponseCode()),
              new RelayBodyProducer(urlConn.getURL(), responseInfo),
              responseInfo.getHeaders());
        } catch (BadRequestException e) {
          urlConn.disconnect();
          throw new ServiceException(e, HttpResponseStatus.BAD_REQUEST);
        } catch (Throwable t) {
          urlConn.disconnect();
          throw t;
        }
      }

      @Override
      public void handleError(Throwable throwable) {
        SAMPLED_LOG.warn("Exception raised for call to {}", urlConn.getURL(), throwable);
        try {
          output.close();
        } catch (IOException ignored) {
          // Best-effort cleanup on client stream error
        }
        urlConn.disconnect();
      }
    };
  }

  /**
   * Validates the target service and headers, then opens a non-redirecting
   * {@link HttpURLConnection} to the given service.
   *
   * @throws BadRequestException if the request for service routing is not valid
   * @throws AccessException if the caller is not authorized to route to {@code service}
   */
  private HttpURLConnection openConnection(HttpRequest request, String service,
      String path) throws BadRequestException, AccessException {
    if (!isRequestPreValidated(request)) {
      rejectDuplicateIdentityHeaders(request);
      validateTargetService(request, service);
    }
    Map<String, String> identityHeaders = buildOutboundIdentityHeaders(request, service);

    Discoverable discoverable = endpointStrategyLoadingCache.getUnchecked(
        service).pick(2, TimeUnit.SECONDS);
    if (discoverable == null) {
      throw new ServiceUnavailableException(service);
    }

    URI uri = URIScheme.createURI(discoverable, "%s", path);
    LOG.trace("Routing request for service '{}' to uri '{}'.", service, uri);
    try {
      URL url = uri.toURL();
      HttpURLConnection urlConn;
      try {
        urlConn = (HttpURLConnection) url.openConnection();
      } catch (IOException e) {
        // If fail to open the connection, treat it as service unavailable so that the client can retry
        throw new ServiceUnavailableException(service);
      }

      urlConn.setInstanceFollowRedirects(false);
      urlConn.setConnectTimeout(DEFAULT_CONNECT_TIMEOUT_MS);
      urlConn.setReadTimeout(DEFAULT_READ_TIMEOUT_MS);
      if (urlConn instanceof HttpsURLConnection) {
        new HttpsEnabler().setTrustAll(true)
            .enable((HttpsURLConnection) urlConn);
      }
      for (Map.Entry<String, String> header : request.headers().entries()) {
        String lowerKey = header.getKey().toLowerCase(Locale.ROOT);
        if (ALLOWED_FORWARDED_HEADERS.contains(lowerKey)) {
          urlConn.addRequestProperty(header.getKey(), header.getValue());
        }
      }
      for (Map.Entry<String, String> identityHeader : identityHeaders.entrySet()) {
        if (identityHeader.getValue() != null) {
          urlConn.setRequestProperty(identityHeader.getKey(), identityHeader.getValue());
        }
      }
      urlConn.setRequestMethod(request.method().name());
      urlConn.setDoInput(true);

      return urlConn;

    } catch (MalformedURLException | ProtocolException e) {
      // This can only happen if the incoming request is bad
      throw new BadRequestException("Invalid request due to " + e.getMessage(),
          e);
    }
  }

  /**
   * A holder object for holding information related to the response from remote
   * service to which the request is routed.
   */
  private static final class ResponseInfo implements Closeable {

    private final HttpURLConnection urlConn;
    private final int responseCode;
    private final HttpHeaders headers;
    private final InputStream input;

    ResponseInfo(String serviceName, HttpURLConnection urlConn)
        throws BadRequestException, ServiceUnavailableException {
      InputStream is = null;
      try {
        this.responseCode = urlConn.getResponseCode();
      } catch (IOException e) {
        throw new ServiceUnavailableException(serviceName, e);
      }
      try {
        is = urlConn.getInputStream();
        if (this.responseCode >= 400) {
          Closeables.closeQuietly(is);
          is = null;
        }
      } catch (UnknownServiceException e) {
        throw new BadRequestException(e.getMessage(), e);
      } catch (IOException e) {
        // Intentionally empty catch. This happens when server return 404.
        // We handle all errors uniformly below.
      }
      this.input = is == null ? urlConn.getErrorStream() : is;

      // Copy all headers
      DefaultHttpHeaders headers = new DefaultHttpHeaders();
      for (Map.Entry<String, List<String>> entry : urlConn.getHeaderFields()
          .entrySet()) {
        if (entry.getKey() != null && entry.getValue() != null) {
          headers.add(entry.getKey(), entry.getValue());
        }
      }

      this.headers = headers;
      this.urlConn = urlConn;
    }

    int getResponseCode() {
      return responseCode;
    }

    HttpHeaders getHeaders() {
      return headers;
    }

    @Nullable
    InputStream getInput() {
      return input;
    }

    @Override
    public void close() {
      Closeables.closeQuietly(input);
      urlConn.disconnect();
    }
  }

  /**
   * A {@link BodyProducer} to relay response from a http call.
   */
  private static final class RelayBodyProducer extends BodyProducer {

    private final URL url;
    private final ResponseInfo responseInfo;

    private RelayBodyProducer(URL url, ResponseInfo responseInfo) {
      this.url = url;
      this.responseInfo = responseInfo;
    }

    @Override
    public ByteBuf nextChunk() throws Exception {
      if (responseInfo.getInput() == null) {
        return Unpooled.EMPTY_BUFFER;
      }
      ByteBuf buffer = Unpooled.buffer(8192);
      buffer.writeBytes(responseInfo.getInput(), buffer.writableBytes());
      return buffer;
    }

    @Override
    public void finished() {
      Closeables.closeQuietly(responseInfo);
    }

    @Override
    public void handleError(@Nullable Throwable cause) {
      SAMPLED_LOG.warn("Exception raised when handling request to {}", url, cause);
      Closeables.closeQuietly(responseInfo);
    }
  }
}
