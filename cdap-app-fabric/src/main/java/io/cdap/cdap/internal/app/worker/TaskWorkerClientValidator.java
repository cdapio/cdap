/*
 * Copyright © 2026 Cask Data, Inc.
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

package io.cdap.cdap.internal.app.worker;

import com.google.common.base.Throwables;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.http.HttpRequestTargetValidator;
import io.cdap.cdap.common.internal.remote.ClientValidator;
import io.cdap.cdap.common.logging.LogSamplers;
import io.cdap.cdap.common.logging.Loggers;
import io.cdap.common.http.HttpRequestConfig;
import io.cdap.common.http.HttpRequests;
import io.cdap.common.http.HttpResponse;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.MalformedURLException;
import java.net.URL;
import java.util.List;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Validates incoming task worker requests against {@code TaskWorkerClientAuthHttpHandler} in the
 * artifact localizer sidecar when internal auth is enabled. Routes {@code POST /worker/run} and
 * {@code GET /worker/token} to disjoint sidecar validation endpoints so run and token dispatch
 * credentials are never interchangeable.
 */
final class TaskWorkerClientValidator implements ClientValidator {

  private static final Logger LOG = LoggerFactory.getLogger(TaskWorkerClientValidator.class);
  private static final String WORKER_RUN_PATH =
      Constants.Gateway.INTERNAL_API_VERSION_3 + "/worker/run";
  private static final String WORKER_TOKEN_PATH =
      Constants.Gateway.INTERNAL_API_VERSION_3 + "/worker/token";
  private static final String VALIDATE_RUN_PATH =
      Constants.Gateway.INTERNAL_API_VERSION_3 + "/worker/validateClient/run";
  private static final String VALIDATE_TOKEN_PATH =
      Constants.Gateway.INTERNAL_API_VERSION_3 + "/worker/validateClient/token";
  private static final HttpRequestTargetValidator TARGET_VALIDATOR =
      new HttpRequestTargetValidator(true);
  // Log sidecar availability errors at most once a minute per message.
  private static final Logger UNAVAILABLE_LOG = Loggers.sampling(LOG,
      LogSamplers.perMessage(() -> LogSamplers.limitRate(TimeUnit.MINUTES.toMillis(1))));
  // The artifact localizer runs in the same pod, so it either answers quickly or is unavailable.
  private static final HttpRequestConfig VALIDATE_CONFIG = new HttpRequestConfig(
      (int) TimeUnit.SECONDS.toMillis(5), (int) TimeUnit.SECONDS.toMillis(10), false);

  private final boolean enabled;
  @Nullable
  private final URL validateRunUrl;
  @Nullable
  private final URL validateTokenUrl;

  TaskWorkerClientValidator(CConfiguration cConf) {
    this.enabled = cConf.getBoolean(Constants.Security.INTERNAL_AUTH_ENABLED);
    if (enabled) {
      int localizerPort = cConf.getInt(Constants.ArtifactLocalizer.PORT);
      if (localizerPort < 0) {
        this.validateRunUrl = null;
        this.validateTokenUrl = null;
        LOG.error("Internal auth is enabled, but {} is {}, so client validation will return 503",
            Constants.ArtifactLocalizer.PORT, localizerPort);
      } else {
        this.validateRunUrl = buildLoopbackUrl(localizerPort, VALIDATE_RUN_PATH);
        this.validateTokenUrl = buildLoopbackUrl(localizerPort, VALIDATE_TOKEN_PATH);
      }
    } else {
      this.validateRunUrl = null;
      this.validateTokenUrl = null;
    }
  }

  @Override
  public HttpResponseStatus checkClient(HttpRequest request) {
    if (!enabled) {
      return HttpResponseStatus.OK;
    }
    List<String> clientTokens = request.headers().getAll(
        Constants.Security.Headers.WORKER_CLIENT_TOKEN);
    if (clientTokens.size() != 1) {
      return HttpResponseStatus.FORBIDDEN;
    }
    String normalizedPath = TARGET_VALIDATOR.extractCanonicalPath(request.uri());
    if (normalizedPath == null) {
      return HttpResponseStatus.FORBIDDEN;
    }

    boolean isRunRequest = HttpMethod.POST.equals(request.method())
        && WORKER_RUN_PATH.equals(normalizedPath);
    boolean isTokenRequest = HttpMethod.GET.equals(request.method())
        && WORKER_TOKEN_PATH.equals(normalizedPath);
    if (!isRunRequest && !isTokenRequest) {
      return HttpResponseStatus.FORBIDDEN;
    }

    URL targetUrl = isRunRequest ? validateRunUrl : validateTokenUrl;
    if (targetUrl == null) {
      UNAVAILABLE_LOG.warn("Rejected a task because {} is not configured",
          Constants.ArtifactLocalizer.PORT);
      return HttpResponseStatus.SERVICE_UNAVAILABLE;
    }

    io.cdap.common.http.HttpRequest.Builder forwardBuilder =
        io.cdap.common.http.HttpRequest.post(targetUrl)
            .addHeader(Constants.Security.Headers.WORKER_CLIENT_TOKEN, clientTokens.get(0));
    if (isRunRequest) {
      if (!forwardRequiredSingleHeader(request, forwardBuilder,
          Constants.Security.Headers.TASK_ID)
          || !forwardRequiredSingleHeader(request, forwardBuilder,
              Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE)) {
        return HttpResponseStatus.FORBIDDEN;
      }
    }

    try {
      HttpResponse response = HttpRequests.execute(forwardBuilder.build(), VALIDATE_CONFIG);
      int responseCode = response.getResponseCode();
      if (responseCode == HttpURLConnection.HTTP_OK) {
        return HttpResponseStatus.OK;
      }
      if (responseCode == HttpURLConnection.HTTP_FORBIDDEN) {
        return HttpResponseStatus.FORBIDDEN;
      }
      UNAVAILABLE_LOG.warn("Client validation sidecar returned status {}: {}",
          responseCode, response.getResponseBodyAsString());
      return HttpResponseStatus.SERVICE_UNAVAILABLE;
    } catch (Exception e) {
      UNAVAILABLE_LOG.warn("Client validation sidecar request failed: {}",
          Throwables.getRootCause(e).toString());
      return HttpResponseStatus.SERVICE_UNAVAILABLE;
    }
  }

  /**
   * Copies a required single-valued non-blank header from {@code inbound} onto
   * {@code forwardBuilder}. Returns {@code false} when the header is missing, duplicated, blank,
   * or padded with leading or trailing whitespace.
   */
  private boolean forwardRequiredSingleHeader(HttpRequest inbound,
      io.cdap.common.http.HttpRequest.Builder forwardBuilder, String headerName) {
    List<String> values = inbound.headers().getAll(headerName);
    if (values.size() != 1) {
      return false;
    }
    String value = values.get(0);
    if (value == null || value.isEmpty() || !value.equals(value.trim())) {
      return false;
    }
    forwardBuilder.addHeader(headerName, value);
    return true;
  }

  private static URL buildLoopbackUrl(int localizerPort, String path) {
    try {
      return new URL("http", InetAddress.getLoopbackAddress().getHostName(), localizerPort, path);
    } catch (MalformedURLException e) {
      throw new IllegalStateException(e);
    }
  }
}
