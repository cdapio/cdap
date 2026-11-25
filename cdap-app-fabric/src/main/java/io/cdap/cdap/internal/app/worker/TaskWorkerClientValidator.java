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
import io.cdap.cdap.common.internal.remote.ClientValidator;
import io.cdap.cdap.common.logging.LogSamplers;
import io.cdap.cdap.common.logging.Loggers;
import io.cdap.common.http.HttpRequestConfig;
import io.cdap.common.http.HttpRequests;
import io.cdap.common.http.HttpResponse;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.MalformedURLException;
import java.net.URL;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Validates incoming task worker requests against {@code TaskWorkerClientAuthHttpHandler} in the
 * artifact localizer sidecar when internal auth is enabled.
 */
final class TaskWorkerClientValidator implements ClientValidator {

  private static final Logger LOG = LoggerFactory.getLogger(TaskWorkerClientValidator.class);
  private static final String VALIDATE_PATH =
      Constants.Gateway.INTERNAL_API_VERSION_3 + "/worker/validateClient";
  // Log rejections at most once a minute per message so bad clients cannot flood the logs.
  private static final Logger REJECTION_LOG = Loggers.sampling(LOG,
      LogSamplers.perMessage(() -> LogSamplers.limitRate(TimeUnit.MINUTES.toMillis(1))));
  // The artifact localizer runs in the same pod, so it either answers quickly or is unavailable.
  private static final HttpRequestConfig VALIDATE_CONFIG = new HttpRequestConfig(
      (int) TimeUnit.SECONDS.toMillis(5), (int) TimeUnit.SECONDS.toMillis(10), false);

  private final boolean enabled;
  @Nullable
  private final URL validateUrl;

  TaskWorkerClientValidator(CConfiguration cConf) {
    this.enabled = cConf.getBoolean(Constants.Security.INTERNAL_AUTH_ENABLED);
    if (enabled) {
      int localizerPort = cConf.getInt(Constants.ArtifactLocalizer.PORT);
      this.validateUrl = localizerPort < 0 ? null : getValidateUrl(localizerPort);
      if (this.validateUrl == null) {
        LOG.error("Internal auth is enabled, but {} is {}, so client validation will return 503",
            Constants.ArtifactLocalizer.PORT, localizerPort);
      }
    } else {
      this.validateUrl = null;
    }
  }

  @Override
  public HttpResponseStatus checkClient(HttpRequest request) {
    if (!enabled) {
      return HttpResponseStatus.OK;
    }
    String clientToken = request.headers().get(Constants.Security.Headers.WORKER_CLIENT_TOKEN);
    if (clientToken == null) {
      REJECTION_LOG.warn("Rejected a task without a client token");
      return HttpResponseStatus.FORBIDDEN;
    }
    if (validateUrl == null) {
      REJECTION_LOG.warn("Rejected a task because {} is not configured",
          Constants.ArtifactLocalizer.PORT);
      return HttpResponseStatus.SERVICE_UNAVAILABLE;
    }
    try {
      HttpResponse response = HttpRequests.execute(
          io.cdap.common.http.HttpRequest.post(validateUrl)
              .addHeader(Constants.Security.Headers.WORKER_CLIENT_TOKEN, clientToken)
              .build(),
          VALIDATE_CONFIG);
      int responseCode = response.getResponseCode();
      if (responseCode == HttpURLConnection.HTTP_OK) {
        return HttpResponseStatus.OK;
      }
      if (responseCode == HttpURLConnection.HTTP_FORBIDDEN) {
        REJECTION_LOG.warn("Rejected a task that failed the client check");
        return HttpResponseStatus.FORBIDDEN;
      }
      REJECTION_LOG.warn("Client validation sidecar returned status {}: {}",
          responseCode, response.getResponseBodyAsString());
      return HttpResponseStatus.SERVICE_UNAVAILABLE;
    } catch (Exception e) {
      REJECTION_LOG.warn("Client validation sidecar request failed: {}",
          Throwables.getRootCause(e).toString());
      return HttpResponseStatus.SERVICE_UNAVAILABLE;
    }
  }

  private static URL getValidateUrl(int localizerPort) {
    try {
      return new URL("http", InetAddress.getLoopbackAddress().getHostName(),
          localizerPort, VALIDATE_PATH);
    } catch (MalformedURLException e) {
      throw new IllegalStateException(e);
    }
  }
}
