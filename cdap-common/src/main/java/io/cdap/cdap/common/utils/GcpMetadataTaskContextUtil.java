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

package io.cdap.cdap.common.utils;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import io.cdap.cdap.api.feature.FeatureFlagsProvider;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.Constants.ArtifactLocalizer;
import io.cdap.cdap.common.feature.DefaultFeatureFlagsProvider;
import io.cdap.cdap.features.Feature;
import io.cdap.cdap.proto.BasicThrowable;
import io.cdap.cdap.proto.codec.BasicThrowableCodec;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.security.GcpMetadataTaskContext;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpRequestConfig;
import io.cdap.common.http.HttpRequests;
import io.cdap.common.http.HttpResponse;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.URL;
import javax.annotation.Nullable;
import javax.ws.rs.core.HttpHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Utility class for io.cdap.cdap.proto.security.GcpMetadataTaskContext.
 */
public final class GcpMetadataTaskContextUtil {
  private static final Logger LOG = LoggerFactory.getLogger(GcpMetadataTaskContextUtil.class);
  private static final Gson GSON = new GsonBuilder().registerTypeAdapter(
      BasicThrowable.class, new BasicThrowableCodec()).create();
  // The sidecar metadata server rejects requests without this header.
  private static final String METADATA_FLAVOR_HEADER_KEY = "Metadata-Flavor";
  private static final String METADATA_FLAVOR_HEADER_VALUE = "Google";
  // Bounded timeouts prevent a hung sidecar or App Fabric call from stalling task admission or
  // cleanup indefinitely. set-context may verify a joining user against App Fabric (10s read).
  private static final HttpRequestConfig SET_CONTEXT_HTTP_CONFIG =
      new HttpRequestConfig(5000, 10000, false);
  private static final HttpRequestConfig CLEAR_CONTEXT_HTTP_CONFIG =
      new HttpRequestConfig(5000, 5000, false);

  private static String getSidecarMetadataServiceEndpoint(CConfiguration cConf) {
    if (cConf.getInt(ArtifactLocalizer.PORT) < 0) {
      return null;
    }
    return String.format("http://%s:%s", InetAddress.getLoopbackAddress().getHostName(),
        cConf.get(ArtifactLocalizer.PORT));
  }

  /**
   * Sets the GcpMetadataTaskContext in the sidecar metadata server if NAMESPACED_SERVICE_ACCOUNTS
   * feature is enabled.
   *
   * @throws IOException if the request fails or the sidecar responds with a non-200 status
   */
  public static void setGcpMetadataTaskContext(NamespaceId namespaceId, CConfiguration cConf)
      throws IOException {
    setGcpMetadataTaskContext(namespaceId, cConf, null);
  }

  /**
   * Sets a task-scoped {@link GcpMetadataTaskContext} in the sidecar metadata server when
   * {@code NAMESPACED_SERVICE_ACCOUNTS} is enabled.
   *
   * @param namespaceId target namespace
   * @param cConf cluster configuration
   * @param taskId optional per-task identifier propagated in {@code X-CDAP-Task-Id}
   * @throws IOException if the sidecar call fails
   */
  public static void setGcpMetadataTaskContext(NamespaceId namespaceId, CConfiguration cConf,
      @Nullable String taskId) throws IOException {
    FeatureFlagsProvider featureFlagsProvider = new DefaultFeatureFlagsProvider(cConf);
    if (!Feature.NAMESPACED_SERVICE_ACCOUNTS.isEnabled(featureFlagsProvider)
        || getSidecarMetadataServiceEndpoint(cConf) == null) {
      return;
    }
    GcpMetadataTaskContext gcpMetadataTaskContext = new GcpMetadataTaskContext(
        namespaceId.getNamespace(),
        SecurityRequestContext.getUserId(), SecurityRequestContext.getUserIp(),
        SecurityRequestContext.getUserCredential());
    String setContextEndpoint = String.format("%s/set-context",
        getSidecarMetadataServiceEndpoint(cConf));
    HttpRequest.Builder builder =
        HttpRequest.put(new URL(setContextEndpoint))
            .withBody(GSON.toJson(gcpMetadataTaskContext))
            .addHeader(HttpHeaders.CONTENT_TYPE, "application/json")
            .addHeader(METADATA_FLAVOR_HEADER_KEY, METADATA_FLAVOR_HEADER_VALUE);
    if (taskId != null && !taskId.isEmpty()) {
      builder.addHeader(Constants.Security.Headers.TASK_ID, taskId);
    }
    HttpResponse tokenResponse = HttpRequests.execute(builder.build(), SET_CONTEXT_HTTP_CONFIG);
    int responseCode = tokenResponse.getResponseCode();
    LOG.debug("Set namespace '{}' response: {}", namespaceId.getNamespace(), responseCode);
    if (responseCode != HttpURLConnection.HTTP_OK) {
      throw new IOException("Setting the metadata sidecar context returned status " + responseCode);
    }
  }

  /**
   * Clears the GcpMetadataTaskContext in the sidecar metadata server if NAMESPACED_SERVICE_ACCOUNTS
   * feature is enabled.
   *
   * @throws IOException if the request fails or the sidecar responds with a non-200 status
   */
  public static void clearGcpMetadataTaskContext(CConfiguration cConf) throws IOException {
    clearGcpMetadataTaskContext(cConf, null);
  }

  /**
   * Clears a task-scoped {@link GcpMetadataTaskContext} in the sidecar metadata server when
   * {@code NAMESPACED_SERVICE_ACCOUNTS} is enabled.
   *
   * @param cConf cluster configuration
   * @param taskId optional per-task identifier propagated in {@code X-CDAP-Task-Id}
   * @throws IOException if the sidecar call fails
   */
  public static void clearGcpMetadataTaskContext(CConfiguration cConf, @Nullable String taskId)
      throws IOException {
    FeatureFlagsProvider featureFlagsProvider = new DefaultFeatureFlagsProvider(cConf);
    if (!Feature.NAMESPACED_SERVICE_ACCOUNTS.isEnabled(featureFlagsProvider)
        || getSidecarMetadataServiceEndpoint(cConf) == null) {
      return;
    }
    String clearContextEndpoint = String.format("%s/clear-context",
        getSidecarMetadataServiceEndpoint(cConf));
    HttpRequest.Builder builder = HttpRequest.delete(new URL(clearContextEndpoint))
        .addHeader(METADATA_FLAVOR_HEADER_KEY, METADATA_FLAVOR_HEADER_VALUE);
    if (taskId != null && !taskId.isEmpty()) {
      builder.addHeader(Constants.Security.Headers.TASK_ID, taskId);
    }
    HttpResponse tokenResponse = HttpRequests.execute(builder.build(), CLEAR_CONTEXT_HTTP_CONFIG);
    int responseCode = tokenResponse.getResponseCode();
    LOG.debug("Clear context response: {}", responseCode);
    if (responseCode != HttpURLConnection.HTTP_OK) {
      throw new IOException(
          "Clearing the metadata sidecar context returned status " + responseCode);
    }
  }

}
