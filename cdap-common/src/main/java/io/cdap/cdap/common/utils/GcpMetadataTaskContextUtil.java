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
  // Served by GcpMetadataHttpHandlerInternal in the sidecar, the same path GCE clients call.
  private static final String SIDECAR_TOKEN_PATH =
      "/computeMetadata/v1/instance/service-accounts/default/token";
  // Bounded timeouts prevent a hung sidecar or App Fabric call from stalling task admission or
  // cleanup indefinitely.
  private static final HttpRequestConfig SIDECAR_HTTP_CONFIG =
      new HttpRequestConfig(5000, 5000, false);
  private static final HttpRequestConfig VERIFY_TOKEN_HTTP_CONFIG =
      new HttpRequestConfig(5000, 10000, false);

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
    setGcpMetadataTaskContext(newGcpMetadataTaskContext(namespaceId), cConf);
  }

  /**
   * Sets the given GcpMetadataTaskContext in the sidecar metadata server if
   * NAMESPACED_SERVICE_ACCOUNTS feature is enabled.
   *
   * @throws IOException if the request fails or the sidecar responds with a non-200 status
   */
  public static void setGcpMetadataTaskContext(GcpMetadataTaskContext gcpMetadataTaskContext,
      CConfiguration cConf) throws IOException {
    FeatureFlagsProvider featureFlagsProvider = new DefaultFeatureFlagsProvider(cConf);
    if (!Feature.NAMESPACED_SERVICE_ACCOUNTS.isEnabled(featureFlagsProvider)
        || getSidecarMetadataServiceEndpoint(cConf) == null) {
      return;
    }
    NamespaceId namespaceId = new NamespaceId(gcpMetadataTaskContext.getNamespace());
    String setContextEndpoint = String.format("%s/set-context",
        getSidecarMetadataServiceEndpoint(cConf));
    HttpRequest httpRequest =
        HttpRequest.put(new URL(setContextEndpoint))
            .withBody(GSON.toJson(gcpMetadataTaskContext))
            .addHeader(HttpHeaders.CONTENT_TYPE, "application/json")
            .addHeader(METADATA_FLAVOR_HEADER_KEY, METADATA_FLAVOR_HEADER_VALUE)
            .build();
    HttpResponse tokenResponse = HttpRequests.execute(httpRequest, SIDECAR_HTTP_CONFIG);
    int responseCode = tokenResponse.getResponseCode();
    LOG.debug("Set namespace '{}' response: {}", namespaceId.getNamespace(), responseCode);
    if (responseCode != HttpURLConnection.HTTP_OK) {
      throw new IOException("Setting the metadata sidecar context returned status " + responseCode);
    }
  }

  /**
   * Returns the context for {@code namespaceId} as the caller of the current request, taken from
   * {@link SecurityRequestContext}.
   */
  public static GcpMetadataTaskContext newGcpMetadataTaskContext(NamespaceId namespaceId) {
    return new GcpMetadataTaskContext(namespaceId.getNamespace(),
        SecurityRequestContext.getUserId(), SecurityRequestContext.getUserIp(),
        SecurityRequestContext.getUserCredential());
  }

  /**
   * Clears the GcpMetadataTaskContext in the sidecar metadata server if NAMESPACED_SERVICE_ACCOUNTS
   * feature is enabled.
   *
   * @throws IOException if the request fails or the sidecar responds with a non-200 status
   */
  public static void clearGcpMetadataTaskContext(CConfiguration cConf) throws IOException {
    FeatureFlagsProvider featureFlagsProvider = new DefaultFeatureFlagsProvider(cConf);
    if (!Feature.NAMESPACED_SERVICE_ACCOUNTS.isEnabled(featureFlagsProvider)
        || getSidecarMetadataServiceEndpoint(cConf) == null) {
      return;
    }
    String clearContextEndpoint = String.format("%s/clear-context",
        getSidecarMetadataServiceEndpoint(cConf));
    HttpRequest httpRequest = HttpRequest.delete(new URL(clearContextEndpoint))
        .addHeader(METADATA_FLAVOR_HEADER_KEY, METADATA_FLAVOR_HEADER_VALUE)
        .build();
    HttpResponse tokenResponse = HttpRequests.execute(httpRequest, SIDECAR_HTTP_CONFIG);
    int responseCode = tokenResponse.getResponseCode();
    LOG.debug("Clear context response: {}", responseCode);
    if (responseCode != HttpURLConnection.HTTP_OK) {
      throw new IOException(
          "Clearing the metadata sidecar context returned status " + responseCode);
    }
  }

  /**
   * Requests a token from the sidecar metadata server under its current context if
   * NAMESPACED_SERVICE_ACCOUNTS feature is enabled. When the context's namespace has a service
   * account, the sidecar provisions the token through App Fabric, which checks that the context's
   * user may provision credentials in that namespace. A cached token for the same user is reused.
   *
   * @throws IOException if the request fails or the sidecar responds with a non-200 status,
   *     including when the context's user is not allowed to provision credentials
   */
  public static void verifyTokenAccess(CConfiguration cConf) throws IOException {
    FeatureFlagsProvider featureFlagsProvider = new DefaultFeatureFlagsProvider(cConf);
    if (!Feature.NAMESPACED_SERVICE_ACCOUNTS.isEnabled(featureFlagsProvider)
        || getSidecarMetadataServiceEndpoint(cConf) == null) {
      return;
    }
    String tokenEndpoint = String.format("%s%s", getSidecarMetadataServiceEndpoint(cConf),
        SIDECAR_TOKEN_PATH);
    HttpRequest httpRequest = HttpRequest.get(new URL(tokenEndpoint))
        .addHeader(METADATA_FLAVOR_HEADER_KEY, METADATA_FLAVOR_HEADER_VALUE)
        .build();
    HttpResponse tokenResponse = HttpRequests.execute(httpRequest, VERIFY_TOKEN_HTTP_CONFIG);
    int responseCode = tokenResponse.getResponseCode();
    LOG.debug("Verify token access response: {}", responseCode);
    if (responseCode != HttpURLConnection.HTTP_OK) {
      throw new IOException("Requesting a token from the metadata sidecar returned status "
          + responseCode + ": " + tokenResponse.getResponseBodyAsString());
    }
  }
}
