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

package io.cdap.cdap.common.security.auth;

import com.google.gson.Gson;
import com.google.gson.JsonParseException;
import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.common.http.HttpMethod;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpRequestConfig;
import io.cdap.common.http.HttpRequests;
import io.cdap.common.http.HttpResponse;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.URL;
import java.time.Clock;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

/**
 * Thread-safe singleton {@link WorkerRoleTokenSupplier} that fetches and caches signed worker role
 * tokens from the co-located loopback {@code ArtifactLocalizerService} sidecar at
 * {@code GET /v3Internal/sidecar/role-token}, proactively refreshing before 80% of TTL elapses.
 */
@Singleton
public final class SidecarWorkerRoleTokenSupplier implements WorkerRoleTokenSupplier {

  public static final String ROLE_TOKEN_PATH =
      Constants.Gateway.INTERNAL_API_VERSION_3 + "/sidecar/role-token";

  private static final Gson GSON = new Gson();
  private static final HttpRequestConfig REQUEST_CONFIG =
      new HttpRequestConfig(5_000, 10_000, false);

  private final String endpointUrl;
  private final Clock clock;
  private final Object lock = new Object();

  private volatile CachedToken cached;
  private CompletableFuture<CachedToken> inFlightRefresh;

  /**
   * Guice-injected constructor targeting the loopback sidecar port from {@link CConfiguration}.
   *
   * @param cConf cluster configuration
   */
  @Inject
  SidecarWorkerRoleTokenSupplier(CConfiguration cConf) {
    this(buildLoopbackUrl(cConf), Clock.systemUTC());
  }

  /**
   * Package-private constructor for deterministic endpoint and clock injection in unit tests.
   *
   * @param endpointUrl full loopback sidecar role-token URL
   * @param clock clock used for refresh calculations
   */
  SidecarWorkerRoleTokenSupplier(String endpointUrl, Clock clock) {
    this.endpointUrl = Objects.requireNonNull(endpointUrl, "endpointUrl");
    this.clock = Objects.requireNonNull(clock, "clock");
  }

  @Override
  public Principal getRolePrincipal() throws IOException {
    CachedToken current = cached;
    long now = clock.millis();
    if (current != null && now < current.refreshAtEpochMs) {
      return current.principal;
    }

    CompletableFuture<CachedToken> waitFuture = null;
    CompletableFuture<CachedToken> ownFuture = null;
    synchronized (lock) {
      current = cached;
      now = clock.millis();
      if (current != null && now < current.refreshAtEpochMs) {
        return current.principal;
      }
      if (inFlightRefresh != null) {
        if (current != null && now < current.expiresAtEpochMs) {
          return current.principal;
        }
        waitFuture = inFlightRefresh;
      } else {
        ownFuture = new CompletableFuture<>();
        inFlightRefresh = ownFuture;
      }
    }

    if (waitFuture != null) {
      return awaitRefresh(waitFuture, current);
    }

    try {
      CachedToken refreshed = fetchFromSidecar();
      synchronized (lock) {
        cached = refreshed;
        inFlightRefresh = null;
      }
      ownFuture.complete(refreshed);
      return refreshed.principal;
    } catch (Throwable t) {
      synchronized (lock) {
        inFlightRefresh = null;
      }
      ownFuture.completeExceptionally(t);
      if (t instanceof IOException && current != null && clock.millis() < current.expiresAtEpochMs) {
        return current.principal;
      }
      if (t instanceof IOException) {
        throw (IOException) t;
      }
      if (t instanceof RuntimeException) {
        throw (RuntimeException) t;
      }
      if (t instanceof Error) {
        throw (Error) t;
      }
      throw new IOException("Failed to fetch role token from sidecar", t);
    }
  }

  /**
   * Awaits an in-flight sidecar refresh started by another thread, falling back to a still-valid
   * cached token if the refresh fails transiently.
   */
  private Principal awaitRefresh(CompletableFuture<CachedToken> waitFuture,
      CachedToken fallback) throws IOException {
    try {
      return waitFuture.get().principal;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException("Interrupted while awaiting sidecar role token refresh", e);
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      if (cause instanceof IOException && fallback != null
          && clock.millis() < fallback.expiresAtEpochMs) {
        return fallback.principal;
      }
      if (cause instanceof IOException) {
        throw (IOException) cause;
      }
      if (cause instanceof RuntimeException) {
        throw (RuntimeException) cause;
      }
      if (cause instanceof Error) {
        throw (Error) cause;
      }
      throw new IOException("Failed to fetch role token from sidecar", cause);
    }
  }

  /**
   * Fetches a fresh role token JSON payload from the loopback sidecar and computes its 80% TTL
   * refresh deadline.
   */
  private CachedToken fetchFromSidecar() throws IOException {
    HttpRequest request = HttpRequest.builder(HttpMethod.GET, new URL(endpointUrl)).build();
    HttpResponse response = HttpRequests.execute(request, REQUEST_CONFIG);
    if (response.getResponseCode() != HttpURLConnection.HTTP_OK) {
      throw new IOException(
          "Sidecar role-token endpoint returned HTTP " + response.getResponseCode());
    }

    RoleTokenPayload payload;
    try {
      payload = GSON.fromJson(response.getResponseBodyAsString(), RoleTokenPayload.class);
    } catch (JsonParseException e) {
      throw new IOException("Malformed role-token JSON from sidecar", e);
    }
    if (payload == null || !payload.isValid(clock)) {
      throw new IOException("Incomplete or already expired role-token payload from sidecar");
    }

    long nowMs = clock.millis();
    long ttlMs = Math.max(0L, payload.expiresAtEpochMs - nowMs);
    long refreshOffsetMs = Math.min((long) (ttlMs * 0.8), Math.max(0L, ttlMs - 1L));
    long refreshAt = nowMs + refreshOffsetMs;
    Principal principal = new Principal(
        payload.principal,
        Principal.PrincipalType.USER,
        new Credential(payload.token, Credential.CredentialType.INTERNAL));
    return new CachedToken(principal, refreshAt, payload.expiresAtEpochMs);
  }

  /**
   * Builds the strict loopback URL for the co-located {@code ArtifactLocalizerService}.
   */
  private static String buildLoopbackUrl(CConfiguration cConf) {
    int port = cConf.getInt(Constants.ArtifactLocalizer.PORT);
    String host = InetAddress.getLoopbackAddress().getHostAddress();
    return formatLoopbackUrl(host, port);
  }

  /**
   * Formats a loopback sidecar endpoint URL, bracketing literal IPv6 host addresses per RFC 3986.
   */
  static String formatLoopbackUrl(String host, int port) {
    String formattedHost = host.indexOf(':') >= 0 && !host.startsWith("[")
        ? "[" + host + "]" : host;
    return String.format("http://%s:%d%s", formattedHost, port, ROLE_TOKEN_PATH);
  }

  private static final class CachedToken {
    private final Principal principal;
    private final long refreshAtEpochMs;
    private final long expiresAtEpochMs;

    private CachedToken(Principal principal, long refreshAtEpochMs, long expiresAtEpochMs) {
      this.principal = principal;
      this.refreshAtEpochMs = refreshAtEpochMs;
      this.expiresAtEpochMs = expiresAtEpochMs;
    }
  }

  /**
   * Wire JSON schema returned by {@code GET /v3Internal/sidecar/role-token}.
   */
  public static final class RoleTokenPayload {
    private final String principal;
    private final String token;
    private final long expiresAtEpochMs;

    /**
     * Creates a role token response payload.
     *
     * @param principal canonical worker principal name
     * @param token Base64-encoded signed {@code AccessToken}
     * @param expiresAtEpochMs token expiration timestamp in epoch milliseconds
     */
    public RoleTokenPayload(String principal, String token, long expiresAtEpochMs) {
      this.principal = Objects.requireNonNull(principal, "principal");
      this.token = Objects.requireNonNull(token, "token");
      this.expiresAtEpochMs = expiresAtEpochMs;
    }

    /**
     * Returns the canonical worker principal name.
     *
     * @return principal name
     */
    public String getPrincipal() {
      return principal;
    }

    /**
     * Returns the Base64-encoded signed token value.
     *
     * @return signed token string
     */
    public String getToken() {
      return token;
    }

    /**
     * Returns the token expiration timestamp in epoch milliseconds.
     *
     * @return expiration epoch ms
     */
    public long getExpiresAtEpochMs() {
      return expiresAtEpochMs;
    }

    /**
     * Returns {@code true} if both principal and token are non-empty and the token has not yet
     * expired relative to {@code clock}.
     *
     * @param clock clock used to evaluate expiration
     * @return {@code true} if this payload is complete and unexpired
     */
    public boolean isValid(Clock clock) {
      Objects.requireNonNull(clock, "clock");
      return principal != null && !principal.isEmpty()
          && token != null && !token.isEmpty()
          && expiresAtEpochMs > clock.millis();
    }
  }
}
