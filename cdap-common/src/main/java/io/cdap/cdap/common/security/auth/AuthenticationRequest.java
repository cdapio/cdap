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

import java.net.SocketAddress;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import javax.annotation.Nullable;

/**
 * Immutable HTTP request view supplied to a {@link CredentialVerifier}. Carries HTTP method,
 * canonical target, identity headers, remote socket address, and full header map so both symmetric
 * credential verifiers and future asymmetric dispatch verifiers operate over one cohesive type.
 */
public final class AuthenticationRequest {

  private final String httpMethod;
  private final String rawUri;
  private final String normalizedPath;
  @Nullable
  private final String userId;
  @Nullable
  private final String runtimeTokenHeader;
  @Nullable
  private final String userIp;
  @Nullable
  private final String authorizationHeader;
  @Nullable
  private final SocketAddress remoteAddress;
  private final Map<String, List<String>> headers;

  private AuthenticationRequest(Builder builder) {
    this.httpMethod = Objects.requireNonNull(builder.httpMethod, "httpMethod")
        .toUpperCase(Locale.ROOT);
    this.rawUri = Objects.requireNonNull(builder.rawUri, "rawUri");
    this.normalizedPath = Objects.requireNonNull(builder.normalizedPath, "normalizedPath");
    this.userId = builder.userId;
    this.runtimeTokenHeader = builder.runtimeTokenHeader;
    this.userIp = builder.userIp;
    this.authorizationHeader = builder.authorizationHeader;
    this.remoteAddress = builder.remoteAddress;
    Map<String, List<String>> copy = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    for (Map.Entry<String, List<String>> entry : builder.headers.entrySet()) {
      copy.put(entry.getKey(), Collections.unmodifiableList(entry.getValue()));
    }
    this.headers = Collections.unmodifiableMap(copy);
  }

  /**
   * Returns the uppercase HTTP method (for example, {@code "GET"} or {@code "POST"}).
   *
   * @return HTTP method
   */
  public String getHttpMethod() {
    return httpMethod;
  }

  /**
   * Returns the raw request URI as received on the wire.
   *
   * @return raw URI
   */
  public String getRawUri() {
    return rawUri;
  }

  /**
   * Returns the normalized request path (without query string).
   *
   * @return normalized path
   */
  public String getNormalizedPath() {
    return normalizedPath;
  }

  /**
   * Returns the inbound {@code CDAP-UserId} header value, if present.
   *
   * @return user ID header value or {@code null}
   */
  @Nullable
  public String getUserId() {
    return userId;
  }

  /**
   * Returns the inbound {@code X-CDAP-Runtime-Token} header value, if present.
   *
   * @return internal credential header value or {@code null}
   */
  @Nullable
  public String getRuntimeTokenHeader() {
    return runtimeTokenHeader;
  }

  /**
   * Returns the inbound {@code CDAP-UserIP} header value, if present.
   *
   * @return user IP header value or {@code null}
   */
  @Nullable
  public String getUserIp() {
    return userIp;
  }

  /**
   * Returns the inbound {@code Authorization} header value, if present.
   *
   * @return authorization header value or {@code null}
   */
  @Nullable
  public String getAuthorizationHeader() {
    return authorizationHeader;
  }

  /**
   * Returns the peer TCP socket address, if available.
   *
   * @return remote {@link SocketAddress} or {@code null}
   */
  @Nullable
  public SocketAddress getRemoteAddress() {
    return remoteAddress;
  }

  /**
   * Returns all values for the given header name (case-insensitive).
   *
   * @param headerName HTTP header name
   * @return unmodifiable list of values (empty if absent)
   */
  public List<String> getHeaderValues(String headerName) {
    List<String> values = headers.get(headerName);
    return values == null ? Collections.emptyList() : values;
  }

  /**
   * Returns the first value for the given header name (case-insensitive), or {@code null}.
   *
   * @param headerName HTTP header name
   * @return first header value or {@code null}
   */
  @Nullable
  public String getFirstHeader(String headerName) {
    List<String> values = getHeaderValues(headerName);
    return values.isEmpty() ? null : values.get(0);
  }

  /**
   * Builder for creating immutable {@link AuthenticationRequest} instances.
   */
  public static final class Builder {

    private final String httpMethod;
    private final String rawUri;
    private final String normalizedPath;
    @Nullable
    private String userId;
    @Nullable
    private String runtimeTokenHeader;
    @Nullable
    private String userIp;
    @Nullable
    private String authorizationHeader;
    @Nullable
    private SocketAddress remoteAddress;
    private Map<String, List<String>> headers = Collections.emptyMap();

    /**
     * Creates a builder with the required HTTP method and URI components.
     *
     * @param httpMethod HTTP method name
     * @param rawUri raw wire URI
     * @param normalizedPath normalized path without query string
     */
    public Builder(String httpMethod, String rawUri, String normalizedPath) {
      this.httpMethod = httpMethod;
      this.rawUri = rawUri;
      this.normalizedPath = normalizedPath;
    }

    /**
     * Sets the {@code CDAP-UserId} header value.
     *
     * @param userId user ID or {@code null}
     * @return this builder
     */
    public Builder setUserId(@Nullable String userId) {
      this.userId = userId;
      return this;
    }

    /**
     * Sets the {@code X-CDAP-Runtime-Token} header value.
     *
     * @param runtimeTokenHeader runtime token header or {@code null}
     * @return this builder
     */
    public Builder setRuntimeTokenHeader(@Nullable String runtimeTokenHeader) {
      this.runtimeTokenHeader = runtimeTokenHeader;
      return this;
    }

    /**
     * Sets the {@code CDAP-UserIP} header value.
     *
     * @param userIp user IP or {@code null}
     * @return this builder
     */
    public Builder setUserIp(@Nullable String userIp) {
      this.userIp = userIp;
      return this;
    }

    /**
     * Sets the {@code Authorization} header value.
     *
     * @param authorizationHeader authorization header or {@code null}
     * @return this builder
     */
    public Builder setAuthorizationHeader(@Nullable String authorizationHeader) {
      this.authorizationHeader = authorizationHeader;
      return this;
    }

    /**
     * Sets the peer socket address.
     *
     * @param remoteAddress peer socket address or {@code null}
     * @return this builder
     */
    public Builder setRemoteAddress(@Nullable SocketAddress remoteAddress) {
      this.remoteAddress = remoteAddress;
      return this;
    }

    /**
     * Sets the full request header map.
     *
     * @param headers map of header name to values
     * @return this builder
     */
    public Builder setHeaders(Map<String, List<String>> headers) {
      this.headers = Objects.requireNonNull(headers, "headers");
      return this;
    }

    /**
     * Builds the immutable {@link AuthenticationRequest}.
     *
     * @return authentication request instance
     */
    public AuthenticationRequest build() {
      return new AuthenticationRequest(this);
    }
  }
}
