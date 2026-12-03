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

package io.cdap.cdap.internal.app.worker.sidecar;

import java.time.Duration;
import java.time.Instant;

/**
 * A token together with the instant it expires, so that {@code expires_in} can be computed
 * for each response instead of being fixed when the token is cached.
 */
final class CachedToken {
  // Refetch cached tokens within 5m of expiry so early-refreshing GCP clients get a fresh token.
  // Matches GCPRemoteAuthenticator.REFRESH_BUFFER.
  static final Duration TOKEN_REFRESH_BUFFER = Duration.ofMinutes(5);

  private final String tokenType;
  private final String accessToken;
  private final Instant expiry;

  CachedToken(String tokenType, String accessToken, Instant expiry) {
    this.tokenType = tokenType;
    this.accessToken = accessToken;
    this.expiry = expiry;
  }

  Instant getExpiry() {
    return expiry;
  }

  boolean isExpired(Instant now) {
    return !now.isBefore(expiry);
  }

  boolean isNearExpiry(Instant now) {
    return !now.isBefore(expiry.minus(TOKEN_REFRESH_BUFFER));
  }

  boolean isDueForRefresh(Instant now) {
    return !isExpired(now) && isNearExpiry(now);
  }

  GcpTokenResponse toResponse(Instant now) {
    long expiresInSecs = Math.max(0, Duration.between(now, expiry).getSeconds());
    return new GcpTokenResponse(tokenType, accessToken, expiresInSecs);
  }
}
