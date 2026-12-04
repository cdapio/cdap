/*
 * Copyright © 2022 Cask Data, Inc.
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

package io.cdap.cdap.authenticator.gcp;

import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Strings;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.spi.authenticator.RemoteAuthenticator;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.locks.ReentrantLock;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@link RemoteAuthenticator} Authenticator which returns Google application default credentials.
 * For additional information, see https://google.aip.dev/auth/4110.
 */
public class GCPRemoteAuthenticator implements RemoteAuthenticator {

  public static final String GCP_REMOTE_AUTHENTICATOR_NAME = "gcp-remote-authenticator";

  private static final Logger LOG = LoggerFactory.getLogger(GCPRemoteAuthenticator.class);

  /**
   * The cached access token is renewed once it is this close to expiry, so callers are never
   * handed a token that expires before they can use it. Matches
   * {@code GcpMetadataHttpHandlerInternal.TOKEN_REFRESH_BUFFER}.
   */
  private static final Duration REFRESH_BUFFER = Duration.ofMinutes(5);

  private final GoogleCredentials googleCredentials;
  private final Clock clock;
  // Guards refreshes only. Reads of a usable cached token never take it.
  private final ReentrantLock refreshLock = new ReentrantLock();

  @Nullable
  private volatile AccessToken accessToken;

  @VisibleForTesting
  GCPRemoteAuthenticator(GoogleCredentials googleCredentials, Clock clock,
      @Nullable AccessToken accessToken) {
    this.googleCredentials = googleCredentials;
    this.clock = clock;
    this.accessToken = accessToken;
  }

  public GCPRemoteAuthenticator() throws IOException {
    this(GoogleCredentials.getApplicationDefault(), Clock.systemUTC(), null);
  }

  @Override
  public String getName() {
    return GCP_REMOTE_AUTHENTICATOR_NAME;
  }

  /**
   * Returns the cached access token, renewing it once it is within {@link #REFRESH_BUFFER} of
   * expiry.
   *
   * <p>While the cached token is still valid, a renewal never blocks callers: one caller renews
   * and the others keep getting the cached token. Callers wait only when there is no usable
   * token, that is when it is missing or has expired.
   */
  @Nullable
  @Override
  public Credential getCredentials() throws IOException {
    AccessToken token = accessToken;
    Instant now = clock.instant();
    if (token == null || isExpired(token, now)) {
      token = reloadToken(token);
    } else if (isNearExpiry(token, now)) {
      token = tryRefreshToken(token);
    }
    return toCredential(token);
  }

  /**
   * Returns the credentials for the authentication with scopes.
   */
  @Nullable
  @Override
  public Credential getCredentials(@Nullable String scopes) throws IOException {
    if (Strings.isNullOrEmpty(scopes)) {
      return getCredentials();
    }
    return toCredential(
        GoogleCredentials.getApplicationDefault().createScoped(scopes).refreshAccessToken());
  }

  /** Blocks until a valid token is available; propagates any refresh failure. */
  private AccessToken reloadToken(@Nullable AccessToken stale) throws IOException {
    refreshLock.lock();
    try {
      return refreshUnderLock(stale);
    } finally {
      refreshLock.unlock();
    }
  }

  /**
   * Refreshes a still-valid token if no other thread is already refreshing. On contention or
   * refresh failure, keeps serving {@code cached}.
   */
  private AccessToken tryRefreshToken(AccessToken cached) {
    if (!refreshLock.tryLock()) {
      return cached;
    }
    try {
      return refreshUnderLock(cached);
    } catch (IOException e) {
      LOG.warn("Failed to refresh the GCP access token; keeping cached token (expires at {})",
          cached.getExpirationTime().toInstant(), e);
      return cached;
    } finally {
      refreshLock.unlock();
    }
  }

  private AccessToken refreshUnderLock(@Nullable AccessToken seen) throws IOException {
    AccessToken current = accessToken;
    if (current != seen && current != null && !isExpired(current, clock.instant())) {
      return current;
    }
    AccessToken refreshed = googleCredentials.refreshAccessToken();
    accessToken = refreshed;
    return refreshed;
  }

  private static boolean isNearExpiry(AccessToken token, Instant now) {
    return !now.isBefore(token.getExpirationTime().toInstant().minus(REFRESH_BUFFER));
  }

  private static boolean isExpired(AccessToken token, Instant now) {
    return !now.isBefore(token.getExpirationTime().toInstant());
  }

  private static Credential toCredential(AccessToken token) {
    return new Credential(token.getTokenValue(), Credential.CredentialType.EXTERNAL_BEARER,
        token.getExpirationTime().getTime() / 1000L);
  }
}
