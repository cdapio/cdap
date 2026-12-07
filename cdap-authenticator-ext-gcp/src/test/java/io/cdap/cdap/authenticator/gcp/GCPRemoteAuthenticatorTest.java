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

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import io.cdap.cdap.proto.security.Credential;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.Date;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Assert;
import org.junit.Test;

/**
 * Tests for {@link GCPRemoteAuthenticator}.
 */
public class GCPRemoteAuthenticatorTest {

  @Test
  public void testRemoteAuthenticatorRefreshesNullAccessToken() throws Exception {
    String accessTokenValue = "access-token";
    // This is just an arbitrary fixed point in time.
    Instant fixedInstant = Instant.ofEpochSecond(1646358109);
    Clock fixedClock = Clock.fixed(fixedInstant, ZoneId.systemDefault());
    GoogleCredentials mockGoogleCredentials = mock(GoogleCredentials.class);
    AccessToken accessToken = new AccessToken(accessTokenValue, Date.from(fixedInstant.plus(Duration.ofHours(1))));
    when(mockGoogleCredentials.refreshAccessToken()).thenReturn(accessToken);
    GCPRemoteAuthenticator gcpRemoteAuthenticator = new GCPRemoteAuthenticator(mockGoogleCredentials, fixedClock,
                                                                               null);

    // Verify expected credential value and that refresh was called exactly once.
    Credential credential = gcpRemoteAuthenticator.getCredentials();
    Assert.assertEquals(accessTokenValue, credential.getValue());
    verify(mockGoogleCredentials, times(1)).refreshAccessToken();
  }

  @Test
  public void testRemoteAuthenticatorRefreshesExpiredAccessToken() throws Exception {
    String expiredAccessTokenValue = "expired-access-token";
    String accessTokenValue = "access-token";
    // This is just an arbitrary fixed point in time.
    Instant fixedInstant = Instant.ofEpochSecond(1646358109);
    Clock fixedClock = Clock.fixed(fixedInstant, ZoneId.systemDefault());
    GoogleCredentials mockGoogleCredentials = mock(GoogleCredentials.class);
    AccessToken expiredAccessToken = new AccessToken(expiredAccessTokenValue,
                                                     Date.from(fixedInstant.minus(Duration.ofHours(1))));
    AccessToken accessToken = new AccessToken(accessTokenValue, Date.from(fixedInstant.plus(Duration.ofHours(1))));
    when(mockGoogleCredentials.refreshAccessToken()).thenReturn(accessToken);
    GCPRemoteAuthenticator gcpRemoteAuthenticator = new GCPRemoteAuthenticator(mockGoogleCredentials, fixedClock,
                                                                               expiredAccessToken);

    // Verify expected credential value and that refresh was called exactly once.
    Credential credential = gcpRemoteAuthenticator.getCredentials();
    Assert.assertEquals(accessTokenValue, credential.getValue());
    verify(mockGoogleCredentials, times(1)).refreshAccessToken();
  }

  @Test
  public void testRemoteAuthenticatorReturnsValidAccessToken() throws Exception {
    String accessTokenValue = "access-token";
    // This is just an arbitrary fixed point in time.
    Instant fixedInstant = Instant.ofEpochSecond(1646358109);
    Clock fixedClock = Clock.fixed(fixedInstant, ZoneId.systemDefault());
    GoogleCredentials mockGoogleCredentials = mock(GoogleCredentials.class);
    AccessToken accessToken = new AccessToken(accessTokenValue, Date.from(fixedInstant.plus(Duration.ofHours(1))));
    when(mockGoogleCredentials.refreshAccessToken()).thenReturn(accessToken);
    GCPRemoteAuthenticator gcpRemoteAuthenticator = new GCPRemoteAuthenticator(mockGoogleCredentials, fixedClock,
                                                                               accessToken);

    // Verify expected credential value and that refresh was not called.
    Credential credential = gcpRemoteAuthenticator.getCredentials();
    Assert.assertEquals(accessTokenValue, credential.getValue());
    verify(mockGoogleCredentials, times(0)).refreshAccessToken();
  }

  @Test
  public void testRemoteAuthenticatorRefreshesAccessTokenNearExpiry() throws Exception {
    // This is just an arbitrary fixed point in time.
    Instant fixedInstant = Instant.ofEpochSecond(1646358109);
    Clock fixedClock = Clock.fixed(fixedInstant, ZoneId.systemDefault());
    GoogleCredentials mockGoogleCredentials = mock(GoogleCredentials.class);
    AccessToken expiringAccessToken = new AccessToken("expiring-access-token",
        Date.from(fixedInstant.plus(Duration.ofMinutes(4))));
    Instant newExpiry = fixedInstant.plus(Duration.ofHours(1));
    when(mockGoogleCredentials.refreshAccessToken())
        .thenReturn(new AccessToken("access-token", Date.from(newExpiry)));
    GCPRemoteAuthenticator gcpRemoteAuthenticator =
        new GCPRemoteAuthenticator(mockGoogleCredentials, fixedClock, expiringAccessToken);

    // A token with less than the refresh buffer left is renewed; expiry is in epoch seconds.
    Credential credential = gcpRemoteAuthenticator.getCredentials();
    Assert.assertEquals("access-token", credential.getValue());
    Assert.assertEquals(Long.valueOf(newExpiry.getEpochSecond()),
        credential.getExpirationTimeSecs());
    verify(mockGoogleCredentials, times(1)).refreshAccessToken();
  }

  @Test
  public void testRemoteAuthenticatorRefreshBufferBoundary() throws Exception {
    Instant fixedInstant = Instant.ofEpochSecond(1646358109);
    Clock fixedClock = Clock.fixed(fixedInstant, ZoneId.systemDefault());
    GoogleCredentials mockGoogleCredentials = mock(GoogleCredentials.class);
    Instant newExpiry = fixedInstant.plus(Duration.ofHours(1));
    when(mockGoogleCredentials.refreshAccessToken())
        .thenReturn(new AccessToken("refreshed-token", Date.from(newExpiry)));

    // 5m + 1s remaining is outside the 5m refresh buffer: keep cached token.
    AccessToken justOutside = new AccessToken("cached-token",
        Date.from(fixedInstant.plus(Duration.ofMinutes(5)).plusSeconds(1)));
    GCPRemoteAuthenticator outsideAuth =
        new GCPRemoteAuthenticator(mockGoogleCredentials, fixedClock, justOutside);
    Assert.assertEquals("cached-token", outsideAuth.getCredentials().getValue());
    verify(mockGoogleCredentials, times(0)).refreshAccessToken();

    // Exactly 5m remaining is inside the buffer: renew.
    AccessToken atBoundary = new AccessToken("boundary-token",
        Date.from(fixedInstant.plus(Duration.ofMinutes(5))));
    GCPRemoteAuthenticator boundaryAuth =
        new GCPRemoteAuthenticator(mockGoogleCredentials, fixedClock, atBoundary);
    Assert.assertEquals("refreshed-token", boundaryAuth.getCredentials().getValue());
    verify(mockGoogleCredentials, times(1)).refreshAccessToken();
  }

  private static final Instant NOW = Instant.ofEpochSecond(1646358109);
  private static final Clock FIXED_CLOCK = Clock.fixed(NOW, ZoneId.systemDefault());
  private static final long TIMEOUT_SECS = 10;

  @Test
  public void testNearExpiryRefreshDoesNotBlockOtherCallers() throws Exception {
    CountDownLatch refreshStarted = new CountDownLatch(1);
    CountDownLatch releaseRefresh = new CountDownLatch(1);
    GoogleCredentials mockGoogleCredentials = mock(GoogleCredentials.class);
    when(mockGoogleCredentials.refreshAccessToken()).thenAnswer(invocation -> {
      refreshStarted.countDown();
      releaseRefresh.await();
      return new AccessToken("refreshed-token", Date.from(NOW.plus(Duration.ofHours(1))));
    });
    // Four minutes left: inside the refresh buffer but still valid.
    AccessToken nearExpiry = new AccessToken("cached-token",
        Date.from(NOW.plus(Duration.ofMinutes(4))));
    GCPRemoteAuthenticator authenticator =
        new GCPRemoteAuthenticator(mockGoogleCredentials, FIXED_CLOCK, nearExpiry);

    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      final Future<Credential> refresher =
          executor.submit(() -> authenticator.getCredentials());
      Assert.assertTrue(refreshStarted.await(TIMEOUT_SECS, TimeUnit.SECONDS));

      // While the refresh is blocked, another caller gets the still-valid cached token at once.
      Future<Credential> other = executor.submit(() -> authenticator.getCredentials());
      Assert.assertEquals("cached-token", other.get(TIMEOUT_SECS, TimeUnit.SECONDS).getValue());

      releaseRefresh.countDown();
      Assert.assertEquals("refreshed-token",
          refresher.get(TIMEOUT_SECS, TimeUnit.SECONDS).getValue());
    } finally {
      releaseRefresh.countDown();
      executor.shutdownNow();
    }
    Assert.assertEquals("refreshed-token", authenticator.getCredentials().getValue());
    verify(mockGoogleCredentials, times(1)).refreshAccessToken();
  }

  @Test
  public void testExpiredTokenCallersWaitAndRefreshOnce() throws Exception {
    CountDownLatch refreshStarted = new CountDownLatch(1);
    CountDownLatch releaseRefresh = new CountDownLatch(1);
    GoogleCredentials mockGoogleCredentials = mock(GoogleCredentials.class);
    when(mockGoogleCredentials.refreshAccessToken()).thenAnswer(invocation -> {
      refreshStarted.countDown();
      releaseRefresh.await();
      return new AccessToken("refreshed-token", Date.from(NOW.plus(Duration.ofHours(1))));
    });
    AccessToken expired = new AccessToken("expired-token",
        Date.from(NOW.minus(Duration.ofMinutes(1))));
    GCPRemoteAuthenticator authenticator =
        new GCPRemoteAuthenticator(mockGoogleCredentials, FIXED_CLOCK, expired);

    AtomicReference<Credential> refresherResult = new AtomicReference<>();
    AtomicReference<Credential> waiterResult = new AtomicReference<>();
    final Thread refresher =
        new Thread(() -> refresherResult.set(getCredentialsUnchecked(authenticator)));
    final Thread waiter =
        new Thread(() -> waiterResult.set(getCredentialsUnchecked(authenticator)));
    try {
      refresher.start();
      Assert.assertTrue(refreshStarted.await(TIMEOUT_SECS, TimeUnit.SECONDS));

      // The second caller has no usable token, so it must park on the refresh in progress.
      waiter.start();
      awaitParked(waiter);
      Assert.assertNull(waiterResult.get());

      releaseRefresh.countDown();
      refresher.join(TimeUnit.SECONDS.toMillis(TIMEOUT_SECS));
      waiter.join(TimeUnit.SECONDS.toMillis(TIMEOUT_SECS));
    } finally {
      releaseRefresh.countDown();
    }
    Assert.assertEquals("refreshed-token", refresherResult.get().getValue());
    Assert.assertEquals("refreshed-token", waiterResult.get().getValue());
    verify(mockGoogleCredentials, times(1)).refreshAccessToken();
  }

  @Test
  public void testRefreshFailureInsideBufferReturnsCachedToken() throws Exception {
    GoogleCredentials mockGoogleCredentials = mock(GoogleCredentials.class);
    when(mockGoogleCredentials.refreshAccessToken()).thenThrow(new IOException("refresh failed"));
    Instant cachedExpiry = NOW.plus(Duration.ofMinutes(4));
    AccessToken nearExpiry = new AccessToken("cached-token", Date.from(cachedExpiry));
    GCPRemoteAuthenticator authenticator =
        new GCPRemoteAuthenticator(mockGoogleCredentials, FIXED_CLOCK, nearExpiry);

    Credential credential = authenticator.getCredentials();
    Assert.assertEquals("cached-token", credential.getValue());
    Assert.assertEquals(Long.valueOf(cachedExpiry.getEpochSecond()),
        credential.getExpirationTimeSecs());

    // The failed refresh is retried on the next call.
    authenticator.getCredentials();
    verify(mockGoogleCredentials, times(2)).refreshAccessToken();
  }

  @Test
  public void testRefreshFailureWhenExpiredThrows() throws Exception {
    GoogleCredentials mockGoogleCredentials = mock(GoogleCredentials.class);
    IOException failure = new IOException("refresh failed");
    when(mockGoogleCredentials.refreshAccessToken()).thenThrow(failure);
    AccessToken expired = new AccessToken("expired-token",
        Date.from(NOW.minus(Duration.ofMinutes(1))));
    GCPRemoteAuthenticator authenticator =
        new GCPRemoteAuthenticator(mockGoogleCredentials, FIXED_CLOCK, expired);

    try {
      authenticator.getCredentials();
      Assert.fail("Expected IOException when the token has expired and the refresh fails");
    } catch (IOException e) {
      Assert.assertSame(failure, e);
    }
  }

  private static Credential getCredentialsUnchecked(GCPRemoteAuthenticator authenticator) {
    try {
      return authenticator.getCredentials();
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Waits until the thread is parked (blocked on a lock or monitor), failing after a timeout.
   */
  private static void awaitParked(Thread thread) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECS);
    while (thread.getState() != Thread.State.WAITING
        && thread.getState() != Thread.State.BLOCKED) {
      if (System.nanoTime() > deadline) {
        Assert.fail("Thread " + thread.getName() + " did not block; state " + thread.getState());
      }
      Thread.sleep(10);
    }
  }
}
