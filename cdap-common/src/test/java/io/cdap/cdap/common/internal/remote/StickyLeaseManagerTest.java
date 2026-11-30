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

package io.cdap.cdap.common.internal.remote;

import io.cdap.cdap.common.internal.remote.StickyLeaseManager.AdmissionStatus;
import io.cdap.cdap.proto.id.NamespaceId;
import java.util.ArrayList;
import java.util.List;
import org.junit.Assert;
import org.junit.Test;

/**
 * Tests for {@link StickyLeaseManager}, especially that the credential is provisioned once per
 * burst of tasks and wiped when the worker goes idle.
 */
public class StickyLeaseManagerTest {

  private static final NamespaceId NS1 = new NamespaceId("ns1");
  private static final NamespaceId NS2 = new NamespaceId("ns2");

  /** Records provision and wipe calls in order. */
  private static final class RecordingCredentialSink implements NamespaceCredentialContext {

    private final List<String> events = new ArrayList<>();
    private boolean provisioningFails;
    private boolean refreshFails;

    @Override
    public void provision(NamespaceId namespace) {
      if (provisioningFails) {
        // Nothing is recorded: a provision that threw did not happen as far as the worker is
        // concerned, and the tests assert exactly that.
        throw new IllegalStateException("metadata sidecar unreachable");
      }
      events.add("set:" + namespace.getNamespace());
    }

    @Override
    public void refresh(NamespaceId namespace) {
      if (refreshFails) {
        throw new IllegalStateException("metadata sidecar unreachable");
      }
      events.add("refresh:" + namespace.getNamespace());
    }

    @Override
    public void wipe() {
      events.add("clear");
    }

    private StickyLeaseManager newManager(int maxConcurrentTasks) {
      return new StickyLeaseManager(maxConcurrentTasks, this, () -> false);
    }
  }

  @Test
  public void testFirstTaskClaimsLeaseAndProvisionsCredential() {
    RecordingCredentialSink sink = new RecordingCredentialSink();
    StickyLeaseManager manager = sink.newManager(10);
    Assert.assertNull(manager.getActiveLease());

    Assert.assertEquals(AdmissionStatus.SUCCESS, manager.admitTask(NS1));

    Assert.assertEquals(NS1, manager.getActiveLease());
    Assert.assertEquals(java.util.Collections.singletonList("set:ns1"), sink.events);
  }

  @Test
  public void testOverlappingTasksOnSameNamespaceProvisionOnlyOnce() {
    RecordingCredentialSink sink = new RecordingCredentialSink();
    StickyLeaseManager manager = sink.newManager(5);

    for (int i = 0; i < 5; i++) {
      Assert.assertEquals(AdmissionStatus.SUCCESS, manager.admitTask(NS1));
    }

    Assert.assertEquals(AdmissionStatus.REJECTED_MAX_CONCURRENCY, manager.admitTask(NS1));
    Assert.assertEquals(java.util.Arrays.asList(
        "set:ns1", "refresh:ns1", "refresh:ns1", "refresh:ns1", "refresh:ns1"), sink.events);
  }

  @Test
  public void testCredentialSurvivesUntilTheLastTaskFinishes() {
    RecordingCredentialSink sink = new RecordingCredentialSink();
    StickyLeaseManager manager = sink.newManager(10);

    manager.admitTask(NS1);
    manager.admitTask(NS1);
    manager.admitTask(NS1);

    manager.releaseTask(NS1);
    manager.releaseTask(NS1);
    Assert.assertEquals(NS1, manager.getActiveLease());
    Assert.assertEquals("The credential must not be wiped while tasks are still running",
        java.util.Arrays.asList("set:ns1", "refresh:ns1", "refresh:ns1"), sink.events);

    manager.releaseTask(NS1);
    Assert.assertEquals(
        java.util.Arrays.asList("set:ns1", "refresh:ns1", "refresh:ns1", "clear"), sink.events);
    Assert.assertNull(manager.getActiveLease());
  }

  @Test
  public void testRejectsOtherNamespaceWhileBusy() {
    RecordingCredentialSink sink = new RecordingCredentialSink();
    StickyLeaseManager manager = sink.newManager(10);

    manager.admitTask(NS1);

    Assert.assertEquals(AdmissionStatus.REJECTED_MISMATCH, manager.admitTask(NS2));
    Assert.assertEquals("A rejected task must not disturb the lease", NS1, manager.getActiveLease());
    Assert.assertEquals(java.util.Collections.singletonList("set:ns1"), sink.events);
  }

  @Test
  public void testRejectsOwnNamespaceAtConcurrencyLimit() {
    RecordingCredentialSink sink = new RecordingCredentialSink();
    StickyLeaseManager manager = sink.newManager(2);

    Assert.assertEquals(AdmissionStatus.SUCCESS, manager.admitTask(NS1));
    Assert.assertEquals(AdmissionStatus.SUCCESS, manager.admitTask(NS1));
    Assert.assertEquals(AdmissionStatus.REJECTED_MAX_CONCURRENCY, manager.admitTask(NS1));
    Assert.assertEquals(NS1, manager.getActiveLease());
  }

  @Test
  public void testIdlePodIsHandedToAnotherNamespace() {
    RecordingCredentialSink sink = new RecordingCredentialSink();
    StickyLeaseManager manager = sink.newManager(10);

    manager.admitTask(NS1);
    manager.releaseTask(NS1);
    Assert.assertNull(manager.getActiveLease());

    // The manager steals idle workers without consulting how long they have been idle, so the worker
    // must hand one over on the same terms or it would reject traffic the manager keeps sending.
    Assert.assertEquals(AdmissionStatus.SUCCESS, manager.admitTask(NS2));

    Assert.assertEquals(NS2, manager.getActiveLease());
    Assert.assertEquals(java.util.Arrays.asList("set:ns1", "clear", "set:ns2"), sink.events);
  }

  @Test
  public void testReWakingTheSameNamespaceReprovisions() {
    RecordingCredentialSink sink = new RecordingCredentialSink();
    StickyLeaseManager manager = sink.newManager(10);

    manager.admitTask(NS1);
    manager.releaseTask(NS1);
    manager.admitTask(NS1);

    // Going idle wiped the credential, so the worker genuinely has none to reuse even though the
    // lease still names the same namespace.
    Assert.assertEquals(java.util.Arrays.asList("set:ns1", "clear", "set:ns1"), sink.events);
    Assert.assertEquals(NS1, manager.getActiveLease());
  }

  @Test
  public void testCompletionWithoutMatchingAdmissionIsIgnored() {
    RecordingCredentialSink sink = new RecordingCredentialSink();
    StickyLeaseManager manager = sink.newManager(10);

    manager.releaseTask(NS1);

    Assert.assertNull(manager.getActiveLease());
    Assert.assertTrue("A stray completion must not wipe a credential that was never set",
        sink.events.isEmpty());
  }

  @Test
  public void testDuplicateCompletionDoesNotDriveCountNegative() {
    RecordingCredentialSink sink = new RecordingCredentialSink();
    StickyLeaseManager manager = sink.newManager(2);

    manager.admitTask(NS1);
    manager.releaseTask(NS1);
    manager.releaseTask(NS1);

    // A negative count would let the worker admit more tasks than the limit allows, and would wipe
    // the credential a second time underneath whoever claimed the worker next.
    Assert.assertNull(manager.getActiveLease());
    Assert.assertEquals(java.util.Arrays.asList("set:ns1", "clear"), sink.events);
    Assert.assertEquals(AdmissionStatus.SUCCESS, manager.admitTask(NS1));
    Assert.assertEquals(AdmissionStatus.SUCCESS, manager.admitTask(NS1));
    Assert.assertEquals(AdmissionStatus.REJECTED_MAX_CONCURRENCY, manager.admitTask(NS1));
  }

  @Test
  public void testCompletionForAnotherNamespaceIsIgnored() {
    RecordingCredentialSink sink = new RecordingCredentialSink();
    StickyLeaseManager manager = sink.newManager(10);

    manager.admitTask(NS1);
    manager.releaseTask(NS2);

    Assert.assertEquals(NS1, manager.getActiveLease());
    Assert.assertEquals(java.util.Collections.singletonList("set:ns1"), sink.events);
  }

  @Test
  public void testFailedProvisioningLeavesNoLeaseBehind() {
    RecordingCredentialSink sink = new RecordingCredentialSink();
    sink.provisioningFails = true;
    StickyLeaseManager manager = sink.newManager(10);

    try {
      manager.admitTask(NS1);
      Assert.fail("Provisioning failure must propagate so the task is never run without identity");
    } catch (IllegalStateException e) {
      // expected
    }

    // Leaving the lease pointing at ns1 would advertise an identity the worker cannot actually
    // present, and would block ns2 from a worker that is doing nothing.
    Assert.assertNull(manager.getActiveLease());
  }

  @Test
  public void testLeaseIsReusableAfterFailedProvisioning() {
    RecordingCredentialSink sink = new RecordingCredentialSink();
    sink.provisioningFails = true;
    StickyLeaseManager manager = sink.newManager(10);

    try {
      manager.admitTask(NS1);
      Assert.fail("Expected provisioning to fail");
    } catch (IllegalStateException e) {
      // expected
    }

    sink.provisioningFails = false;
    Assert.assertEquals(AdmissionStatus.SUCCESS, manager.admitTask(NS2));
    Assert.assertEquals(NS2, manager.getActiveLease());
    Assert.assertEquals(java.util.Collections.singletonList("set:ns2"), sink.events);
  }

  @Test
  public void testFailedRefreshLeavesActiveLeaseIntact() {
    RecordingCredentialSink sink = new RecordingCredentialSink();
    StickyLeaseManager manager = sink.newManager(10);
    Assert.assertEquals(AdmissionStatus.SUCCESS, manager.admitTask(NS1));

    sink.refreshFails = true;
    try {
      manager.admitTask(NS1);
      Assert.fail("Expected refresh failure to reject the overlapping task");
    } catch (IllegalStateException expected) {
      // expected
    }

    // The first task is still running, so its lease and wipe lifecycle must stay intact.
    Assert.assertEquals(NS1, manager.getActiveLease());
    manager.releaseTask(NS1);
    Assert.assertNull(manager.getActiveLease());
    Assert.assertEquals(java.util.Arrays.asList("set:ns1", "clear"), sink.events);
  }

  @Test
  public void testTerminatingWorkerAdmitsNoTasks() {
    RecordingCredentialSink sink = new RecordingCredentialSink();
    java.util.concurrent.atomic.AtomicBoolean terminating =
        new java.util.concurrent.atomic.AtomicBoolean(false);
    StickyLeaseManager manager = new StickyLeaseManager(10, sink, terminating::get);
    Assert.assertEquals(AdmissionStatus.SUCCESS, manager.admitTask(NS1));

    terminating.set(true);

    Assert.assertEquals("A draining worker must not let another task join its lease",
        AdmissionStatus.REJECTED_TERMINATING, manager.admitTask(NS1));
    manager.releaseTask(NS1);
    Assert.assertEquals("A draining worker must not provision a new lease once idle",
        AdmissionStatus.REJECTED_TERMINATING, manager.admitTask(NS2));
    Assert.assertEquals("Rejected tasks must not touch the credential",
        java.util.Arrays.asList("set:ns1", "clear"), sink.events);
  }

  @Test
  public void testConcurrentAdmissionDuringProvisioningRejectsWithoutBlocking() throws Exception {
    java.util.concurrent.CountDownLatch entered = new java.util.concurrent.CountDownLatch(1);
    java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
    StickyLeaseManager manager = new StickyLeaseManager(10, new NamespaceCredentialContext() {
      @Override
      public void provision(NamespaceId namespace) {
        entered.countDown();
        try {
          release.await(10, java.util.concurrent.TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }

      @Override
      public void refresh(NamespaceId namespace) {
      }

      @Override
      public void wipe() {
      }
    }, () -> false);

    java.util.concurrent.ExecutorService executor =
        java.util.concurrent.Executors.newSingleThreadExecutor();
    try {
      final java.util.concurrent.Future<AdmissionStatus> first =
          executor.submit(() -> manager.admitTask(NS1));
      Assert.assertTrue("Timed out waiting for provision() to start",
          entered.await(10, java.util.concurrent.TimeUnit.SECONDS));

      // A concurrent admission while provisioning is in flight must return 429 immediately without
      // blocking on provision().
      Assert.assertEquals(AdmissionStatus.REJECTED_MAX_CONCURRENCY, manager.admitTask(NS1));

      release.countDown();
      Assert.assertEquals(AdmissionStatus.SUCCESS, first.get(10, java.util.concurrent.TimeUnit.SECONDS));
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  public void testConcurrentAdmissionDuringWipingRejectsWithoutBlocking() throws Exception {
    java.util.concurrent.CountDownLatch entered = new java.util.concurrent.CountDownLatch(1);
    java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
    StickyLeaseManager manager = new StickyLeaseManager(10, new NamespaceCredentialContext() {
      @Override
      public void provision(NamespaceId namespace) {
      }

      @Override
      public void refresh(NamespaceId namespace) {
      }

      @Override
      public void wipe() {
        entered.countDown();
        try {
          release.await(10, java.util.concurrent.TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
    }, () -> false);

    Assert.assertEquals(AdmissionStatus.SUCCESS, manager.admitTask(NS1));
    java.util.concurrent.ExecutorService executor =
        java.util.concurrent.Executors.newSingleThreadExecutor();
    try {
      final java.util.concurrent.Future<?> wiping =
          executor.submit(() -> manager.releaseTask(NS1));
      Assert.assertTrue("Timed out waiting for wipe() to start",
          entered.await(10, java.util.concurrent.TimeUnit.SECONDS));

      // A concurrent admission while wiping is in flight must return 429 immediately without
      // blocking on wipe().
      Assert.assertEquals(AdmissionStatus.REJECTED_MAX_CONCURRENCY, manager.admitTask(NS2));

      release.countDown();
      wiping.get(10, java.util.concurrent.TimeUnit.SECONDS);
      Assert.assertEquals(AdmissionStatus.SUCCESS, manager.admitTask(NS2));
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }
}
