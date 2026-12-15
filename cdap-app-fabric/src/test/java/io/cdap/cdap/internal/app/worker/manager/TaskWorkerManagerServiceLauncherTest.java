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

package io.cdap.cdap.internal.app.worker.manager;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.internal.app.runtime.ProgramOptionConstants;
import io.cdap.cdap.master.spi.twill.ExtendedTwillPreparer;
import io.cdap.cdap.master.spi.twill.SecretDisk;
import io.cdap.cdap.master.spi.twill.SecureTwillPreparer;
import io.cdap.cdap.proto.id.NamespaceId;
import java.io.File;
import java.net.URI;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.conf.Configuration;
import org.apache.twill.api.LocalFile;
import org.apache.twill.api.TwillApplication;
import org.apache.twill.api.TwillController;
import org.apache.twill.api.TwillPreparer;
import org.apache.twill.api.TwillRunner;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Answers;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mockito;

/**
 * Unit test for {@link TaskWorkerManagerServiceLauncher}.
 */
public class TaskWorkerManagerServiceLauncherTest {

  @Rule
  public final TemporaryFolder temporaryFolder = new TemporaryFolder();

  private CConfiguration cConf;
  private TwillRunner twillRunner;

  @Before
  public void setUp() throws Exception {
    cConf = CConfiguration.create();
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, temporaryFolder.newFolder().getAbsolutePath());

    twillRunner = mock(TwillRunner.class);
    when(twillRunner.lookup(TaskWorkerManagerTwillApplication.NAME))
        .thenReturn(Collections.emptyList());
  }

  /**
   * Recreate is what stops a rollout from briefly running two managers.
   */
  @Test
  public void testLaunchRequestsRecreateStrategy() {
    TwillPreparer preparer = mockPreparer(TwillPreparer.class);
    TwillController controller = mock(TwillController.class);
    when(preparer.start(anyLong(), any(TimeUnit.class))).thenReturn(controller);
    when(twillRunner.prepare(any(TwillApplication.class))).thenReturn(preparer);

    new TaskWorkerManagerServiceLauncher(cConf, new Configuration(), twillRunner).run();

    Map<String, String> config = captureConfiguration(preparer);
    Assert.assertEquals("Recreate", config.get("k8s.deployment.strategy"));
    Assert.assertEquals(NamespaceId.SYSTEM.getNamespace(),
        config.get(ProgramOptionConstants.RUNTIME_NAMESPACE));
    // Nothing else, so the manager keeps the default termination grace period.
    Assert.assertEquals(2, config.size());
  }

  /**
   * The default readiness probe targets the manager's own /ping on its bind port.
   */
  @Test
  @SuppressWarnings("unchecked")
  public void testLaunchAddsReadinessProbe() {
    ExtendedTwillPreparer preparer = mockPreparer(ExtendedTwillPreparer.class);
    TwillController controller = mock(TwillController.class);
    when(preparer.start(anyLong(), any(TimeUnit.class))).thenReturn(controller);
    when(twillRunner.prepare(any(TwillApplication.class))).thenReturn(preparer);

    new TaskWorkerManagerServiceLauncher(cConf, new Configuration(), twillRunner).run();

    ArgumentCaptor<Map<String, String>> probeConf = ArgumentCaptor.forClass(Map.class);
    InOrder inOrder = Mockito.inOrder(preparer);
    inOrder.verify(preparer).addProbes(
        eq(TaskWorkerManagerTwillRunnable.class.getSimpleName()), probeConf.capture());
    inOrder.verify(preparer).start(anyLong(), any(TimeUnit.class));
    Map<String, String> conf = probeConf.getValue();
    Assert.assertEquals("readiness", conf.get("k8s.names"));
    Assert.assertEquals("httpget", conf.get("k8s.readiness.type"));
    Assert.assertEquals("/ping", conf.get("k8s.readiness.http.path"));
    // Internal SSL is off by default, so the manager serves plain HTTP.
    Assert.assertEquals("HTTP", conf.get("k8s.readiness.http.scheme"));
    Assert.assertEquals(cConf.get(Constants.TaskWorkerManager.PORT),
        conf.get("k8s.readiness.http.port"));
  }

  /**
   * Probe properties configured under {@link Constants.TaskWorkerManager#PROBE_PREFIX} are
   * forwarded directly to the Twill preparer.
   */
  @Test
  public void testLaunchForwardsConfiguredProbeProperties() {
    cConf.set(Constants.TaskWorkerManager.PROBE_PREFIX + "k8s.readiness.period.seconds", "7");

    Assert.assertEquals("7", launchAndCaptureProbeConfig().get("k8s.readiness.period.seconds"));
  }

  @Test
  public void testProbeSchemeIsHttpsWhenInternalSslEnabled() {
    cConf.setBoolean(Constants.Security.SSL.INTERNAL_ENABLED, true);

    Assert.assertEquals("HTTPS", launchAndCaptureProbeConfig().get("k8s.readiness.http.scheme"));
  }

  @Test
  public void testProbeSchemeIsHttpWhenInternalSslDisabled() {
    cConf.setBoolean(Constants.Security.SSL.INTERNAL_ENABLED, false);

    Assert.assertEquals("HTTP", launchAndCaptureProbeConfig().get("k8s.readiness.http.scheme"));
  }

  /**
   * The scheme always follows internal SSL, even if a scheme is configured.
   */
  @Test
  public void testConfiguredProbeSchemeIsIgnored() {
    cConf.setBoolean(Constants.Security.SSL.INTERNAL_ENABLED, false);
    cConf.set(Constants.TaskWorkerManager.PROBE_PREFIX + "k8s.readiness.http.scheme", "HTTPS");

    Assert.assertEquals("HTTP", launchAndCaptureProbeConfig().get("k8s.readiness.http.scheme"));
  }

  @Test
  public void testLaunchSetsSchedulerQueueWhenPriorityClassConfigured() {
    cConf.set(Constants.TaskWorker.CONTAINER_PRIORITY_CLASS_NAME, "high-priority");
    ExtendedTwillPreparer preparer = mockPreparer(ExtendedTwillPreparer.class);
    TwillController controller = mock(TwillController.class);
    when(preparer.start(anyLong(), any(TimeUnit.class))).thenReturn(controller);
    when(twillRunner.prepare(any(TwillApplication.class))).thenReturn(preparer);

    new TaskWorkerManagerServiceLauncher(cConf, new Configuration(), twillRunner).run();

    InOrder inOrder = Mockito.inOrder(preparer);
    inOrder.verify(preparer).setSchedulerQueue("high-priority");
    inOrder.verify(preparer).start(anyLong(), any(TimeUnit.class));
  }

  @Test
  public void testShutDownTerminatesActiveControllerAndExecutor() throws Exception {
    TwillController existing = mock(TwillController.class);
    Mockito.doReturn(com.google.common.util.concurrent.Futures.immediateFuture(existing))
        .when(existing).terminate();
    when(twillRunner.lookup(TaskWorkerManagerTwillApplication.NAME))
        .thenReturn(Collections.singletonList(existing));

    TaskWorkerManagerServiceLauncher launcher =
        new TaskWorkerManagerServiceLauncher(cConf, new Configuration(), twillRunner);
    java.util.concurrent.ScheduledExecutorService executor = launcher.executor();
    launcher.run();
    launcher.shutDown();

    verify(existing).terminate();
    Assert.assertTrue(executor.isShutdown());
  }

  @Test
  public void testLaunchWithoutProbes() {
    cConf.setBoolean(Constants.TaskWorkerManager.PROBE_ENABLED, false);
    ExtendedTwillPreparer preparer = mockPreparer(ExtendedTwillPreparer.class);
    TwillController controller = mock(TwillController.class);
    when(preparer.start(anyLong(), any(TimeUnit.class))).thenReturn(controller);
    when(twillRunner.prepare(any(TwillApplication.class))).thenReturn(preparer);

    new TaskWorkerManagerServiceLauncher(cConf, new Configuration(), twillRunner).run();

    verify(preparer, never()).addProbes(anyString(), anyMap());
    verify(preparer).start(anyLong(), any(TimeUnit.class));
  }

  /**
   * Non-Kubernetes preparers don't implement {@link ExtendedTwillPreparer}; launch must still work.
   */
  @Test
  public void testLaunchWithoutExtendedPreparerStillStarts() {
    TwillPreparer preparer = mockPreparer(TwillPreparer.class);
    TwillController controller = mock(TwillController.class);
    when(preparer.start(anyLong(), any(TimeUnit.class))).thenReturn(controller);
    when(twillRunner.prepare(any(TwillApplication.class))).thenReturn(preparer);

    new TaskWorkerManagerServiceLauncher(cConf, new Configuration(), twillRunner).run();

    verify(preparer).start(anyLong(), any(TimeUnit.class));
  }

  /**
   * Iterations after the first must not launch a second manager.
   */
  @Test
  public void testExistingControllerIsNotRelaunched() {
    TwillController existing = mock(TwillController.class);
    when(twillRunner.lookup(TaskWorkerManagerTwillApplication.NAME))
        .thenReturn(Collections.singletonList(existing));

    new TaskWorkerManagerServiceLauncher(cConf, new Configuration(), twillRunner).run();

    verify(twillRunner, never()).prepare(any(TwillApplication.class));
    verify(existing, never()).terminate();
  }

  /**
   * Extra managers left by a previous App Fabric are terminated so exactly one remains.
   */
  @Test
  public void testDuplicateControllersAreTerminated() {
    TwillController first = mock(TwillController.class);
    TwillController second = mock(TwillController.class);
    when(twillRunner.lookup(TaskWorkerManagerTwillApplication.NAME))
        .thenReturn(Arrays.asList(first, second));

    new TaskWorkerManagerServiceLauncher(cConf, new Configuration(), twillRunner).run();

    // The first controller found is adopted; every other one is surplus.
    verify(first, never()).terminate();
    verify(second).terminate();
    verify(twillRunner, never()).prepare(any(TwillApplication.class));
  }

  /**
   * The manager's cConf drops the internal cert, which isn't mounted into the manager.
   */
  @Test
  public void testLaunchConfiguresCConfForManager() throws Exception {
    cConf.set(Constants.Security.SSL.INTERNAL_CERT_PATH, "/path/to/cert");
    TwillPreparer preparer = mockPreparer(TwillPreparer.class);
    TwillController controller = mock(TwillController.class);
    when(preparer.start(anyLong(), any(TimeUnit.class))).thenReturn(controller);
    ArgumentCaptor<TwillApplication> appCaptor = ArgumentCaptor.forClass(TwillApplication.class);
    when(twillRunner.prepare(appCaptor.capture())).thenReturn(preparer);

    new TaskWorkerManagerServiceLauncher(cConf, new Configuration(), twillRunner).run();

    URI cConfFileUri = appCaptor.getValue().configure().getRunnables().values().stream()
        .flatMap(runnable -> runnable.getLocalFiles().stream())
        .filter(localFile -> "cConf.xml".equals(localFile.getName()))
        .map(LocalFile::getURI)
        .findFirst()
        .orElseThrow(() -> new AssertionError("The manager is launched without cConf.xml"));
    CConfiguration launchedCConf = CConfiguration.create(new File(cConfFileUri));

    Assert.assertNull(launchedCConf.get(Constants.Security.SSL.INTERNAL_CERT_PATH));
  }

  /**
   * The manager runs trusted routing code and mounts the master secret disk for internal token
   * signing (remote log shipping) and front-door {@code TASK_DISPATCH} token validation.
   */
  @Test
  public void testLaunchMountsMasterSecretDisk() {
    cConf.set(Constants.Twill.Security.MASTER_SECRET_DISK_NAME, "cdap-security");
    cConf.set(Constants.Twill.Security.MASTER_SECRET_DISK_PATH, "/etc/cdap/security");
    SecureTwillPreparer preparer = mockPreparer(SecureTwillPreparer.class);
    TwillController controller = mock(TwillController.class);
    when(preparer.start(anyLong(), any(TimeUnit.class))).thenReturn(controller);
    when(twillRunner.prepare(any(TwillApplication.class))).thenReturn(preparer);

    new TaskWorkerManagerServiceLauncher(cConf, new Configuration(), twillRunner).run();

    ArgumentCaptor<SecretDisk> secretDiskCaptor = ArgumentCaptor.forClass(SecretDisk.class);
    InOrder inOrder = Mockito.inOrder(preparer);
    inOrder.verify(preparer).withSecretDisk(
        eq(TaskWorkerManagerTwillRunnable.class.getSimpleName()), secretDiskCaptor.capture());
    inOrder.verify(preparer).start(anyLong(), any(TimeUnit.class));
    Assert.assertEquals("cdap-security", secretDiskCaptor.getValue().getName());
    Assert.assertEquals("/etc/cdap/security", secretDiskCaptor.getValue().getPath());
  }

  /**
   * When internal authentication is enabled on a {@link SecureTwillPreparer}, missing master
   * secret disk configuration must fail closed instead of launching a manager without keys.
   */
  @Test
  public void testFailsClosedWhenSecretDiskMissingUnderInternalAuth() {
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.unset(Constants.Twill.Security.MASTER_SECRET_DISK_NAME);
    cConf.unset(Constants.Twill.Security.MASTER_SECRET_DISK_PATH);
    SecureTwillPreparer preparer = mockPreparer(SecureTwillPreparer.class);
    when(twillRunner.prepare(any(TwillApplication.class))).thenReturn(preparer);

    new TaskWorkerManagerServiceLauncher(cConf, new Configuration(), twillRunner).run();

    verify(preparer, Mockito.never()).start(anyLong(), any(TimeUnit.class));
  }

  /**
   * A failed launch retries every tick, so it must not leave a run directory behind each time.
   */
  @Test
  public void testStartFailureCleansUpRunDirectory() throws Exception {
    TwillPreparer preparer = mockPreparer(TwillPreparer.class);
    when(preparer.start(anyLong(), any(TimeUnit.class)))
        .thenThrow(new IllegalStateException("simulated launch failure"));
    when(twillRunner.prepare(any(TwillApplication.class))).thenReturn(preparer);

    TaskWorkerManagerServiceLauncher launcher =
        new TaskWorkerManagerServiceLauncher(cConf, new Configuration(), twillRunner);
    launcher.run();

    verify(preparer).start(anyLong(), any(TimeUnit.class));
    File tmpDir = new File(cConf.get(Constants.CFG_LOCAL_DATA_DIR),
        cConf.get(Constants.AppFabric.TEMP_DIR));
    Assert.assertTrue("The launcher should have created its temp dir", tmpDir.isDirectory());
    Assert.assertArrayEquals(new String[0], tmpDir.list());
  }

  /**
   * Returns the map passed to {@link TwillPreparer#withConfiguration(Map)}, checking that it was
   * passed once and before the start.
   */
  @SuppressWarnings("unchecked")
  private Map<String, String> captureConfiguration(TwillPreparer preparer) {
    ArgumentCaptor<Map<String, String>> captor = ArgumentCaptor.forClass(Map.class);
    InOrder inOrder = Mockito.inOrder(preparer);
    inOrder.verify(preparer).withConfiguration(captor.capture());
    inOrder.verify(preparer).start(anyLong(), any(TimeUnit.class));
    return captor.getValue();
  }

  /**
   * Launches the manager and returns the probe configuration passed to the Twill preparer.
   */
  @SuppressWarnings("unchecked")
  private Map<String, String> launchAndCaptureProbeConfig() {
    ExtendedTwillPreparer preparer = mockPreparer(ExtendedTwillPreparer.class);
    TwillController controller = mock(TwillController.class);
    when(preparer.start(anyLong(), any(TimeUnit.class))).thenReturn(controller);
    when(twillRunner.prepare(any(TwillApplication.class))).thenReturn(preparer);

    new TaskWorkerManagerServiceLauncher(cConf, new Configuration(), twillRunner).run();

    ArgumentCaptor<Map<String, String>> probeConf = ArgumentCaptor.forClass(Map.class);
    verify(preparer).addProbes(
        eq(TaskWorkerManagerTwillRunnable.class.getSimpleName()), probeConf.capture());
    return probeConf.getValue();
  }

  /**
   * Returns a preparer mock whose fluent setters return the mock itself.
   */
  private <T extends TwillPreparer> T mockPreparer(Class<T> preparerClass) {
    return mock(preparerClass, withSettings().defaultAnswer(Answers.RETURNS_SELF));
  }
}
