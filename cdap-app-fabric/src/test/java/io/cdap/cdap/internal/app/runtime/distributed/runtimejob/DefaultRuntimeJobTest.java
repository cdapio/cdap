/*
 * Copyright © 2020 Cask Data, Inc.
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

package io.cdap.cdap.internal.app.runtime.distributed.runtimejob;

import com.google.common.util.concurrent.AbstractIdleService;
import com.google.common.util.concurrent.AbstractService;
import com.google.common.util.concurrent.Service;
import com.google.inject.Guice;
import com.google.inject.Injector;
import io.cdap.cdap.app.runtime.Arguments;
import io.cdap.cdap.app.runtime.ProgramController;
import io.cdap.cdap.app.runtime.ProgramRunnerFactory;
import io.cdap.cdap.app.runtime.ProgramStateWriter;
import io.cdap.cdap.common.app.RunIds;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.common.twill.NoopTwillRunnerService;
import io.cdap.cdap.internal.app.deploy.ConfiguratorFactory;
import io.cdap.cdap.internal.app.runtime.BasicArguments;
import io.cdap.cdap.internal.app.runtime.SimpleProgramOptions;
import io.cdap.cdap.internal.app.runtime.SystemArguments;
import io.cdap.cdap.internal.app.runtime.monitor.ProgramRunCompletionDetails;
import io.cdap.cdap.logging.appender.LogAppenderInitializer;
import io.cdap.cdap.proto.ProgramRunStatus;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramId;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.runtime.spi.provisioner.Cluster;
import io.cdap.cdap.runtime.spi.provisioner.ClusterStatus;
import io.cdap.cdap.runtime.spi.provisioner.Node;
import io.cdap.cdap.runtime.spi.runtimejob.LaunchMode;
import io.cdap.cdap.runtime.spi.runtimejob.ProgramRunFailureException;
import io.cdap.cdap.runtime.spi.runtimejob.RuntimeJobEnvironment;
import java.io.IOException;
import java.util.Collections;
import java.util.LinkedList;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.twill.api.TwillRunner;
import org.apache.twill.filesystem.LocalLocationFactory;
import org.apache.twill.filesystem.LocationFactory;
import org.junit.Assert;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Mockito;

/**
 * Unit test for {@link DefaultRuntimeJob}.
 */
public class DefaultRuntimeJobTest {

  @ClassRule
  public static final TemporaryFolder TEMP_FOLDER = new TemporaryFolder();

  @Test
  public void testClusterModeInjector() throws Exception {
    testInjector(LaunchMode.CLUSTER);
  }

  @Test
  public void testClientModeInjector() throws Exception {
    testInjector(LaunchMode.CLIENT);
  }

  @Test
  public void testVerifySuccessfulProgramCompletion() {
    DefaultRuntimeJob runtimeJob = new DefaultRuntimeJob();
    runtimeJob.verifySuccessfulProgramCompletion(
        new ProgramId("ns1", "app-id", ProgramType.WORKFLOW, "program"),
        () -> new ProgramRunCompletionDetails(1234, ProgramRunStatus.COMPLETED),
        Service.State.TERMINATED, null);
  }

  @Test(expected = ProgramRunFailureException.class)
  public void testVerifyKilledProgramCompletion() {
    DefaultRuntimeJob runtimeJob = new DefaultRuntimeJob();
    runtimeJob.verifySuccessfulProgramCompletion(
        new ProgramId("ns1", "app-id", ProgramType.WORKFLOW, "program"),
        () -> new ProgramRunCompletionDetails(1234, ProgramRunStatus.KILLED),
        Service.State.TERMINATED, null);
  }

  @Test
  public void testVerifyNullProgramCompletion() {
    DefaultRuntimeJob runtimeJob = new DefaultRuntimeJob();
    runtimeJob.verifySuccessfulProgramCompletion(
        new ProgramId("ns1", "app-id", ProgramType.WORKFLOW, "program"),
        () -> null,
        Service.State.TERMINATED, null);
  }

  @Test(expected = ProgramRunFailureException.class)
  public void testVerifyFailedProgramCompletion() {
    DefaultRuntimeJob runtimeJob = new DefaultRuntimeJob();
    runtimeJob.verifySuccessfulProgramCompletion(
        new ProgramId("ns1", "app-id", ProgramType.WORKFLOW, "program"),
        () -> new ProgramRunCompletionDetails(1234, ProgramRunStatus.FAILED),
        Service.State.TERMINATED, null);
  }

  @Test
  public void testVerifyCompletedProgramFailsWhenRuntimeClientServiceFailed() {
    DefaultRuntimeJob runtimeJob = new DefaultRuntimeJob();
    Throwable cause = new IOException("runtime token refused");
    ProgramRunFailureException thrown = Assert.assertThrows(
        ProgramRunFailureException.class,
        () -> runtimeJob.verifySuccessfulProgramCompletion(
            new ProgramId("ns1", "app-id", ProgramType.WORKFLOW, "program"),
            () -> new ProgramRunCompletionDetails(1234, ProgramRunStatus.COMPLETED),
            Service.State.FAILED, cause));
    Assert.assertTrue("Unexpected message: " + thrown.getMessage(),
        thrown.getMessage().contains("runtime client service failed"));
    Assert.assertSame(cause, thrown.getCause());
  }

  @Test
  public void testVerifyNullCompletionFailsWhenRuntimeClientServiceFailed() {
    DefaultRuntimeJob runtimeJob = new DefaultRuntimeJob();
    Throwable cause = new IOException("runtime token refused");
    ProgramRunFailureException thrown = Assert.assertThrows(
        ProgramRunFailureException.class,
        () -> runtimeJob.verifySuccessfulProgramCompletion(
            new ProgramId("ns1", "app-id", ProgramType.WORKFLOW, "program"),
            () -> null,
            Service.State.FAILED, cause));
    Assert.assertTrue("Unexpected message: " + thrown.getMessage(),
        thrown.getMessage().contains("runtime client service failed"));
    Assert.assertSame(cause, thrown.getCause());
  }

  @Test
  public void testVerifyFailedCompletionPreservesRuntimeClientServiceCause() {
    DefaultRuntimeJob runtimeJob = new DefaultRuntimeJob();
    Throwable cause = new IOException("runtime token refused");
    ProgramRunFailureException thrown = Assert.assertThrows(
        ProgramRunFailureException.class,
        () -> runtimeJob.verifySuccessfulProgramCompletion(
            new ProgramId("ns1", "app-id", ProgramType.WORKFLOW, "program"),
            () -> new ProgramRunCompletionDetails(1234, ProgramRunStatus.FAILED),
            Service.State.FAILED, cause));
    Assert.assertTrue("Unexpected message: " + thrown.getMessage(),
        thrown.getMessage().contains("unsuccessful status FAILED"));
    Assert.assertSame(cause, thrown.getCause());
  }

  @Test
  public void testVerifyCoreServicesRunningFailsWhenServiceAlreadyFailed() {
    DefaultRuntimeJob runtimeJob = new DefaultRuntimeJob();
    Service failedService = createFailedService();
    ProgramRunFailureException thrown = Assert.assertThrows(
        ProgramRunFailureException.class,
        () -> runtimeJob.verifyCoreServicesRunning(
            new ProgramId("ns1", "app-id", ProgramType.WORKFLOW, "program"),
            new LinkedList<>(Collections.singletonList(failedService))));
    Assert.assertTrue("Unexpected message: " + thrown.getMessage(),
        thrown.getMessage().contains("failed before program launch"));
  }

  @Test
  public void testMonitorServicesHealthKillsControllerWhenServiceAlreadyFailed() {
    DefaultRuntimeJob runtimeJob = new DefaultRuntimeJob();
    ProgramRunId runId = NamespaceId.DEFAULT.app("app").workflow("wf").run(RunIds.generate());
    Service failedService = createFailedService();

    ProgramController controller = Mockito.mock(ProgramController.class);
    ProgramStateWriter stateWriter = Mockito.mock(ProgramStateWriter.class);
    CompletableFuture<ProgramController.State> completion = new CompletableFuture<>();

    runtimeJob.monitorServicesHealth(
        runId, new LinkedList<>(Collections.singletonList(failedService)),
        stateWriter, completion, controller);

    Mockito.verify(controller).kill();
  }

  @Test
  public void testMonitorServicesHealthFallbackHandlesNullFailureCause() {
    DefaultRuntimeJob runtimeJob = new DefaultRuntimeJob();
    ProgramRunId runId = NamespaceId.DEFAULT.app("app").workflow("wf").run(RunIds.generate());
    Service failedService = createFailedService();

    ProgramController controller = Mockito.mock(ProgramController.class);
    Mockito.doThrow(new RuntimeException("kill failed")).when(controller).kill();
    ProgramStateWriter stateWriter = Mockito.mock(ProgramStateWriter.class);
    CompletableFuture<ProgramController.State> completion = new CompletableFuture<>();

    runtimeJob.monitorServicesHealth(
        runId, new LinkedList<>(Collections.singletonList(failedService)),
        stateWriter, completion, controller);

    Mockito.verify(stateWriter).error(Mockito.eq(runId), Mockito.any(IllegalStateException.class));
    Assert.assertTrue(completion.isCompletedExceptionally());
  }

  @Test
  public void testMonitorServicesHealthHandlesAsyncFailure() throws Exception {
    final DefaultRuntimeJob runtimeJob = new DefaultRuntimeJob();
    final ProgramRunId runId = NamespaceId.DEFAULT.app("app").workflow("wf")
        .run(RunIds.generate());

    // (a) Async failure when controller.kill() throws -> fallback records error and fails future.
    ControllableService fallbackService = new ControllableService();
    Services.startAndWait(fallbackService);
    Assert.assertEquals(Service.State.RUNNING, fallbackService.state());

    ProgramController failingController = Mockito.mock(ProgramController.class);
    Mockito.doThrow(new RuntimeException("kill failed")).when(failingController).kill();
    ProgramStateWriter fallbackStateWriter = Mockito.mock(ProgramStateWriter.class);
    CompletableFuture<ProgramController.State> fallbackCompletion = new CompletableFuture<>();

    runtimeJob.monitorServicesHealth(
        runId, new LinkedList<>(Collections.singletonList(fallbackService)),
        fallbackStateWriter, fallbackCompletion, failingController);

    RuntimeException cause = new RuntimeException("async core failure");
    Thread failThread1 = new Thread(() -> fallbackService.fail(cause), "async-fail-fallback");
    failThread1.start();
    ExecutionException thrown = Assert.assertThrows(
        ExecutionException.class, () -> fallbackCompletion.get(5, TimeUnit.SECONDS));
    failThread1.join(5000L);
    Assert.assertSame(cause, thrown.getCause());
    Mockito.verify(failingController, Mockito.times(1)).kill();
    Mockito.verify(fallbackStateWriter, Mockito.times(1)).error(runId, cause);

    // (b) Async failure when controller.kill() succeeds -> kills once, never calls error().
    ControllableService normalService = new ControllableService();
    Services.startAndWait(normalService);
    Assert.assertEquals(Service.State.RUNNING, normalService.state());

    CountDownLatch killCalled = new CountDownLatch(1);
    ProgramController okController = Mockito.mock(ProgramController.class);
    Mockito.doAnswer(inv -> {
      killCalled.countDown();
      return null;
    }).when(okController).kill();
    ProgramStateWriter okStateWriter = Mockito.mock(ProgramStateWriter.class);
    CompletableFuture<ProgramController.State> okCompletion = new CompletableFuture<>();

    runtimeJob.monitorServicesHealth(
        runId, new LinkedList<>(Collections.singletonList(normalService)),
        okStateWriter, okCompletion, okController);

    Thread failThread2 = new Thread(
        () -> normalService.fail(new RuntimeException("async core failure 2")), "async-fail-ok");
    failThread2.start();
    Assert.assertTrue(killCalled.await(5, TimeUnit.SECONDS));
    failThread2.join(5000L);
    Mockito.verify(okController, Mockito.times(1)).kill();
    Mockito.verify(okStateWriter, Mockito.never()).error(Mockito.any(), Mockito.any());
    Assert.assertFalse(okCompletion.isDone());
  }

  private static final class ControllableService extends AbstractService {

    @Override
    protected void doStart() {
      notifyStarted();
    }

    @Override
    protected void doStop() {
      notifyStopped();
    }

    void fail(Throwable cause) {
      notifyFailed(cause);
    }
  }

  private static Service createFailedService() {
    Service failedService = new AbstractIdleService() {
      @Override
      protected void startUp() {
        throw new RuntimeException("core service failed");
      }

      @Override
      protected void shutDown() {
      }
    };
    Assert.assertThrows(RuntimeException.class, () -> Services.startAndWait(failedService));
    Assert.assertEquals(Service.State.FAILED, failedService.state());
    return failedService;
  }

  private void testInjector(LaunchMode launchMode) throws IOException {
    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, TEMP_FOLDER.newFolder().toString());

    LocationFactory locationFactory = new LocalLocationFactory(
      TEMP_FOLDER.newFile());

    DefaultRuntimeJob defaultRuntimeJob = new DefaultRuntimeJob();
    Arguments systemArgs = new BasicArguments(
      Collections.singletonMap(SystemArguments.PROFILE_NAME, "test"));
    Node node = new Node("test", Node.Type.MASTER, "127.0.0.1",
                         System.currentTimeMillis(), Collections.emptyMap());
    Cluster cluster = new Cluster("test", ClusterStatus.RUNNING,
                                  Collections.singleton(node), Collections.emptyMap());
    ProgramRunId programRunId = NamespaceId.DEFAULT.app("app")
      .workflow("workflow").run(RunIds.generate());
    SimpleProgramOptions programOpts = new SimpleProgramOptions(
      programRunId.getParent(), systemArgs, new BasicArguments());

    Injector injector = Guice.createInjector(
      defaultRuntimeJob.createModules(new RuntimeJobEnvironment() {

        @Override
        public LocationFactory getLocationFactory() {
          return locationFactory;
        }

        @Override
        public TwillRunner getTwillRunner() {
          return new NoopTwillRunnerService();
        }

        @Override
        public Map<String, String> getProperties() {
          return Collections.emptyMap();
        }

        @Override
        public LaunchMode getLaunchMode() {
          return launchMode;
        }
      }, cConf, programRunId, programOpts));

    injector.getInstance(LogAppenderInitializer.class);
    defaultRuntimeJob.createCoreServices(injector, systemArgs, cluster);
    injector.getInstance(ConfiguratorFactory.class);
    ProgramRunnerFactory programRunnerFactory = injector.getInstance(
      ProgramRunnerFactory.class);
    programRunnerFactory.create(ProgramType.WORKFLOW);
  }
}
