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

import com.google.common.util.concurrent.AbstractScheduledService;
import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.utils.DirUtils;
import io.cdap.cdap.internal.app.runtime.ProgramOptionConstants;
import io.cdap.cdap.master.spi.twill.ExtendedTwillPreparer;
import io.cdap.cdap.proto.id.NamespaceId;
import java.io.File;
import java.io.IOException;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.conf.Configuration;
import org.apache.twill.api.ResourceSpecification;
import org.apache.twill.api.TwillController;
import org.apache.twill.api.TwillPreparer;
import org.apache.twill.api.TwillRunner;
import org.apache.twill.common.Threads;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Launches the single task worker manager that fronts the task worker pool. Singleton so
 * that only one reconciliation loop can launch it.
 */
@Singleton
public class TaskWorkerManagerServiceLauncher extends AbstractScheduledService {

  private static final Logger LOG = LoggerFactory.getLogger(TaskWorkerManagerServiceLauncher.class);
  // Same key as KubeMasterEnvironment.K8S_DEPLOYMENT_STRATEGY. App Fabric doesn't depend on
  // cdap-kubernetes, and non-Kubernetes preparers ignore the option.
  private static final String K8S_DEPLOYMENT_STRATEGY = "k8s.deployment.strategy";

  private final CConfiguration cConf;
  private final Configuration hConf;
  private final TwillRunner twillRunner;

  private TwillController twillController;
  private ScheduledExecutorService executor;

  @Inject
  public TaskWorkerManagerServiceLauncher(CConfiguration cConf, Configuration hConf,
      TwillRunner twillRunner) {
    this.cConf = cConf;
    this.hConf = hConf;
    this.twillRunner = twillRunner;
  }

  @Override
  protected void startUp() throws Exception {
    LOG.info("Starting TaskWorkerManagerServiceLauncher.");
  }

  @Override
  protected void shutDown() throws Exception {
    LOG.info("Shutting down TaskWorkerManagerServiceLauncher.");
    try {
      if (twillController != null) {
        twillController.terminate().get(10, TimeUnit.SECONDS);
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      LOG.warn("Interrupted while terminating the task worker manager", e);
    } catch (Exception e) {
      LOG.warn("Failed to terminate the task worker manager", e);
    }
    if (executor != null) {
      executor.shutdownNow();
    }
    LOG.info("Shutting down TaskWorkerManagerServiceLauncher has completed.");
  }

  @Override
  protected void runOneIteration() throws Exception {
    run();
  }

  @Override
  protected Scheduler scheduler() {
    // No initial delay: App Fabric starts dispatching through the manager as soon as it's up.
    return Scheduler.newFixedRateSchedule(0,
        cConf.getInt(Constants.TaskWorkerManager.POOL_CHECK_INTERVAL), TimeUnit.SECONDS);
  }

  @Override
  protected final ScheduledExecutorService executor() {
    executor = Executors.newSingleThreadScheduledExecutor(
        Threads.createDaemonThreadFactory("task-worker-manager-service-launcher-scheduler"));
    return executor;
  }

  /**
   * Ensures exactly one manager application is running. Package-private for tests.
   */
  void run() {
    List<TwillController> controllers = new ArrayList<>();
    twillRunner.lookup(TaskWorkerManagerTwillApplication.NAME).forEach(controllers::add);

    // Prefer the controller this launcher already started: after an unclean App Fabric restart,
    // tick 0 can launch a replacement before the K8s watcher lists the old Deployment, and the
    // replacement takes ownership of the K8s Service. Keeping it prevents K8s GC from deleting the
    // Service when the duplicate is terminated.
    TwillController activeController = controllers.stream()
        .filter(c -> twillController != null && twillController.getRunId() != null
            && twillController.getRunId().equals(c.getRunId()))
        .findFirst()
        .orElse(controllers.isEmpty() ? null : controllers.get(0));
    for (TwillController controller : controllers) {
      if (controller != activeController) {
        controller.terminate();
      }
    }

    if (activeController == null) {
      try {
        Path tmpDir = new File(cConf.get(Constants.CFG_LOCAL_DATA_DIR),
            cConf.get(Constants.AppFabric.TEMP_DIR)).toPath();
        Files.createDirectories(tmpDir);

        Path runDir = Files.createTempDirectory(tmpDir, "task.worker.manager.launcher");
        try {
          // Unset the internal certificate path since the certificate is stored in cdap-security,
          // which is not mounted into the manager pod.
          CConfiguration cConfCopy = CConfiguration.copy(cConf);
          cConfCopy.unset(Constants.Security.SSL.INTERNAL_CERT_PATH);

          Path cConfPath = runDir.resolve("cConf.xml");
          try (Writer writer = Files.newBufferedWriter(cConfPath, StandardCharsets.UTF_8)) {
            cConfCopy.writeXml(writer);
          }
          Path hConfPath = runDir.resolve("hConf.xml");
          try (Writer writer = Files.newBufferedWriter(hConfPath, StandardCharsets.UTF_8)) {
            hConf.writeXml(writer);
          }

          // Always one instance, since the lease table is in memory.
          ResourceSpecification resourceSpec = ResourceSpecification.Builder.with()
              .setVirtualCores(cConf.getInt(Constants.TaskWorkerManager.CONTAINER_CORES))
              .setMemory(cConf.getInt(Constants.TaskWorkerManager.CONTAINER_MEMORY_MB),
                  ResourceSpecification.SizeUnit.MEGA)
              .setInstances(1)
              .build();

          LOG.info("Starting task worker manager");

          TwillPreparer twillPreparer = twillRunner.prepare(
              new TaskWorkerManagerTwillApplication(cConfPath.toUri(), hConfPath.toUri(), resourceSpec));

          Map<String, String> configMap = new HashMap<>();
          configMap.put(ProgramOptionConstants.RUNTIME_NAMESPACE,
              NamespaceId.SYSTEM.getNamespace());
          // Recreate deletes the old manager pod before creating the new one on a rollout.
          configMap.put(K8S_DEPLOYMENT_STRATEGY, "Recreate");
          twillPreparer.withConfiguration(Collections.unmodifiableMap(configMap));

          // Same priority class as the task workers, since every task goes through the manager.
          String priorityClass = cConf.get(Constants.TaskWorker.CONTAINER_PRIORITY_CLASS_NAME);
          if (priorityClass != null) {
            twillPreparer = twillPreparer.setSchedulerQueue(priorityClass);
          }

          // Readiness only (a liveness restart would cut in-flight tasks). Fixed probe wiring
          // lives here so cdap-default.xml only exposes the tunable timing/threshold knobs.
          if (cConf.getBoolean(Constants.TaskWorkerManager.PROBE_ENABLED)
              && twillPreparer instanceof ExtendedTwillPreparer) {
            Map<String, String> probeProps = new HashMap<>(
                cConf.getPropsWithPrefix(Constants.TaskWorkerManager.PROBE_PREFIX));
            probeProps.put("k8s.names", "readiness");
            probeProps.put("k8s.readiness.type", "httpget");
            probeProps.put("k8s.readiness.http.path", TaskWorkerManagerFrontendHandler.PING_PATH);
            probeProps.put("k8s.readiness.http.port", cConf.get(Constants.TaskWorkerManager.PORT));
            probeProps.put("k8s.readiness.http.scheme",
                cConf.getBoolean(Constants.Security.SSL.INTERNAL_ENABLED) ? "HTTPS" : "HTTP");
            twillPreparer = ((ExtendedTwillPreparer) twillPreparer).addProbes(
                TaskWorkerManagerTwillRunnable.class.getSimpleName(),
                Collections.unmodifiableMap(probeProps));
          }

          // No SecurityContext: the manager needs App Fabric's system service account to watch
          // Kubernetes endpoints.

          twillPreparer.setJVMOptions(TaskWorkerManagerTwillRunnable.class.getSimpleName(),
              cConf.get(Constants.TaskWorkerManager.CONTAINER_JVM_OPTS));

          activeController = twillPreparer.start(5, TimeUnit.MINUTES);
          activeController.onRunning(() -> deleteDir(runDir), Threads.SAME_THREAD_EXECUTOR);
          activeController.onTerminated(() -> deleteDir(runDir), Threads.SAME_THREAD_EXECUTOR);
        } catch (Exception e) {
          deleteDir(runDir);
          throw e;
        }
      } catch (Exception e) {
        LOG.warn("Failed to launch the task worker manager, retrying in {} seconds",
            cConf.getInt(Constants.TaskWorkerManager.POOL_CHECK_INTERVAL), e);
      }
    }
    this.twillController = activeController;
  }

  private void deleteDir(Path dir) {
    try {
      if (Files.isDirectory(dir)) {
        DirUtils.deleteDirectoryContents(dir.toFile());
      }
    } catch (IOException e) {
      LOG.warn("Failed to cleanup directory {}", dir, e);
    }
  }
}
