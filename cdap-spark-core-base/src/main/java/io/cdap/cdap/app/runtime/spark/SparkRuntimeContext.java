/*
 * Copyright © 2016-2019 Cask Data, Inc.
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

package io.cdap.cdap.app.runtime.spark;

import com.google.common.base.MoreObjects;
import com.google.common.base.Preconditions;
import com.google.common.collect.Maps;
import io.cdap.cdap.api.metadata.MetadataReader;
import io.cdap.cdap.api.metrics.Metrics;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.api.security.store.SecureStore;
import io.cdap.cdap.api.security.store.SecureStoreManager;
import io.cdap.cdap.api.spark.SparkSpecification;
import io.cdap.cdap.app.program.Program;
import io.cdap.cdap.app.runtime.ProgramOptions;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.http.CommonNettyHttpServiceFactory;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.io.Closeables;
import io.cdap.cdap.common.lang.WeakReferenceDelegatorClassLoader;
import io.cdap.cdap.common.namespace.NamespaceQueryAdmin;
import io.cdap.cdap.data2.dataset2.DatasetFramework;
import io.cdap.cdap.data2.metadata.writer.FieldLineageWriter;
import io.cdap.cdap.data2.metadata.writer.MetadataPublisher;
import io.cdap.cdap.internal.app.runtime.AbstractContext;
import io.cdap.cdap.internal.app.runtime.AppStateStoreProvider;
import io.cdap.cdap.internal.app.runtime.artifact.PluginFinder;
import io.cdap.cdap.internal.app.runtime.plugin.PluginInstantiator;
import io.cdap.cdap.internal.app.runtime.workflow.WorkflowProgramInfo;
import io.cdap.cdap.messaging.spi.MessagingService;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import org.apache.hadoop.conf.Configuration;
import org.apache.spark.TaskContext;
import org.apache.tephra.TransactionSystemClient;
import org.apache.twill.api.ServiceAnnouncer;
import org.apache.twill.filesystem.LocationFactory;

import java.io.Closeable;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

/**
 * Context to be used at Spark runtime to provide common functionality that are needed at both the driver and
 * the executors.
 */
public final class SparkRuntimeContext extends AbstractContext implements Metrics {

  private final CConfiguration cConf;
  private final Configuration hConf;
  private final String hostname;
  private final TransactionSystemClient txClient;
  private final DatasetFramework datasetFramework;
  private final WorkflowProgramInfo workflowProgramInfo;
  private final AccessEnforcer accessEnforcer;
  private final AuthenticationContext authenticationContext;
  private final ServiceAnnouncer serviceAnnouncer;
  private final PluginFinder pluginFinder;
  private final LocationFactory locationFactory;
  private final Closeable closeable;
  private final CommonNettyHttpServiceFactory commonNettyHttpServiceFactory;

  // This is needed to maintain a strong reference while the Spark program is running,
  // since outside of this class, the spark classloader is wrapped with a WeakReferenceDelegatorClassLoader
  @SuppressWarnings("unused")
  private SparkClassLoader sparkClassLoader;
  private volatile Long terminationTime;

  SparkRuntimeContext(Configuration hConf, Program program, ProgramOptions programOptions,
                      CConfiguration cConf, String hostname, TransactionSystemClient txClient,
                      DatasetFramework datasetFramework,
                      MetricsCollectionService metricsCollectionService,
                      @Nullable WorkflowProgramInfo workflowProgramInfo,
                      @Nullable PluginInstantiator pluginInstantiator,
                      SecureStore secureStore,
                      SecureStoreManager secureStoreManager,
                      AccessEnforcer accessEnforcer,
                      AuthenticationContext authenticationContext,
                      MessagingService messagingService, ServiceAnnouncer serviceAnnouncer,
                      PluginFinder pluginFinder, LocationFactory locationFactory,
                      MetadataReader metadataReader, MetadataPublisher metadataPublisher,
                      NamespaceQueryAdmin namespaceQueryAdmin, FieldLineageWriter fieldLineageWriter,
                      RemoteClientFactory remoteClientFactory, Closeable closeable,
                      AppStateStoreProvider appStateStoreProvider,
                      CommonNettyHttpServiceFactory commonNettyHttpServiceFactory) {
    super(program, programOptions, cConf, getSparkSpecification(program).getDatasets(), datasetFramework, txClient,
          true, metricsCollectionService, createMetricsTags(workflowProgramInfo),
          secureStore, secureStoreManager, messagingService, pluginInstantiator, metadataReader, metadataPublisher,
          namespaceQueryAdmin, fieldLineageWriter, remoteClientFactory, appStateStoreProvider);
    this.cConf = cConf;
    this.hConf = hConf;
    this.hostname = hostname;
    this.txClient = txClient;
    this.datasetFramework = datasetFramework;
    this.workflowProgramInfo = workflowProgramInfo;
    this.accessEnforcer = accessEnforcer;
    this.authenticationContext = authenticationContext;
    this.serviceAnnouncer = serviceAnnouncer;
    this.pluginFinder = pluginFinder;
    this.locationFactory = locationFactory;
    this.closeable = closeable;
    this.commonNettyHttpServiceFactory = commonNettyHttpServiceFactory;
  }

  private static final List<String> TARGET_METRIC_SUFFIXES = Arrays.asList(
      Constants.Metrics.RECORDS_IN_SUFFIX,
      Constants.Metrics.RECORDS_OUT_SUFFIX,
      Constants.Metrics.RECORDS_ERROR_SUFFIX,
      Constants.Metrics.RECORDS_ALERT_SUFFIX
  );

  private final ThreadLocal<Map<String, Long>> bufferedCounts = ThreadLocal.withInitial(HashMap::new);
  private final ThreadLocal<Boolean> listenerRegistered = ThreadLocal.withInitial(() -> false);
  private final ThreadLocal<Boolean> taskFailed = ThreadLocal.withInitial(() -> false);

  @Override
  public void close() {
    super.close();
    Closeables.closeQuietly(closeable);
  }

  private Metrics getTaskMetrics() {
    TaskContext tc = TaskContext.get();
    // TaskContext is null when running on the driver, on non-task helper/daemon threads
    // on executors, or outside active task processing. Fall back to base metrics without task tags.
    if (tc == null) {
      return getMetrics();
    }
    Map<String, String> taskTags = new HashMap<>();
    taskTags.put(Constants.Metrics.Tag.SPARK_PARTITION, String.valueOf(tc.partitionId()));
    taskTags.put(Constants.Metrics.Tag.SPARK_ATTEMPT, String.valueOf(tc.attemptNumber()));
    return getMetrics().child(taskTags);
  }

  @Override
  public void count(String metricName, int delta) {
    getMetrics().count(metricName, delta);
    bufferMetric(metricName, delta, false);
  }

  @Override
  public void countLong(String metricName, long delta) {
    getMetrics().countLong(metricName, delta);
    bufferMetric(metricName, delta, false);
  }

  @Override
  public void gauge(String metricName, long value) {
    getMetrics().gauge(metricName, value);
    bufferMetric(metricName, value, true);
  }

  private void bufferMetric(String metricName, long value, boolean isGauge) {
    TaskContext tc = TaskContext.get();
    // Only buffer metrics within active Spark task execution on executors.
    // When running on the driver or non-task threads, TaskContext is null, so buffering is skipped
    // to prevent ThreadLocal memory leaks and because retry/partition lifecycle does not apply.
    if (tc == null) {
      return;
    }

    boolean isTarget = TARGET_METRIC_SUFFIXES.stream().anyMatch(metricName::endsWith);
    if (!isTarget) {
      return;
    }

    registerCompletionListenerIfNeeded(tc);
    bufferedCounts.get().merge(metricName, value, (existing, val) -> isGauge ? val : existing + val);
  }

  private void registerCompletionListenerIfNeeded(TaskContext tc) {
    if (listenerRegistered.get()) {
      return;
    }
    tc.addTaskFailureListener((context, error) -> {
      taskFailed.set(true);
    });
    tc.addTaskCompletionListener(context -> {
      try {
        if (!taskFailed.get() && !context.isInterrupted()) {
          flushBufferedMetrics();
        }
      } finally {
        clearBufferedMetrics();
      }
    });
    listenerRegistered.set(true);
  }

  private void flushBufferedMetrics() {
    Map<String, Long> buffer = bufferedCounts.get();
    if (buffer.isEmpty()) {
      return;
    }
    Metrics taskMetrics = getTaskMetrics();
    buffer.forEach((key, value) -> taskMetrics.countLong(key + Constants.Metrics.RAW_SUFFIX, value));
  }

  private void clearBufferedMetrics() {
    bufferedCounts.remove();
    listenerRegistered.remove();
    taskFailed.remove();
  }

  @Override
  public Metrics child(Map<String, String> tags) {
    return getTaskMetrics().child(tags);
  }

  @Override
  public Map<String, String> getTags() {
    return getTaskMetrics().getTags();
  }

  /**
   * Returns the {@link SparkSpecification} of the spark program of this context.
   */
  public SparkSpecification getSparkSpecification() {
    return getSparkSpecification(getProgram());
  }

  /**
   * Returns the hostname of the current container.
   */
  public String getHostname() {
    return hostname;
  }

  /**
   * Sets the timestamp for termination. The value must be {@code >= 0}.
   *
   * @param timestamp timestamp in milliseconds
   */
  public void setTerminationTime(long timestamp) {
    if (timestamp < 0) {
      throw new IllegalArgumentException("Graceful termination timeout must be >= 0");
    }
    this.terminationTime = timestamp;
  }

  /**
   * Gets the graceful termination time.
   *
   * @return the timeout in milliseconds
   * @throws IllegalStateException if the timeout was not set by the {@link #setGracefulTerminationTimeout(long)}
   * before calling this method
   */
  public long getTerminationTime() {
    Long timestamp = terminationTime;
    if (timestamp == null) {
      throw new IllegalStateException("Termination time is not available");
    }
    return timestamp;
  }

  private static SparkSpecification getSparkSpecification(Program program) {
    SparkSpecification spec = program.getApplicationSpecification().getSpark().get(program.getName());
    // Spec shouldn't be null, otherwise the spark program won't even get started
    Preconditions.checkState(spec != null, "SparkSpecification not found for %s", program.getId());
    return spec;
  }

  /**
   * Returns the {@link WorkflowProgramInfo} if the spark program is running inside a workflow.
   */
  @Nullable
  public WorkflowProgramInfo getWorkflowInfo() {
    return workflowProgramInfo;
  }

  /**
   * Returns the {@link TransactionSystemClient} for this execution.
   */
  public TransactionSystemClient getTransactionSystemClient() {
    return txClient;
  }

  /**
   * Returns the CDAP {@link CConfiguration} used for the execution.
   */
  public CConfiguration getCConfiguration() {
    return cConf;
  }

  /**
   * Returns the {@link Configuration} used for the execution.
   */
  public Configuration getConfiguration() {
    return hConf;
  }

  /**
   * Returns the {@link DatasetFramework} used for this execution.
   */
  public DatasetFramework getDatasetFramework() {
    return datasetFramework;
  }

  /**
   * Returns the {@link AccessEnforcer} that can be used for this program.
   */
  public AccessEnforcer getAccessEnforcer() {
    return accessEnforcer;
  }

  /**
   * Returns the {@link AuthenticationContext} that can be used for this program.
   */
  public AuthenticationContext getAuthenticationContext() {
    return authenticationContext;
  }

  /**
   * Returns the {@link ServiceAnnouncer} for announcing discoverables.
   */
  public ServiceAnnouncer getServiceAnnouncer() {
    return serviceAnnouncer;
  }

  /**
   * Returns the {@link PluginFinder} for locating plugins.
   */
  public PluginFinder getPluginFinder() {
    return pluginFinder;
  }

  /**
   * Returns the {@link LocationFactory} for the runtime environement.
   */
  public LocationFactory getLocationFactory() {
    return locationFactory;
  }

  /**
   * Returns the {@link CommonNettyHttpServiceFactory} for creating HTTP services in this Spark
   * runtime.
   *
   * @return HTTP service factory
   */
  public CommonNettyHttpServiceFactory getCommonNettyHttpServiceFactory() {
    return commonNettyHttpServiceFactory;
  }

  @Override
  public String toString() {
    return MoreObjects.toStringHelper(SparkRuntimeContext.class)
      .add("id", getProgram().getId())
      .add("runId", getRunId())
      .toString();
  }

  @Override
  protected ClassLoader createProgramInvocationClassLoader() {
    sparkClassLoader = new SparkClassLoader(this);
    ClassLoader classLoader = new WeakReferenceDelegatorClassLoader(sparkClassLoader);
    hConf.setClassLoader(classLoader);
    return classLoader;
  }

  /**
   * Creates metrics tags to be used for the Spark execution.
   */
  private static Map<String, String> createMetricsTags(@Nullable WorkflowProgramInfo workflowProgramInfo) {
    Map<String, String> tags = Maps.newHashMap();

    // todo: use proper spark instance id. For now we have to emit smth for test framework's waitFor metric to work
    tags.put(Constants.Metrics.Tag.INSTANCE_ID, "0");

    if (workflowProgramInfo != null) {
      workflowProgramInfo.updateMetricsTags(tags);
    }
    return tags;
  }
}
