/*
 * Copyright © 2016 Cask Data, Inc.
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

package io.cdap.cdap.etl.spark.streaming.function;

import io.cdap.cdap.api.TxRunnable;
import io.cdap.cdap.api.data.DatasetContext;
import io.cdap.cdap.api.macro.MacroEvaluator;
import io.cdap.cdap.api.plugin.PluginContext;
import io.cdap.cdap.api.spark.JavaSparkExecutionContext;
import io.cdap.cdap.etl.api.StageSubmitterContext;
import io.cdap.cdap.etl.api.SubmitterLifecycle;
import io.cdap.cdap.etl.api.batch.BatchSink;
import io.cdap.cdap.etl.api.batch.BatchSinkContext;
import io.cdap.cdap.etl.api.lineage.AccessType;
import io.cdap.cdap.etl.common.BasicArguments;
import io.cdap.cdap.etl.common.DefaultMacroEvaluator;
import io.cdap.cdap.etl.common.ExternalDatasets;
import io.cdap.cdap.etl.common.PhaseSpec;
import io.cdap.cdap.etl.common.PipelineRuntime;
import io.cdap.cdap.etl.common.RecordInfo;
import io.cdap.cdap.etl.common.StageStatisticsCollector;
import io.cdap.cdap.etl.proto.v2.spec.StageSpec;
import io.cdap.cdap.etl.spark.SparkPipelineRuntime;
import io.cdap.cdap.etl.spark.SparkSubmitterContext;
import io.cdap.cdap.etl.spark.batch.SparkBatchSinkContext;
import io.cdap.cdap.etl.spark.batch.SparkBatchSinkFactory;
import io.cdap.cdap.etl.spark.function.MultiSinkFunction;
import io.cdap.cdap.etl.spark.streaming.StreamingPreparedArguments;
import io.cdap.cdap.etl.spark.streaming.StreamingRetrySettings;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.streaming.Time;
import org.apache.tephra.TransactionFailureException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Function used to write a batch of data to a batch sink for use with a JavaDStream.
 * note: not using foreachRDD(VoidFunction2) method, because spark 1.3 doesn't have VoidFunction2.
 */
public class StreamingMultiSinkFunction extends AbstractStreamingSinkFunction<JavaRDD<RecordInfo<Object>>> {
  private static final Logger LOG = LoggerFactory.getLogger(StreamingMultiSinkFunction.class);
  private final JavaSparkExecutionContext sec;
  private final PhaseSpec phaseSpec;
  private final Set<String> group;
  private final Set<String> sinkNames;
  private final Map<String, StageStatisticsCollector> collectors;

  public StreamingMultiSinkFunction(JavaSparkExecutionContext sec, PhaseSpec phaseSpec,
      Set<String> group, Set<String> sinkNames, Map<String, StageStatisticsCollector> collectors,
      StreamingRetrySettings retrySettings) {
    this(sec, phaseSpec, group, sinkNames, collectors, retrySettings, () -> null);
  }

  public StreamingMultiSinkFunction(JavaSparkExecutionContext sec, PhaseSpec phaseSpec,
      Set<String> group, Set<String> sinkNames, Map<String, StageStatisticsCollector> collectors,
      StreamingRetrySettings retrySettings, SerializableCallable batchRetryFunction) {
    super(retrySettings, batchRetryFunction);
    this.sec = sec;
    this.phaseSpec = phaseSpec;
    this.group = group;
    this.sinkNames = sinkNames;
    this.collectors = collectors;
  }

  @Override
  public void retryableCall(JavaRDD<RecordInfo<Object>> data, Time batchTime) throws Exception {
    long logicalStartTime = batchTime.milliseconds();
    SparkBatchSinkFactory sinkFactory = new SparkBatchSinkFactory();
    PipelineRuntime sharedDriverRuntime = new SparkPipelineRuntime(sec, logicalStartTime, null);

    Map<String, SubmitterLifecycle<?>> stagePlugins = createStagePlugins(logicalStartTime);

    // Call prepareRun() on stages in topological order so arguments set via getArguments().set()
    // are visible to downstream stages.
    List<String> traversalOrder = new ArrayList(group.size());
    for (String stageName : phaseSpec.getPhase().getDag().getTopologicalOrder()) {
      if (group.contains(stageName)) {
        traversalOrder.add(stageName);
      }
    }
    Map<String, BasicArguments> executorArgsByStage =
      prepareBatchStages(sharedDriverRuntime, sinkFactory, stagePlugins, traversalOrder);
    if (executorArgsByStage == null) {
      return;
    }

    // run the actual transforms and sinks in this group
    boolean ranSuccessfully = true;
    try {
      MultiSinkFunction multiSinkFunction =
        new MultiSinkFunction(sec, phaseSpec, group, collectors, executorArgsByStage);
      Set<String> outputNames = sinkFactory.writeCombinedRDD(data.flatMapToPair(multiSinkFunction),
                                                             sec, sinkNames);
      sec.execute(new TxRunnable() {
        @Override
        public void run(DatasetContext context) throws Exception {
          for (String outputName : outputNames) {
            ExternalDatasets.registerLineage(sec.getAdmin(), outputName, AccessType.WRITE,
                                             null, () -> context.getDataset(outputName));
          }
        }
      });
    } catch (Exception e) {
      ranSuccessfully = false;
      // Throw if there is an exception so the driver can retry
      // Without this the failures are logged and ignored and processing continues for the next batch
      // This can result in data loss
      throw e;
    } finally {
      // run onRunFinish() for each sink
      for (String stageName : traversalOrder) {
        SubmitterLifecycle<?> plugin = stagePlugins.get(stageName);
        StageSpec stageSpec = phaseSpec.getPhase().getStage(stageName);
        try {
          onRunFinish(sharedDriverRuntime, sinkFactory, stageSpec, plugin, ranSuccessfully);
        } catch (Exception e) {
          LOG.warn("Unable to execute onRunFinish for sink {}", stageName, e);
        }
      }
    }
  }

  /**
   * Runs {@code prepareRun()} for each stage against {@code sharedDriverRuntime} so downstream stages
   * can read upstream arguments, while returning isolated executor arguments for each stage.
   * Each stage's executor arguments layer that stage's startup {@code prepareRun()} arguments and
   * its current micro-batch {@code set()} writes on top of the pipeline's runtime arguments.
   */
  @Nullable
  Map<String, BasicArguments> prepareBatchStages(PipelineRuntime sharedDriverRuntime,
                                                 SparkBatchSinkFactory sinkFactory,
                                                 Map<String, SubmitterLifecycle<?>> stagePlugins,
                                                 List<String> traversalOrder) {
    Map<String, BasicArguments> executorArgsByStage = new HashMap<>(group.size());
    for (String stageName : traversalOrder) {
      SubmitterLifecycle<?> plugin = stagePlugins.get(stageName);
      StageSpec stageSpec = phaseSpec.getPhase().getStage(stageName);
      // Capture set() via a fresh BasicArguments per stage so even same-value rewrites are recorded.
      BasicArguments stagePrepareArgs = new BasicArguments(sharedDriverRuntime.getArguments().asMap());
      try {
        prepareRun(sharedDriverRuntime.withArguments(stagePrepareArgs), sinkFactory, stageSpec, plugin);
      } catch (Exception e) {
        LOG.error("Error preparing sink {} for the batch for time {}.", stageName,
                  sharedDriverRuntime.getLogicalStartTime(), e);
        return null;
      }
      Map<String, String> writtenByStage = stagePrepareArgs.getAddedArguments();
      writtenByStage.forEach(sharedDriverRuntime.getArguments()::set);

      BasicArguments executorArgs =
        new BasicArguments(StreamingPreparedArguments.mergeWithRuntimeArgs(sec, stageName));
      writtenByStage.forEach(executorArgs::set);
      executorArgsByStage.put(stageName, executorArgs);
    }
    return executorArgsByStage;
  }

  @Override
  protected Set<String> getSinkNames() {
    return sinkNames;
  }

  private Map<String, SubmitterLifecycle<?>> createStagePlugins(long logicalStartTime)
      throws InstantiationException {
    PluginContext pluginContext = sec.getPluginContext();
    Map<String, SubmitterLifecycle<?>> stagePlugins = new HashMap<>();
    for (String stageName : group) {
      MacroEvaluator evaluator = new DefaultMacroEvaluator(
        new BasicArguments(StreamingPreparedArguments.mergeWithRuntimeArgs(sec, stageName)),
        logicalStartTime,
        sec.getSecureStore(),
        sec.getServiceDiscoverer(),
        sec.getNamespace());
      SubmitterLifecycle<?> plugin = pluginContext.newPluginInstance(stageName, evaluator);
      stagePlugins.put(stageName, plugin);
    }
    return stagePlugins;
  }

  private void prepareRun(PipelineRuntime pipelineRuntime, SparkBatchSinkFactory sinkFactory, StageSpec stageSpec,
                          SubmitterLifecycle<?> plugin) throws TransactionFailureException {
    sec.execute(new TxRunnable() {
      @Override
      public void run(DatasetContext datasetContext) throws Exception {
        if (stageSpec.getPluginType().equals(BatchSink.PLUGIN_TYPE)) {
          SparkBatchSinkContext context =
            new SparkBatchSinkContext(sinkFactory, sec, datasetContext, pipelineRuntime, stageSpec);
          ((SubmitterLifecycle<BatchSinkContext>) plugin).prepareRun(context);
          return;
        }

        SparkSubmitterContext context = new SparkSubmitterContext(sec, pipelineRuntime, datasetContext, stageSpec);
        ((SubmitterLifecycle<StageSubmitterContext>) plugin).prepareRun(context);
      }
    });
  }

  private void onRunFinish(PipelineRuntime pipelineRuntime, SparkBatchSinkFactory sinkFactory, StageSpec stageSpec,
                           SubmitterLifecycle<?> plugin,
                           boolean succeeded) throws TransactionFailureException {
    sec.execute(new TxRunnable() {
      @Override
      public void run(DatasetContext datasetContext) throws Exception {
        if (stageSpec.getPluginType().equals(BatchSink.PLUGIN_TYPE)) {
          SparkBatchSinkContext sinkContext =
            new SparkBatchSinkContext(sinkFactory, sec, datasetContext, pipelineRuntime, stageSpec);
          ((SubmitterLifecycle<BatchSinkContext>) plugin).onRunFinish(succeeded, sinkContext);
          return;
        }

        SparkSubmitterContext context = new SparkSubmitterContext(sec, pipelineRuntime, datasetContext, stageSpec);
        ((SubmitterLifecycle<StageSubmitterContext>) plugin).onRunFinish(succeeded, context);
      }
    });
  }
}
