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

package io.cdap.cdap.etl.spark.streaming;

import com.google.common.base.Throwables;
import io.cdap.cdap.api.data.DatasetContext;
import io.cdap.cdap.api.exception.WrappedStageException;
import io.cdap.cdap.api.macro.MacroEvaluator;
import io.cdap.cdap.api.metrics.Metrics;
import io.cdap.cdap.api.plugin.PluginContext;
import io.cdap.cdap.api.spark.JavaSparkExecutionContext;
import io.cdap.cdap.etl.api.AlertPublisher;
import io.cdap.cdap.etl.api.ErrorTransform;
import io.cdap.cdap.etl.api.SplitterTransform;
import io.cdap.cdap.etl.api.Transform;
import io.cdap.cdap.etl.api.batch.BatchConfigurable;
import io.cdap.cdap.etl.api.batch.BatchSink;
import io.cdap.cdap.etl.api.batch.BatchSourceContext;
import io.cdap.cdap.etl.api.batch.SparkSink;
import io.cdap.cdap.etl.api.lineage.field.FieldOperation;
import io.cdap.cdap.etl.api.streaming.StreamingSource;
import io.cdap.cdap.etl.batch.PipelinePluginInstantiator;
import io.cdap.cdap.etl.common.AbstractStageContext;
import io.cdap.cdap.etl.common.Constants;
import io.cdap.cdap.etl.common.PhaseSpec;
import io.cdap.cdap.etl.common.PipelinePhase;
import io.cdap.cdap.etl.common.PipelineRuntime;
import io.cdap.cdap.etl.common.submit.ContextProvider;
import io.cdap.cdap.etl.common.submit.Finisher;
import io.cdap.cdap.etl.common.submit.SubmitterPlugin;
import io.cdap.cdap.etl.proto.v2.spec.StageSpec;
import io.cdap.cdap.etl.spark.AbstractSparkPreparer;
import io.cdap.cdap.etl.spark.SparkSubmitterContext;
import io.cdap.cdap.etl.spark.batch.BasicSparkPluginContext;
import io.cdap.cdap.etl.spark.batch.SparkBatchSinkContext;
import java.io.IOException;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.tephra.TransactionFailureException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Preparer for spark streaming pipeline
 */
public class SparkStreamingPreparer extends AbstractSparkPreparer {
  private static final Logger LOG = LoggerFactory.getLogger(SparkStreamingPreparer.class);

  private final JavaSparkExecutionContext context;
  private final StagingArguments stagingArguments;
  private final Set<String> failedStages = new LinkedHashSet<>();

  public SparkStreamingPreparer(PluginContext pluginContext, Metrics metrics, MacroEvaluator macroEvaluator,
                                PipelineRuntime pipelineRuntime, StagingArguments stagingArguments,
                                JavaSparkExecutionContext context) {
    super(pluginContext, metrics, macroEvaluator, pipelineRuntime, context.getAdmin(), context);
    this.stagingArguments = stagingArguments;
    this.context = context;
  }

  @Override
  public List<Finisher> prepare(PhaseSpec phaseSpec)
      throws TransactionFailureException, InstantiationException, IOException {
    failedStages.clear();
    return super.prepare(phaseSpec);
  }

  /**
   * Returns the names of stages (non-transform failures and transforms throwing
   * {@link AbstractStageContext#METADATA_OPERATION_NOT_SUPPORTED}) that failed during
   * the most recent {@link #prepare(PhaseSpec)} call.
   */
  public Set<String> getFailedStages() {
    return Collections.unmodifiableSet(failedStages);
  }

  @Override
  protected void prepareStage(PipelinePluginInstantiator pluginInstantiator, PipelinePhase phase,
                              StageSpec stageSpec, List<Finisher> finishers)
      throws TransactionFailureException, InstantiationException, IOException {
    stagingArguments.beginStage();
    try {
      super.prepareStage(pluginInstantiator, phase, stageSpec, finishers);
      if (!isSinkStage(phase, stageSpec)) {
        stagingArguments.commitStage(stageSpec.getName());
      }
    } catch (Exception e) {
      if (isTransformStage(stageSpec.getPluginType()) && !isMetadataUnsupported(e)) {
        if (!hasWrappedStageException(e)) {
          throw new WrappedStageException(e, stageSpec.getName());
        }
        throw e;
      }
      failedStages.add(stageSpec.getName());
      // Non-transform streaming stages handle preparation/retries at execution time. Transforms
      // failing solely on AbstractStageContext's unsupported metadata operation during streaming
      // startup also log a warning, whereas any other transform failure fails startup.
      LOG.warn("Failed to prepare stage '{}' of type '{}' during streaming pipeline startup; continuing startup.",
               stageSpec.getName(), stageSpec.getPluginType(), e);
    } finally {
      stagingArguments.clearStage();
    }
  }

  private static boolean hasWrappedStageException(Throwable e) {
    for (Throwable cause : Throwables.getCausalChain(e)) {
      if (cause instanceof WrappedStageException) {
        return true;
      }
    }
    return false;
  }

  private static boolean isMetadataUnsupported(Throwable e) {
    for (Throwable cause : Throwables.getCausalChain(e)) {
      if (cause instanceof UnsupportedOperationException
        && AbstractStageContext.METADATA_OPERATION_NOT_SUPPORTED.equals(cause.getMessage())) {
        return true;
      }
    }
    return false;
  }

  private boolean isTransformStage(String pluginType) {
    return Transform.PLUGIN_TYPE.equals(pluginType)
      || ErrorTransform.PLUGIN_TYPE.equals(pluginType)
      || SplitterTransform.PLUGIN_TYPE.equals(pluginType);
  }

  private boolean isSinkStage(PipelinePhase phase, StageSpec stageSpec) {
    String pluginType = stageSpec.getPluginType();
    return BatchSink.PLUGIN_TYPE.equals(pluginType)
      || SparkSink.PLUGIN_TYPE.equals(pluginType)
      || AlertPublisher.PLUGIN_TYPE.equals(pluginType)
      || (Constants.Connector.PLUGIN_TYPE.equals(pluginType) && phase.getSinks().contains(stageSpec.getName()));
  }

  public Set<String> getUncombinableSinks() {
    return sinkFactory.getUncombinableSinks();
  }

  @Nullable
  @Override
  protected SubmitterPlugin createSource(BatchConfigurable<BatchSourceContext> batchSource, StageSpec stageSpec) {
    return null;
  }

  @Override
  protected SubmitterPlugin createStreamingSource(PipelinePluginInstantiator pluginInstantiator,
                                                  StageSpec stageSpec) throws InstantiationException {
    String stageName = stageSpec.getName();
    StreamingSource<?> streamingSource = pluginInstantiator.newPluginInstance(stageName, macroEvaluator);
    ContextProvider<DefaultStreamingSourceContext> contextProvider =
      dsContext -> new DefaultStreamingSourceContext(pipelineRuntime, stageSpec, dsContext, context);
    return new SubmitterPlugin<>(stageName, context, streamingSource, contextProvider,
                                 ctx -> stageOperations.put(stageName, ctx.getFieldOperations()));
  }

  @Override
  protected SparkBatchSinkContext getSparkBatchSinkContext(DatasetContext dsContext, StageSpec stageSpec) {
    return new SparkBatchSinkContext(sinkFactory, context, dsContext, pipelineRuntime, stageSpec);
  }

  @Override
  protected BasicSparkPluginContext getSparkPluginContext(DatasetContext dsContext, StageSpec stageSpec) {
    return new BasicSparkPluginContext(null, pipelineRuntime, stageSpec, dsContext, context.getAdmin());
  }

  @Override
  protected SparkSubmitterContext getSparkSubmitterContext(DatasetContext dsContext, StageSpec stageSpec) {
    return new SparkSubmitterContext(context, pipelineRuntime, dsContext, stageSpec);
  }

  public Map<String, List<FieldOperation>> getFieldOperations() {
    return stageOperations;
  }
}
