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

package io.cdap.cdap.etl.spark.streaming;

import com.google.gson.Gson;
import io.cdap.cdap.api.TxRunnable;
import io.cdap.cdap.api.app.ApplicationSpecification;
import io.cdap.cdap.api.artifact.ArtifactId;
import io.cdap.cdap.api.artifact.ArtifactScope;
import io.cdap.cdap.api.artifact.ArtifactVersion;
import io.cdap.cdap.api.plugin.PluginContext;
import io.cdap.cdap.api.plugin.PluginProperties;
import io.cdap.cdap.api.spark.JavaSparkExecutionContext;
import io.cdap.cdap.api.spark.SparkExecutionContext;
import io.cdap.cdap.app.runtime.spark.DefaultJavaSparkExecutionContext;
import io.cdap.cdap.common.app.RunIds;
import io.cdap.cdap.etl.api.Arguments;
import io.cdap.cdap.etl.api.Emitter;
import io.cdap.cdap.etl.api.ErrorRecord;
import io.cdap.cdap.etl.api.ErrorTransform;
import io.cdap.cdap.etl.api.MultiOutputEmitter;
import io.cdap.cdap.etl.api.SplitterTransform;
import io.cdap.cdap.etl.api.StageSubmitterContext;
import io.cdap.cdap.etl.api.Transform;
import io.cdap.cdap.etl.api.batch.BatchSink;
import io.cdap.cdap.etl.api.batch.BatchSinkContext;
import io.cdap.cdap.etl.api.streaming.StreamingContext;
import io.cdap.cdap.etl.api.streaming.StreamingSource;
import io.cdap.cdap.etl.api.streaming.StreamingSourceContext;
import io.cdap.cdap.etl.common.BasicArguments;
import io.cdap.cdap.etl.common.DefaultMacroEvaluator;
import io.cdap.cdap.etl.common.NoopMetrics;
import io.cdap.cdap.etl.common.NoopStageStatisticsCollector;
import io.cdap.cdap.etl.common.PhaseSpec;
import io.cdap.cdap.etl.common.PipelinePhase;
import io.cdap.cdap.etl.common.PipelineRuntime;
import io.cdap.cdap.etl.proto.v2.spec.PluginSpec;
import io.cdap.cdap.etl.proto.v2.spec.StageSpec;
import io.cdap.cdap.etl.spark.SparkPipelineRuntime;
import io.cdap.cdap.etl.spark.function.MultiSinkFunction;
import io.cdap.cdap.etl.spark.function.PluginFunctionContext;
import io.cdap.cdap.internal.app.DefaultApplicationSpecification;
import java.io.Serializable;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.commons.lang3.SerializationUtils;
import org.apache.spark.streaming.api.java.JavaDStream;
import org.apache.tephra.TransactionFailureException;
import org.apache.twill.api.RunId;
import org.junit.Assert;
import org.junit.Test;
import scala.Option;

/**
 * Unit tests for {@link StreamingPreparedArguments}, {@link PluginFunctionContext},
 * {@link DynamicDriverContext}, and {@link MultiSinkFunction} argument propagation.
 */
public class StreamingPreparedArgumentsTest {

  private static final String DIRECTIVE_CONFIG_KEY = "wrangler.directive.config";
  private static final Gson GSON = new Gson();
  private static final ArtifactId TEST_ARTIFACT_ID =
    new ArtifactId("test-artifact", new ArtifactVersion("1.0.0"), ArtifactScope.USER);
  private static final ApplicationSpecification TEST_APP_SPEC = new DefaultApplicationSpecification(
    "testPipeline", null, "", null, TEST_ARTIFACT_ID,
    Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(),
    Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(),
    Collections.emptyMap());

  @Test
  public void testMergePrecedenceAndCleanup() {
    RunId runId = RunIds.generate();
    Map<String, String> userArgs = new HashMap<>();
    userArgs.put(DIRECTIVE_CONFIG_KEY, "spoofed-by-user");
    userArgs.put("user.arg", "user-val");
    JavaSparkExecutionContext sec = createTestSec(runId, userArgs);

    try {
      // Without driver-prepared args, raw user args are returned unchanged.
      Map<String, String> beforePut = StreamingPreparedArguments.mergeWithRuntimeArgs(sec);
      Assert.assertEquals("spoofed-by-user", beforePut.get(DIRECTIVE_CONFIG_KEY));
      Assert.assertEquals("user-val", beforePut.get("user.arg"));

      // Driver-prepared args overwrite spoofed user args while keeping unrelated user args.
      Map<String, String> prepared = new HashMap<>();
      prepared.put(DIRECTIVE_CONFIG_KEY, "trusted-driver-config");
      prepared.put("driver.only", "driver-val");
      StreamingPreparedArguments.put(runId, prepared);

      Map<String, String> merged = StreamingPreparedArguments.mergeWithRuntimeArgs(sec);
      Assert.assertEquals("trusted-driver-config", merged.get(DIRECTIVE_CONFIG_KEY));
      Assert.assertEquals("driver-val", merged.get("driver.only"));
      Assert.assertEquals("user-val", merged.get("user.arg"));
    } finally {
      StreamingPreparedArguments.remove(runId);
    }

    // After remove, only raw user args remain.
    Map<String, String> afterRemove = StreamingPreparedArguments.mergeWithRuntimeArgs(sec);
    Assert.assertEquals("spoofed-by-user", afterRemove.get(DIRECTIVE_CONFIG_KEY));
    Assert.assertNull(afterRemove.get("driver.only"));
  }

  @Test
  public void testNullRunIdSafety() {
    Map<String, String> userArgs = Collections.singletonMap("k", "v");
    JavaSparkExecutionContext sec = createTestSec(null, userArgs);

    StreamingPreparedArguments.put(null, Collections.singletonMap("k", "override"));
    Map<String, String> merged = StreamingPreparedArguments.mergeWithRuntimeArgs(sec);
    Assert.assertEquals("v", merged.get("k"));
    StreamingPreparedArguments.remove(null);
  }

  @Test
  public void testPluginFunctionContextHonorsStreamingArgumentsParam() {
    RunId runId = RunIds.generate();
    JavaSparkExecutionContext sec = createTestSec(runId, Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "spoofed"));
    StageSpec stageSpec = createStageSpec("wrangler");

    Map<String, String> preparedArgs = new HashMap<>();
    preparedArgs.put(DIRECTIVE_CONFIG_KEY, "trusted-per-batch-config");
    preparedArgs.put("batch.key", "batch-val");

    PluginFunctionContext ctx = new PluginFunctionContext(stageSpec, sec, preparedArgs, 12345L,
                                                          new NoopStageStatisticsCollector());
    Arguments actual = ctx.createBatchRuntimeContext().getArguments();
    Assert.assertEquals("trusted-per-batch-config", actual.get(DIRECTIVE_CONFIG_KEY));
    Assert.assertEquals("batch-val", actual.get("batch.key"));
  }

  @Test
  public void testPluginFunctionContextMergesPreparedArgsOnThreeArgConstructor() {
    RunId runId = RunIds.generate();
    Map<String, String> userArgs = new HashMap<>();
    userArgs.put(DIRECTIVE_CONFIG_KEY, "spoofed-by-user");
    userArgs.put("user.arg", "keep-me");
    JavaSparkExecutionContext sec = createTestSec(runId, userArgs);
    StageSpec stageSpec = createStageSpec("wrangler");

    PluginFunctionContext beforePut = new PluginFunctionContext(stageSpec, sec, new NoopStageStatisticsCollector());
    Assert.assertEquals("spoofed-by-user",
                        beforePut.createBatchRuntimeContext().getArguments().get(DIRECTIVE_CONFIG_KEY));

    try {
      StreamingPreparedArguments.put(runId, Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "trusted-rdd-config"));
      PluginFunctionContext afterPut = new PluginFunctionContext(stageSpec, sec, new NoopStageStatisticsCollector());
      Arguments merged = afterPut.createBatchRuntimeContext().getArguments();
      Assert.assertEquals("trusted-rdd-config", merged.get(DIRECTIVE_CONFIG_KEY));
      Assert.assertEquals("keep-me", merged.get("user.arg"));
    } finally {
      StreamingPreparedArguments.remove(runId);
    }
  }

  @Test
  public void testDynamicDriverContextCheckpointRestorePicksUpFreshPreparedArgs() {
    RunId runId = RunIds.generate();
    Map<String, String> userArgs = Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "spoofed-by-user");
    JavaSparkExecutionContext sec = createTestSec(runId, userArgs);
    StageSpec stageSpec = createStageSpec("wrangler");

    try {
      // Simulate initial run with old config serialized into a Spark checkpoint.
      StreamingPreparedArguments.put(runId, Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "initial-config"));
      DynamicDriverContext original = new DynamicDriverContext(stageSpec, sec, new NoopStageStatisticsCollector());
      Assert.assertEquals("initial-config",
                          original.getPluginFunctionContext().createBatchRuntimeContext().getArguments()
                            .get(DIRECTIVE_CONFIG_KEY));

      byte[] checkpointBytes = SerializationUtils.serialize(original);

      // Simulate restart after upgrade: driver populates fresh prepared args before getOrCreate deserializes.
      StreamingPreparedArguments.put(runId, Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "refreshed-after-restart"));

      DynamicDriverContext restored = SerializationUtils.deserialize(checkpointBytes);
      Assert.assertEquals("refreshed-after-restart",
                          restored.getPluginFunctionContext().createBatchRuntimeContext().getArguments()
                            .get(DIRECTIVE_CONFIG_KEY));
    } finally {
      StreamingPreparedArguments.remove(runId);
    }
  }

  @Test
  public void testMultiSinkFunctionUsesPreparedArguments() throws Exception {
    RunId runId = RunIds.generate();
    JavaSparkExecutionContext sec = createTestSec(runId, Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "spoofed"));
    StageSpec stageSpec = createStageSpec("wrangler");
    PipelinePhase phase = PipelinePhase.builder(Collections.singleton(Transform.PLUGIN_TYPE))
      .addStage(stageSpec)
      .build();
    PhaseSpec phaseSpec = new PhaseSpec("phase", phase, Collections.emptyMap(), false, false);

    // Without prepared args, SparkPipelineRuntime(sec, batchTime) keeps raw user arguments unchanged.
    SparkPipelineRuntime baselineRuntime = new SparkPipelineRuntime(sec, 999L);
    Assert.assertEquals("spoofed", baselineRuntime.getArguments().get(DIRECTIVE_CONFIG_KEY));

    // MultiSinkFunction preserves the supplied BasicArguments.
    BasicArguments perBatchArgs =
      new BasicArguments(Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "per-batch-config"));
    MultiSinkFunction fnWithArgs = new MultiSinkFunction(sec, phaseSpec, Collections.singleton("wrangler"),
                                                         Collections.emptyMap(), perBatchArgs);
    Assert.assertEquals("per-batch-config",
                        extractPipelineRuntime(fnWithArgs).getArguments().get(DIRECTIVE_CONFIG_KEY));

    // Merged RunId arguments passed by callers (such as RDDCollection) overlay user args,
    // and SparkPipelineRuntime(sec, batchTime) picks up those merged arguments automatically.
    try {
      StreamingPreparedArguments.put(runId, Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "driver-overlay-config"));
      BasicArguments mergedArgs = new BasicArguments(StreamingPreparedArguments.mergeWithRuntimeArgs(sec));
      MultiSinkFunction fnMerged = new MultiSinkFunction(sec, phaseSpec, Collections.singleton("wrangler"),
                                                         Collections.emptyMap(), mergedArgs);
      Assert.assertEquals("driver-overlay-config",
                          extractPipelineRuntime(fnMerged).getArguments().get(DIRECTIVE_CONFIG_KEY));

      SparkPipelineRuntime runtime = new SparkPipelineRuntime(sec, 999L);
      Assert.assertEquals("driver-overlay-config", runtime.getArguments().get(DIRECTIVE_CONFIG_KEY));
      Assert.assertEquals(999L, runtime.getLogicalStartTime());
    } finally {
      StreamingPreparedArguments.remove(runId);
    }
  }

  @Test
  public void testStreamingPreparerContinuesPastNonTransformFailuresAndPreparesTransform() throws Exception {
    RunId runId = RunIds.generate();
    JavaSparkExecutionContext sec = createTestSec(runId, Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "spoofed"));

    StageSpec sourceSpec = createStageSpec("source", StreamingSource.PLUGIN_TYPE);
    StageSpec transformSpec = createStageSpec("wrangler", Transform.PLUGIN_TYPE);
    StageSpec sinkSpec = createStageSpec("sink", BatchSink.PLUGIN_TYPE);

    Set<String> types = new HashSet<>(Arrays.asList(
      StreamingSource.PLUGIN_TYPE, Transform.PLUGIN_TYPE, BatchSink.PLUGIN_TYPE));
    PipelinePhase phase = PipelinePhase.builder(types)
      .addStage(sourceSpec)
      .addStage(transformSpec)
      .addStage(sinkSpec)
      .addConnection("source", "wrangler")
      .addConnection("wrangler", "sink")
      .build();

    Map<String, Object> plugins = new HashMap<>();
    plugins.put("source", new StreamingSource<Object>() {
      @Override
      public void prepareRun(StreamingSourceContext context) {
        throw new IllegalStateException("Transient source startup failure");
      }

      @Override
      public JavaDStream<Object> getStream(StreamingContext context) {
        return null;
      }
    });
    plugins.put("wrangler", new Transform<Object, Object>() {
      @Override
      public void prepareRun(StageSubmitterContext context) {
        context.getArguments().set(DIRECTIVE_CONFIG_KEY, "trusted-from-driver");
      }

      @Override
      public void transform(Object input, Emitter<Object> emitter) {
      }
    });
    plugins.put("sink", new BatchSink<Object, Object, Object>() {
      @Override
      public void prepareRun(BatchSinkContext context) {
        throw new IllegalStateException("Transient sink startup failure");
      }
    });

    PipelineRuntime pipelineRuntime = new SparkPipelineRuntime(sec);
    SparkStreamingPreparer preparer = createPreparer(plugins, pipelineRuntime, sec);
    PhaseSpec phaseSpec = new PhaseSpec("streaming-phase", phase, Collections.emptyMap(), false, false);

    // Non-transform failures must not abort startup or skip downstream Transform prepareRun().
    preparer.prepare(phaseSpec);
    Assert.assertEquals("trusted-from-driver",
                        pipelineRuntime.getArguments().getAddedArguments().get(DIRECTIVE_CONFIG_KEY));
  }

  @Test
  public void testStreamingPreparerFailsClosedOnTransformFailure() throws Exception {
    assertTransformStartupFailsClosed(Transform.PLUGIN_TYPE, new Transform<Object, Object>() {
      @Override
      public void prepareRun(StageSubmitterContext context) {
        throw new IllegalStateException("Transform prepareRun failure");
      }

      @Override
      public void transform(Object input, Emitter<Object> emitter) {
      }
    });

    assertTransformStartupFailsClosed(SplitterTransform.PLUGIN_TYPE, new SplitterTransform<Object, Object>() {
      @Override
      public void prepareRun(StageSubmitterContext context) {
        throw new IllegalStateException("SplitterTransform prepareRun failure");
      }

      @Override
      public void transform(Object input, MultiOutputEmitter<Object> emitter) {
      }
    });

    assertTransformStartupFailsClosed(ErrorTransform.PLUGIN_TYPE, new ErrorTransform<Object, Object>() {
      @Override
      public void prepareRun(StageSubmitterContext context) {
        throw new IllegalStateException("ErrorTransform prepareRun failure");
      }

      @Override
      public void transform(ErrorRecord<Object> input, Emitter<Object> emitter) {
      }
    });
  }

  private static void assertTransformStartupFailsClosed(String pluginType, Object plugin) throws Exception {
    RunId runId = RunIds.generate();
    JavaSparkExecutionContext sec = createTestSec(runId, Collections.emptyMap());
    StageSpec sourceSpec = createStageSpec("source", StreamingSource.PLUGIN_TYPE);
    StageSpec stageSpec = createStageSpec("failing-stage", pluginType);
    Set<String> types = new HashSet<>(Arrays.asList(StreamingSource.PLUGIN_TYPE, pluginType));
    PipelinePhase phase = PipelinePhase.builder(types)
      .addStage(sourceSpec)
      .addStage(stageSpec)
      .addConnection("source", "failing-stage")
      .build();
    PhaseSpec phaseSpec = new PhaseSpec("fail-phase", phase, Collections.emptyMap(), false, false);

    Map<String, Object> plugins = new HashMap<>();
    plugins.put("source", new StreamingSource<Object>() {
      @Override
      public JavaDStream<Object> getStream(StreamingContext context) {
        return null;
      }
    });
    plugins.put("failing-stage", plugin);

    PipelineRuntime pipelineRuntime = new SparkPipelineRuntime(sec);
    SparkStreamingPreparer preparer = createPreparer(plugins, pipelineRuntime, sec);
    try {
      preparer.prepare(phaseSpec);
      Assert.fail("Expected startup prepare() to fail closed for plugin type " + pluginType);
    } catch (TransactionFailureException expected) {
      Assert.assertNotNull(expected.getCause());
    }
  }

  private static SparkStreamingPreparer createPreparer(Map<String, Object> plugins,
                                                       PipelineRuntime pipelineRuntime,
                                                       JavaSparkExecutionContext sec) {
    PluginContext pluginContext = (PluginContext) Proxy.newProxyInstance(
      PluginContext.class.getClassLoader(),
      new Class<?>[]{PluginContext.class},
      (proxy, method, args) -> {
        if ("newPluginInstance".equals(method.getName())) {
          return plugins.get(args[0]);
        }
        if ("getPluginProperties".equals(method.getName())) {
          return PluginProperties.builder().build();
        }
        return null;
      });
    DefaultMacroEvaluator evaluator = new DefaultMacroEvaluator(pipelineRuntime.getArguments(), 1000L, null, null,
                                                                "default");
    return new SparkStreamingPreparer(pluginContext, NoopMetrics.INSTANCE, evaluator, pipelineRuntime, sec);
  }

  private static PipelineRuntime extractPipelineRuntime(MultiSinkFunction fn) throws Exception {
    Field field = MultiSinkFunction.class.getDeclaredField("pipelineRuntime");
    field.setAccessible(true);
    return (PipelineRuntime) field.get(fn);
  }

  private static StageSpec createStageSpec(String stageName) {
    return createStageSpec(stageName, Transform.PLUGIN_TYPE);
  }

  private static StageSpec createStageSpec(String stageName, String pluginType) {
    PluginSpec pluginSpec = new PluginSpec(pluginType, "MockPlugin", Collections.emptyMap(), TEST_ARTIFACT_ID);
    StageSpec spec = StageSpec.builder(stageName, pluginSpec).build();
    // Round-trip through Gson like SparkStreamingPipelineDriver so inputStages is a Serializable Set.
    return GSON.fromJson(GSON.toJson(spec), StageSpec.class);
  }

  private static JavaSparkExecutionContext createTestSec(@Nullable RunId runId, Map<String, String> runtimeArgs) {
    SparkExecutionContext sparkSec = (SparkExecutionContext) Proxy.newProxyInstance(
      SparkExecutionContext.class.getClassLoader(),
      new Class<?>[]{SparkExecutionContext.class},
      new SparkExecutionContextHandler(runId == null ? null : runId.getId(), new HashMap<>(runtimeArgs)));
    return new DefaultJavaSparkExecutionContext(sparkSec);
  }

  private static final class SparkExecutionContextHandler implements InvocationHandler, Serializable {
    private static final long serialVersionUID = 1L;
    @Nullable
    private final String runId;
    private final Map<String, String> runtimeArgs;

    private SparkExecutionContextHandler(@Nullable String runId, Map<String, String> runtimeArgs) {
      this.runId = runId;
      this.runtimeArgs = runtimeArgs;
    }

    @Override
    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
      switch (method.getName()) {
        case "getApplicationSpecification":
          return TEST_APP_SPEC;
        case "getRuntimeArguments":
          return runtimeArgs;
        case "getNamespace":
          return "default";
        case "getLogicalStartTime":
          return 1000L;
        case "getTerminationTime":
          return 0L;
        case "getRunId":
          return runId == null ? null : RunIds.fromString(runId);
        case "getWorkflowToken":
        case "getWorkflowInfo":
        case "getTriggeringScheduleInfo":
          return Option.empty();
        case "isFeatureEnabled":
          return false;
        case "execute":
          TxRunnable runnable = (TxRunnable) args[args.length - 1];
          try {
            runnable.run(null);
          } catch (Exception e) {
            throw new TransactionFailureException("Transaction failed", e);
          }
          return null;
        case "equals":
          return proxy == args[0];
        case "hashCode":
          return System.identityHashCode(proxy);
        case "toString":
          return "TestSparkExecutionContext(" + runId + ")";
        default:
          return null;
      }
    }
  }
}
