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
import io.cdap.cdap.api.exception.WrappedStageException;
import io.cdap.cdap.api.macro.InvalidMacroException;
import io.cdap.cdap.api.macro.MacroEvaluator;
import io.cdap.cdap.api.metadata.MetadataEntity;
import io.cdap.cdap.api.plugin.PluginContext;
import io.cdap.cdap.api.plugin.PluginProperties;
import io.cdap.cdap.api.preview.DataTracer;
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
import io.cdap.cdap.etl.api.TransformContext;
import io.cdap.cdap.etl.api.batch.BatchSink;
import io.cdap.cdap.etl.api.batch.BatchSinkContext;
import io.cdap.cdap.etl.api.streaming.StreamingContext;
import io.cdap.cdap.etl.api.streaming.StreamingSource;
import io.cdap.cdap.etl.api.streaming.StreamingSourceContext;
import io.cdap.cdap.etl.batch.PipelinePluginInstantiator;
import io.cdap.cdap.etl.batch.connector.SingleConnectorFactory;
import io.cdap.cdap.etl.common.BasicArguments;
import io.cdap.cdap.etl.common.DefaultEmitter;
import io.cdap.cdap.etl.common.DefaultMacroEvaluator;
import io.cdap.cdap.etl.common.NoopMetrics;
import io.cdap.cdap.etl.common.NoopStageStatisticsCollector;
import io.cdap.cdap.etl.common.PhaseSpec;
import io.cdap.cdap.etl.common.PipelinePhase;
import io.cdap.cdap.etl.common.PipelineRuntime;
import io.cdap.cdap.etl.proto.v2.spec.PluginSpec;
import io.cdap.cdap.etl.proto.v2.spec.StageSpec;
import io.cdap.cdap.etl.spark.SparkPipelineRuntime;
import io.cdap.cdap.etl.spark.SparkTransformExecutorFactory;
import io.cdap.cdap.etl.spark.function.FunctionCache;
import io.cdap.cdap.etl.spark.function.PluginFunctionContext;
import io.cdap.cdap.internal.app.DefaultApplicationSpecification;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import javax.annotation.Nullable;
import org.apache.commons.lang3.SerializationUtils;
import org.apache.spark.streaming.api.java.JavaDStream;
import org.apache.tephra.TransactionFailureException;
import org.apache.twill.api.RunId;
import org.junit.Assert;
import org.junit.Test;
import scala.Option;

/**
 * Unit tests for streaming runtime argument isolation and propagation.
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
  public void testPutOverridesMatchingUserArgWhilePreservingOthers() {
    // Assign
    RunId runId = RunIds.generate();
    Map<String, String> userArgs = new HashMap<>();
    userArgs.put(DIRECTIVE_CONFIG_KEY, "spoofed-by-user");
    userArgs.put("user.arg", "user-val");
    JavaSparkExecutionContext sec = createTestSec(runId, userArgs);
    Map<String, String> stageArgs = Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "trusted-driver-config");

    try {
      // Act
      StreamingPreparedArguments.put(runId, Collections.singletonMap("wrangler1", stageArgs));
      Map<String, String> merged = StreamingPreparedArguments.mergeWithRuntimeArgs(sec, "wrangler1");

      // Assert
      Assert.assertEquals("trusted-driver-config", merged.get(DIRECTIVE_CONFIG_KEY));
      Assert.assertEquals("user-val", merged.get("user.arg"));
    } finally {
      StreamingPreparedArguments.remove(runId);
    }
  }

  @Test
  public void testMergeIsolatesPreparedArgsByStage() {
    // Assign
    RunId runId = RunIds.generate();
    JavaSparkExecutionContext sec = createTestSec(runId, Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "spoofed"));

    try {
      StreamingPreparedArguments.put(
        runId, Collections.singletonMap("wrangler1", Collections.singletonMap("driver.only", "driver-val")));

      // Act
      Map<String, String> otherStage = StreamingPreparedArguments.mergeWithRuntimeArgs(sec, "wrangler2");

      // Assert
      Assert.assertEquals("spoofed", otherStage.get(DIRECTIVE_CONFIG_KEY));
      Assert.assertNull(otherStage.get("driver.only"));
    } finally {
      StreamingPreparedArguments.remove(runId);
    }
  }

  @Test
  public void testRemoveClearsPreparedArgs() {
    // Assign
    RunId runId = RunIds.generate();
    JavaSparkExecutionContext sec = createTestSec(runId, Collections.singletonMap("k", "user"));

    try {
      StreamingPreparedArguments.put(
        runId, Collections.singletonMap("wrangler", Collections.singletonMap("k", "override")));

      // Act
      StreamingPreparedArguments.remove(runId);
      Map<String, String> afterRemove = StreamingPreparedArguments.mergeWithRuntimeArgs(sec, "wrangler");

      // Assert
      Assert.assertEquals("user", afterRemove.get("k"));
    } finally {
      StreamingPreparedArguments.remove(runId);
    }
  }

  @Test
  public void testEmptyPutClearsPreparedArgs() {
    // Assign
    RunId runId = RunIds.generate();
    JavaSparkExecutionContext sec = createTestSec(runId, Collections.singletonMap("k", "user"));

    try {
      StreamingPreparedArguments.put(
        runId, Collections.singletonMap("wrangler", Collections.singletonMap("k", "override")));

      // Act
      StreamingPreparedArguments.put(runId, Collections.emptyMap());
      Map<String, String> afterEmptyPut = StreamingPreparedArguments.mergeWithRuntimeArgs(sec, "wrangler");

      // Assert
      Assert.assertEquals("user", afterEmptyPut.get("k"));
    } finally {
      StreamingPreparedArguments.remove(runId);
    }
  }

  @Test
  public void testNullRunIdSafety() {
    // Assign
    JavaSparkExecutionContext sec = createTestSec(null, Collections.singletonMap("k", "v"));

    // Act
    StreamingPreparedArguments.put(
      null, Collections.singletonMap("wrangler", Collections.singletonMap("k", "override")));
    Map<String, String> merged = StreamingPreparedArguments.mergeWithRuntimeArgs(sec, "wrangler");
    StreamingPreparedArguments.remove(null);

    // Assert
    Assert.assertEquals("v", merged.get("k"));
  }

  @Test
  public void testStagingArgumentsDelegatesToBaseOutsideStaging() {
    // Assign
    JavaSparkExecutionContext sec = createTestSec(RunIds.generate(), Collections.singletonMap("user.key", "user-val"));
    StagingArguments staging = new StagingArguments(sec);

    // Act
    staging.set("outside.key", "outside-val");
    staging.commitStage("ignored-outside-staging");

    // Assert
    Assert.assertEquals("outside-val", staging.get("outside.key"));
    Assert.assertEquals("user-val", staging.asMap().get("user.key"));
    Assert.assertTrue(staging.iterator().hasNext());
    Assert.assertTrue(staging.getPreparedArgumentsByStage().isEmpty());
  }

  @Test
  public void testPluginFunctionContextHonorsStreamingArgumentsParam() {
    // Assign
    JavaSparkExecutionContext sec = createTestSec(
      RunIds.generate(), Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "spoofed"));
    Map<String, String> preparedArgs = Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "trusted-per-batch-config");

    // Act
    PluginFunctionContext ctx = new PluginFunctionContext(
      createStageSpec("wrangler"), sec, preparedArgs, 12345L, new NoopStageStatisticsCollector());
    Arguments actual = ctx.createBatchRuntimeContext().getArguments();

    // Assert
    Assert.assertEquals("trusted-per-batch-config", actual.get(DIRECTIVE_CONFIG_KEY));
  }

  @Test
  public void testPluginFunctionContextMergesPreparedArgsOnThreeArgConstructor() {
    // Assign
    RunId runId = RunIds.generate();
    Map<String, String> userArgs = new HashMap<>();
    userArgs.put(DIRECTIVE_CONFIG_KEY, "spoofed-by-user");
    userArgs.put("user.arg", "keep-me");
    JavaSparkExecutionContext sec = createTestSec(runId, userArgs);

    try {
      StreamingPreparedArguments.put(
        runId, Collections.singletonMap("wrangler", Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "trusted-rdd")));

      // Act
      PluginFunctionContext ctx = new PluginFunctionContext(
        createStageSpec("wrangler"), sec, new NoopStageStatisticsCollector());
      Arguments merged = ctx.createBatchRuntimeContext().getArguments();

      // Assert
      Assert.assertEquals("trusted-rdd", merged.get(DIRECTIVE_CONFIG_KEY));
      Assert.assertEquals("keep-me", merged.get("user.arg"));
    } finally {
      StreamingPreparedArguments.remove(runId);
    }
  }

  @Test
  public void testDynamicDriverContextCheckpointRestorePicksUpFreshPreparedArgs() {
    // Assign
    RunId runId = RunIds.generate();
    JavaSparkExecutionContext sec =
      createTestSec(runId, Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "spoofed-by-user"));

    try {
      StreamingPreparedArguments.put(
        runId, Collections.singletonMap("wrangler", Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "initial-config")));
      byte[] checkpointBytes = SerializationUtils.serialize(
        new DynamicDriverContext(createStageSpec("wrangler"), sec, new NoopStageStatisticsCollector()));
      StreamingPreparedArguments.put(
        runId, Collections.singletonMap("wrangler", Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "refreshed")));

      // Act
      DynamicDriverContext restored = SerializationUtils.deserialize(checkpointBytes);
      String actual = restored.getPluginFunctionContext().createBatchRuntimeContext().getArguments()
        .get(DIRECTIVE_CONFIG_KEY);

      // Assert
      Assert.assertEquals("refreshed", actual);
    } finally {
      StreamingPreparedArguments.remove(runId);
    }
  }

  @Test
  public void testSparkPipelineRuntimeUsesPreparedArgsWithoutEnablingMetadata() {
    // Assign
    RunId runId = RunIds.generate();
    JavaSparkExecutionContext sec = createTestSec(runId, Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "spoofed"));

    try {
      StreamingPreparedArguments.put(
        runId, Collections.singletonMap("wrangler", Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "trusted-stage")));

      // Act
      SparkPipelineRuntime runtime = new SparkPipelineRuntime(sec, 999L, "wrangler");

      // Assert
      Assert.assertEquals("trusted-stage", runtime.getArguments().get(DIRECTIVE_CONFIG_KEY));
      Assert.assertEquals(999L, runtime.getLogicalStartTime());
      Assert.assertFalse(runtime.getMetadataReader().isPresent());
      Assert.assertFalse(runtime.getMetadataWriter().isPresent());
    } finally {
      StreamingPreparedArguments.remove(runId);
    }
  }

  @Test
  public void testSparkTransformExecutorFactoryAppliesStageArgumentsAndMacroEvaluator() throws Exception {
    // Assign
    final PipelinePhase phase = PipelinePhase.builder(Collections.singleton(Transform.PLUGIN_TYPE))
      .addStage(createStageSpec("wrangler"))
      .addStage(createStageSpec("other"))
      .addConnection("wrangler", "other")
      .build();
    AtomicReference<String> wranglerContextArg = new AtomicReference<>();
    AtomicReference<String> wranglerMacroArg = new AtomicReference<>();
    AtomicReference<String> otherContextArg = new AtomicReference<>();
    final AtomicReference<String> otherMacroArg = new AtomicReference<>();
    Map<String, Object> plugins = new HashMap<>();
    plugins.put("wrangler", new TestTransform(null, ctx -> wranglerContextArg.set(
      ctx.getArguments().get(DIRECTIVE_CONFIG_KEY))));
    plugins.put("other", new TestTransform(null, ctx -> otherContextArg.set(
      ctx.getArguments().get(DIRECTIVE_CONFIG_KEY))));
    Map<String, AtomicReference<String>> macroCaptures = new HashMap<>();
    macroCaptures.put("wrangler", wranglerMacroArg);
    macroCaptures.put("other", otherMacroArg);

    JavaSparkExecutionContext sec = createTestSec(RunIds.generate(), Collections.emptyMap());
    PluginContext pluginContext = createExecutorFactoryPluginContext(plugins, macroCaptures);
    PipelineRuntime baseRuntime = new PipelineRuntime(
      "default", "testPipeline", 1000L, new BasicArguments(Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "user-arg")),
      NoopMetrics.INSTANCE, pluginContext, sec.getServiceDiscoverer(), sec.getSecureStore(),
      sec, sec, pluginContext, false);
    PipelinePluginInstantiator instantiator = new PipelinePluginInstantiator(
      pluginContext, NoopMetrics.INSTANCE, new PhaseSpec("phase", phase, Collections.emptyMap(), false, false),
      new SingleConnectorFactory());
    MacroEvaluator baseEvaluator = new DefaultMacroEvaluator(
      baseRuntime.getArguments(), 1000L, null, null, "default");
    Map<String, BasicArguments> stageArgs = Collections.singletonMap(
      "wrangler", new BasicArguments(Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "stage-specific")));
    SparkTransformExecutorFactory<Object> factory = new SparkTransformExecutorFactory<>(
      instantiator, baseEvaluator, "wrangler", Collections.emptyMap(), Collections.emptyMap(),
      baseRuntime, new DefaultEmitter<>(), stageArgs);

    // Act
    factory.create(phase);

    // Assert
    Assert.assertEquals("stage-specific", wranglerContextArg.get());
    Assert.assertEquals("stage-specific", wranglerMacroArg.get());
    Assert.assertEquals("user-arg", otherContextArg.get());
    Assert.assertEquals("user-arg", otherMacroArg.get());
  }

  @Test
  public void testDefaultStreamingContextAppliesPreparedArgs() {
    // Assign
    RunId runId = RunIds.generate();
    JavaSparkExecutionContext sec = createTestSec(runId, Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "spoofed"));

    try {
      StreamingPreparedArguments.put(
        runId, Collections.singletonMap("source", Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "trusted-driver")));

      // Act
      DefaultStreamingContext context = new DefaultStreamingContext(
        createStageSpec("source", StreamingSource.PLUGIN_TYPE), sec, null, false, 1000L);

      // Assert
      Assert.assertEquals("trusted-driver", context.getArguments().get(DIRECTIVE_CONFIG_KEY));
    } finally {
      StreamingPreparedArguments.remove(runId);
    }
  }

  @Test
  public void testSparkStreamingExecutionContextAppliesPreparedArgs() {
    // Assign
    RunId runId = RunIds.generate();
    JavaSparkExecutionContext sec = createTestSec(runId, Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "spoofed"));

    try {
      StreamingPreparedArguments.put(
        runId, Collections.singletonMap("source", Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "trusted-driver")));

      // Act
      SparkStreamingExecutionContext execContext = new SparkStreamingExecutionContext(
        sec, null, 2000L, createStageSpec("source", StreamingSource.PLUGIN_TYPE));

      // Assert
      Assert.assertEquals("trusted-driver", execContext.getArguments().get(DIRECTIVE_CONFIG_KEY));
      Assert.assertEquals("trusted-driver", execContext.getRuntimeArguments().get(DIRECTIVE_CONFIG_KEY));
    } finally {
      StreamingPreparedArguments.remove(runId);
    }
  }

  @Test
  public void testFunctionCacheReusesPluginWhenBatchTimeAndArgsMatch() throws Exception {
    // Assign
    CachingPluginRecorder tracker = new CachingPluginRecorder();
    JavaSparkExecutionContext sec = createTestSec(
      RunIds.generate(), Collections.emptyMap(), tracker.createPluginContext(false));
    FunctionCache cache = FunctionCache.Factory.newInstance(true).newCache();
    Map<String, String> batchArgs = Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "batch-1-val");
    StageSpec stageSpec = createStageSpec("wrangler");

    // Act
    Transform<Object, Object> first = new PluginFunctionContext(
      stageSpec, sec, batchArgs, 1000L, new NoopStageStatisticsCollector()).createAndInitializePlugin(cache);
    Transform<Object, Object> second = new PluginFunctionContext(
      stageSpec, sec, batchArgs, 1000L, new NoopStageStatisticsCollector()).createAndInitializePlugin(cache);

    // Assert
    Assert.assertSame(first, second);
    Assert.assertEquals(1, tracker.initCount);
    Assert.assertEquals(0, tracker.destroyCount);
  }

  @Test
  public void testFunctionCacheRefreshesPluginWhenArgsChange() throws Exception {
    // Assign
    CachingPluginRecorder tracker = new CachingPluginRecorder();
    JavaSparkExecutionContext sec = createTestSec(
      RunIds.generate(), Collections.emptyMap(), tracker.createPluginContext(false));
    FunctionCache cache = FunctionCache.Factory.newInstance(true).newCache();
    StageSpec stageSpec = createStageSpec("wrangler");
    Transform<Object, Object> first = new PluginFunctionContext(
      stageSpec, sec, Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "batch-1"), 1000L,
      new NoopStageStatisticsCollector()).createAndInitializePlugin(cache);

    // Act
    Transform<Object, Object> second = new PluginFunctionContext(
      stageSpec, sec, Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "batch-2"), 1000L,
      new NoopStageStatisticsCollector()).createAndInitializePlugin(cache);

    // Assert
    Assert.assertNotSame(first, second);
    Assert.assertEquals("batch-2", tracker.lastSeenArg);
    Assert.assertEquals(1, tracker.destroyCount);
  }

  @Test
  public void testFunctionCacheRefreshesPluginWhenBatchTimeChanges() throws Exception {
    // Assign
    CachingPluginRecorder tracker = new CachingPluginRecorder();
    JavaSparkExecutionContext sec = createTestSec(
      RunIds.generate(), Collections.emptyMap(), tracker.createPluginContext(true));
    FunctionCache cache = FunctionCache.Factory.newInstance(true).newCache();
    Map<String, String> batchArgs = Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "batch-val");
    StageSpec stageSpec = createStageSpec("wrangler");
    Transform<Object, Object> first = new PluginFunctionContext(
      stageSpec, sec, batchArgs, 1000L, new NoopStageStatisticsCollector()).createAndInitializePlugin(cache);

    // Act
    Transform<Object, Object> second = new PluginFunctionContext(
      stageSpec, sec, batchArgs, 2000L, new NoopStageStatisticsCollector()).createAndInitializePlugin(cache);

    // Assert
    Assert.assertNotSame(first, second);
    Assert.assertEquals(2, tracker.initCount);
    Assert.assertEquals(1, tracker.destroyCount);
  }

  @Test
  public void testStreamingPreparerContinuesPastNonTransformFailures() throws Exception {
    // Assign
    JavaSparkExecutionContext sec =
      createTestSec(RunIds.generate(), Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "spoofed"));
    final PhaseSpec phaseSpec = createThreeStagePhaseSpec();
    AtomicBoolean transformSawFailedSourceArg = new AtomicBoolean();
    Map<String, Object> plugins = new HashMap<>();
    plugins.put("source", new StreamingSource<Object>() {
      @Override
      public void prepareRun(StreamingSourceContext context) {
        context.getArguments().set("failed.source.key", "should-be-discarded");
        throw new IllegalStateException("Transient source failure");
      }

      @Override
      public JavaDStream<Object> getStream(StreamingContext context) {
        return null;
      }
    });
    plugins.put("wrangler", new TestTransform(ctx -> {
      transformSawFailedSourceArg.set(ctx.getArguments().has("failed.source.key"));
      ctx.getArguments().set(DIRECTIVE_CONFIG_KEY, "trusted-from-driver");
    }, null));
    plugins.put("sink", new BatchSink<Object, Object, Object>() {
      @Override
      public void prepareRun(BatchSinkContext context) {
        context.getArguments().set("failed.sink.key", "should-be-discarded");
        throw new IllegalStateException("Transient sink failure");
      }
    });
    StagingArguments stagingArguments = new StagingArguments(sec);
    SparkStreamingPreparer preparer = createPreparer(
      plugins, createDriverPipelineRuntime(sec, stagingArguments), stagingArguments, sec);

    // Act
    preparer.prepare(phaseSpec);

    // Assert
    Assert.assertEquals(new HashSet<>(Arrays.asList("source", "sink")), preparer.getFailedStages());
    Assert.assertFalse(transformSawFailedSourceArg.get());
    Assert.assertEquals(Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "trusted-from-driver"),
                        stagingArguments.getPreparedArgumentsByStage().get("wrangler"));
    Assert.assertFalse(stagingArguments.getPreparedArgumentsByStage().containsKey("source"));
    Assert.assertFalse(stagingArguments.getPreparedArgumentsByStage().containsKey("sink"));
  }

  @Test
  public void testStreamingPreparerSharesUpstreamArgsAndDiscardsSinkWrites() throws Exception {
    // Assign
    JavaSparkExecutionContext sec = createTestSec(RunIds.generate(), Collections.emptyMap());
    final PhaseSpec phaseSpec = createThreeStagePhaseSpec();
    AtomicBoolean sinkSawTransformArg = new AtomicBoolean();
    Map<String, Object> plugins = new HashMap<>();
    plugins.put("source", new NoopStreamingSource());
    plugins.put("wrangler", new TestTransform(ctx -> ctx.getArguments().set(DIRECTIVE_CONFIG_KEY, "trusted-transform"),
                                              null));
    plugins.put("sink", new BatchSink<Object, Object, Object>() {
      @Override
      public void prepareRun(BatchSinkContext context) {
        sinkSawTransformArg.set(context.getArguments().has(DIRECTIVE_CONFIG_KEY));
        context.getArguments().set("__provided_schema__", "{\"type\":\"record\"}");
      }
    });
    StagingArguments stagingArguments = new StagingArguments(sec);
    PipelineRuntime pipelineRuntime = createDriverPipelineRuntime(sec, stagingArguments);
    SparkStreamingPreparer preparer = createPreparer(plugins, pipelineRuntime, stagingArguments, sec);

    // Act
    preparer.prepare(phaseSpec);

    // Assert
    Assert.assertTrue(preparer.getFailedStages().isEmpty());
    Assert.assertTrue(sinkSawTransformArg.get());
    Assert.assertEquals(Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "trusted-transform"),
                        stagingArguments.getPreparedArgumentsByStage().get("wrangler"));
    Assert.assertFalse(stagingArguments.getPreparedArgumentsByStage().containsKey("sink"));
    Assert.assertFalse(pipelineRuntime.getArguments().has("__provided_schema__"));
  }

  @Test
  public void testStreamingPreparerRecordsSameValueRewriteOnlyForWritingStages() throws Exception {
    // Assign
    JavaSparkExecutionContext sec = createTestSec(RunIds.generate(), Collections.emptyMap());
    Set<String> types = new HashSet<>(Arrays.asList(
      StreamingSource.PLUGIN_TYPE, Transform.PLUGIN_TYPE, BatchSink.PLUGIN_TYPE));
    PipelinePhase phase = PipelinePhase.builder(types)
      .addStage(createStageSpec("source", StreamingSource.PLUGIN_TYPE))
      .addStage(createStageSpec("upstream", Transform.PLUGIN_TYPE))
      .addStage(createStageSpec("wrangler", Transform.PLUGIN_TYPE))
      .addStage(createStageSpec("downstream", Transform.PLUGIN_TYPE))
      .addStage(createStageSpec("sink", BatchSink.PLUGIN_TYPE))
      .addConnection("source", "upstream")
      .addConnection("upstream", "wrangler")
      .addConnection("wrangler", "downstream")
      .addConnection("downstream", "sink")
      .build();
    final PhaseSpec phaseSpec = new PhaseSpec("shared-phase", phase, Collections.emptyMap(), false, false);
    AtomicReference<String> wranglerSawUpstreamArg = new AtomicReference<>();
    AtomicReference<String> downstreamSawWranglerArg = new AtomicReference<>();
    Map<String, Object> plugins = new HashMap<>();
    plugins.put("source", new NoopStreamingSource());
    plugins.put("upstream", new TestTransform(ctx -> {
      ctx.getArguments().set("upstream.only", "from-upstream");
      ctx.getArguments().set("shared.same", "identical");
    }, null));
    plugins.put("wrangler", new TestTransform(ctx -> {
      wranglerSawUpstreamArg.set(ctx.getArguments().get("upstream.only"));
      ctx.getArguments().set(DIRECTIVE_CONFIG_KEY, "wrangler-val");
      ctx.getArguments().set("shared.same", "identical");
    }, null));
    plugins.put("downstream", new TestTransform(ctx -> {
      downstreamSawWranglerArg.set(ctx.getArguments().get(DIRECTIVE_CONFIG_KEY));
    }, null));
    plugins.put("sink", new NoopBatchSink());
    StagingArguments stagingArguments = new StagingArguments(sec);
    SparkStreamingPreparer preparer = createPreparer(
      plugins, createDriverPipelineRuntime(sec, stagingArguments), stagingArguments, sec);

    // Act
    preparer.prepare(phaseSpec);

    // Assert
    Assert.assertEquals("from-upstream", wranglerSawUpstreamArg.get());
    Assert.assertEquals("wrangler-val", downstreamSawWranglerArg.get());
    Map<String, String> expectedUpstream = new HashMap<>();
    expectedUpstream.put("upstream.only", "from-upstream");
    expectedUpstream.put("shared.same", "identical");
    Map<String, String> expectedWrangler = new HashMap<>();
    expectedWrangler.put(DIRECTIVE_CONFIG_KEY, "wrangler-val");
    expectedWrangler.put("shared.same", "identical");
    Map<String, Map<String, String>> prepared = stagingArguments.getPreparedArgumentsByStage();
    Assert.assertEquals(expectedUpstream, prepared.get("upstream"));
    Assert.assertEquals(expectedWrangler, prepared.get("wrangler"));
    Assert.assertNull(prepared.get("downstream"));
  }

  @Test
  public void testStreamingPreparerClearsFailedStagesOnPrepare() throws Exception {
    // Assign
    JavaSparkExecutionContext sec = createTestSec(RunIds.generate(), Collections.emptyMap());
    StagingArguments stagingArguments = new StagingArguments(sec);
    Map<String, Object> plugins = new HashMap<>();
    plugins.put("source", new StreamingSource<Object>() {
      @Override
      public void prepareRun(StreamingSourceContext context) {
        throw new IllegalStateException("Transient source failure");
      }

      @Override
      public JavaDStream<Object> getStream(StreamingContext context) {
        return null;
      }
    });
    plugins.put("sink", new NoopBatchSink());
    SparkStreamingPreparer preparer = createPreparer(
      plugins, createDriverPipelineRuntime(sec, stagingArguments), stagingArguments, sec);
    Set<String> types = new HashSet<>(Arrays.asList(StreamingSource.PLUGIN_TYPE, BatchSink.PLUGIN_TYPE));
    PipelinePhase sourcePhase = PipelinePhase.builder(types)
      .addStage(createStageSpec("source", StreamingSource.PLUGIN_TYPE))
      .addStage(createStageSpec("sink", BatchSink.PLUGIN_TYPE))
      .addConnection("source", "sink")
      .build();
    PhaseSpec sourcePhaseSpec = new PhaseSpec("source-phase", sourcePhase, Collections.emptyMap(), false, false);
    preparer.prepare(sourcePhaseSpec);
    plugins.put("source", new NoopStreamingSource());

    // Act
    preparer.prepare(sourcePhaseSpec);

    // Assert
    Assert.assertTrue(preparer.getFailedStages().isEmpty());
  }

  @Test
  public void testStreamingPreparerFailsClosedOnTransformFailure() throws Exception {
    // Assign
    Transform<Object, Object> failingPlugin = new TestTransform(ctx -> {
      throw new IllegalStateException("Transform prepareRun failure");
    }, null);
    Throwable caught = null;

    // Act
    try {
      prepareFailingStage(Transform.PLUGIN_TYPE, failingPlugin);
    } catch (TransactionFailureException e) {
      caught = e;
    }

    // Assert
    Assert.assertNotNull(caught);
    Assert.assertTrue(caught.getCause() instanceof WrappedStageException);
    Assert.assertEquals("failing-stage", ((WrappedStageException) caught.getCause()).getStageName());
  }

  @Test
  public void testStreamingPreparerFailsClosedOnSplitterTransformFailure() throws Exception {
    // Assign
    SplitterTransform<Object, Object> failingPlugin = new SplitterTransform<Object, Object>() {
      @Override
      public void prepareRun(StageSubmitterContext context) {
        throw new IllegalStateException("SplitterTransform prepareRun failure");
      }

      @Override
      public void transform(Object input, MultiOutputEmitter<Object> emitter) {
        throw new UnsupportedOperationException("Not used in prepareRun test");
      }
    };
    Throwable caught = null;

    // Act
    try {
      prepareFailingStage(SplitterTransform.PLUGIN_TYPE, failingPlugin);
    } catch (TransactionFailureException e) {
      caught = e;
    }

    // Assert
    Assert.assertNotNull(caught);
    Assert.assertTrue(caught.getCause() instanceof WrappedStageException);
    Assert.assertEquals("failing-stage", ((WrappedStageException) caught.getCause()).getStageName());
  }

  @Test
  public void testStreamingPreparerFailsClosedOnErrorTransformFailure() throws Exception {
    // Assign
    ErrorTransform<Object, Object> failingPlugin = new ErrorTransform<Object, Object>() {
      @Override
      public void prepareRun(StageSubmitterContext context) {
        throw new IllegalStateException("ErrorTransform prepareRun failure");
      }

      @Override
      public void transform(ErrorRecord<Object> input, Emitter<Object> emitter) {
        throw new UnsupportedOperationException("Not used in prepareRun test");
      }
    };
    Throwable caught = null;

    // Act
    try {
      prepareFailingStage(ErrorTransform.PLUGIN_TYPE, failingPlugin);
    } catch (TransactionFailureException e) {
      caught = e;
    }

    // Assert
    Assert.assertNotNull(caught);
    Assert.assertTrue(caught.getCause() instanceof WrappedStageException);
    Assert.assertEquals("failing-stage", ((WrappedStageException) caught.getCause()).getStageName());
  }

  @Test
  public void testStreamingPreparerWrapsTransformInstantiationFailureWithStageName() throws Exception {
    // Assign
    Set<String> types = new HashSet<>(Arrays.asList(Transform.PLUGIN_TYPE, BatchSink.PLUGIN_TYPE));
    PipelinePhase phase = PipelinePhase.builder(types)
      .addStage(createStageSpec("failing-stage", Transform.PLUGIN_TYPE))
      .addStage(createStageSpec("sink", BatchSink.PLUGIN_TYPE))
      .addConnection("failing-stage", "sink")
      .build();
    PhaseSpec phaseSpec = new PhaseSpec("fail-phase", phase, Collections.emptyMap(), false, false);
    JavaSparkExecutionContext sec = createTestSec(RunIds.generate(), Collections.emptyMap());
    StagingArguments stagingArguments = new StagingArguments(sec);
    PipelineRuntime pipelineRuntime = createDriverPipelineRuntime(sec, stagingArguments);
    DefaultMacroEvaluator evaluator = new DefaultMacroEvaluator(
      pipelineRuntime.getArguments(), 1000L, null, null, "default");
    PluginContext failingContext = (PluginContext) Proxy.newProxyInstance(
      PluginContext.class.getClassLoader(),
      new Class<?>[]{PluginContext.class},
      (proxy, method, args) -> {
        if ("newPluginInstance".equals(method.getName())) {
          throw new InvalidMacroException("Missing macro");
        }
        return "getPluginProperties".equals(method.getName()) ? PluginProperties.builder().build() : null;
      });
    SparkStreamingPreparer preparer = new SparkStreamingPreparer(
      failingContext, NoopMetrics.INSTANCE, evaluator, pipelineRuntime, stagingArguments, sec);
    WrappedStageException caught = null;

    // Act
    try {
      preparer.prepare(phaseSpec);
    } catch (WrappedStageException e) {
      caught = e;
    }

    // Assert
    Assert.assertNotNull(caught);
    Assert.assertEquals("failing-stage", caught.getStageName());
    Assert.assertTrue(caught.getCause() instanceof InvalidMacroException);
  }

  @Test
  public void testStreamingPreparerSkipsMetadataUnsupportedTransformWithoutFailingPipeline() throws Exception {
    // Assign
    JavaSparkExecutionContext sec = createTestSec(RunIds.generate(), Collections.emptyMap());
    Set<String> types = new HashSet<>(Arrays.asList(
      StreamingSource.PLUGIN_TYPE, Transform.PLUGIN_TYPE, BatchSink.PLUGIN_TYPE));
    PipelinePhase phase = PipelinePhase.builder(types)
      .addStage(createStageSpec("source", StreamingSource.PLUGIN_TYPE))
      .addStage(createStageSpec("meta-transform", Transform.PLUGIN_TYPE))
      .addStage(createStageSpec("downstream", Transform.PLUGIN_TYPE))
      .addStage(createStageSpec("sink", BatchSink.PLUGIN_TYPE))
      .addConnection("source", "meta-transform")
      .addConnection("meta-transform", "downstream")
      .addConnection("downstream", "sink")
      .build();
    final PhaseSpec phaseSpec = new PhaseSpec("metadata-phase", phase, Collections.emptyMap(), false, false);
    Map<String, Object> plugins = new HashMap<>();
    plugins.put("source", new NoopStreamingSource());
    plugins.put("meta-transform", new TestTransform(ctx -> {
      ctx.getArguments().set("pre.metadata.key", "should-be-discarded");
      ctx.addTags(MetadataEntity.ofDataset("default", "ds"), "tag");
    }, null));
    plugins.put("downstream", new TestTransform(ctx -> {
      Assert.assertFalse(ctx.getArguments().has("pre.metadata.key"));
      ctx.getArguments().set(DIRECTIVE_CONFIG_KEY, "trusted-downstream");
    }, null));
    plugins.put("sink", new NoopBatchSink());
    StagingArguments stagingArguments = new StagingArguments(sec);
    PipelineRuntime driverRuntime = createDriverPipelineRuntime(sec, stagingArguments);
    SparkStreamingPreparer preparer = createPreparer(plugins, driverRuntime, stagingArguments, sec);

    // Act
    preparer.prepare(phaseSpec);

    // Assert
    Assert.assertFalse(driverRuntime.getMetadataReader().isPresent());
    Assert.assertFalse(driverRuntime.getMetadataWriter().isPresent());
    Assert.assertEquals(Collections.singleton("meta-transform"), preparer.getFailedStages());
    Assert.assertFalse(stagingArguments.getPreparedArgumentsByStage().containsKey("meta-transform"));
    Assert.assertEquals(Collections.singletonMap(DIRECTIVE_CONFIG_KEY, "trusted-downstream"),
                        stagingArguments.getPreparedArgumentsByStage().get("downstream"));
  }

  @Test
  public void testStreamingPreparerFailsClosedOnNonMetadataUnsupportedOperationTransform() throws Exception {
    // Assign
    JavaSparkExecutionContext sec = createTestSec(RunIds.generate(), Collections.emptyMap());
    Set<String> types = new HashSet<>(Arrays.asList(
      StreamingSource.PLUGIN_TYPE, Transform.PLUGIN_TYPE, BatchSink.PLUGIN_TYPE));
    PipelinePhase phase = PipelinePhase.builder(types)
      .addStage(createStageSpec("source", StreamingSource.PLUGIN_TYPE))
      .addStage(createStageSpec("unsupported-transform", Transform.PLUGIN_TYPE))
      .addStage(createStageSpec("downstream", Transform.PLUGIN_TYPE))
      .addStage(createStageSpec("sink", BatchSink.PLUGIN_TYPE))
      .addConnection("source", "unsupported-transform")
      .addConnection("unsupported-transform", "downstream")
      .addConnection("downstream", "sink")
      .build();
    final PhaseSpec phaseSpec = new PhaseSpec("unsupported-phase", phase, Collections.emptyMap(), false, false);
    AtomicBoolean downstreamExecuted = new AtomicBoolean(false);
    Map<String, Object> plugins = new HashMap<>();
    plugins.put("source", new NoopStreamingSource());
    plugins.put("unsupported-transform", new TestTransform(ctx -> {
      ctx.getArguments().set("pre.unsupported.key", "should-be-discarded");
      throw new UnsupportedOperationException("Other unsupported failure");
    }, null));
    plugins.put("downstream", new TestTransform(ctx -> downstreamExecuted.set(true), null));
    plugins.put("sink", new NoopBatchSink());
    StagingArguments stagingArguments = new StagingArguments(sec);
    SparkStreamingPreparer preparer = createPreparer(
      plugins, createDriverPipelineRuntime(sec, stagingArguments), stagingArguments, sec);
    TransactionFailureException caught = null;

    // Act
    try {
      preparer.prepare(phaseSpec);
    } catch (TransactionFailureException e) {
      caught = e;
    }

    // Assert
    Assert.assertNotNull(caught);
    Assert.assertTrue(caught.getCause() instanceof WrappedStageException);
    WrappedStageException stageException = (WrappedStageException) caught.getCause();
    Assert.assertEquals("unsupported-transform", stageException.getStageName());
    Assert.assertTrue(stageException.getCause() instanceof UnsupportedOperationException);
    Assert.assertEquals("Other unsupported failure", stageException.getCause().getMessage());
    Assert.assertFalse(downstreamExecuted.get());
    Assert.assertTrue(stagingArguments.getPreparedArgumentsByStage().isEmpty());
  }

  @Test
  public void testDynamicDriverContextReadExternalRejectsNullStageSpec() throws Exception {
    // Assign
    NullPointerException caught = null;

    // Act
    try {
      readDynamicDriverContext(null, null);
    } catch (NullPointerException e) {
      caught = e;
    }

    // Assert
    Assert.assertNotNull(caught);
    Assert.assertEquals("Deserialized stageSpec cannot be null", caught.getMessage());
  }

  @Test
  public void testDynamicDriverContextReadExternalRejectsNullExecutionContext() throws Exception {
    // Assign
    StageSpec stageSpec = createStageSpec("stage");
    NullPointerException caught = null;

    // Act
    try {
      readDynamicDriverContext(stageSpec, null);
    } catch (NullPointerException e) {
      caught = e;
    }

    // Assert
    Assert.assertNotNull(caught);
    Assert.assertEquals("Deserialized JavaSparkExecutionContext cannot be null", caught.getMessage());
  }

  private static void readDynamicDriverContext(@Nullable StageSpec stageSpec,
                                               @Nullable JavaSparkExecutionContext sec) throws Exception {
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    try (ObjectOutputStream oos = new ObjectOutputStream(baos)) {
      oos.writeUTF("4.3");
      oos.writeObject(stageSpec);
      oos.writeObject(sec);
    }
    try (ObjectInputStream ois = new ObjectInputStream(new ByteArrayInputStream(baos.toByteArray()))) {
      new DynamicDriverContext().readExternal(ois);
    }
  }

  private static void prepareFailingStage(String pluginType, Object plugin) throws Exception {
    Map<String, Object> plugins = new HashMap<>();
    plugins.put("failing-stage", plugin);
    plugins.put("sink", new NoopBatchSink());
    JavaSparkExecutionContext sec = createTestSec(RunIds.generate(), Collections.emptyMap());
    StagingArguments stagingArguments = new StagingArguments(sec);
    SparkStreamingPreparer preparer = createPreparer(
      plugins, createDriverPipelineRuntime(sec, stagingArguments), stagingArguments, sec);
    Set<String> types = new HashSet<>(Arrays.asList(pluginType, BatchSink.PLUGIN_TYPE));
    PipelinePhase phase = PipelinePhase.builder(types)
      .addStage(createStageSpec("failing-stage", pluginType))
      .addStage(createStageSpec("sink", BatchSink.PLUGIN_TYPE))
      .addConnection("failing-stage", "sink")
      .build();
    preparer.prepare(new PhaseSpec("fail-phase", phase, Collections.emptyMap(), false, false));
  }

  private static PhaseSpec createThreeStagePhaseSpec() {
    Set<String> types = new HashSet<>(Arrays.asList(
      StreamingSource.PLUGIN_TYPE, Transform.PLUGIN_TYPE, BatchSink.PLUGIN_TYPE));
    PipelinePhase phase = PipelinePhase.builder(types)
      .addStage(createStageSpec("source", StreamingSource.PLUGIN_TYPE))
      .addStage(createStageSpec("wrangler", Transform.PLUGIN_TYPE))
      .addStage(createStageSpec("sink", BatchSink.PLUGIN_TYPE))
      .addConnection("source", "wrangler")
      .addConnection("wrangler", "sink")
      .build();
    return new PhaseSpec("streaming-phase", phase, Collections.emptyMap(), false, false);
  }

  private static final class CachingPluginRecorder {
    private int initCount;
    private int destroyCount;
    private String lastSeenArg;

    private PluginContext createPluginContext(boolean throwOnDestroy) {
      return (PluginContext) Proxy.newProxyInstance(
        PluginContext.class.getClassLoader(),
        new Class<?>[]{PluginContext.class},
        (proxy, method, args) -> "newPluginInstance".equals(method.getName()) ? new TestTransform(
          null,
          ctx -> {
            initCount++;
            lastSeenArg = ctx.getArguments().get(DIRECTIVE_CONFIG_KEY);
          },
          () -> {
            destroyCount++;
            if (throwOnDestroy) {
              throw new IllegalStateException("Simulated destroy failure");
            }
          }) : null);
    }
  }

  private static PluginContext createExecutorFactoryPluginContext(
    Map<String, Object> plugins, Map<String, AtomicReference<String>> macroCaptures) {
    return (PluginContext) Proxy.newProxyInstance(
      PluginContext.class.getClassLoader(),
      new Class<?>[]{PluginContext.class},
      (proxy, method, args) -> {
        if ("newPluginInstance".equals(method.getName())) {
          String stageName = (String) args[0];
          macroCaptures.get(stageName).set(((MacroEvaluator) args[1]).lookup(DIRECTIVE_CONFIG_KEY));
          return plugins.get(stageName);
        }
        return "getPluginProperties".equals(method.getName()) ? PluginProperties.builder().build() : null;
      });
  }

  private static PipelineRuntime createDriverPipelineRuntime(JavaSparkExecutionContext sec,
                                                             StagingArguments stagingArguments) {
    return new PipelineRuntime(
      sec.getNamespace(), sec.getApplicationSpecification().getName(), sec.getLogicalStartTime(),
      stagingArguments, sec.getMetrics(), sec.getPluginContext(),
      sec.getServiceDiscoverer(), sec.getSecureStore(), null, null, sec.getPluginContext(),
      PipelineRuntime.isPreviewEnabled(sec));
  }

  private static SparkStreamingPreparer createPreparer(Map<String, Object> plugins,
                                                       PipelineRuntime pipelineRuntime,
                                                       StagingArguments stagingArguments,
                                                       JavaSparkExecutionContext sec) {
    PluginContext pluginContext = (PluginContext) Proxy.newProxyInstance(
      PluginContext.class.getClassLoader(),
      new Class<?>[]{PluginContext.class},
      (proxy, method, args) -> {
        if ("newPluginInstance".equals(method.getName())) {
          return plugins.get(args[0]);
        }
        return "getPluginProperties".equals(method.getName()) ? PluginProperties.builder().build() : null;
      });
    DefaultMacroEvaluator evaluator = new DefaultMacroEvaluator(
      pipelineRuntime.getArguments(), 1000L, null, null, "default");
    return new SparkStreamingPreparer(pluginContext, NoopMetrics.INSTANCE, evaluator, pipelineRuntime,
                                      stagingArguments, sec);
  }

  private static StageSpec createStageSpec(String stageName) {
    return createStageSpec(stageName, Transform.PLUGIN_TYPE);
  }

  private static StageSpec createStageSpec(String stageName, String pluginType) {
    PluginSpec pluginSpec = new PluginSpec(pluginType, "MockPlugin", Collections.emptyMap(), TEST_ARTIFACT_ID);
    StageSpec spec = StageSpec.builder(stageName, pluginSpec).build();
    return GSON.fromJson(GSON.toJson(spec), StageSpec.class);
  }

  private static JavaSparkExecutionContext createTestSec(@Nullable RunId runId, Map<String, String> runtimeArgs) {
    return createTestSec(runId, runtimeArgs, null);
  }

  private static JavaSparkExecutionContext createTestSec(@Nullable RunId runId, Map<String, String> runtimeArgs,
                                                         @Nullable PluginContext pluginContext) {
    SparkExecutionContext sparkSec = (SparkExecutionContext) Proxy.newProxyInstance(
      SparkExecutionContext.class.getClassLoader(),
      new Class<?>[]{SparkExecutionContext.class},
      new SparkExecutionContextHandler(runId == null ? null : runId.getId(), new HashMap<>(runtimeArgs),
                                       pluginContext));
    return new DefaultJavaSparkExecutionContext(sparkSec);
  }

  private static DataTracer createDisabledDataTracer(String name) {
    return (DataTracer) Proxy.newProxyInstance(
      DataTracer.class.getClassLoader(),
      new Class<?>[]{DataTracer.class},
      (proxy, method, args) -> {
        if ("isEnabled".equals(method.getName())) {
          return false;
        }
        return "getName".equals(method.getName()) ? name : null;
      });
  }

  private static final class TestTransform extends Transform<Object, Object> {
    @Nullable
    private final Consumer<StageSubmitterContext> prepareAction;
    @Nullable
    private final Consumer<TransformContext> initAction;
    @Nullable
    private final Runnable destroyAction;

    private TestTransform(@Nullable Consumer<StageSubmitterContext> prepareAction,
                          @Nullable Consumer<TransformContext> initAction) {
      this(prepareAction, initAction, null);
    }

    private TestTransform(@Nullable Consumer<StageSubmitterContext> prepareAction,
                          @Nullable Consumer<TransformContext> initAction,
                          @Nullable Runnable destroyAction) {
      this.prepareAction = prepareAction;
      this.initAction = initAction;
      this.destroyAction = destroyAction;
    }

    @Override
    public void prepareRun(StageSubmitterContext context) {
      if (prepareAction != null) {
        prepareAction.accept(context);
      }
    }

    @Override
    public void initialize(TransformContext context) {
      if (initAction != null) {
        initAction.accept(context);
      }
    }

    @Override
    public void destroy() {
      if (destroyAction != null) {
        destroyAction.run();
      }
    }

    @Override
    public void transform(Object input, Emitter<Object> emitter) {
      throw new UnsupportedOperationException("Not used in startup or initialization test");
    }
  }

  private static class NoopStreamingSource extends StreamingSource<Object> {
    @Override
    public JavaDStream<Object> getStream(StreamingContext context) {
      return null;
    }
  }

  private static class NoopBatchSink extends BatchSink<Object, Object, Object> {
    @Override
    public void prepareRun(BatchSinkContext context) {
      // Intentionally empty no-op sink for driver startup prepareRun tests.
    }
  }

  private static final class SparkExecutionContextHandler implements InvocationHandler, Serializable {
    private static final long serialVersionUID = 1L;
    @Nullable
    private final String runId;
    private final Map<String, String> runtimeArgs;
    @Nullable
    private final PluginContext pluginContext;

    private SparkExecutionContextHandler(@Nullable String runId, Map<String, String> runtimeArgs,
                                         @Nullable PluginContext pluginContext) {
      this.runId = runId;
      this.runtimeArgs = runtimeArgs;
      this.pluginContext = pluginContext;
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
        case "getPluginContext":
          return pluginContext;
        case "getDataTracer":
          return createDisabledDataTracer((String) args[0]);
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
