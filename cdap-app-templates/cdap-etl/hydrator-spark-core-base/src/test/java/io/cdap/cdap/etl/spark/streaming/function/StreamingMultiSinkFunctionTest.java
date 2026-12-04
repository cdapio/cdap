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

package io.cdap.cdap.etl.spark.streaming.function;

import com.google.gson.Gson;
import io.cdap.cdap.api.TxRunnable;
import io.cdap.cdap.api.app.ApplicationSpecification;
import io.cdap.cdap.api.artifact.ArtifactId;
import io.cdap.cdap.api.artifact.ArtifactScope;
import io.cdap.cdap.api.artifact.ArtifactVersion;
import io.cdap.cdap.api.dataset.lib.KeyValue;
import io.cdap.cdap.api.macro.MacroEvaluator;
import io.cdap.cdap.api.plugin.PluginContext;
import io.cdap.cdap.api.plugin.PluginProperties;
import io.cdap.cdap.api.preview.DataTracer;
import io.cdap.cdap.api.spark.JavaSparkExecutionContext;
import io.cdap.cdap.api.spark.SparkExecutionContext;
import io.cdap.cdap.app.runtime.spark.DefaultJavaSparkExecutionContext;
import io.cdap.cdap.common.app.RunIds;
import io.cdap.cdap.etl.api.Arguments;
import io.cdap.cdap.etl.api.Emitter;
import io.cdap.cdap.etl.api.StageSubmitterContext;
import io.cdap.cdap.etl.api.SubmitterLifecycle;
import io.cdap.cdap.etl.api.Transform;
import io.cdap.cdap.etl.api.TransformContext;
import io.cdap.cdap.etl.api.batch.BatchRuntimeContext;
import io.cdap.cdap.etl.api.batch.BatchSink;
import io.cdap.cdap.etl.api.batch.BatchSinkContext;
import io.cdap.cdap.etl.api.streaming.StreamingSource;
import io.cdap.cdap.etl.common.BasicArguments;
import io.cdap.cdap.etl.common.NoopMetrics;
import io.cdap.cdap.etl.common.PhaseSpec;
import io.cdap.cdap.etl.common.PipelinePhase;
import io.cdap.cdap.etl.common.PipelineRuntime;
import io.cdap.cdap.etl.common.RecordInfo;
import io.cdap.cdap.etl.common.RecordType;
import io.cdap.cdap.etl.proto.v2.spec.PluginSpec;
import io.cdap.cdap.etl.proto.v2.spec.StageSpec;
import io.cdap.cdap.etl.spark.SparkPipelineRuntime;
import io.cdap.cdap.etl.spark.batch.SparkBatchSinkFactory;
import io.cdap.cdap.etl.spark.function.MultiSinkFunction;
import io.cdap.cdap.etl.spark.streaming.StreamingPreparedArguments;
import io.cdap.cdap.etl.spark.streaming.StreamingRetrySettings;
import io.cdap.cdap.internal.app.DefaultApplicationSpecification;
import java.io.Serializable;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import javax.annotation.Nullable;
import org.apache.tephra.TransactionFailureException;
import org.apache.twill.api.RunId;
import org.junit.Assert;
import org.junit.Test;
import scala.Option;
import scala.Tuple2;

/**
 * Unit tests for driver sharing and per-stage executor isolation in {@link StreamingMultiSinkFunction}.
 */
public class StreamingMultiSinkFunctionTest {

  private static final String DIRECTIVE_CONFIG_KEY = "wrangler.directive.config";
  private static final String SINK_SCHEMA_KEY = "__provided_schema__";
  private static final Gson GSON = new Gson();
  private static final ArtifactId TEST_ARTIFACT_ID =
    new ArtifactId("test-artifact", new ArtifactVersion("1.0.0"), ArtifactScope.USER);
  private static final ApplicationSpecification TEST_APP_SPEC = new DefaultApplicationSpecification(
    "testPipeline", null, "", null, TEST_ARTIFACT_ID,
    Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(),
    Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(),
    Collections.emptyMap());

  @Test
  public void testDriverSharesUpstreamArgsWhileExecutorsStayStageScoped() throws Exception {
    // Assign
    final RunId runId = RunIds.generate();
    Map<String, String> baseRuntimeArgs = new HashMap<>();
    baseRuntimeArgs.put("base.key", "base-val");
    baseRuntimeArgs.put(DIRECTIVE_CONFIG_KEY, "spoofed-by-user");

    Map<String, String> wranglerSawInPrepare = new HashMap<>();
    Map<String, String> sink1SawInPrepare = new HashMap<>();
    Map<String, Map<String, String>> executorContextArgs = new HashMap<>();
    Map<String, String> executorMacroLookups = new HashMap<>();

    Map<String, Object> plugins = new HashMap<>();
    plugins.put("upstream", new RecordingTransform(
      ctx -> {
        ctx.getArguments().set("upstream.key", "from-upstream");
        ctx.getArguments().set("shared.same", "identical");
      },
      args -> executorContextArgs.put("upstream", args)));
    plugins.put("wrangler", new RecordingTransform(
      ctx -> {
        wranglerSawInPrepare.putAll(ctx.getArguments().asMap());
        ctx.getArguments().set(DIRECTIVE_CONFIG_KEY, "trusted-wrangler");
        ctx.getArguments().set("shared.same", "identical");
      },
      args -> executorContextArgs.put("wrangler", args)));
    plugins.put("sink1", new RecordingSink(
      ctx -> {
        sink1SawInPrepare.putAll(ctx.getArguments().asMap());
        ctx.getArguments().set(SINK_SCHEMA_KEY, "{\"type\":\"record\"}");
      },
      args -> executorContextArgs.put("sink1", args)));
    plugins.put("sibling", new RecordingTransform(
      null,
      args -> executorContextArgs.put("sibling", args)));
    plugins.put("sink2", new RecordingSink(
      null,
      args -> executorContextArgs.put("sink2", args)));

    JavaSparkExecutionContext sec = createTestSec(
      runId, baseRuntimeArgs, createPluginContext(plugins, executorMacroLookups));

    Map<String, Map<String, String>> startupArgs = new HashMap<>();
    startupArgs.put("wrangler", Collections.singletonMap("wrangler.startup.key", "wrangler-startup"));
    startupArgs.put("sibling", Collections.singletonMap("sibling.startup.key", "sibling-startup"));

    try {
      StreamingPreparedArguments.put(runId, startupArgs);
      Set<String> types = new HashSet<>(Arrays.asList(
        StreamingSource.PLUGIN_TYPE, Transform.PLUGIN_TYPE, BatchSink.PLUGIN_TYPE));
      PipelinePhase phase = PipelinePhase.builder(types)
        .addStage(createStageSpec("source", StreamingSource.PLUGIN_TYPE, "upstream", "sibling"))
        .addStage(createStageSpec("upstream", Transform.PLUGIN_TYPE, "wrangler"))
        .addStage(createStageSpec("wrangler", Transform.PLUGIN_TYPE, "sink1"))
        .addStage(createStageSpec("sink1", BatchSink.PLUGIN_TYPE))
        .addStage(createStageSpec("sibling", Transform.PLUGIN_TYPE, "sink2"))
        .addStage(createStageSpec("sink2", BatchSink.PLUGIN_TYPE))
        .addConnection("source", "upstream")
        .addConnection("upstream", "wrangler")
        .addConnection("wrangler", "sink1")
        .addConnection("source", "sibling")
        .addConnection("sibling", "sink2")
        .build();
      PhaseSpec phaseSpec = new PhaseSpec("consolidated", phase, Collections.emptyMap(), false, false);
      Set<String> group = new HashSet<>(Arrays.asList("upstream", "wrangler", "sink1", "sibling", "sink2"));
      Set<String> sinkNames = new HashSet<>(Arrays.asList("sink1", "sink2"));
      StreamingMultiSinkFunction function = new StreamingMultiSinkFunction(
        sec, phaseSpec, group, sinkNames, Collections.emptyMap(), new StreamingRetrySettings(1L, 1L, 1L));

      List<String> traversalOrder = new ArrayList<>();
      for (String stageName : phase.getDag().getTopologicalOrder()) {
        if (group.contains(stageName)) {
          traversalOrder.add(stageName);
        }
      }
      Map<String, SubmitterLifecycle<?>> stagePlugins = new LinkedHashMap<>();
      for (String stageName : group) {
        stagePlugins.put(stageName, (SubmitterLifecycle<?>) plugins.get(stageName));
      }
      PipelineRuntime sharedDriverRuntime = new SparkPipelineRuntime(sec, 1000L, null);

      // Act
      Map<String, BasicArguments> executorArgsByStage = function.prepareBatchStages(
        sharedDriverRuntime, new SparkBatchSinkFactory(), stagePlugins, traversalOrder);
      Assert.assertNotNull(executorArgsByStage);

      MultiSinkFunction multiSinkFunction = new MultiSinkFunction(
        sec, phaseSpec, group, Collections.emptyMap(), executorArgsByStage);
      Iterator<Tuple2<String, KeyValue<Object, Object>>> outputs =
        multiSinkFunction.call(RecordInfo.builder((Object) "rec", "source", RecordType.OUTPUT).build());
      while (outputs.hasNext()) {
        outputs.next();
      }

      // Assert driver prepareRun() keeps upstream visibility
      Assert.assertEquals("from-upstream", wranglerSawInPrepare.get("upstream.key"));
      Assert.assertEquals("trusted-wrangler", sink1SawInPrepare.get(DIRECTIVE_CONFIG_KEY));

      // Assert Wrangler executors get base + wrangler startup + wrangler batch writes, without sink or upstream keys
      Map<String, String> wranglerExec = executorContextArgs.get("wrangler");
      Assert.assertEquals("base-val", wranglerExec.get("base.key"));
      Assert.assertEquals("wrangler-startup", wranglerExec.get("wrangler.startup.key"));
      Assert.assertEquals("trusted-wrangler", wranglerExec.get(DIRECTIVE_CONFIG_KEY));
      Assert.assertEquals("trusted-wrangler", executorMacroLookups.get("wrangler"));
      Assert.assertEquals("identical", wranglerExec.get("shared.same"));
      Assert.assertFalse(wranglerExec.containsKey("upstream.key"));
      Assert.assertFalse(wranglerExec.containsKey("sibling.startup.key"));
      Assert.assertFalse(wranglerExec.containsKey(SINK_SCHEMA_KEY));

      // Assert sink1 keeps its own sink arg while not receiving transform keys
      Map<String, String> sink1Exec = executorContextArgs.get("sink1");
      Assert.assertEquals("{\"type\":\"record\"}", sink1Exec.get(SINK_SCHEMA_KEY));
      Assert.assertEquals("spoofed-by-user", sink1Exec.get(DIRECTIVE_CONFIG_KEY));
      Assert.assertFalse(sink1Exec.containsKey("upstream.key"));

      // Assert sibling branch and sibling sink stay isolated from wrangler and sink1 keys
      Map<String, String> siblingExec = executorContextArgs.get("sibling");
      Assert.assertEquals("base-val", siblingExec.get("base.key"));
      Assert.assertEquals("sibling-startup", siblingExec.get("sibling.startup.key"));
      Assert.assertEquals("spoofed-by-user", siblingExec.get(DIRECTIVE_CONFIG_KEY));
      Assert.assertEquals("spoofed-by-user", executorMacroLookups.get("sibling"));
      Assert.assertFalse(siblingExec.containsKey("upstream.key"));
      Assert.assertFalse(siblingExec.containsKey("shared.same"));
      Assert.assertFalse(siblingExec.containsKey("wrangler.startup.key"));
      Assert.assertFalse(siblingExec.containsKey(SINK_SCHEMA_KEY));

      Map<String, String> sink2Exec = executorContextArgs.get("sink2");
      Assert.assertEquals("base-val", sink2Exec.get("base.key"));
      Assert.assertEquals("spoofed-by-user", sink2Exec.get(DIRECTIVE_CONFIG_KEY));
      Assert.assertFalse(sink2Exec.containsKey(SINK_SCHEMA_KEY));
      Assert.assertFalse(sink2Exec.containsKey("sibling.startup.key"));
    } finally {
      StreamingPreparedArguments.remove(runId);
    }
  }

  @Test
  public void testPrepareBatchStagesReturnsNullWhenStagePrepareFails() {
    // Assign
    JavaSparkExecutionContext sec = createTestSec(RunIds.generate(), Collections.emptyMap(), null);
    Set<String> types = new HashSet<>(Arrays.asList(
      StreamingSource.PLUGIN_TYPE, Transform.PLUGIN_TYPE, BatchSink.PLUGIN_TYPE));
    PipelinePhase phase = PipelinePhase.builder(types)
      .addStage(createStageSpec("source", StreamingSource.PLUGIN_TYPE))
      .addStage(createStageSpec("wrangler", Transform.PLUGIN_TYPE))
      .addStage(createStageSpec("sink", BatchSink.PLUGIN_TYPE))
      .addConnection("source", "wrangler")
      .addConnection("wrangler", "sink")
      .build();
    PhaseSpec phaseSpec = new PhaseSpec("failing", phase, Collections.emptyMap(), false, false);
    Set<String> group = new HashSet<>(Arrays.asList("wrangler", "sink"));
    StreamingMultiSinkFunction function = new StreamingMultiSinkFunction(
      sec, phaseSpec, group, Collections.singleton("sink"), Collections.emptyMap(),
      new StreamingRetrySettings(1L, 1L, 1L));
    Map<String, SubmitterLifecycle<?>> stagePlugins = new HashMap<>();
    stagePlugins.put("wrangler", new RecordingTransform(ctx -> {
      throw new IllegalStateException("Simulated prepareRun failure");
    }, null));
    stagePlugins.put("sink", new RecordingSink(null, null));

    // Act
    Map<String, BasicArguments> executorArgsByStage = function.prepareBatchStages(
      new SparkPipelineRuntime(sec, 1000L, null), new SparkBatchSinkFactory(),
      stagePlugins, Arrays.asList("wrangler", "sink"));

    // Assert
    Assert.assertNull(executorArgsByStage);
  }

  private static PluginContext createPluginContext(Map<String, Object> plugins,
                                                   Map<String, String> macroLookups) {
    return (PluginContext) Proxy.newProxyInstance(
      PluginContext.class.getClassLoader(),
      new Class<?>[]{PluginContext.class},
      (proxy, method, args) -> {
        if ("newPluginInstance".equals(method.getName())) {
          String stageName = (String) args[0];
          if (args.length > 1 && args[1] instanceof MacroEvaluator) {
            macroLookups.put(stageName, ((MacroEvaluator) args[1]).lookup(DIRECTIVE_CONFIG_KEY));
          }
          return plugins.get(stageName);
        }
        return "getPluginProperties".equals(method.getName()) ? PluginProperties.builder().build() : null;
      });
  }

  private static StageSpec createStageSpec(String stageName, String pluginType, String... outputStages) {
    PluginSpec pluginSpec = new PluginSpec(pluginType, "MockPlugin", Collections.emptyMap(), TEST_ARTIFACT_ID);
    StageSpec spec = StageSpec.builder(stageName, pluginSpec).addOutput(null, outputStages).build();
    return GSON.fromJson(GSON.toJson(spec), StageSpec.class);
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

  private static Map<String, String> copyArguments(Arguments arguments) {
    Map<String, String> copy = new HashMap<>();
    for (Map.Entry<String, String> entry : arguments) {
      copy.put(entry.getKey(), entry.getValue());
    }
    return copy;
  }

  private static final class RecordingTransform extends Transform<Object, Object> {
    @Nullable
    private final Consumer<StageSubmitterContext> prepareAction;
    @Nullable
    private final Consumer<Map<String, String>> initArgsConsumer;

    private RecordingTransform(@Nullable Consumer<StageSubmitterContext> prepareAction,
                               @Nullable Consumer<Map<String, String>> initArgsConsumer) {
      this.prepareAction = prepareAction;
      this.initArgsConsumer = initArgsConsumer;
    }

    @Override
    public void prepareRun(StageSubmitterContext context) {
      if (prepareAction != null) {
        prepareAction.accept(context);
      }
    }

    @Override
    public void initialize(TransformContext context) {
      if (initArgsConsumer != null) {
        initArgsConsumer.accept(copyArguments(context.getArguments()));
      }
    }

    @Override
    public void transform(Object input, Emitter<Object> emitter) {
      emitter.emit(input);
    }
  }

  private static final class RecordingSink extends BatchSink<Object, Object, Object> {
    @Nullable
    private final Consumer<BatchSinkContext> prepareAction;
    @Nullable
    private final Consumer<Map<String, String>> initArgsConsumer;

    private RecordingSink(@Nullable Consumer<BatchSinkContext> prepareAction,
                          @Nullable Consumer<Map<String, String>> initArgsConsumer) {
      this.prepareAction = prepareAction;
      this.initArgsConsumer = initArgsConsumer;
    }

    @Override
    public void prepareRun(BatchSinkContext context) {
      if (prepareAction != null) {
        prepareAction.accept(context);
      }
    }

    @Override
    public void initialize(BatchRuntimeContext context) {
      if (initArgsConsumer != null) {
        initArgsConsumer.accept(copyArguments(context.getArguments()));
      }
    }

    @Override
    public void transform(Object input, Emitter<KeyValue<Object, Object>> emitter) {
      emitter.emit(new KeyValue<>(input, input));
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
        case "getMetrics":
          return NoopMetrics.INSTANCE;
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
