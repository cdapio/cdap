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

package io.cdap.cdap.datastreams;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.cdap.cdap.api.artifact.ArtifactId;
import io.cdap.cdap.api.artifact.ArtifactScope;
import io.cdap.cdap.api.artifact.ArtifactVersion;
import io.cdap.cdap.api.data.schema.Schema;
import io.cdap.cdap.api.lineage.field.EndPoint;
import io.cdap.cdap.api.lineage.field.Operation;
import io.cdap.cdap.api.spark.JavaSparkExecutionContext;
import io.cdap.cdap.api.spark.SparkExecutionContext;
import io.cdap.cdap.app.runtime.spark.DefaultJavaSparkExecutionContext;
import io.cdap.cdap.etl.api.batch.BatchSink;
import io.cdap.cdap.etl.api.lineage.field.FieldOperation;
import io.cdap.cdap.etl.api.lineage.field.FieldReadOperation;
import io.cdap.cdap.etl.api.lineage.field.FieldWriteOperation;
import io.cdap.cdap.etl.api.streaming.StreamingSource;
import io.cdap.cdap.etl.common.NoopMetrics;
import io.cdap.cdap.etl.common.PhaseSpec;
import io.cdap.cdap.etl.common.PipelinePhase;
import io.cdap.cdap.etl.common.submit.Finisher;
import io.cdap.cdap.etl.proto.v2.spec.PipelineSpec;
import io.cdap.cdap.etl.proto.v2.spec.PluginSpec;
import io.cdap.cdap.etl.proto.v2.spec.StageSpec;
import io.cdap.cdap.etl.spark.streaming.SparkStreamingPreparer;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nullable;
import org.junit.Assert;
import org.junit.Test;

/**
 * Unit tests for {@link SparkFieldLineageRecorder}.
 */
public class SparkFieldLineageRecorderTest {

  private static final ArtifactId ARTIFACT_ID =
    new ArtifactId("test-artifact", new ArtifactVersion("1.0.0"), ArtifactScope.USER);
  private static final Schema SCHEMA =
    Schema.recordOf("rec", Schema.Field.of("id", Schema.of(Schema.Type.STRING)));
  private static final StageSpec SRC_STAGE =
    StageSpec.builder("src", new PluginSpec(StreamingSource.PLUGIN_TYPE, "src", Collections.emptyMap(), ARTIFACT_ID))
      .addOutput(SCHEMA, "sink")
      .build();
  private static final StageSpec SINK_STAGE =
    StageSpec.builder("sink", new PluginSpec(BatchSink.PLUGIN_TYPE, "sink", Collections.emptyMap(), ARTIFACT_ID))
      .addInputSchema("src", SCHEMA)
      .build();
  private static final PipelineSpec PIPELINE_SPEC = PipelineSpec.builder()
    .addStages(ImmutableSet.of(SRC_STAGE, SINK_STAGE))
    .addConnection("src", "sink")
    .build();
  private static final PipelinePhase PIPELINE_PHASE =
    PipelinePhase.builder(ImmutableSet.of(StreamingSource.PLUGIN_TYPE, BatchSink.PLUGIN_TYPE))
      .addStage(SRC_STAGE)
      .addStage(SINK_STAGE)
      .addConnection("src", "sink")
      .build();
  private static final Map<String, List<FieldOperation>> SAMPLE_OPERATIONS = ImmutableMap.of(
    "src", Collections.singletonList(
      new FieldReadOperation("Read", "Read records", EndPoint.of("default", "src"), ImmutableList.of("id"))),
    "sink", Collections.singletonList(
      new FieldWriteOperation("Write", "Write records", EndPoint.of("default", "sink"), ImmutableList.of("id"))));

  @Test
  public void testReusesPreparedOperationsWithoutRePreparing() throws Exception {
    List<Operation> recorded = new ArrayList<>();
    AtomicInteger flushCalls = new AtomicInteger();
    AtomicInteger prepareCalls = new AtomicInteger();
    JavaSparkExecutionContext sec = createSparkExecutionContext(recorded, flushCalls);
    SparkStreamingPreparer preparer = createPreparer(sec, SAMPLE_OPERATIONS, null, prepareCalls);

    new SparkFieldLineageRecorder(sec, PIPELINE_PHASE, PIPELINE_SPEC, preparer).record();

    Assert.assertEquals(0, prepareCalls.get());
    Assert.assertFalse(recorded.isEmpty());
    Assert.assertEquals(1, flushCalls.get());
  }

  @Test
  public void testReusesEmptyPreparedOperationsWithoutRePreparingOrRecording() throws Exception {
    List<Operation> recorded = new ArrayList<>();
    AtomicInteger flushCalls = new AtomicInteger();
    AtomicInteger prepareCalls = new AtomicInteger();
    JavaSparkExecutionContext sec = createSparkExecutionContext(recorded, flushCalls);
    SparkStreamingPreparer preparer = createPreparer(sec, Collections.emptyMap(), null, prepareCalls);

    new SparkFieldLineageRecorder(sec, PIPELINE_PHASE, PIPELINE_SPEC, preparer).record();

    Assert.assertEquals(0, prepareCalls.get());
    Assert.assertTrue(recorded.isEmpty());
    Assert.assertEquals(0, flushCalls.get());
  }

  @Test
  public void testFallsBackToGenerateOperationsWhenNotYetPrepared() throws Exception {
    List<Operation> recorded = new ArrayList<>();
    AtomicInteger flushCalls = new AtomicInteger();
    AtomicInteger prepareCalls = new AtomicInteger();
    JavaSparkExecutionContext sec = createSparkExecutionContext(recorded, flushCalls);
    SparkStreamingPreparer preparer = createPreparer(sec, null, SAMPLE_OPERATIONS, prepareCalls);

    SparkFieldLineageRecorder recorder = new SparkFieldLineageRecorder(sec, PIPELINE_PHASE, PIPELINE_SPEC, preparer);
    recorder.record();

    Assert.assertEquals(1, prepareCalls.get());
    Assert.assertFalse(recorded.isEmpty());
    Assert.assertEquals(1, flushCalls.get());

    // Subsequent record() reuses cached operations without calling prepare() again.
    recorder.record();
    Assert.assertEquals(1, prepareCalls.get());
    Assert.assertEquals(2, flushCalls.get());
  }

  @Test
  public void testFallbackWithEmptyGeneratedOperationsSkipsRecording() throws Exception {
    List<Operation> recorded = new ArrayList<>();
    AtomicInteger flushCalls = new AtomicInteger();
    AtomicInteger prepareCalls = new AtomicInteger();
    JavaSparkExecutionContext sec = createSparkExecutionContext(recorded, flushCalls);
    SparkStreamingPreparer preparer = createPreparer(sec, null, Collections.emptyMap(), prepareCalls);

    new SparkFieldLineageRecorder(sec, PIPELINE_PHASE, PIPELINE_SPEC, preparer).record();

    Assert.assertEquals(1, prepareCalls.get());
    Assert.assertTrue(recorded.isEmpty());
    Assert.assertEquals(0, flushCalls.get());
  }

  @Test
  public void testFallbackWithNullGeneratedOperationsPreservesNonNullInvariant() throws Exception {
    List<Operation> recorded = new ArrayList<>();
    AtomicInteger flushCalls = new AtomicInteger();
    AtomicInteger prepareCalls = new AtomicInteger();
    JavaSparkExecutionContext sec = createSparkExecutionContext(recorded, flushCalls);
    SparkStreamingPreparer preparer = createPreparer(sec, null, null, prepareCalls);

    SparkFieldLineageRecorder recorder = new SparkFieldLineageRecorder(sec, PIPELINE_PHASE, PIPELINE_SPEC, preparer);
    recorder.record();
    // Second call verifies that operations remains non-null and does not throw NullPointerException.
    recorder.record();

    Assert.assertEquals(2, prepareCalls.get());
    Assert.assertTrue(recorded.isEmpty());
    Assert.assertEquals(0, flushCalls.get());
  }

  private static JavaSparkExecutionContext createSparkExecutionContext(List<Operation> recorded,
                                                                       AtomicInteger flushCalls) {
    SparkExecutionContext delegate = (SparkExecutionContext) Proxy.newProxyInstance(
      SparkExecutionContext.class.getClassLoader(),
      new Class<?>[]{SparkExecutionContext.class},
      (proxy, method, args) -> {
        if ("record".equals(method.getName())) {
          @SuppressWarnings("unchecked")
          Collection<? extends Operation> ops = (Collection<? extends Operation>) args[0];
          recorded.addAll(ops);
        } else if ("flushLineage".equals(method.getName())) {
          flushCalls.incrementAndGet();
        }
        return null;
      });
    return new DefaultJavaSparkExecutionContext(delegate);
  }

  private static SparkStreamingPreparer createPreparer(JavaSparkExecutionContext sec,
                                                       @Nullable Map<String, List<FieldOperation>> initialOperations,
                                                       @Nullable Map<String, List<FieldOperation>> opsOnPrepare,
                                                       AtomicInteger prepareCalls) {
    return new SparkStreamingPreparer(null, NoopMetrics.INSTANCE, null, null, sec) {
      {
        this.stageOperations = initialOperations;
      }

      @Override
      public List<Finisher> prepare(PhaseSpec phaseSpec) {
        prepareCalls.incrementAndGet();
        this.stageOperations = opsOnPrepare;
        return Collections.emptyList();
      }
    };
  }
}
