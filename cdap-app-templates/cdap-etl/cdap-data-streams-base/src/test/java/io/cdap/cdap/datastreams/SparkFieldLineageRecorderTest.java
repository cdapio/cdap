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
import java.util.Set;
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
      new FieldReadOperation("Read", "Read records", EndPoint.of("default", "src"),
                             Collections.singletonList("id"))),
    "sink", Collections.singletonList(
      new FieldWriteOperation("Write", "Write records", EndPoint.of("default", "sink"),
                              Collections.singletonList("id"))));

  @Test
  public void testReusesPreparedOperationsWithoutRePreparing() throws Exception {
    // Assign
    Fixture fixture = new Fixture(SAMPLE_OPERATIONS, null, Collections.emptySet(), Collections.emptySet());

    // Act
    fixture.recorder.record();

    // Assert
    Assert.assertEquals(0, fixture.prepareCalls);
    Assert.assertFalse(fixture.recorded.isEmpty());
    Assert.assertEquals(1, fixture.flushCalls);
  }

  @Test
  public void testReusesEmptyPreparedOperationsWithoutRePreparing() throws Exception {
    // Assign
    Fixture fixture = new Fixture(Collections.emptyMap(), null, Collections.emptySet(), Collections.emptySet());

    // Act
    fixture.recorder.record();

    // Assert
    Assert.assertEquals(0, fixture.prepareCalls);
    Assert.assertTrue(fixture.recorded.isEmpty());
    Assert.assertEquals(0, fixture.flushCalls);
  }

  @Test
  public void testFallsBackToGenerateOperationsWhenNotYetPrepared() throws Exception {
    // Assign
    Fixture fixture = new Fixture(null, SAMPLE_OPERATIONS, Collections.emptySet(), Collections.emptySet());

    // Act
    fixture.recorder.record();

    // Assert
    Assert.assertEquals(1, fixture.prepareCalls);
    Assert.assertFalse(fixture.recorded.isEmpty());
    Assert.assertEquals(1, fixture.flushCalls);
  }

  @Test
  public void testCachesFallbackGeneratedOperationsAcrossRecordCalls() throws Exception {
    // Assign
    Fixture fixture = new Fixture(null, SAMPLE_OPERATIONS, Collections.emptySet(), Collections.emptySet());
    fixture.recorder.record();

    // Act
    fixture.recorder.record();

    // Assert
    Assert.assertEquals(1, fixture.prepareCalls);
    Assert.assertEquals(2, fixture.flushCalls);
  }

  @Test
  public void testFallbackWithEmptyGeneratedOperationsSkipsRecording() throws Exception {
    // Assign
    Fixture fixture = new Fixture(null, Collections.emptyMap(), Collections.emptySet(), Collections.emptySet());

    // Act
    fixture.recorder.record();

    // Assert
    Assert.assertEquals(1, fixture.prepareCalls);
    Assert.assertTrue(fixture.recorded.isEmpty());
    Assert.assertEquals(0, fixture.flushCalls);
  }

  @Test
  public void testFallbackWithNullGeneratedOperationsPreservesNonNullInvariant() throws Exception {
    // Assign
    Fixture fixture = new Fixture(null, null, Collections.emptySet(), Collections.emptySet());
    fixture.recorder.record();

    // Act
    fixture.recorder.record();

    // Assert
    Assert.assertEquals(2, fixture.prepareCalls);
    Assert.assertTrue(fixture.recorded.isEmpty());
    Assert.assertEquals(0, fixture.flushCalls);
  }

  @Test
  public void testSkipsRecordingWhenPreparerAlreadyHasFailedStages() throws Exception {
    // Assign
    Fixture fixture = new Fixture(SAMPLE_OPERATIONS, null, Collections.singleton("sink"), Collections.emptySet());

    // Act
    fixture.recorder.record();

    // Assert
    Assert.assertEquals(0, fixture.prepareCalls);
    Assert.assertTrue(fixture.recorded.isEmpty());
    Assert.assertEquals(0, fixture.flushCalls);
  }

  @Test
  public void testSkipsRecordingWhenFallbackPrepareFails() throws Exception {
    // Assign
    Fixture fixture = new Fixture(null, SAMPLE_OPERATIONS, Collections.emptySet(), Collections.singleton("source"));

    // Act
    fixture.recorder.record();

    // Assert
    Assert.assertEquals(1, fixture.prepareCalls);
    Assert.assertTrue(fixture.recorded.isEmpty());
    Assert.assertEquals(0, fixture.flushCalls);
  }

  private static final class Fixture {
    private final List<Operation> recorded = new ArrayList<>();
    private int flushCalls;
    private int prepareCalls;
    private final SparkFieldLineageRecorder recorder;

    private Fixture(@Nullable Map<String, List<FieldOperation>> initialOperations,
                    @Nullable Map<String, List<FieldOperation>> opsOnPrepare,
                    Set<String> initialFailedStages,
                    Set<String> failedOnPrepare) {
      SparkExecutionContext delegate = (SparkExecutionContext) Proxy.newProxyInstance(
        SparkExecutionContext.class.getClassLoader(),
        new Class<?>[]{SparkExecutionContext.class},
        (proxy, method, args) -> {
          if ("record".equals(method.getName())) {
            @SuppressWarnings("unchecked")
            Collection<? extends Operation> ops = (Collection<? extends Operation>) args[0];
            recorded.addAll(ops);
          } else if ("flushLineage".equals(method.getName())) {
            flushCalls++;
          }
          return null;
        });
      JavaSparkExecutionContext sec = new DefaultJavaSparkExecutionContext(delegate);
      SparkStreamingPreparer preparer = new SparkStreamingPreparer(null, NoopMetrics.INSTANCE, null, null, null, sec) {
        private Set<String> currentFailedStages = initialFailedStages;

        {
          this.stageOperations = initialOperations;
        }

        @Override
        public List<Finisher> prepare(PhaseSpec phaseSpec) {
          prepareCalls++;
          this.stageOperations = opsOnPrepare;
          this.currentFailedStages = failedOnPrepare;
          return Collections.emptyList();
        }

        @Override
        public Set<String> getFailedStages() {
          return currentFailedStages;
        }
      };
      this.recorder = new SparkFieldLineageRecorder(sec, PIPELINE_PHASE, PIPELINE_SPEC, preparer);
    }
  }
}
