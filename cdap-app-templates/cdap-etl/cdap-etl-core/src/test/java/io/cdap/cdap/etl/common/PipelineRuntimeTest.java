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

package io.cdap.cdap.etl.common;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.cdap.cdap.api.RuntimeContext;
import io.cdap.cdap.api.app.ApplicationSpecification;
import io.cdap.cdap.api.artifact.ArtifactId;
import io.cdap.cdap.api.artifact.ArtifactScope;
import io.cdap.cdap.api.artifact.ArtifactVersion;
import io.cdap.cdap.api.mapreduce.MapReduceTaskContext;
import io.cdap.cdap.api.preview.DataTracer;
import io.cdap.cdap.etl.api.StageContext;
import io.cdap.cdap.etl.api.Transform;
import io.cdap.cdap.etl.api.lineage.field.FieldOperation;
import io.cdap.cdap.etl.proto.v2.spec.PluginSpec;
import io.cdap.cdap.etl.proto.v2.spec.StageSpec;
import java.util.Collections;
import java.util.List;
import javax.annotation.Nullable;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

/**
 * Unit tests for preview mode detection in {@link PipelineRuntime}, {@link AbstractStageContext},
 * and {@link StageContext}.
 */
public class PipelineRuntimeTest {

  private static final String APP_NAME = "testPipeline";
  private static final StageSpec STAGE_SPEC = StageSpec.builder(
      "transform",
      new PluginSpec(Transform.PLUGIN_TYPE, "mockTransform", Collections.emptyMap(),
                     new ArtifactId("mock", new ArtifactVersion("1.0.0"), ArtifactScope.USER)))
    .build();

  @Test
  public void testIsPreviewEnabledWithNullContext() {
    // Arrange
    RuntimeContext context = null;

    // Act
    boolean previewEnabled = PipelineRuntime.isPreviewEnabled(context);

    // Assert
    Assert.assertFalse(previewEnabled);
  }

  @Test
  public void testIsPreviewEnabledWithNullAppSpec() {
    // Arrange
    RuntimeContext context = mock(RuntimeContext.class);
    when(context.getApplicationSpecification()).thenReturn(null);

    // Act
    boolean previewEnabled = PipelineRuntime.isPreviewEnabled(context);

    // Assert
    Assert.assertFalse(previewEnabled);
  }

  @Test
  public void testIsPreviewEnabledWithNullDataTracer() {
    // Arrange
    RuntimeContext context = createMockRuntimeContext(RuntimeContext.class, null);

    // Act
    boolean previewEnabled = PipelineRuntime.isPreviewEnabled(context);

    // Assert
    Assert.assertFalse(previewEnabled);
  }

  @Test
  public void testIsPreviewEnabledWithDisabledDataTracer() {
    // Arrange
    DataTracer dataTracer = mock(DataTracer.class);
    when(dataTracer.isEnabled()).thenReturn(false);
    RuntimeContext context = createMockRuntimeContext(RuntimeContext.class, dataTracer);

    // Act
    boolean previewEnabled = PipelineRuntime.isPreviewEnabled(context);

    // Assert
    Assert.assertFalse(previewEnabled);
  }

  @Test
  public void testIsPreviewEnabledWithEnabledDataTracer() {
    // Arrange
    DataTracer dataTracer = mock(DataTracer.class);
    when(dataTracer.isEnabled()).thenReturn(true);
    RuntimeContext context = createMockRuntimeContext(RuntimeContext.class, dataTracer);

    // Act
    boolean previewEnabled = PipelineRuntime.isPreviewEnabled(context);

    // Assert
    Assert.assertTrue(previewEnabled);
  }

  @Test
  public void testStageContextPreviewEnabledFromRuntimeContext() {
    // Arrange
    DataTracer dataTracer = mock(DataTracer.class);
    when(dataTracer.isEnabled()).thenReturn(true);
    MapReduceTaskContext taskContext = createMockRuntimeContext(MapReduceTaskContext.class, dataTracer);
    when(taskContext.getNamespace()).thenReturn("default");
    when(taskContext.getLogicalStartTime()).thenReturn(1000L);
    PipelineRuntime runtime = new PipelineRuntime(taskContext, NoopMetrics.INSTANCE,
                                                  new BasicArguments(Collections.emptyMap()));
    StageContext stageContext = createStageContext(runtime);

    // Act
    boolean previewEnabled = stageContext.isPreviewEnabled();

    // Assert
    Assert.assertTrue(previewEnabled);
  }

  @Test
  public void testStageContextPreviewDisabledFromRuntimeContext() {
    // Arrange
    DataTracer dataTracer = mock(DataTracer.class);
    when(dataTracer.isEnabled()).thenReturn(false);
    MapReduceTaskContext taskContext = createMockRuntimeContext(MapReduceTaskContext.class, dataTracer);
    when(taskContext.getNamespace()).thenReturn("default");
    when(taskContext.getLogicalStartTime()).thenReturn(1000L);
    PipelineRuntime runtime = new PipelineRuntime(taskContext, NoopMetrics.INSTANCE,
                                                  new BasicArguments(Collections.emptyMap()));
    StageContext stageContext = createStageContext(runtime);

    // Act
    boolean previewEnabled = stageContext.isPreviewEnabled();

    // Assert
    Assert.assertFalse(previewEnabled);
  }

  @Test
  public void testStageContextDefaultIsPreviewEnabled() {
    // Arrange
    StageContext stageContext = mock(StageContext.class, Mockito.CALLS_REAL_METHODS);

    // Act
    boolean previewEnabled = stageContext.isPreviewEnabled();

    // Assert
    Assert.assertFalse(previewEnabled);
  }

  private static <T extends RuntimeContext> T createMockRuntimeContext(Class<T> contextClass,
                                                                       @Nullable DataTracer dataTracer) {
    T context = mock(contextClass);
    ApplicationSpecification appSpec = mock(ApplicationSpecification.class);
    when(appSpec.getName()).thenReturn(APP_NAME);
    when(context.getApplicationSpecification()).thenReturn(appSpec);
    when(context.getDataTracer(APP_NAME)).thenReturn(dataTracer);
    return context;
  }

  private static StageContext createStageContext(PipelineRuntime runtime) {
    return new AbstractStageContext(runtime, STAGE_SPEC) {
      @Override
      public void record(List<FieldOperation> operations) {
        // no-op for test
      }
    };
  }
}
