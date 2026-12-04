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

package io.cdap.cdap.datastreams.plugin;

import io.cdap.cdap.api.annotation.Name;
import io.cdap.cdap.api.annotation.Plugin;
import io.cdap.cdap.api.data.format.StructuredRecord;
import io.cdap.cdap.api.data.schema.Schema;
import io.cdap.cdap.api.plugin.PluginConfig;
import io.cdap.cdap.etl.api.Emitter;
import io.cdap.cdap.etl.api.PipelineConfigurer;
import io.cdap.cdap.etl.api.StageSubmitterContext;
import io.cdap.cdap.etl.api.Transform;
import io.cdap.cdap.etl.api.TransformContext;
import io.cdap.cdap.etl.proto.v2.ETLPlugin;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Map;

/**
 * Test {@link Transform} that mirrors Wrangler's driver-to-worker argument contract:
 * reads a config value from a file in {@link #prepareRun(StageSubmitterContext)}, writes it into
 * {@code context.getArguments()}, and requires that value during {@link #initialize(TransformContext)}.
 */
@Plugin(type = Transform.PLUGIN_TYPE)
@Name(PrepareRunArgTransform.NAME)
public class PrepareRunArgTransform extends Transform<StructuredRecord, StructuredRecord> {
  public static final String NAME = "PrepareRunArgTransform";
  public static final String ARG_KEY = "test.prepared.config";
  public static final String FAIL_MARKER = "FAIL";

  private final Config config;
  private String resolvedConfig;

  public PrepareRunArgTransform(Config config) {
    this.config = config;
  }

  @Override
  public void configurePipeline(PipelineConfigurer pipelineConfigurer) {
    Schema inputSchema = pipelineConfigurer.getStageConfigurer().getInputSchema();
    if (inputSchema != null) {
      pipelineConfigurer.getStageConfigurer().setOutputSchema(getOutputSchema());
    }
  }

  @Override
  public void prepareRun(StageSubmitterContext context) throws Exception {
    String value = new String(Files.readAllBytes(Paths.get(config.configFilePath)), StandardCharsets.UTF_8).trim();
    if (FAIL_MARKER.equals(value)) {
      throw new IllegalStateException("Simulated prepareRun failure");
    }
    context.getArguments().set(ARG_KEY, value);
  }

  @Override
  public void initialize(TransformContext context) {
    resolvedConfig = context.getArguments().get(ARG_KEY);
    if (resolvedConfig == null || resolvedConfig.isEmpty()) {
      throw new IllegalArgumentException(
        String.format("Prepared runtime argument '%s' is missing or empty.", ARG_KEY));
    }
  }

  @Override
  public void transform(StructuredRecord input, Emitter<StructuredRecord> emitter) {
    emitter.emit(StructuredRecord.builder(getOutputSchema())
                   .set("id", input.get("id"))
                   .set("config", resolvedConfig)
                   .build());
  }

  public static Schema getOutputSchema() {
    return Schema.recordOf(
      "prepared.out",
      Schema.Field.of("id", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("config", Schema.of(Schema.Type.STRING)));
  }

  public static ETLPlugin getPlugin(String configFilePath) {
    Map<String, String> properties = new HashMap<>();
    properties.put("configFilePath", configFilePath);
    return new ETLPlugin(NAME, Transform.PLUGIN_TYPE, properties, null);
  }

  /**
   * Config for {@link PrepareRunArgTransform}.
   */
  public static class Config extends PluginConfig {
    private String configFilePath;
  }
}
