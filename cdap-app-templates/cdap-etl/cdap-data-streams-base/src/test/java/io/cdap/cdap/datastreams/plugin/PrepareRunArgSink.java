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
import io.cdap.cdap.api.data.batch.Output;
import io.cdap.cdap.api.data.format.StructuredRecord;
import io.cdap.cdap.api.data.schema.Schema;
import io.cdap.cdap.api.dataset.lib.KeyValue;
import io.cdap.cdap.api.plugin.PluginConfig;
import io.cdap.cdap.etl.api.Emitter;
import io.cdap.cdap.etl.api.batch.BatchRuntimeContext;
import io.cdap.cdap.etl.api.batch.BatchSink;
import io.cdap.cdap.etl.api.batch.BatchSinkContext;
import io.cdap.cdap.etl.mock.batch.MockExternalSink;
import io.cdap.cdap.etl.proto.v2.ETLPlugin;
import io.cdap.cdap.format.StructuredRecordStringConverter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Map;
import org.apache.hadoop.io.NullWritable;

/**
 * Test {@link BatchSink} that sets a runtime argument during per-batch {@link #prepareRun(BatchSinkContext)}
 * and includes the resolved argument from {@link #initialize(BatchRuntimeContext)} in written records.
 */
@Plugin(type = BatchSink.PLUGIN_TYPE)
@Name(PrepareRunArgSink.NAME)
public class PrepareRunArgSink extends BatchSink<StructuredRecord, NullWritable, String> {
  public static final String NAME = "PrepareRunArgSink";
  public static final String ARG_KEY = "test.sink.prepared.config";

  private final Config config;
  private String resolvedConfig;

  public PrepareRunArgSink(Config config) {
    this.config = config;
  }

  @Override
  public void prepareRun(BatchSinkContext context) throws Exception {
    String value = new String(Files.readAllBytes(Paths.get(config.configFilePath)), StandardCharsets.UTF_8).trim();
    context.getArguments().set(ARG_KEY, value);
    context.addOutput(Output.of(config.alias, new MockExternalSink.Provider(config.dirName)));
  }

  @Override
  public void initialize(BatchRuntimeContext context) throws Exception {
    super.initialize(context);
    resolvedConfig = context.getArguments().get(ARG_KEY);
    if (resolvedConfig == null || resolvedConfig.isEmpty()) {
      throw new IllegalArgumentException(
        String.format("Prepared sink runtime argument '%s' is missing or empty.", ARG_KEY));
    }
  }

  @Override
  public void transform(StructuredRecord input, Emitter<KeyValue<NullWritable, String>> emitter) throws Exception {
    StructuredRecord output = StructuredRecord.builder(getOutputSchema())
      .set("id", input.get("id"))
      .set("config", resolvedConfig)
      .build();
    emitter.emit(new KeyValue<>(NullWritable.get(), StructuredRecordStringConverter.toJsonString(output)));
  }

  public static Schema getOutputSchema() {
    return Schema.recordOf(
      "sink.prepared.out",
      Schema.Field.of("id", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("config", Schema.of(Schema.Type.STRING)));
  }

  public static ETLPlugin getPlugin(String alias, String dirName, String configFilePath) {
    Map<String, String> properties = new HashMap<>();
    properties.put("alias", alias);
    properties.put("dirName", dirName);
    properties.put("configFilePath", configFilePath);
    return new ETLPlugin(NAME, BatchSink.PLUGIN_TYPE, properties, null);
  }

  /**
   * Config for {@link PrepareRunArgSink}.
   */
  public static class Config extends PluginConfig {
    private String alias;
    private String dirName;
    private String configFilePath;
  }
}
