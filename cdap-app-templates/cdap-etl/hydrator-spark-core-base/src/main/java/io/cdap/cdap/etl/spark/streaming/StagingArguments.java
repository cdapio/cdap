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

import io.cdap.cdap.api.spark.JavaSparkExecutionContext;
import io.cdap.cdap.etl.common.BasicArguments;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;

/**
 * {@link BasicArguments} wrapper that shares committed non-sink writes across stages during driver
 * startup {@code prepareRun()} while recording each stage's own {@code set()} writes separately.
 * Writes from failed stages or sink stages are discarded instead of polluting shared or recorded
 * arguments.
 */
public final class StagingArguments extends BasicArguments {
  private final BasicArguments sharedDriverArguments;
  private final Map<String, Map<String, String>> preparedArgumentsByStage = new HashMap<>();
  private BasicArguments currentStageArguments;

  /**
   * Creates staging arguments initialized with runtime arguments from {@code sec}.
   */
  public StagingArguments(JavaSparkExecutionContext sec) {
    super(Collections.emptyMap());
    this.sharedDriverArguments = new BasicArguments(sec);
    this.currentStageArguments = sharedDriverArguments;
  }

  void beginStage() {
    currentStageArguments = new BasicArguments(sharedDriverArguments.asMap());
  }

  void commitStage(String stageName) {
    if (currentStageArguments == sharedDriverArguments) {
      return;
    }
    Map<String, String> writtenByStage = currentStageArguments.getAddedArguments();
    if (!writtenByStage.isEmpty()) {
      writtenByStage.forEach(sharedDriverArguments::set);
      preparedArgumentsByStage.put(stageName, Collections.unmodifiableMap(new HashMap<>(writtenByStage)));
    }
  }

  void clearStage() {
    currentStageArguments = sharedDriverArguments;
  }

  public Map<String, Map<String, String>> getPreparedArgumentsByStage() {
    return Collections.unmodifiableMap(preparedArgumentsByStage);
  }

  @Override
  public boolean has(String name) {
    return currentStageArguments.has(name);
  }

  @Override
  public String get(String name) {
    return currentStageArguments.get(name);
  }

  @Override
  public void set(String name, String value) {
    currentStageArguments.set(name, value);
  }

  @Override
  public Map<String, String> asMap() {
    return currentStageArguments.asMap();
  }

  @Override
  public Iterator<Map.Entry<String, String>> iterator() {
    return currentStageArguments.iterator();
  }

  @Override
  public Map<String, String> getAddedArguments() {
    return currentStageArguments.getAddedArguments();
  }
}
