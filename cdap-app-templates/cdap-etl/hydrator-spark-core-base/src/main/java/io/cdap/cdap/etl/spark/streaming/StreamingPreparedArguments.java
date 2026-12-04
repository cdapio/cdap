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
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import javax.annotation.Nullable;
import org.apache.twill.api.RunId;

/**
 * Driver-side registry of per-stage runtime arguments added by stages during streaming pipeline
 * startup {@code prepareRun()}.
 *
 * <p>Each stage's prepared arguments are stored under its stage name and exposed only to that
 * stage, preventing sinks, failed stages, or other stages from polluting unrelated stages while
 * allowing fresh runs, restored Spark checkpoints, and State-Store micro-batches to overlay
 * trusted driver-prepared arguments over user runtime arguments.
 */
public final class StreamingPreparedArguments {
  private static final ConcurrentMap<String, RunPreparedArguments> RUN_PREPARED_ARGUMENTS =
    new ConcurrentHashMap<>();

  private StreamingPreparedArguments() {
  }

  /**
   * Registers per-stage arguments added during driver startup {@code prepareRun()} for the given run.
   */
  public static void put(@Nullable RunId runId,
                         @Nullable Map<String, Map<String, String>> argumentsByStage) {
    if (runId == null) {
      return;
    }
    if (argumentsByStage == null || argumentsByStage.isEmpty()) {
      RUN_PREPARED_ARGUMENTS.remove(runId.getId());
      return;
    }
    RUN_PREPARED_ARGUMENTS.put(runId.getId(), new RunPreparedArguments(argumentsByStage));
  }

  /**
   * Returns a mutable-safe map combining runtime arguments from {@code sec} with any
   * driver-prepared arguments registered for {@code stageName} under {@code sec.getRunId()}.
   * Driver-prepared arguments take precedence over user runtime arguments for that stage.
   */
  public static Map<String, String> mergeWithRuntimeArgs(JavaSparkExecutionContext sec,
                                                         @Nullable String stageName) {
    Map<String, String> baseArgs = new BasicArguments(sec).asMap();
    RunId runId = sec.getRunId();
    RunPreparedArguments preparedArgs = runId == null ? null : RUN_PREPARED_ARGUMENTS.get(runId.getId());
    Map<String, String> stageArgs = preparedArgs == null ? null : preparedArgs.getStageArgs(stageName);
    if (stageArgs == null || stageArgs.isEmpty()) {
      return baseArgs;
    }
    Map<String, String> merged = new HashMap<>(baseArgs);
    merged.putAll(stageArgs);
    return Collections.unmodifiableMap(merged);
  }

  /**
   * Removes any driver-prepared arguments registered for the given run.
   */
  public static void remove(@Nullable RunId runId) {
    if (runId == null) {
      return;
    }
    RUN_PREPARED_ARGUMENTS.remove(runId.getId());
  }

  private static final class RunPreparedArguments {
    private final Map<String, Map<String, String>> snapshotByStage = new HashMap<>();

    private RunPreparedArguments(Map<String, Map<String, String>> argumentsByStage) {
      argumentsByStage.forEach((stageName, stageArgs) -> {
        if (stageName != null && stageArgs != null && !stageArgs.isEmpty()) {
          snapshotByStage.put(stageName, Collections.unmodifiableMap(new HashMap<>(stageArgs)));
        }
      });
    }

    @Nullable
    private Map<String, String> getStageArgs(@Nullable String stageName) {
      return snapshotByStage.get(stageName);
    }
  }
}
