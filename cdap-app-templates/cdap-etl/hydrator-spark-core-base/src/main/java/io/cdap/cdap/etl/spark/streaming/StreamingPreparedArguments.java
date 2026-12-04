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
 * Driver-side registry of runtime arguments added by stages during streaming pipeline startup
 * {@code prepareRun()}.
 *
 * <p>Unlike Batch pipelines, Realtime pipelines do not execute inside a Workflow and therefore have
 * no {@link io.cdap.cdap.api.workflow.WorkflowToken}. Keeping driver-prepared arguments in a
 * {@link RunId}-keyed map on the driver JVM allows fresh runs, restored Spark checkpoints, and
 * State-Store micro-batches to overlay trusted driver-prepared arguments over user runtime
 * arguments without changing serialized fields on Spark-checkpointed closures.
 */
public final class StreamingPreparedArguments {
  private static final ConcurrentMap<String, Map<String, String>> RUN_PREPARED_ARGUMENTS = new ConcurrentHashMap<>();

  private StreamingPreparedArguments() {
  }

  /**
   * Registers arguments added during driver startup {@code prepareRun()} for the given run.
   */
  public static void put(@Nullable RunId runId, @Nullable Map<String, String> preparedArguments) {
    if (runId == null) {
      return;
    }
    if (preparedArguments == null || preparedArguments.isEmpty()) {
      RUN_PREPARED_ARGUMENTS.remove(runId.getId());
      return;
    }
    RUN_PREPARED_ARGUMENTS.put(runId.getId(), Collections.unmodifiableMap(new HashMap<>(preparedArguments)));
  }

  /**
   * Returns a mutable-safe map combining runtime arguments from {@code sec} with any
   * driver-prepared arguments registered for {@code sec.getRunId()}. Driver-prepared arguments
   * take precedence over user runtime arguments, matching Batch {@code WorkflowToken} semantics.
   */
  public static Map<String, String> mergeWithRuntimeArgs(JavaSparkExecutionContext sec) {
    Map<String, String> baseArgs = new BasicArguments(sec).asMap();
    RunId runId = sec.getRunId();
    if (runId == null) {
      return baseArgs;
    }
    Map<String, String> preparedArgs = RUN_PREPARED_ARGUMENTS.get(runId.getId());
    if (preparedArgs == null || preparedArgs.isEmpty()) {
      return baseArgs;
    }
    Map<String, String> merged = new HashMap<>(baseArgs);
    merged.putAll(preparedArgs);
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
}
