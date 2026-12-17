/*
 * Copyright © 2016 Cask Data, Inc.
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
import com.google.gson.Gson;
import io.cdap.cdap.api.app.AppStateStore;
import io.cdap.cdap.api.artifact.ArtifactSummary;
import io.cdap.cdap.api.data.format.StructuredRecord;
import io.cdap.cdap.api.data.schema.Schema;
import io.cdap.cdap.api.dataset.lib.CloseableIterator;
import io.cdap.cdap.api.dataset.table.Table;
import io.cdap.cdap.api.lineage.field.EndPoint;
import io.cdap.cdap.api.messaging.Message;
import io.cdap.cdap.api.messaging.MessageFetcher;
import io.cdap.cdap.api.messaging.TopicNotFoundException;
import io.cdap.cdap.common.app.RunIds;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.utils.DirUtils;
import io.cdap.cdap.common.utils.Tasks;
import io.cdap.cdap.data2.metadata.lineage.AccessType;
import io.cdap.cdap.data2.metadata.lineage.Lineage;
import io.cdap.cdap.data2.metadata.lineage.Relation;
import io.cdap.cdap.datastreams.plugin.PrepareRunArgSink;
import io.cdap.cdap.datastreams.plugin.PrepareRunArgTransform;
import io.cdap.cdap.etl.api.Alert;
import io.cdap.cdap.etl.mock.alert.NullAlertTransform;
import io.cdap.cdap.etl.mock.alert.TMSAlertPublisher;
import io.cdap.cdap.etl.mock.batch.MockExternalSink;
import io.cdap.cdap.etl.mock.batch.MockSink;
import io.cdap.cdap.etl.mock.batch.aggregator.FieldCountAggregator;
import io.cdap.cdap.etl.mock.batch.aggregator.FieldCountReducibleAggregator;
import io.cdap.cdap.etl.mock.batch.aggregator.GroupFilterAggregator;
import io.cdap.cdap.etl.mock.batch.aggregator.IdentityAggregator;
import io.cdap.cdap.etl.mock.batch.joiner.DupeFlagger;
import io.cdap.cdap.etl.mock.batch.joiner.MockAutoJoiner;
import io.cdap.cdap.etl.mock.batch.joiner.MockJoiner;
import io.cdap.cdap.etl.mock.spark.Window;
import io.cdap.cdap.etl.mock.spark.compute.StringValueFilterCompute;
import io.cdap.cdap.etl.mock.spark.streaming.MockSource;
import io.cdap.cdap.etl.mock.spark.streaming.MockStreamingEventSource;
import io.cdap.cdap.etl.mock.test.HydratorTestBase;
import io.cdap.cdap.etl.mock.transform.FilterErrorTransform;
import io.cdap.cdap.etl.mock.transform.FlattenErrorTransform;
import io.cdap.cdap.etl.mock.transform.IdentityTransform;
import io.cdap.cdap.etl.mock.transform.IntValueFilterTransform;
import io.cdap.cdap.etl.mock.transform.NullFieldSplitterTransform;
import io.cdap.cdap.etl.mock.transform.RecoveringTransform;
import io.cdap.cdap.etl.mock.transform.SleepTransform;
import io.cdap.cdap.etl.mock.transform.StringValueFilterTransform;
import io.cdap.cdap.etl.proto.v2.DataStreamsConfig;
import io.cdap.cdap.etl.proto.v2.ETLStage;
import io.cdap.cdap.etl.spark.Compat;
import io.cdap.cdap.metadata.DatasetFieldLineageSummary;
import io.cdap.cdap.metadata.FieldLineageAdmin;
import io.cdap.cdap.metadata.FieldRelation;
import io.cdap.cdap.metadata.LineageAdmin;
import io.cdap.cdap.proto.ProgramRunStatus;
import io.cdap.cdap.proto.artifact.AppRequest;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.ArtifactId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramId;
import io.cdap.cdap.test.ApplicationManager;
import io.cdap.cdap.test.DataSetManager;
import io.cdap.cdap.test.MetricsManager;
import io.cdap.cdap.test.SparkManager;
import io.cdap.cdap.test.TestConfiguration;
import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.twill.api.RunId;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

/**
 *
 */
public class DataStreamsTest extends HydratorTestBase {
  private static final Gson GSON = new Gson();
  private static final ArtifactId APP_ARTIFACT_ID = NamespaceId.DEFAULT.artifact("app", "1.0.0");
  private static final ArtifactSummary APP_ARTIFACT = new ArtifactSummary("app", "1.0.0");
  private static String checkpointDir;
  private static int startCount;
  @ClassRule
  public static final TestConfiguration CONFIG = new TestConfiguration(Constants.AppFabric.SPARK_COMPAT,
                                                                       Compat.SPARK_COMPAT);

  @BeforeClass
  public static void setupTest() throws Exception {
    if (startCount++ > 0) {
      return;
    }

    setupStreamingArtifacts(APP_ARTIFACT_ID, DataStreamsApp.class);
    addPluginArtifact(NamespaceId.DEFAULT.artifact("prep-arg-plugin", "1.0.0"), APP_ARTIFACT_ID,
                      PrepareRunArgTransform.class, PrepareRunArgSink.class);
    checkpointDir = "file://" + TMP_FOLDER.getRoot().toPath().toString();
  }

  @Test
  public void testLineageWithMacros() throws Exception {
    Schema schema = Schema.recordOf(
      "test",
      Schema.Field.of("key", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("value", Schema.of(Schema.Type.STRING))
    );

    List<StructuredRecord> input = ImmutableList.of(
      StructuredRecord.builder(schema).set("key", "key1").set("value", "value1").build(),
      StructuredRecord.builder(schema).set("key", "key2").set("value", "value2").build());

    String srcName = "lineageSource";
    String sinkName1 = "lineageOutput1";
    String sinkName2 = "lineageOutput2";

    DataStreamsConfig etlConfig = DataStreamsConfig.builder()
      .addStage(new ETLStage("source", MockSource.getPlugin(schema, input, 0L, srcName)))
      .addStage(new ETLStage("sink", MockSink.getPlugin("${output}")))
      .addStage(new ETLStage("identity", IdentityTransform.getPlugin()))
      .addConnection("source", "identity")
      .addConnection("identity", "sink")
      .setCheckpointDir(checkpointDir)
      .setBatchInterval("1s")
      .build();

    ApplicationId appId = NamespaceId.DEFAULT.app("lineageApp");
    AppRequest<DataStreamsConfig> appRequest = new AppRequest<>(APP_ARTIFACT, etlConfig);
    ApplicationManager appManager = deployApplication(appId, appRequest);
    ProgramId spark = appId.spark(DataStreamsSparkLauncher.NAME);

    RunId runId = testLineageWithMacro(appManager, new HashSet<>(input), sinkName1);

    FieldLineageAdmin fieldAdmin = getFieldLineageAdmin();
    LineageAdmin lineageAdmin = getLineageAdmin();

    // wait for the lineage get populated
    Tasks.waitFor(true, () -> {
      Lineage dsLineage = lineageAdmin.computeLineage(NamespaceId.DEFAULT.dataset(srcName),
                                                      0, System.currentTimeMillis(), 1, "workflow");
      DatasetFieldLineageSummary fll =
        fieldAdmin.getDatasetFieldLineage(Constants.FieldLineage.Direction.BOTH, EndPoint.of("default", srcName),
                                          0, System.currentTimeMillis());
      return dsLineage.getRelations().size() == 2 && !fll.getOutgoing().isEmpty();
    }, 10, TimeUnit.SECONDS);

    Lineage lineage = lineageAdmin.computeLineage(NamespaceId.DEFAULT.dataset(srcName),
                                                  0, System.currentTimeMillis(), 1, "workflow");

    Set<Relation> expectedLineage =
      ImmutableSet.of(new Relation(NamespaceId.DEFAULT.dataset(srcName), spark, AccessType.READ, runId),
                      new Relation(NamespaceId.DEFAULT.dataset(sinkName1), spark, AccessType.WRITE, runId));
    Assert.assertEquals(expectedLineage, lineage.getRelations());

    DatasetFieldLineageSummary summary =
      fieldAdmin.getDatasetFieldLineage(Constants.FieldLineage.Direction.BOTH, EndPoint.of("default", srcName),
                                        0, System.currentTimeMillis());
    Assert.assertEquals(NamespaceId.DEFAULT.dataset(srcName), summary.getDatasetId());
    Assert.assertEquals(ImmutableSet.of("key", "value"), summary.getFields());
    Assert.assertTrue(summary.getIncoming().isEmpty());
    Set<DatasetFieldLineageSummary.FieldLineageRelations> outgoing = summary.getOutgoing();
    Assert.assertEquals(1, outgoing.size());

    Set<DatasetFieldLineageSummary.FieldLineageRelations> expectedRelations =
      Collections.singleton(
        new DatasetFieldLineageSummary.FieldLineageRelations(NamespaceId.DEFAULT.dataset(sinkName1), 2,
                                                             ImmutableSet.of(new FieldRelation("key", "key"),
                                                                             new FieldRelation("value", "value"))));
    Assert.assertEquals(expectedRelations, outgoing);

    // here sleep for 1 seconds to start the second run because the dataset lineage is storing based on unit second
    TimeUnit.SECONDS.sleep(1);
    long startTimeMillis = System.currentTimeMillis();
    runId = testLineageWithMacro(appManager, new HashSet<>(input), sinkName2);

    // wait for the lineage get populated
    Tasks.waitFor(true, () -> {
      Lineage dsLineage = lineageAdmin.computeLineage(NamespaceId.DEFAULT.dataset(srcName),
                                                      startTimeMillis, System.currentTimeMillis(), 1, "workflow");
      long end = System.currentTimeMillis();
      DatasetFieldLineageSummary fll =
        fieldAdmin.getDatasetFieldLineage(Constants.FieldLineage.Direction.BOTH, EndPoint.of("default", srcName),
                                          startTimeMillis, end);
      return dsLineage.getRelations().size() == 2 && !fll.getOutgoing().isEmpty();
    }, 10, TimeUnit.SECONDS);

    lineage = lineageAdmin.computeLineage(NamespaceId.DEFAULT.dataset(srcName),
                                          startTimeMillis, System.currentTimeMillis(), 1, "workflow");

    expectedLineage =
      ImmutableSet.of(new Relation(NamespaceId.DEFAULT.dataset(srcName), spark, AccessType.READ, runId),
                      new Relation(NamespaceId.DEFAULT.dataset(sinkName2), spark, AccessType.WRITE, runId));
    Assert.assertEquals(expectedLineage, lineage.getRelations());

    summary =
      fieldAdmin.getDatasetFieldLineage(Constants.FieldLineage.Direction.BOTH, EndPoint.of("default", srcName),
                                        startTimeMillis, System.currentTimeMillis());
    Assert.assertEquals(NamespaceId.DEFAULT.dataset(srcName), summary.getDatasetId());
    Assert.assertEquals(ImmutableSet.of("key", "value"), summary.getFields());
    Assert.assertTrue(summary.getIncoming().isEmpty());
    outgoing = summary.getOutgoing();
    Assert.assertEquals(1, outgoing.size());

    expectedRelations =
      Collections.singleton(
        new DatasetFieldLineageSummary.FieldLineageRelations(NamespaceId.DEFAULT.dataset(sinkName2), 2,
                                                             ImmutableSet.of(new FieldRelation("key", "key"),
                                                                             new FieldRelation("value", "value"))));
    Assert.assertEquals(expectedRelations, outgoing);
  }

  private RunId testLineageWithMacro(ApplicationManager appManager,
                                    Set<StructuredRecord> expected, String outputName) throws Exception {
    SparkManager sparkManager = appManager.getSparkManager(DataStreamsSparkLauncher.NAME);
    sparkManager.start(Collections.singletonMap("output", outputName));
    sparkManager.waitForRun(ProgramRunStatus.RUNNING, 10, TimeUnit.SECONDS);

    // since dataset name is a macro, the dataset isn't created until it is needed. Wait for it to exist
    Tasks.waitFor(true, () -> getDataset(outputName).get() != null, 1, TimeUnit.MINUTES);

    DataSetManager<Table> outputManager = getDataset(outputName);
    Tasks.waitFor(
      true,
      () -> {
        outputManager.flush();
        Set<StructuredRecord> outputRecords = new HashSet<>(MockSink.readOutput(outputManager));
        return expected.equals(outputRecords);
      },
      1,
      TimeUnit.MINUTES);

    sparkManager.stop();
    sparkManager.waitForStopped(10, TimeUnit.SECONDS);
    return RunIds.fromString(sparkManager.getHistory().iterator().next().getPid());
  }

  @Test
  public void testSourceMacrosWithoutAllowFlagFails() throws Exception {
    Schema schema = Schema.recordOf("test", Schema.Field.of("id", Schema.of(Schema.Type.STRING)));
    String outputName = UUID.randomUUID().toString();
    DataStreamsConfig etlConfig = DataStreamsConfig.builder()
        .addStage(new ETLStage("source",
            MockSource.getPlugin(schema, Collections.emptyList(), 1L, "${logicalStartTime()}")))
        .addStage(new ETLStage("sink", MockSink.getPlugin(outputName)))
        .setBatchInterval("1s")
        .addConnection("source", "sink")
        .build();

    ApplicationId appId = NamespaceId.DEFAULT.app("sourceMacroFailsTest");
    AppRequest<DataStreamsConfig> appRequest = new AppRequest<>(APP_ARTIFACT, etlConfig);
    ApplicationManager appManager = deployApplication(appId, appRequest);

    Map<String, String> runtimeArgs = new HashMap<>();
    SparkManager sparkManager = appManager.getSparkManager(DataStreamsSparkLauncher.NAME);
    sparkManager.start(runtimeArgs);
    sparkManager.waitForRun(ProgramRunStatus.FAILED, 10, TimeUnit.SECONDS);
  }

  @Test
  public void testSourceMacrosWithAllowFlag() throws Exception {
    Schema schema = Schema.recordOf("test", Schema.Field.of("id", Schema.of(Schema.Type.STRING)));
    List<StructuredRecord> input = new ArrayList<>();
    input.add(StructuredRecord.builder(schema).set("id", "123").build());

    String outputName = UUID.randomUUID().toString();
    DataStreamsConfig etlConfig = DataStreamsConfig.builder()
        .addStage(new ETLStage("source",
            MockSource.getPlugin(schema, input, 1L, "${logicalStartTime()}")))
        .addStage(new ETLStage("sink", MockSink.getPlugin(outputName)))
        .setBatchInterval("1s")
        .addConnection("source", "sink")
        .build();

    ApplicationId appId = NamespaceId.DEFAULT.app("sourceMacroTest");
    AppRequest<DataStreamsConfig> appRequest = new AppRequest<>(APP_ARTIFACT, etlConfig);
    ApplicationManager appManager = deployApplication(appId, appRequest);

    Map<String, String> runtimeArgs = new HashMap<>();
    runtimeArgs.put(io.cdap.cdap.etl.common.Constants.CDAP_STREAMING_ALLOW_SOURCE_MACROS, "true");
    SparkManager sparkManager = appManager.getSparkManager(DataStreamsSparkLauncher.NAME);
    sparkManager.start(runtimeArgs);
    sparkManager.waitForRun(ProgramRunStatus.RUNNING, 10, TimeUnit.SECONDS);

    DataSetManager<Table> outputManager = getDataset(outputName);
    Tasks.waitFor(
        true,
        () -> {
          outputManager.flush();
          return input.equals(MockSink.readOutput(outputManager));
        },
        1,
        TimeUnit.MINUTES);

    sparkManager.stop();
    sparkManager.waitForStopped(10, TimeUnit.SECONDS);
  }

  @Test
  public void testTransformComputeWithMacros() throws Exception {
    Schema schema = Schema.recordOf(
      "test",
      Schema.Field.of("id", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("name", Schema.of(Schema.Type.STRING))
    );
    List<StructuredRecord> input = new ArrayList<>();
    StructuredRecord samuelRecord = StructuredRecord.builder(schema).set("id", "123").set("name", "samuel").build();
    StructuredRecord jacksonRecord = StructuredRecord.builder(schema).set("id", "456").set("name", "jackson").build();
    StructuredRecord dwayneRecord = StructuredRecord.builder(schema).set("id", "789").set("name", "dwayne").build();
    StructuredRecord johnsonRecord = StructuredRecord.builder(schema).set("id", "0").set("name", "johnson").build();
    input.add(samuelRecord);
    input.add(jacksonRecord);
    input.add(dwayneRecord);
    input.add(johnsonRecord);

    DataStreamsConfig etlConfig = DataStreamsConfig.builder()
      .addStage(new ETLStage("source", MockSource.getPlugin(schema, input)))
      .addStage(new ETLStage("sink", MockSink.getPlugin("${output}")))
      .addStage(new ETLStage("filter1", StringValueFilterTransform.getPlugin("${field}", "${val1}")))
      .addStage(new ETLStage("filter2", StringValueFilterCompute.getPlugin("${field}", "${val2}")))
      .addStage(new ETLStage("sleep", SleepTransform.getPlugin(2L)))
      .addConnection("source", "sleep")
      .addConnection("sleep", "filter1")
      .addConnection("filter1", "filter2")
      .addConnection("filter2", "sink")
      .setBatchInterval("1s")
      .build();

    ApplicationId appId = NamespaceId.DEFAULT.app("simpleApp");
    AppRequest<DataStreamsConfig> appRequest = new AppRequest<>(APP_ARTIFACT, etlConfig);
    ApplicationManager appManager = deployApplication(appId, appRequest);

    Set<StructuredRecord> expected = new HashSet<>();
    expected.add(samuelRecord);
    expected.add(jacksonRecord);

    testTransformComputeRun(appManager, expected, "dwayne", "johnson", "macroOutput1");
    validateMetric(appId, "source.records.out", 4);
    validateMetric(appId, "sleep.records.in", 4);
    validateMetric(appId, "sleep.records.out", 4);
    validateMetric(appId, "filter1.records.in", 4);
    validateMetric(appId, "filter1.records.out", 3);
    validateMetric(appId, "filter2.records.in", 3);
    validateMetric(appId, "filter2.records.out", 2);
    validateMetric(appId, "sink.records.in", 2);
    Assert.assertTrue(getMetric(appId, "sleep." + io.cdap.cdap.etl.common.Constants.Metrics.TOTAL_TIME) > 0L);

    expected.clear();
    expected.add(dwayneRecord);
    expected.add(johnsonRecord);
    testTransformComputeRun(appManager, expected, "samuel", "jackson", "macroOutput2");
  }

  private void testTransformComputeRun(ApplicationManager appManager, final Set<StructuredRecord> expected,
                                       String val1, String val2, final String outputName) throws Exception {
    SparkManager sparkManager = appManager.getSparkManager(DataStreamsSparkLauncher.NAME);
    sparkManager.start(ImmutableMap.of("field", "name", "val1", val1, "val2", val2, "output", outputName));
    sparkManager.waitForRun(ProgramRunStatus.RUNNING, 10, TimeUnit.SECONDS);

    // since dataset name is a macro, the dataset isn't created until it is needed. Wait for it to exist
    Tasks.waitFor(true, () -> getDataset(outputName).get() != null, 1, TimeUnit.MINUTES);

    DataSetManager<Table> outputManager = getDataset(outputName);
    Tasks.waitFor(
      true,
      () -> {
        outputManager.flush();
        Set<StructuredRecord> outputRecords = new HashSet<>(MockSink.readOutput(outputManager));
        return expected.equals(outputRecords);
      },
      1,
      TimeUnit.MINUTES);

    sparkManager.stop();
    sparkManager.waitForStopped(10, TimeUnit.SECONDS);
  }

  @Test
  public void testAggregatorJoinerMacrosWithCheckpoints() throws Exception {
    testAggregatorJoinerMacrosWithCheckpoints(false);
    testAggregatorJoinerMacrosWithCheckpoints(true);
  }

  private void testAggregatorJoinerMacrosWithCheckpoints(boolean isReducibleAggregator) throws Exception {
    /*
                 |--> aggregator --> sink1
        users1 --|
                 |----|
                      |--> dupeFlagger --> sink2
        users2 -------|
     */
    Schema userSchema = Schema.recordOf(
      "user",
      Schema.Field.of("id", Schema.of(Schema.Type.LONG)),
      Schema.Field.of("name", Schema.of(Schema.Type.STRING)));


    List<StructuredRecord> users1 = ImmutableList.of(
      StructuredRecord.builder(userSchema).set("id", 1L).set("name", "Samuel").build(),
      StructuredRecord.builder(userSchema).set("id", 2L).set("name", "Dwayne").build(),
      StructuredRecord.builder(userSchema).set("id", 3L).set("name", "Terry").build());

    List<StructuredRecord> users2 = ImmutableList.of(
      StructuredRecord.builder(userSchema).set("id", 1L).set("name", "Samuel").build(),
      StructuredRecord.builder(userSchema).set("id", 2L).set("name", "Dwayne").build(),
      StructuredRecord.builder(userSchema).set("id", 4L).set("name", "Terry").build(),
      StructuredRecord.builder(userSchema).set("id", 5L).set("name", "Christopher").build());

    // The aggregator and the joiner work per micro-batch, so the records of both sources have to be processed in
    // the same batch. Align both sources to the batch interval so that they cannot race a batch boundary.
    long batchIntervalMillis = TimeUnit.SECONDS.toMillis(5);
    DataStreamsConfig pipelineConfig = DataStreamsConfig.builder()
      .setBatchInterval("5s")
      .addStage(new ETLStage("users1", MockSource.getPlugin(userSchema, users1, 0L, null, batchIntervalMillis)))
      .addStage(new ETLStage("users2", MockSource.getPlugin(userSchema, users2, 0L, null, batchIntervalMillis)))
      .addStage(new ETLStage("sink1", MockSink.getPlugin("sink1")))
      .addStage(new ETLStage("sink2", MockSink.getPlugin("sink2")))
      .addStage(new ETLStage("aggregator", isReducibleAggregator
        ? FieldCountReducibleAggregator.getPlugin("${aggfield}", "${aggType}") :
        FieldCountAggregator.getPlugin("${aggfield}", "${aggType}")))
      .addStage(new ETLStage("dupeFlagger", DupeFlagger.getPlugin("users1", "${flagField}")))
      .addConnection("users1", "aggregator")
      .addConnection("aggregator", "sink1")
      .addConnection("users1", "dupeFlagger")
      .addConnection("users2", "dupeFlagger")
      .addConnection("dupeFlagger", "sink2")
      .setCheckpointDir(checkpointDir)
      .build();

    AppRequest<DataStreamsConfig> appRequest = new AppRequest<>(APP_ARTIFACT, pipelineConfig);
    ApplicationId appId = NamespaceId.DEFAULT.app("ParallelAggJoinApp" + isReducibleAggregator);
    ApplicationManager appManager = deployApplication(appId, appRequest);

    // run it once with this set of macros
    Map<String, String> arguments = new HashMap<>();
    arguments.put("aggfield", "id");
    arguments.put("aggType", "long");
    arguments.put("flagField", "isDupe");

    SparkManager sparkManager = appManager.getSparkManager(DataStreamsSparkLauncher.NAME);
    sparkManager.start(arguments);
    sparkManager.waitForRun(ProgramRunStatus.RUNNING, 10, TimeUnit.SECONDS);

    DataSetManager<Table> sink1 = getDataset("sink1");
    DataSetManager<Table> sink2 = getDataset("sink2");

    Schema aggSchema = Schema.recordOf(
      "id.count",
      Schema.Field.of("id", Schema.of(Schema.Type.LONG)),
      Schema.Field.of("ct", Schema.of(Schema.Type.LONG)));
    Set<StructuredRecord> expectedAggregates = ImmutableSet.of(
      StructuredRecord.builder(aggSchema).set("id", 0L).set("ct", 3L).build(),
      StructuredRecord.builder(aggSchema).set("id", 1L).set("ct", 1L).build(),
      StructuredRecord.builder(aggSchema).set("id", 2L).set("ct", 1L).build(),
      StructuredRecord.builder(aggSchema).set("id", 3L).set("ct", 1L).build());

    Schema outputSchema = Schema.recordOf(
      "user.flagged",
      Schema.Field.of("id", Schema.of(Schema.Type.LONG)),
      Schema.Field.of("name", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("isDupe", Schema.of(Schema.Type.BOOLEAN)));
    Set<StructuredRecord> expectedJoined = ImmutableSet.of(
      StructuredRecord.builder(outputSchema).set("id", 1L).set("name", "Samuel").set("isDupe", true).build(),
      StructuredRecord.builder(outputSchema).set("id", 2L).set("name", "Dwayne").set("isDupe", true).build(),
      StructuredRecord.builder(outputSchema).set("id", 3L).set("name", "Terry").set("isDupe", false).build());

    waitForSinkOutputs(sink1, expectedAggregates, sink2, expectedJoined);

    sparkManager.stop();
    sparkManager.waitForStopped(30, TimeUnit.SECONDS);

    MockSink.clear(sink1);
    MockSink.clear(sink2);

    // run it again with different macros to make sure they are re-evaluated and not stored in the checkpoint
    arguments = new HashMap<>();
    arguments.put("aggfield", "name");
    arguments.put("aggType", "string");
    arguments.put("flagField", "dupe");

    sparkManager.start(arguments);
    sparkManager.waitForRun(ProgramRunStatus.RUNNING, 10, TimeUnit.SECONDS);

    aggSchema = Schema.recordOf(
      "name.count",
      Schema.Field.of("name", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("ct", Schema.of(Schema.Type.LONG)));
    Set<StructuredRecord> expectedAggregates2 = ImmutableSet.of(
      StructuredRecord.builder(aggSchema).set("name", "all").set("ct", 3L).build(),
      StructuredRecord.builder(aggSchema).set("name", "Samuel").set("ct", 1L).build(),
      StructuredRecord.builder(aggSchema).set("name", "Dwayne").set("ct", 1L).build(),
      StructuredRecord.builder(aggSchema).set("name", "Terry").set("ct", 1L).build());

    outputSchema = Schema.recordOf(
      "user.flagged",
      Schema.Field.of("id", Schema.of(Schema.Type.LONG)),
      Schema.Field.of("name", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("dupe", Schema.of(Schema.Type.BOOLEAN)));
    Set<StructuredRecord> expectedJoined2 = ImmutableSet.of(
      StructuredRecord.builder(outputSchema).set("id", 1L).set("name", "Samuel").set("dupe", true).build(),
      StructuredRecord.builder(outputSchema).set("id", 2L).set("name", "Dwayne").set("dupe", true).build(),
      StructuredRecord.builder(outputSchema).set("id", 3L).set("name", "Terry").set("dupe", false).build());

    waitForSinkOutputs(sink1, expectedAggregates2, sink2, expectedJoined2);

    sparkManager.stop();

    MockSink.clear(sink1);
    MockSink.clear(sink2);
  }

  /**
   * Waits until both sinks contain exactly the expected records. On timeout, fails with the records that the sinks
   * actually contain, so that a failure shows what the pipeline produced.
   */
  private static void waitForSinkOutputs(DataSetManager<Table> sink1, Set<StructuredRecord> expected1,
                                         DataSetManager<Table> sink2, Set<StructuredRecord> expected2)
    throws Exception {
    try {
      Tasks.waitFor(
        true,
        () -> {
          sink1.flush();
          sink2.flush();
          Set<StructuredRecord> actual1 = new HashSet<>(MockSink.readOutput(sink1));
          Set<StructuredRecord> actual2 = new HashSet<>(MockSink.readOutput(sink2));
          return expected1.equals(actual1) && expected2.equals(actual2);
        },
        1,
        TimeUnit.MINUTES);
    } catch (TimeoutException e) {
      sink1.flush();
      sink2.flush();
      throw new AssertionError(String.format(
        "Timed out waiting for the sink output. First sink: expected %s but was %s. "
          + "Second sink: expected %s but was %s.",
        describe(expected1), describe(MockSink.readOutput(sink1)),
        describe(expected2), describe(MockSink.readOutput(sink2))), e);
    }
  }

  private static String describe(Iterable<StructuredRecord> records) {
    List<String> descriptions = new ArrayList<>();
    for (StructuredRecord record : records) {
      List<String> fields = new ArrayList<>();
      for (Schema.Field field : record.getSchema().getFields()) {
        fields.add(field.getName() + "=" + record.get(field.getName()));
      }
      descriptions.add(fields.toString());
    }
    Collections.sort(descriptions);
    return descriptions.toString();
  }

  @Test
  public void testParallelAggregators() throws Exception {
    testParallelAggregators(false);
    testParallelAggregators(true);
  }

  private void testParallelAggregators(boolean isReducibleAggregator) throws Exception {
    String sink1Name = "pAggOutput1-" + isReducibleAggregator;
    String sink2Name = "pAggOutput2-" + isReducibleAggregator;

    Schema inputSchema = Schema.recordOf(
      "testRecord",
      Schema.Field.of("user", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("item", Schema.of(Schema.Type.LONG))
    );

    List<StructuredRecord> input1 = ImmutableList.of(
      StructuredRecord.builder(inputSchema).set("user", "samuel").set("item", 1L).build(),
      StructuredRecord.builder(inputSchema).set("user", "samuel").set("item", 2L).build());

    List<StructuredRecord> input2 = ImmutableList.of(
      StructuredRecord.builder(inputSchema).set("user", "samuel").set("item", 3L).build(),
      StructuredRecord.builder(inputSchema).set("user", "john").set("item", 4L).build(),
      StructuredRecord.builder(inputSchema).set("user", "john").set("item", 3L).build());

    /*
       source1 --|--> agg1 --> sink1
                 |
       source2 --|--> agg2 --> sink2
     */
    DataStreamsConfig pipelineConfig = DataStreamsConfig.builder()
      .setBatchInterval("5s")
      .addStage(new ETLStage("source1", MockSource.getPlugin(inputSchema, input1)))
      .addStage(new ETLStage("source2", MockSource.getPlugin(inputSchema, input2)))
      .addStage(new ETLStage("sink1", MockSink.getPlugin(sink1Name)))
      .addStage(new ETLStage("sink2", MockSink.getPlugin(sink2Name)))
      .addStage(new ETLStage("agg1", isReducibleAggregator
        ? FieldCountReducibleAggregator.getPlugin("user", "string") : FieldCountAggregator.getPlugin("user", "string")))
      .addStage(new ETLStage("agg2", isReducibleAggregator
        ? FieldCountReducibleAggregator.getPlugin("item", "long") : FieldCountAggregator.getPlugin("item", "long")))
      .addConnection("source1", "agg1")
      .addConnection("source1", "agg2")
      .addConnection("source2", "agg1")
      .addConnection("source2", "agg2")
      .addConnection("agg1", "sink1")
      .addConnection("agg2", "sink2")
      .setCheckpointDir(checkpointDir)
      .build();

    AppRequest<DataStreamsConfig> appRequest = new AppRequest<>(APP_ARTIFACT, pipelineConfig);
    ApplicationId appId = NamespaceId.DEFAULT.app("ParallelAggApp" + isReducibleAggregator);
    ApplicationManager appManager = deployApplication(appId, appRequest);

    SparkManager sparkManager = appManager.getSparkManager(DataStreamsSparkLauncher.NAME);
    sparkManager.start();
    sparkManager.waitForRun(ProgramRunStatus.RUNNING, 10, TimeUnit.SECONDS);

    Schema outputSchema1 = Schema.recordOf(
      "user.count",
      Schema.Field.of("user", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("ct", Schema.of(Schema.Type.LONG))
    );
    Schema outputSchema2 = Schema.recordOf(
      "item.count",
      Schema.Field.of("item", Schema.of(Schema.Type.LONG)),
      Schema.Field.of("ct", Schema.of(Schema.Type.LONG))
    );

    // check output
    DataSetManager<Table> sinkManager1 = getDataset(sink1Name);
    Set<StructuredRecord> expected1 = ImmutableSet.of(
      StructuredRecord.builder(outputSchema1).set("user", "all").set("ct", 5L).build(),
      StructuredRecord.builder(outputSchema1).set("user", "samuel").set("ct", 3L).build(),
      StructuredRecord.builder(outputSchema1).set("user", "john").set("ct", 2L).build());

    Tasks.waitFor(
      true,
      () -> {
        sinkManager1.flush();
        Set<StructuredRecord> outputRecords = new HashSet<>(MockSink.readOutput(sinkManager1));
        return expected1.equals(outputRecords);
      },
      1,
      TimeUnit.MINUTES);

    DataSetManager<Table> sinkManager2 = getDataset(sink2Name);
    Set<StructuredRecord> expected2 = ImmutableSet.of(
      StructuredRecord.builder(outputSchema2).set("item", 0L).set("ct", 5L).build(),
      StructuredRecord.builder(outputSchema2).set("item", 1L).set("ct", 1L).build(),
      StructuredRecord.builder(outputSchema2).set("item", 2L).set("ct", 1L).build(),
      StructuredRecord.builder(outputSchema2).set("item", 3L).set("ct", 2L).build(),
      StructuredRecord.builder(outputSchema2).set("item", 4L).set("ct", 1L).build());

    Tasks.waitFor(
      true,
      () -> {
        sinkManager2.flush();
        Set<StructuredRecord> outputRecords = new HashSet<>(MockSink.readOutput(sinkManager2));
        return expected2.equals(outputRecords);
      },
      1,
      TimeUnit.MINUTES);

    sparkManager.stop();
    sparkManager.waitForStopped(10, TimeUnit.SECONDS);

    validateMetric(appId, "source1.records.out", 2);
    validateMetric(appId, "source2.records.out", 3);
    validateMetric(appId, "agg1.records.in", 5);
    validateMetric(appId, "agg1.records.out", 3);
    validateMetric(appId, "agg2.records.in", 5);
    validateMetric(appId, "agg2.records.out", 5);
    validateMetric(appId, "sink1.records.in", 3);
    validateMetric(appId, "sink2.records.in", 5);
  }

  @Test
  public void testWindower() throws Exception {
    /*
     * source --> window(width=10,interval=1) --> aggregator --> filter --> sink
     */
    Schema schema = Schema.recordOf("data", Schema.Field.of("x", Schema.of(Schema.Type.STRING)));
    List<StructuredRecord> input = ImmutableList.of(
      StructuredRecord.builder(schema).set("x", "abc").build(),
      StructuredRecord.builder(schema).set("x", "abc").build(),
      StructuredRecord.builder(schema).set("x", "abc").build());

    String sinkName = "windowOut";
    // source sleeps 1 second between outputs
    DataStreamsConfig etlConfig = DataStreamsConfig.builder()
      .addStage(new ETLStage("source", MockSource.getPlugin(schema, input, 1000L)))
      .addStage(new ETLStage("window", Window.getPlugin(30, 1)))
      .addStage(new ETLStage("agg", FieldCountAggregator.getPlugin("x", "string")))
      .addStage(new ETLStage("filter", StringValueFilterTransform.getPlugin("x", "all")))
      .addStage(new ETLStage("sink", MockSink.getPlugin(sinkName)))
      .addConnection("source", "window")
      .addConnection("window", "agg")
      .addConnection("agg", "filter")
      .addConnection("filter", "sink")
      .setBatchInterval("1s")
      .setCheckpointDir(checkpointDir)
      .build();

    AppRequest<DataStreamsConfig> appRequest = new AppRequest<>(APP_ARTIFACT, etlConfig);
    ApplicationId appId = NamespaceId.DEFAULT.app("WindowerApp");
    ApplicationManager appManager = deployApplication(appId, appRequest);

    SparkManager sparkManager = appManager.getSparkManager(DataStreamsSparkLauncher.NAME);
    sparkManager.start();
    sparkManager.waitForRun(ProgramRunStatus.RUNNING, 10, TimeUnit.SECONDS);

    // the sink should contain at least one record with count of 3, and no records with more than 3.
    // less than 3 if the window doesn't contain all 3 records yet, but there should eventually be a window
    // that contains all 3.
    final DataSetManager<Table> outputManager = getDataset(sinkName);
    Tasks.waitFor(
      true,
      new Callable<Boolean>() {
        @Override
        public Boolean call() throws Exception {
          outputManager.flush();
          boolean sawThree = false;
          for (StructuredRecord record : MockSink.readOutput(outputManager)) {
            long count = record.get("ct");
            if (count == 3L) {
              sawThree = true;
            }
            Assert.assertTrue(count <= 3L);
          }
          return sawThree;
        }
      },
      2,
      TimeUnit.MINUTES);

    sparkManager.stop();
  }

  @Test
  public void testJoin() throws Exception {
    /*
     * source1 ----> t1 ------
     *                        | --> innerjoin ----> t4 ------
     * source2 ----> t2 ------                                 |
     *                                                         | ---> outerjoin --> sink1
     *                                                         |
     * source3 -------------------- t3 ------------------------
     */

    Schema inputSchema1 = Schema.recordOf(
      "customerRecord",
      Schema.Field.of("customer_id", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("customer_name", Schema.of(Schema.Type.STRING))
    );

    Schema inputSchema2 = Schema.recordOf(
      "itemRecord",
      Schema.Field.of("item_id", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("item_price", Schema.of(Schema.Type.LONG)),
      Schema.Field.of("cust_id", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("cust_name", Schema.of(Schema.Type.STRING))
    );

    Schema inputSchema3 = Schema.recordOf(
      "transactionRecord",
      Schema.Field.of("t_id", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("c_id", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("i_id", Schema.of(Schema.Type.STRING))
    );

    Schema outSchema2 = Schema.recordOf(
      "join.output",
      Schema.Field.of("t_id", Schema.nullableOf(Schema.of(Schema.Type.STRING))),
      Schema.Field.of("c_id", Schema.nullableOf(Schema.of(Schema.Type.STRING))),
      Schema.Field.of("i_id", Schema.nullableOf(Schema.of(Schema.Type.STRING))),
      Schema.Field.of("customer_id", Schema.nullableOf(Schema.of(Schema.Type.STRING))),
      Schema.Field.of("customer_name", Schema.nullableOf(Schema.of(Schema.Type.STRING))),
      Schema.Field.of("item_id", Schema.nullableOf(Schema.of(Schema.Type.STRING))),
      Schema.Field.of("item_price", Schema.nullableOf(Schema.of(Schema.Type.LONG))),
      Schema.Field.of("cust_id", Schema.nullableOf(Schema.of(Schema.Type.STRING))),
      Schema.Field.of("cust_name", Schema.nullableOf(Schema.of(Schema.Type.STRING)))
    );

    StructuredRecord recordSamuel = StructuredRecord.builder(inputSchema1).set("customer_id", "1")
      .set("customer_name", "samuel").build();
    StructuredRecord recordBob = StructuredRecord.builder(inputSchema1).set("customer_id", "2")
      .set("customer_name", "bob").build();
    StructuredRecord recordJane = StructuredRecord.builder(inputSchema1).set("customer_id", "3")
      .set("customer_name", "jane").build();

    StructuredRecord recordCar = StructuredRecord.builder(inputSchema2).set("item_id", "11").set("item_price", 10000L)
      .set("cust_id", "1").set("cust_name", "samuel").build();
    StructuredRecord recordBike = StructuredRecord.builder(inputSchema2).set("item_id", "22").set("item_price", 100L)
      .set("cust_id", "3").set("cust_name", "jane").build();

    StructuredRecord recordTrasCar = StructuredRecord.builder(inputSchema3).set("t_id", "1").set("c_id", "1")
      .set("i_id", "11").build();
    StructuredRecord recordTrasBike = StructuredRecord.builder(inputSchema3).set("t_id", "2").set("c_id", "3")
      .set("i_id", "22").build();
    StructuredRecord recordTrasPlane = StructuredRecord.builder(inputSchema3).set("t_id", "3").set("c_id", "4")
      .set("i_id", "33").build();

    List<StructuredRecord> input1 = ImmutableList.of(recordSamuel, recordBob, recordJane);
    List<StructuredRecord> input2 = ImmutableList.of(recordCar, recordBike);
    List<StructuredRecord> input3 = ImmutableList.of(recordTrasCar, recordTrasBike, recordTrasPlane);

    String outputName = "multiJoinOutputSink";
    DataStreamsConfig etlConfig = DataStreamsConfig.builder()
      .addStage(new ETLStage("source1", MockSource.getPlugin(inputSchema1, input1)))
      .addStage(new ETLStage("source2", MockSource.getPlugin(inputSchema2, input2)))
      .addStage(new ETLStage("source3", MockSource.getPlugin(inputSchema3, input3)))
      .addStage(new ETLStage("t1", IdentityTransform.getPlugin()))
      .addStage(new ETLStage("t2", IdentityTransform.getPlugin()))
      .addStage(new ETLStage("t3", IdentityTransform.getPlugin()))
      .addStage(new ETLStage("t4", IdentityTransform.getPlugin()))
      .addStage(new ETLStage("innerjoin", MockJoiner.getPlugin("t1.customer_id=t2.cust_id",
                                                               "t1,t2", "")))
      .addStage(new ETLStage("outerjoin", MockJoiner.getPlugin("t4.item_id=t3.i_id",
                                                                 "", "")))
      .addStage(new ETLStage("multijoinSink", MockSink.getPlugin(outputName)))
      .addConnection("source1", "t1")
      .addConnection("source2", "t2")
      .addConnection("source3", "t3")
      .addConnection("t1", "innerjoin")
      .addConnection("t2", "innerjoin")
      .addConnection("innerjoin", "t4")
      .addConnection("t3", "outerjoin")
      .addConnection("t4", "outerjoin")
      .addConnection("outerjoin", "multijoinSink")
      .setBatchInterval("5s")
      .setCheckpointDir(checkpointDir)
      .build();

    AppRequest<DataStreamsConfig> appRequest = new AppRequest<>(APP_ARTIFACT, etlConfig);
    ApplicationId appId = NamespaceId.DEFAULT.app("JoinerApp");
    ApplicationManager appManager = deployApplication(appId, appRequest);

    SparkManager sparkManager = appManager.getSparkManager(DataStreamsSparkLauncher.NAME);
    sparkManager.start();
    sparkManager.waitForRun(ProgramRunStatus.RUNNING, 10, TimeUnit.SECONDS);

    StructuredRecord joinRecordSamuel = StructuredRecord.builder(outSchema2)
      .set("customer_id", "1").set("customer_name", "samuel")
      .set("item_id", "11").set("item_price", 10000L).set("cust_id", "1").set("cust_name", "samuel")
      .set("t_id", "1").set("c_id", "1").set("i_id", "11").build();

    StructuredRecord joinRecordJane = StructuredRecord.builder(outSchema2)
      .set("customer_id", "3").set("customer_name", "jane")
      .set("item_id", "22").set("item_price", 100L).set("cust_id", "3").set("cust_name", "jane")
      .set("t_id", "2").set("c_id", "3").set("i_id", "22").build();

    StructuredRecord joinRecordPlane = StructuredRecord.builder(outSchema2)
      .set("t_id", "3").set("c_id", "4").set("i_id", "33").build();
    Set<StructuredRecord> expected = ImmutableSet.of(joinRecordSamuel, joinRecordJane, joinRecordPlane);

    DataSetManager<Table> outputManager = getDataset(outputName);
    Tasks.waitFor(
      true,
      () -> {
        outputManager.flush();
        Set<StructuredRecord> outputRecords = new HashSet<>(MockSink.readOutput(outputManager));
        return expected.equals(outputRecords);
      },
      4,
      TimeUnit.MINUTES);

    sparkManager.stop();
    sparkManager.waitForStopped(10, TimeUnit.SECONDS);

    validateMetric(appId, "source1.records.out", 3);
    validateMetric(appId, "source2.records.out", 2);
    validateMetric(appId, "source3.records.out", 3);
    validateMetric(appId, "t1.records.in", 3);
    validateMetric(appId, "t1.records.out", 3);
    validateMetric(appId, "t2.records.in", 2);
    validateMetric(appId, "t2.records.out", 2);
    validateMetric(appId, "t3.records.in", 3);
    validateMetric(appId, "t3.records.out", 3);
    validateMetric(appId, "t4.records.in", 2);
    validateMetric(appId, "t4.records.out", 2);
    validateMetric(appId, "innerjoin.records.in", 5);
    validateMetric(appId, "innerjoin.records.out", 2);
    validateMetric(appId, "outerjoin.records.in", 5);
    validateMetric(appId, "outerjoin.records.out", 3);
    validateMetric(appId, "multijoinSink.records.in", 3);
  }

  @Test
  public void testAutoJoin() throws Exception {
    /*
     * customers ----------|
     *                     |
     *                     |---> join ---> sink
     *                     |
     * transactions -------|
     */

    Schema inputSchema1 = Schema.recordOf(
      "customer",
      Schema.Field.of("customer_id", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("customer_name", Schema.of(Schema.Type.STRING))
    );

    Schema inputSchema2 = Schema.recordOf(
      "transaction",
      Schema.Field.of("t_id", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("customer_id", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("item_id", Schema.of(Schema.Type.STRING))
    );

    Schema outSchema = Schema.recordOf(
      "customers.transactions",
      Schema.Field.of("customers_customer_id", Schema.nullableOf(Schema.of(Schema.Type.STRING))),
      Schema.Field.of("customers_customer_name", Schema.nullableOf(Schema.of(Schema.Type.STRING))),
      Schema.Field.of("transactions_t_id", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("transactions_customer_id", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("transactions_item_id", Schema.of(Schema.Type.STRING))
    );

    StructuredRecord recordSamuel = StructuredRecord.builder(inputSchema1)
      .set("customer_id", "1")
      .set("customer_name", "samuel").build();
    StructuredRecord recordBob = StructuredRecord.builder(inputSchema1)
      .set("customer_id", "2")
      .set("customer_name", "bob").build();
    StructuredRecord recordJane = StructuredRecord.builder(inputSchema1)
      .set("customer_id", "3")
      .set("customer_name", "jane").build();

    StructuredRecord tx1 = StructuredRecord.builder(inputSchema2)
      .set("t_id", "1")
      .set("customer_id", "1")
      .set("item_id", "11").build();
    StructuredRecord tx2 = StructuredRecord.builder(inputSchema2)
      .set("t_id", "2")
      .set("customer_id", "3")
      .set("item_id", "22").build();
    StructuredRecord tx3 = StructuredRecord.builder(inputSchema2)
      .set("t_id", "3")
      .set("customer_id", "4")
      .set("item_id", "33").build();

    List<StructuredRecord> input1 = ImmutableList.of(recordSamuel, recordBob, recordJane);
    List<StructuredRecord> input2 = ImmutableList.of(tx1, tx2, tx3);

    String outputName = UUID.randomUUID().toString();
    DataStreamsConfig etlConfig = DataStreamsConfig.builder()
      .addStage(new ETLStage("customers", MockSource.getPlugin(inputSchema1, input1)))
      .addStage(new ETLStage("transactions", MockSource.getPlugin(inputSchema2, input2)))
      .addStage(new ETLStage("join", MockAutoJoiner.getPlugin(Arrays.asList("customers", "transactions"),
                                                              Collections.singletonList("customer_id"),
                                                              Collections.singletonList("transactions"),
                                                              Collections.emptyList(), Collections.emptyList(), true)))
      .addStage(new ETLStage("sink", MockSink.getPlugin(outputName)))
      .addConnection("customers", "join")
      .addConnection("transactions", "join")
      .addConnection("join", "sink")
      .setBatchInterval("5s")
      .setCheckpointDir(checkpointDir)
      .build();

    AppRequest<DataStreamsConfig> appRequest = new AppRequest<>(APP_ARTIFACT, etlConfig);
    ApplicationId appId = NamespaceId.DEFAULT.app("AutoJoinerApp");
    ApplicationManager appManager = deployApplication(appId, appRequest);

    SparkManager sparkManager = appManager.getSparkManager(DataStreamsSparkLauncher.NAME);
    sparkManager.start();
    sparkManager.waitForRun(ProgramRunStatus.RUNNING, 10, TimeUnit.SECONDS);

    StructuredRecord join1 = StructuredRecord.builder(outSchema)
      .set("customers_customer_id", "1").set("customers_customer_name", "samuel")
      .set("transactions_t_id", "1").set("transactions_customer_id", "1").set("transactions_item_id", "11").build();

    StructuredRecord join2 = StructuredRecord.builder(outSchema)
      .set("customers_customer_id", "3").set("customers_customer_name", "jane")
      .set("transactions_t_id", "2").set("transactions_customer_id", "3").set("transactions_item_id", "22").build();

    StructuredRecord join3 = StructuredRecord.builder(outSchema)
      .set("transactions_t_id", "3").set("transactions_customer_id", "4").set("transactions_item_id", "33").build();
    Set<StructuredRecord> expected = ImmutableSet.of(join1, join2, join3);

    DataSetManager<Table> outputManager = getDataset(outputName);
    Tasks.waitFor(
      true,
      () -> {
        outputManager.flush();
        Set<StructuredRecord> outputRecords = new HashSet<>(MockSink.readOutput(outputManager));
        return expected.equals(outputRecords);
      },
      4,
      TimeUnit.MINUTES);

    sparkManager.stop();
    sparkManager.waitForStopped(10, TimeUnit.SECONDS);
  }

  @Test
  public void testAutoJoinNullEquality() throws Exception {
    testAutoJoinNullEquality(true);
    testAutoJoinNullEquality(false);
  }

  private void testAutoJoinNullEquality(boolean nullSafe) throws Exception {
    /*
     * customers ----------|
     *                     |
     *                     |---> join ---> sink
     *                     |
     * transactions -------|
     */

    Schema inputSchema1 = Schema.recordOf(
      "customer",
      Schema.Field.of("customer_id", Schema.nullableOf(Schema.of(Schema.Type.STRING))),
      Schema.Field.of("customer_name", Schema.nullableOf(Schema.of(Schema.Type.STRING)))
    );

    Schema inputSchema2 = Schema.recordOf(
      "transaction",
      Schema.Field.of("t_id", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("customer_id", Schema.nullableOf(Schema.of(Schema.Type.STRING))),
      Schema.Field.of("item_id", Schema.of(Schema.Type.STRING))
    );

    Schema outSchema = Schema.recordOf(
      "customers.transactions",
      Schema.Field.of("customers_customer_id", Schema.nullableOf(Schema.of(Schema.Type.STRING))),
      Schema.Field.of("customers_customer_name", Schema.nullableOf(Schema.of(Schema.Type.STRING))),
      Schema.Field.of("transactions_t_id", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("transactions_customer_id", Schema.nullableOf(Schema.of(Schema.Type.STRING))),
      Schema.Field.of("transactions_item_id", Schema.of(Schema.Type.STRING))
    );

    StructuredRecord recordSamuel = StructuredRecord.builder(inputSchema1)
      .set("customer_id", "1")
      .set("customer_name", "samuel").build();
    StructuredRecord recordBob = StructuredRecord.builder(inputSchema1)
      .set("customer_name", "bob").build();
    StructuredRecord recordJane = StructuredRecord.builder(inputSchema1)
      .set("customer_id", "3")
      .set("customer_name", "jane").build();

    StructuredRecord trans1 = StructuredRecord.builder(inputSchema2)
      .set("t_id", "1")
      .set("customer_id", "1")
      .set("item_id", "11").build();
    StructuredRecord trans2 = StructuredRecord.builder(inputSchema2)
      .set("t_id", "2")
      .set("customer_id", "3")
      .set("item_id", "22").build();
    StructuredRecord trans3 = StructuredRecord.builder(inputSchema2)
      .set("t_id", "3")
      .set("item_id", "33").build();

    List<StructuredRecord> input1 = ImmutableList.of(recordSamuel, recordBob, recordJane);
    List<StructuredRecord> input2 = ImmutableList.of(trans1, trans2, trans3);

    String outputName = UUID.randomUUID().toString();
    DataStreamsConfig etlConfig = DataStreamsConfig.builder()
      .addStage(new ETLStage("customers", MockSource.getPlugin(inputSchema1, input1)))
      .addStage(new ETLStage("transactions", MockSource.getPlugin(inputSchema2, input2)))
      .addStage(new ETLStage("join", MockAutoJoiner.getPlugin(Arrays.asList("customers", "transactions"),
                                                              Collections.singletonList("customer_id"),
                                                              Collections.singletonList("transactions"),
                                                              Collections.emptyList(), Collections.emptyList(),
                                                              nullSafe)))
      .addStage(new ETLStage("sink", MockSink.getPlugin(outputName)))
      .addConnection("customers", "join")
      .addConnection("transactions", "join")
      .addConnection("join", "sink")
      .setBatchInterval("5s")
      .setCheckpointDir(checkpointDir)
      .build();

    AppRequest<DataStreamsConfig> appRequest = new AppRequest<>(APP_ARTIFACT, etlConfig);
    ApplicationId appId = NamespaceId.DEFAULT.app(UUID.randomUUID().toString());
    ApplicationManager appManager = deployApplication(appId, appRequest);

    SparkManager sparkManager = appManager.getSparkManager(DataStreamsSparkLauncher.NAME);
    sparkManager.start();
    sparkManager.waitForRun(ProgramRunStatus.RUNNING, 10, TimeUnit.SECONDS);

    StructuredRecord join1 = StructuredRecord.builder(outSchema)
      .set("customers_customer_id", "1").set("customers_customer_name", "samuel")
      .set("transactions_t_id", "1").set("transactions_customer_id", "1").set("transactions_item_id", "11").build();

    StructuredRecord join2 = StructuredRecord.builder(outSchema)
      .set("customers_customer_id", "3").set("customers_customer_name", "jane")
      .set("transactions_t_id", "2").set("transactions_customer_id", "3").set("transactions_item_id", "22").build();

    StructuredRecord join3;
    if (nullSafe) {
      // this transaction has a null customer id, which should match with the null id from customers
      join3 = StructuredRecord.builder(outSchema)
        .set("transactions_t_id", "3").set("transactions_item_id", "33").set("customers_customer_name", "bob").build();
    } else {
      // this transaction has a null customer id, which should not match with the null id from customers
      join3 = StructuredRecord.builder(outSchema)
        .set("transactions_t_id", "3").set("transactions_item_id", "33").build();
    }
    Set<StructuredRecord> expected = ImmutableSet.of(join1, join2, join3);

    DataSetManager<Table> outputManager = getDataset(outputName);
    Tasks.
      waitFor(
      true,
      () -> {
        outputManager.flush();
        Set<StructuredRecord> outputRecords = new HashSet<>(MockSink.readOutput(outputManager));
        return expected.equals(outputRecords);
      },
      4,
      TimeUnit.MINUTES);

    sparkManager.stop();
    sparkManager.waitForStopped(10, TimeUnit.SECONDS);
  }

  @Test
  public void testErrorTransform() throws Exception {
    Schema inputSchema = Schema.recordOf("user", Schema.Field.of("name", Schema.of(Schema.Type.STRING)));
    List<StructuredRecord> input = ImmutableList.of(
      StructuredRecord.builder(inputSchema).set("name", "Leo").build(),
      StructuredRecord.builder(inputSchema).set("name", "Ralph").build(),
      StructuredRecord.builder(inputSchema).set("name", "Don").build(),
      StructuredRecord.builder(inputSchema).set("name", "Mike").build(),
      StructuredRecord.builder(inputSchema).set("name", "April").build());
    /*
     *
     * source--> filter1 --> filter2 --> agg1 --> agg2
     *              |           |         |        |
     *              |-----------|---------|--------|--------|--> flatten errors --> sink1
     *                                                      |
     *                                                      |--> filter errors --> sink2
     * arrows coming out the right represent output records
     * arrows coming out the bottom represent error records
     * this will test multiple stages from multiple phases emitting errors to the same stage
     * as well as errors from one stage going to multiple stages
     */
    File outputDir = TMP_FOLDER.newFolder();
    String output1 = new File(outputDir, "output1").getAbsolutePath();
    String output2 = new File(outputDir, "output2").getAbsolutePath();
    DataStreamsConfig config = DataStreamsConfig.builder()
      .setBatchInterval("5s")
      .addStage(new ETLStage("source", MockSource.getPlugin(inputSchema, input)))
      .addStage(new ETLStage("filter1", StringValueFilterTransform.getPlugin("name", "Leo")))
      .addStage(new ETLStage("filter2", StringValueFilterTransform.getPlugin("name", "Ralph")))
      .addStage(new ETLStage("agg1", GroupFilterAggregator.getPlugin("name", "Don")))
      .addStage(new ETLStage("agg2", GroupFilterAggregator.getPlugin("name", "Mike")))
      .addStage(new ETLStage("errorflatten", FlattenErrorTransform.getPlugin()))
      .addStage(new ETLStage("errorfilter", FilterErrorTransform.getPlugin(3)))
      .addStage(new ETLStage("sink1", MockExternalSink.getPlugin(UUID.randomUUID().toString(), "sink1", output1)))
      .addStage(new ETLStage("sink2", MockExternalSink.getPlugin(UUID.randomUUID().toString(), "sink2", output2)))
      .addConnection("source", "filter1")
      .addConnection("filter1", "filter2")
      .addConnection("filter2", "agg1")
      .addConnection("agg1", "agg2")
      .addConnection("filter1", "errorflatten")
      .addConnection("filter1", "errorfilter")
      .addConnection("filter2", "errorflatten")
      .addConnection("filter2", "errorfilter")
      .addConnection("agg1", "errorflatten")
      .addConnection("agg1", "errorfilter")
      .addConnection("agg2", "errorflatten")
      .addConnection("agg2", "errorfilter")
      .addConnection("errorflatten", "sink1")
      .addConnection("errorfilter", "sink2")
      .setCheckpointDir(checkpointDir)
      .build();

    AppRequest<DataStreamsConfig> appRequest = new AppRequest<>(APP_ARTIFACT, config);
    ApplicationId appId = NamespaceId.DEFAULT.app("ErrTransformTest");
    ApplicationManager appManager = deployApplication(appId, appRequest);

    Map<String, String> args = Collections.singletonMap(io.cdap.cdap.etl.common.Constants.CONSOLIDATE_STAGES, "true");
    SparkManager sparkManager = appManager.getSparkManager(DataStreamsSparkLauncher.NAME);
    sparkManager.startAndWaitForGoodRun(args, ProgramRunStatus.RUNNING, 10, TimeUnit.SECONDS);

    Schema flattenSchema =
      Schema.recordOf("erroruser",
                      Schema.Field.of("name", Schema.of(Schema.Type.STRING)),
                      Schema.Field.of("errMsg", Schema.nullableOf(Schema.of(Schema.Type.STRING))),
                      Schema.Field.of("errCode", Schema.nullableOf(Schema.of(Schema.Type.INT))),
                      Schema.Field.of("errStage", Schema.nullableOf(Schema.of(Schema.Type.STRING))));
    Set<StructuredRecord> expected = ImmutableSet.of(
      StructuredRecord.builder(flattenSchema)
        .set("name", "Leo").set("errMsg", "bad string value").set("errCode", 1).set("errStage", "filter1").build(),
      StructuredRecord.builder(flattenSchema)
        .set("name", "Ralph").set("errMsg", "bad string value").set("errCode", 1).set("errStage", "filter2").build(),
      StructuredRecord.builder(flattenSchema)
        .set("name", "Don").set("errMsg", "bad val").set("errCode", 3).set("errStage", "agg1").build(),
      StructuredRecord.builder(flattenSchema)
        .set("name", "Mike").set("errMsg", "bad val").set("errCode", 3).set("errStage", "agg2").build());
    Tasks.waitFor(
      true,
      () -> {
        Set<StructuredRecord> outputRecords = new HashSet<>(MockExternalSink.readOutput(output1, flattenSchema));
        return expected.equals(outputRecords);
      },
      4,
      TimeUnit.MINUTES);

    Set<StructuredRecord> expected2 = ImmutableSet.of(
      StructuredRecord.builder(inputSchema).set("name", "Leo").build(),
      StructuredRecord.builder(inputSchema).set("name", "Ralph").build());
    Tasks.waitFor(
      true,
      () -> {
        Set<StructuredRecord> outputRecords = new HashSet<>(MockExternalSink.readOutput(output2, inputSchema));
        return expected2.equals(outputRecords);
      },
      4,
      TimeUnit.MINUTES);
  }

  @Test
  public void testSplitterTransform() throws Exception {
    Schema schema = Schema.recordOf("user",
                                    Schema.Field.of("id", Schema.of(Schema.Type.LONG)),
                                    Schema.Field.of("name", Schema.nullableOf(Schema.of(Schema.Type.STRING))),
                                    Schema.Field.of("email", Schema.nullableOf(Schema.of(Schema.Type.STRING))));

    StructuredRecord user0 = StructuredRecord.builder(schema).set("id", 0L).build();
    StructuredRecord user1 = StructuredRecord.builder(schema).set("id", 1L).set("email", "one@example.com").build();
    StructuredRecord user2 = StructuredRecord.builder(schema).set("id", 2L).set("name", "two").build();
    StructuredRecord user3 = StructuredRecord.builder(schema)
      .set("id", 3L).set("name", "three").set("email", "three@example.com").build();

    File outputDir = TMP_FOLDER.newFolder();
    String output1 = new File(outputDir, "output1").getAbsolutePath();
    String output2 = new File(outputDir, "output2").getAbsolutePath();

    /*
     *
     *                                            |null --> sink1
     *                       |null--> splitter2 --|
     * source --> splitter1--|                    |non-null --|
     *                       |                                |--> sink2
     *                       |non-null------------------------|
     */
    DataStreamsConfig config = DataStreamsConfig.builder()
      .setBatchInterval("5s")
      .addStage(new ETLStage("source", MockSource.getPlugin(schema, ImmutableList.of(user0, user1, user2, user3))))
      .addStage(new ETLStage("splitter1", NullFieldSplitterTransform.getPlugin("name")))
      .addStage(new ETLStage("splitter2", NullFieldSplitterTransform.getPlugin("email")))
      .addStage(new ETLStage("sink1", MockExternalSink.getPlugin(UUID.randomUUID().toString(), "sink1", output1)))
      .addStage(new ETLStage("sink2", MockExternalSink.getPlugin(UUID.randomUUID().toString(), "sink2", output2)))
      .addConnection("source", "splitter1")
      .addConnection("splitter1", "splitter2", "null")
      .addConnection("splitter1", "sink2", "non-null")
      .addConnection("splitter2", "sink1", "null")
      .addConnection("splitter2", "sink2", "non-null")
      .setCheckpointDir(checkpointDir)
      .build();

    AppRequest<DataStreamsConfig> appRequest = new AppRequest<>(APP_ARTIFACT, config);
    ApplicationId appId = NamespaceId.DEFAULT.app("SplitterTest");
    ApplicationManager appManager = deployApplication(appId, appRequest);

    // run pipeline
    Map<String, String> args = Collections.singletonMap(io.cdap.cdap.etl.common.Constants.CONSOLIDATE_STAGES, "true");
    SparkManager sparkManager = appManager.getSparkManager(DataStreamsSparkLauncher.NAME);
    sparkManager.startAndWaitForGoodRun(args, ProgramRunStatus.RUNNING, 10, TimeUnit.SECONDS);

    // check output
    // sink1 should only have records where both name and email are null (user0)
    Set<StructuredRecord> expected1 = ImmutableSet.of(user0);
    Tasks.waitFor(
      true,
      () -> {
        Set<StructuredRecord> outputRecords = new HashSet<>(MockExternalSink.readOutput(output1, schema));
        return expected1.equals(outputRecords);
      },
      4,
      TimeUnit.MINUTES);

    // sink2 should have anything with a non-null name or non-null email
    Set<StructuredRecord> expected2 = ImmutableSet.of(user1, user2, user3);

    Tasks.waitFor(
      true,
      () -> {
        Set<StructuredRecord> outputRecords = new HashSet<>(MockExternalSink.readOutput(output2, schema));
        return expected2.equals(outputRecords);
      },
      4,
      TimeUnit.MINUTES);

    sparkManager.stop();
    sparkManager.waitForStopped(10, TimeUnit.SECONDS);

    validateMetric(appId, "source.records.out", 4);
    validateMetric(appId, "splitter1.records.in", 4);
    validateMetric(appId, "splitter1.records.out.non-null", 2);
    validateMetric(appId, "splitter1.records.out.null", 2);
    validateMetric(appId, "splitter2.records.in", 2);
    validateMetric(appId, "splitter2.records.out.non-null", 1);
    validateMetric(appId, "splitter2.records.out.null", 1);
    validateMetric(appId, "sink1.records.in", 1);
    validateMetric(appId, "sink2.records.in", 3);
  }

  @Test
  public void testAlertPublisher() throws Exception {
    String sinkName = "alertSink";
    String topic = "alertTopic";

    Schema schema = Schema.recordOf("x", Schema.Field.of("id", Schema.nullableOf(Schema.of(Schema.Type.LONG))));
    StructuredRecord record1 = StructuredRecord.builder(schema).set("id", 1L).build();
    StructuredRecord record2 = StructuredRecord.builder(schema).set("id", 2L).build();
    StructuredRecord alertRecord = StructuredRecord.builder(schema).build();

    /*
     * source --> nullAlert --> sink
     *               |
     *               |--> TMS publisher
     */
    DataStreamsConfig config = DataStreamsConfig.builder()
      .setBatchInterval("5s")
      .addStage(new ETLStage("source", MockSource.getPlugin(schema, ImmutableList.of(record1, record2, alertRecord))))
      .addStage(new ETLStage("nullAlert", NullAlertTransform.getPlugin("id")))
      .addStage(new ETLStage("sink", MockSink.getPlugin(sinkName)))
      .addStage(new ETLStage("tms", TMSAlertPublisher.getPlugin(topic, NamespaceId.DEFAULT.getNamespace())))
      .addConnection("source", "nullAlert")
      .addConnection("nullAlert", "sink")
      .addConnection("nullAlert", "tms")
      .setCheckpointDir(checkpointDir)
      .build();

    AppRequest<DataStreamsConfig> appRequest = new AppRequest<>(APP_ARTIFACT, config);
    ApplicationId appId = NamespaceId.DEFAULT.app("AlertTest");
    ApplicationManager appManager = deployApplication(appId, appRequest);

    SparkManager sparkManager = appManager.getSparkManager(DataStreamsSparkLauncher.NAME);
    sparkManager.start();
    sparkManager.waitForRun(ProgramRunStatus.RUNNING, 10, TimeUnit.SECONDS);

    final Set<StructuredRecord> expectedRecords = ImmutableSet.of(record1, record2);
    final Set<Alert> expectedMessages = ImmutableSet.of(new Alert("nullAlert", new HashMap<String, String>()));
    final DataSetManager<Table> sinkTable = getDataset(sinkName);

    Tasks.waitFor(
      true,
      () -> {
        // get alerts from TMS
        try {
          getMessagingAdmin(NamespaceId.DEFAULT.getNamespace()).getTopicProperties(topic);
        } catch (TopicNotFoundException e) {
          return false;
        }
        MessageFetcher messageFetcher = getMessagingContext().getMessageFetcher();
        Set<Alert> actualMessages = new HashSet<>();
        try (CloseableIterator<Message> iter =
               messageFetcher.fetch(NamespaceId.DEFAULT.getNamespace(), topic, 5, 0)) {
          while (iter.hasNext()) {
            Message message = iter.next();
            Alert alert = message.decodePayload(r -> GSON.fromJson(r, Alert.class));
            actualMessages.add(alert);
          }
        }

        // get records from sink
        sinkTable.flush();
        Set<StructuredRecord> outputRecords = new HashSet<>(MockSink.readOutput(sinkTable));

        return expectedRecords.equals(outputRecords) && expectedMessages.equals(actualMessages);
      },
      4,
      TimeUnit.MINUTES);

    sparkManager.stop();
    sparkManager.waitForStopped(10, TimeUnit.SECONDS);

    validateMetric(appId, "source.records.out", 3);
    validateMetric(appId, "nullAlert.records.in", 3);
    validateMetric(appId, "nullAlert.records.out", 2);
    validateMetric(appId, "nullAlert.records.alert", 1);
    validateMetric(appId, "sink.records.in", 2);
    validateMetric(appId, "tms.records.in", 1);
  }

  @Test
  public void testStageConsolidation() throws Exception {
    /*
                                   |non-null port --> sink1
        items1 --> null splitter --|
                                   |null port--> sink2
                                                   ^
                 |--> filter out id == 0  ---------|
        items2 --|    |
                 |    |--> error collector --> sink3
                 |
                 |                 |--> filter out id == 1 --> sink4
                 |--> aggregator --|
                                   |--> filter out id == 2 --> sink5
     */
    Schema schema = Schema.recordOf("item", Schema.Field.of("id", Schema.nullableOf(Schema.of(Schema.Type.INT))));

    StructuredRecord itemNull = StructuredRecord.builder(schema).build();
    StructuredRecord item0 = StructuredRecord.builder(schema).set("id", 0).build();
    StructuredRecord item1 = StructuredRecord.builder(schema).set("id", 1).build();
    StructuredRecord item2 = StructuredRecord.builder(schema).set("id", 2).build();
    StructuredRecord item3 = StructuredRecord.builder(schema).set("id", 3).build();
    List<StructuredRecord> input1Records = Arrays.asList(itemNull, item3);
    List<StructuredRecord> input2Records = Arrays.asList(item0, item1, item2);

    File outputDir = TMP_FOLDER.newFolder();
    String output1 = new File(outputDir, "output1").getAbsolutePath();
    String output2 = new File(outputDir, "output2").getAbsolutePath();
    String output3 = new File(outputDir, "output3").getAbsolutePath();
    String output4 = new File(outputDir, "output4").getAbsolutePath();
    String output5 = new File(outputDir, "output5").getAbsolutePath();
    DataStreamsConfig config = DataStreamsConfig.builder()
      .addStage(new ETLStage("items1", MockSource.getPlugin(schema, input1Records)))
      .addStage(new ETLStage("items2", MockSource.getPlugin(schema, input2Records)))
      .addStage(new ETLStage("nullSplitter", NullFieldSplitterTransform.getPlugin("id")))
      .addStage(new ETLStage("filter0", IntValueFilterTransform.getPlugin("id", 0)))
      .addStage(new ETLStage("collector", FlattenErrorTransform.getPlugin()))
      .addStage(new ETLStage("filter1", IntValueFilterTransform.getPlugin("id", 1)))
      .addStage(new ETLStage("filter2", IntValueFilterTransform.getPlugin("id", 2)))
      .addStage(new ETLStage("identityAggregator", IdentityAggregator.getPlugin()))
      .addStage(new ETLStage("sink1", MockExternalSink.getPlugin(UUID.randomUUID().toString(), "s1", output1)))
      .addStage(new ETLStage("sink2", MockExternalSink.getPlugin(UUID.randomUUID().toString(), "s2", output2)))
      .addStage(new ETLStage("sink3", MockExternalSink.getPlugin(UUID.randomUUID().toString(), "s3", output3)))
      .addStage(new ETLStage("sink4", MockExternalSink.getPlugin(UUID.randomUUID().toString(), "s4", output4)))
      .addStage(new ETLStage("sink5", MockExternalSink.getPlugin(UUID.randomUUID().toString(), "s5", output5)))
      .addConnection("items1", "nullSplitter")
      .addConnection("nullSplitter", "sink1", "non-null")
      .addConnection("nullSplitter", "sink2", "null")
      .addConnection("items2", "filter0")
      .addConnection("items2", "identityAggregator")
      .addConnection("filter0", "sink2")
      .addConnection("filter0", "collector")
      .addConnection("identityAggregator", "filter1")
      .addConnection("identityAggregator", "filter2")
      .addConnection("collector", "sink3")
      .addConnection("filter1", "sink4")
      .addConnection("filter2", "sink5")
      .setProperties(Collections.singletonMap(io.cdap.cdap.etl.common.Constants.SPARK_PIPELINE_AUTOCACHE_ENABLE_FLAG,
                                              "false"))
      .setBatchInterval("5s")
      .build();

    AppRequest<DataStreamsConfig> appRequest = new AppRequest<>(APP_ARTIFACT, config);
    ApplicationId appId = NamespaceId.DEFAULT.app("StageConsolidationTest");
    ApplicationManager appManager = deployApplication(appId, appRequest);

    // run pipeline
    Map<String, String> args = Collections.singletonMap(io.cdap.cdap.etl.common.Constants.CONSOLIDATE_STAGES, "true");
    SparkManager sparkManager = appManager.getSparkManager(DataStreamsSparkLauncher.NAME);
    sparkManager.startAndWaitForGoodRun(args, ProgramRunStatus.RUNNING, 5, TimeUnit.MINUTES);


    Schema errorSchema =
      Schema.recordOf("erroritem",
                      Schema.Field.of("id", Schema.nullableOf(Schema.of(Schema.Type.INT))),
                      Schema.Field.of("errMsg", Schema.nullableOf(Schema.of(Schema.Type.STRING))),
                      Schema.Field.of("errCode", Schema.nullableOf(Schema.of(Schema.Type.INT))),
                      Schema.Field.of("errStage", Schema.nullableOf(Schema.of(Schema.Type.STRING))));
    StructuredRecord expectedError = StructuredRecord.builder(errorSchema)
      .set("id", 0)
      .set("errMsg", IntValueFilterTransform.ERROR_MESSAGE)
      .set("errCode", IntValueFilterTransform.ERROR_CODE)
      .set("errStage", "filter0")
      .build();

    Set<StructuredRecord> sink1Expected = Collections.singleton(item3);
    Set<StructuredRecord> sink2Expected = new HashSet<>(Arrays.asList(itemNull, item1, item2));
    Set<StructuredRecord> sink3Expected = Collections.singleton(expectedError);
    Set<StructuredRecord> sink4Expected = new HashSet<>(Arrays.asList(item0, item2));
    Set<StructuredRecord> sink5Expected = new HashSet<>(Arrays.asList(item0, item1));

    Tasks.waitFor(true, () -> sink1Expected.equals(new HashSet<>(MockExternalSink.readOutput(output1, schema)))
                    && sink2Expected.equals(new HashSet<>(MockExternalSink.readOutput(output2, schema)))
                    && sink3Expected.equals(new HashSet<>(MockExternalSink.readOutput(output3, errorSchema)))
                    && sink4Expected.equals(new HashSet<>(MockExternalSink.readOutput(output4, schema)))
                    && sink5Expected.equals(new HashSet<>(MockExternalSink.readOutput(output5, schema))),
                  3, TimeUnit.MINUTES);
    sparkManager.stop();
    sparkManager.waitForStopped(1, TimeUnit.MINUTES);

    // check output
    validateMetric(appId, "nullSplitter.records.in", 2);
    validateMetric(appId, "nullSplitter.records.out.null", 1);
    validateMetric(appId, "nullSplitter.records.out.non-null", 1);
    validateMetric(appId, "filter0.records.out", 2);
    validateMetric(appId, "filter0.records.error", 1);
    validateMetric(appId, "identityAggregator.records.in", 3);
    validateMetric(appId, "identityAggregator.records.out", 3);
  }

  private void validateMetric(ApplicationId appId, String metric,
                              long expected) throws TimeoutException, InterruptedException {
    MetricsManager metricsManager = getMetricsManager();
    Map<String, String> tags = ImmutableMap.of(Constants.Metrics.Tag.NAMESPACE, appId.getNamespace(),
                                               Constants.Metrics.Tag.APP, appId.getEntityName(),
                                               Constants.Metrics.Tag.SPARK, DataStreamsSparkLauncher.NAME);
    String metricName = "user." + metric;
    metricsManager.waitForTotalMetricCount(tags, metricName, expected, 10, TimeUnit.SECONDS);
    metricsManager.waitForTotalMetricCount(tags, metricName, expected, 10, TimeUnit.SECONDS);
    // wait for won't throw an exception if the metric count is greater than expected
    Assert.assertEquals(expected, metricsManager.getTotalMetric(tags, metricName));
  }

  private long getMetric(ApplicationId appId, String metric) {
    Map<String, String> tags = ImmutableMap.of(Constants.Metrics.Tag.NAMESPACE, appId.getNamespace(),
                                               Constants.Metrics.Tag.APP, appId.getEntityName(),
                                               Constants.Metrics.Tag.SPARK, DataStreamsSparkLauncher.NAME);
    return getMetricsManager().getTotalMetric(tags, "user." + metric);
  }

  /**
   * Uses {@link RecoveringTransform} plugin to test retry. Default retry settings are used.
   */
  @Test
  public void testRetryOnException() throws Exception {
    SparkManager sparkManager = null;
    DataSetManager<Table> outputManager = null;
    try {
      Schema schema = Schema.recordOf(
        "retry_test",
        Schema.Field.of("id", Schema.of(Schema.Type.STRING)),
        Schema.Field.of("name", Schema.of(Schema.Type.STRING))
      );
      List<StructuredRecord> input = new ArrayList<>();
      StructuredRecord samuelRecord = StructuredRecord.builder(schema).set("id", "123").set("name", "samuel").build();
      StructuredRecord jacksonRecord = StructuredRecord.builder(schema).set("id", "456").set("name", "jackson").build();
      input.add(samuelRecord);
      input.add(jacksonRecord);

      DataStreamsConfig etlConfig = DataStreamsConfig.builder()
        .addStage(new ETLStage("retry_source", MockSource.getPlugin(schema, input)))
        .addStage(new ETLStage("retry_sink", MockSink.getPlugin("${retry_output_macro}")))
        .addStage(new ETLStage("retry_transform", RecoveringTransform.getPlugin()))
        .addConnection("retry_source", "retry_transform")
        .addConnection("retry_transform", "retry_sink")
        .setBatchInterval("1s")
        .build();

      ApplicationId appId = NamespaceId.DEFAULT.app("simpleRetryApp");
      AppRequest<DataStreamsConfig> appRequest = new AppRequest<>(APP_ARTIFACT, etlConfig);
      ApplicationManager appManager = deployApplication(appId, appRequest);

      Set<StructuredRecord> expected = new HashSet<>();
      expected.add(samuelRecord);
      expected.add(jacksonRecord);

      sparkManager = appManager.getSparkManager(DataStreamsSparkLauncher.NAME);
      String outputName = "retry_output";
      sparkManager.start(ImmutableMap.of("retry_output_macro", outputName));
      sparkManager.waitForRun(ProgramRunStatus.RUNNING, 10, TimeUnit.SECONDS);

      // since dataset name is a macro, the dataset isn't created until it is needed. Wait for it to exist
      Tasks.waitFor(true, () -> getDataset(outputName).get() != null, 3, TimeUnit.MINUTES);

      outputManager = getDataset(outputName);
      final DataSetManager<Table> outputManagerRef = outputManager;
      Tasks.waitFor(
        true,
        () -> {
          outputManagerRef.flush();
          Set<StructuredRecord> outputRecords = new HashSet<>(MockSink.readOutput(outputManagerRef));
          return expected.equals(outputRecords);
        },
        3,
        TimeUnit.MINUTES);
    } finally {
      RecoveringTransform.reset();
      if (outputManager != null) {
        MockSink.clear(outputManager);
      }
      if (sparkManager != null) {
        sparkManager.stop();
        sparkManager.waitForStopped(10, TimeUnit.SECONDS);
      }
    }
  }

  /**
   * Uses {@link RecoveringTransform} plugin and custom retry settings to test retry timeout.
   */
  @Test
  public void testRetryTimeout() throws Exception {
    SparkManager sparkManager = null;
    try {
      Schema schema = Schema.recordOf(
        "retry_timeout_test",
        Schema.Field.of("id", Schema.of(Schema.Type.STRING)),
        Schema.Field.of("name", Schema.of(Schema.Type.STRING))
      );
      List<StructuredRecord> input = new ArrayList<>();
      StructuredRecord samuelRecord = StructuredRecord.builder(schema).set("id", "123").set("name", "samuel").build();
      StructuredRecord jacksonRecord = StructuredRecord.builder(schema).set("id", "456").set("name", "jackson").build();
      input.add(samuelRecord);
      input.add(jacksonRecord);

      DataStreamsConfig etlConfig = DataStreamsConfig.builder()
        .addStage(new ETLStage("retry_timeout_source", MockSource.getPlugin(schema, input)))
        .addStage(new ETLStage("retry_timeout_sink", MockSink.getPlugin("${retry_timeout_output_macro}")))
        .addStage(new ETLStage("retry_timeout_transform", RecoveringTransform.getPlugin()))
        .addConnection("retry_timeout_source", "retry_timeout_transform")
        .addConnection("retry_timeout_transform", "retry_timeout_sink")
        .setBatchInterval("1s")
        .build();

      ApplicationId appId = NamespaceId.DEFAULT.app("simpleRetryTimeoutApp");
      AppRequest<DataStreamsConfig> appRequest = new AppRequest<>(APP_ARTIFACT, etlConfig);
      ApplicationManager appManager = deployApplication(appId, appRequest);

      sparkManager = appManager.getSparkManager(DataStreamsSparkLauncher.NAME);
      // Timeout retry in 1 min and set the base delay to 60s.
      sparkManager.start(ImmutableMap.of("retry_timeout_output_macro", "retry_timeout_output",
                                         "cdap.streaming.maxRetryTimeInMins", "1",
                                         "cdap.streaming.baseRetryDelayInSeconds", "60"));
      sparkManager.waitForRun(ProgramRunStatus.RUNNING, 10, TimeUnit.SECONDS);
      // Should fail after retry times out
      sparkManager.waitForRun(ProgramRunStatus.FAILED, 2, TimeUnit.MINUTES);
    } finally {
      RecoveringTransform.reset();
      if (sparkManager != null && sparkManager.isRunning()) {
        sparkManager.stop();
        sparkManager.waitForStopped(10, TimeUnit.SECONDS);
      }
    }
  }

  @Test
  public void testStreamingEvents() throws Exception {
    SparkManager sparkManager = null;
    DataSetManager<Table> outputManager = null;
    try {
      Schema schema = Schema.recordOf(
          "streaming_event_test",
          Schema.Field.of("id", Schema.of(Schema.Type.STRING)),
          Schema.Field.of("name", Schema.of(Schema.Type.STRING))
      );
      List<StructuredRecord> input = new ArrayList<>();
      StructuredRecord samuelRecord = StructuredRecord.builder(schema).set("id", "123").set("name", "samuel").build();
      StructuredRecord jacksonRecord = StructuredRecord.builder(schema).set("id", "456").set("name", "jackson").build();
      input.add(samuelRecord);
      input.add(jacksonRecord);

      Set<StructuredRecord> expected = new HashSet<>();
      expected.add(samuelRecord);
      expected.add(jacksonRecord);

      String sourceStageName = "streaming_event_source";
      DataStreamsConfig etlConfig = DataStreamsConfig.builder()
          .addStage(new ETLStage(
              sourceStageName, MockStreamingEventSource.getPlugin(schema, input)))
          .addStage(new ETLStage("streaming_event_sink", MockSink.getPlugin("${streaming_event_output_macro}")))
          .addConnection(sourceStageName, "streaming_event_sink")
          .setBatchInterval("1s")
          .setStopGracefully(false)
          .build();

      ApplicationId appId = NamespaceId.DEFAULT.app("StreamingEventApp");
      AppRequest<DataStreamsConfig> appRequest = new AppRequest<>(APP_ARTIFACT, etlConfig);
      ApplicationManager appManager = deployApplication(appId, appRequest);

      sparkManager = appManager.getSparkManager(DataStreamsSparkLauncher.NAME);
      // Timeout retry in 1 min and set the base delay to 60s.
      String outputName = "streaming_event_output";
      sparkManager.start(ImmutableMap.of("streaming_event_output_macro", outputName));
      sparkManager.waitForRun(ProgramRunStatus.RUNNING, 10, TimeUnit.SECONDS);

      String keyFormat = "%s.%s";
      AppStateStore state = getAppStateStore(appId.getNamespace(), appId.getApplication());
      String completedKey = String.format(keyFormat, sourceStageName,
          MockStreamingEventSource.MOCK_STREAMING_EVENT_SOURCE_COMPLETED);
      String startedKey = String.format(keyFormat, sourceStageName,
          MockStreamingEventSource.MOCK_STREAMING_EVENT_SOURCE_STARTED);
      String retryKey = String.format(keyFormat, sourceStageName,
          MockStreamingEventSource.MOCK_STREAMING_EVENT_SOURCE_RETRIED);

      // Wait for the calls
      Tasks.waitFor(true,
          () -> {
            Optional<byte[]> startedState = state.getState(startedKey);
            Optional<byte[]> completedState = state.getState(completedKey);
            Optional<byte[]> retryState = state.getState(retryKey);
            return startedState.isPresent() && completedState.isPresent()
                && !retryState.isPresent();
          },
          3, TimeUnit.MINUTES);
      state.deleteState(completedKey);
      state.deleteState(startedKey);
      state.deleteState(retryKey);

      // since dataset name is a macro, the dataset isn't created until it is needed. Wait for it to exist
      Tasks.waitFor(true, () -> getDataset(outputName).get() != null, 3, TimeUnit.MINUTES);

      outputManager = getDataset(outputName);
      final DataSetManager<Table> outputManagerRef = outputManager;
      Tasks.waitFor(
          true,
          () -> {
            outputManagerRef.flush();
            Set<StructuredRecord> outputRecords = new HashSet<>(
                MockSink.readOutput(outputManagerRef));
            return expected.equals(outputRecords);
          },
          3,
          TimeUnit.MINUTES);

    } finally {
      if (outputManager != null) {
        MockSink.clear(outputManager);
      }
      if (sparkManager != null && sparkManager.isRunning()) {
        sparkManager.stop();
        sparkManager.waitForStopped(10, TimeUnit.SECONDS);
      }
    }
  }

  @Test
  public void testStreamingEventsWithRetry() throws Exception {
    SparkManager sparkManager = null;
    DataSetManager<Table> outputManager = null;
    try {
      Schema schema = Schema.recordOf(
          "streaming_event_test",
          Schema.Field.of("id", Schema.of(Schema.Type.STRING)),
          Schema.Field.of("name", Schema.of(Schema.Type.STRING))
      );
      List<StructuredRecord> input = new ArrayList<>();
      StructuredRecord samuelRecord = StructuredRecord.builder(schema).set("id", "123").set("name", "samuel").build();
      StructuredRecord jacksonRecord = StructuredRecord.builder(schema).set("id", "456").set("name", "jackson").build();
      input.add(samuelRecord);
      input.add(jacksonRecord);

      Set<StructuredRecord> expected = new HashSet<>();
      expected.add(samuelRecord);
      expected.add(jacksonRecord);

      String sourceStageName = "streaming_event_source_retry";
      String transformStageName = "streaming_event_transform_retry";
      String sinkStageName = "streaming_event_sink_retry";
      String outputMacroName = "streaming_event_retry_output_macro";
      DataStreamsConfig etlConfig = DataStreamsConfig.builder()
          .addStage(new ETLStage(
              sourceStageName, MockStreamingEventSource.getPlugin(schema, input)))
          .addStage(new ETLStage(sinkStageName, MockSink.getPlugin(
              "${" + outputMacroName + "}")))
          .addStage(new ETLStage(transformStageName, RecoveringTransform.getPlugin()))
          .addConnection(sourceStageName, transformStageName)
          .addConnection(transformStageName, sinkStageName)
          .setBatchInterval("1s")
          .setStopGracefully(false)
          .build();

      ApplicationId appId = NamespaceId.DEFAULT.app("StreamingEventApp");
      AppRequest<DataStreamsConfig> appRequest = new AppRequest<>(APP_ARTIFACT, etlConfig);
      ApplicationManager appManager = deployApplication(appId, appRequest);

      sparkManager = appManager.getSparkManager(DataStreamsSparkLauncher.NAME);
      // Timeout retry in 1 min and set the base delay to 60s.
      String outputName = "streaming_event_output";
      sparkManager.start(ImmutableMap.of(outputMacroName, outputName));
      sparkManager.waitForRun(ProgramRunStatus.RUNNING, 10, TimeUnit.SECONDS);

      String keyFormat = "%s.%s";
      AppStateStore state = getAppStateStore(appId.getNamespace(), appId.getApplication());
      String completedKey = String.format(keyFormat, sourceStageName,
          MockStreamingEventSource.MOCK_STREAMING_EVENT_SOURCE_COMPLETED);
      String startedKey = String.format(keyFormat, sourceStageName,
          MockStreamingEventSource.MOCK_STREAMING_EVENT_SOURCE_STARTED);
      String retryKey = String.format(keyFormat, sourceStageName,
          MockStreamingEventSource.MOCK_STREAMING_EVENT_SOURCE_RETRIED);

      // Wait for the calls
      Tasks.waitFor(true,
          () -> {
            Optional<byte[]> startedState = state.getState(startedKey);
            Optional<byte[]> completedState = state.getState(completedKey);
            Optional<byte[]> retryState = state.getState(retryKey);
            return startedState.isPresent() && retryState.isPresent() && completedState.isPresent();
          },
          3, TimeUnit.MINUTES);
      state.deleteState(completedKey);
      state.deleteState(startedKey);
      state.deleteState(retryKey);

      // since dataset name is a macro, the dataset isn't created until it is needed. Wait for it to exist
      Tasks.waitFor(true, () -> getDataset(outputName).get() != null, 3, TimeUnit.MINUTES);

      outputManager = getDataset(outputName);
      final DataSetManager<Table> outputManagerRef = outputManager;
      Tasks.waitFor(
          true,
          () -> {
            outputManagerRef.flush();
            Set<StructuredRecord> outputRecords = new HashSet<>(
                MockSink.readOutput(outputManagerRef));
            return expected.equals(outputRecords);
          },
          3,
          TimeUnit.MINUTES);

    } finally {
      RecoveringTransform.reset();
      if (outputManager != null) {
        MockSink.clear(outputManager);
      }
      if (sparkManager != null && sparkManager.isRunning()) {
        sparkManager.stop();
        sparkManager.waitForStopped(10, TimeUnit.SECONDS);
      }
    }
  }

  @Test
  public void testNonConsolidatedPrepareRunArgsOverrideUserSpoof() throws Exception {
    // Assign
    Schema inputSchema = Schema.recordOf("input", Schema.Field.of("id", Schema.of(Schema.Type.STRING)));
    File configFile = writeTempConfig("trusted-v1");
    File outputDir = new File(TMP_FOLDER.newFolder(), "NonConsolidatedPrepArgApp-out");
    List<StructuredRecord> input = Collections.singletonList(
      StructuredRecord.builder(inputSchema).set("id", "rec-1").build());
    DataStreamsConfig config = buildPreparedTransformConfig(
      MockSource.getPlugin(inputSchema, input), configFile, outputDir, null, null);
    Map<String, String> runArgs = ImmutableMap.of(
      PrepareRunArgTransform.ARG_KEY, "spoofed-by-user",
      io.cdap.cdap.etl.common.Constants.CONSOLIDATE_STAGES, "false");
    Set<StructuredRecord> expected = expectedConfigRecordSet(PrepareRunArgTransform.getOutputSchema(), "trusted-v1");

    // Act
    Set<StructuredRecord> actual = runSinglePhaseAndCollect(
      "NonConsolidatedPrepArgApp", config, runArgs, outputDir, PrepareRunArgTransform.getOutputSchema());

    // Assert
    Assert.assertEquals(expected, actual);
  }

  @Test
  public void testCheckpointedRestartRefreshesPreparedArgs() throws Exception {
    // Assign
    Schema inputSchema = Schema.recordOf("input", Schema.Field.of("id", Schema.of(Schema.Type.STRING)));
    File configFile1 = writeTempConfig("trusted-v1");
    File configFile2 = writeTempConfig("trusted-2-v1");
    File outputDir1 = new File(TMP_FOLDER.newFolder(), "CheckpointedPrepArgApp-out1");
    File outputDir2 = new File(TMP_FOLDER.newFolder(), "CheckpointedPrepArgApp-out2");
    List<StructuredRecord> input = Collections.singletonList(
      StructuredRecord.builder(inputSchema).set("id", "rec-1").build());
    String appName = "CheckpointedPrepArgApp";
    DataStreamsConfig config = buildPreparedTransformConfig(
      MockSource.getPlugin(inputSchema, input), configFile1, outputDir1, configFile2, outputDir2);
    ApplicationManager appManager = deployApplication(
      NamespaceId.DEFAULT.app(appName), new AppRequest<>(APP_ARTIFACT, config));
    SparkManager sparkManager = appManager.getSparkManager(DataStreamsSparkLauncher.NAME);
    Map<String, String> run1Args = ImmutableMap.of(
      PrepareRunArgTransform.ARG_KEY, "spoofed-by-user",
      io.cdap.cdap.etl.common.Constants.CONSOLIDATE_STAGES, "true");
    Map<String, String> run2Args = ImmutableMap.of(
      PrepareRunArgTransform.ARG_KEY, "spoofed-after-restart",
      io.cdap.cdap.etl.common.Constants.CONSOLIDATE_STAGES, "true");

    // Act
    List<Set<StructuredRecord>> run1Outputs;
    boolean hadCheckpoints;
    List<Set<StructuredRecord>> run2Outputs;
    try {
      run1Outputs = runAndCollectOutputs(
        sparkManager, run1Args, true, outputDir1, outputDir2, PrepareRunArgTransform.getOutputSchema());
      hadCheckpoints = hasCheckpointFiles(new File(TMP_FOLDER.getRoot(), appName));
      DirUtils.deleteDirectoryContents(outputDir1);
      DirUtils.deleteDirectoryContents(outputDir2);
      Files.write(configFile1.toPath(), "trusted-v2-after-restart".getBytes(StandardCharsets.UTF_8));
      Files.write(configFile2.toPath(), "trusted-2-v2-after-restart".getBytes(StandardCharsets.UTF_8));
      run2Outputs = runAndCollectOutputs(
        sparkManager, run2Args, false, outputDir1, outputDir2, PrepareRunArgTransform.getOutputSchema());
    } finally {
      if (sparkManager.isRunning()) {
        sparkManager.stop();
        sparkManager.waitForStopped(1, TimeUnit.MINUTES);
      }
    }

    // Assert
    Schema outSchema = PrepareRunArgTransform.getOutputSchema();
    Assert.assertTrue("Expected Spark checkpoint files before restart", hadCheckpoints);
    Assert.assertEquals(expectedConfigRecordSet(outSchema, "trusted-v1"), run1Outputs.get(0));
    Assert.assertEquals(expectedConfigRecordSet(outSchema, "trusted-2-v1"), run1Outputs.get(1));
    Assert.assertEquals(expectedConfigRecordSet(outSchema, "trusted-v2-after-restart"), run2Outputs.get(0));
    Assert.assertEquals(expectedConfigRecordSet(outSchema, "trusted-2-v2-after-restart"), run2Outputs.get(1));
  }

  @Test
  public void testStateStorePrepareRunArgsOverrideUserSpoof() throws Exception {
    // Assign
    Schema inputSchema = Schema.recordOf("input", Schema.Field.of("id", Schema.of(Schema.Type.STRING)));
    File configFile1 = writeTempConfig("trusted-state-1");
    File configFile2 = writeTempConfig("trusted-state-2");
    File outputDir1 = new File(TMP_FOLDER.newFolder(), "StateStorePrepArgApp-out1");
    File outputDir2 = new File(TMP_FOLDER.newFolder(), "StateStorePrepArgApp-out2");
    List<StructuredRecord> input = Collections.singletonList(
      StructuredRecord.builder(inputSchema).set("id", "rec-1").build());
    // The mock event source emits no RDD after its first batch, so Spark creates no jobs for the later batches.
    // A graceful stop waits for those batches until the termination timeout, which is as long as the wait for
    // the program to stop. Stop immediately instead, as the other tests using this source do.
    DataStreamsConfig config = buildPreparedTransformConfig(
      MockStreamingEventSource.getPlugin(inputSchema, input), configFile1, outputDir1, configFile2, outputDir2,
      false);
    Map<String, String> runArgs = ImmutableMap.of(
      PrepareRunArgTransform.ARG_KEY, "spoofed-by-user",
      io.cdap.cdap.etl.common.Constants.CONSOLIDATE_STAGES, "true");

    // Act
    List<Set<StructuredRecord>> outputs = runConsolidatedAndCollect(
      "StateStorePrepArgApp", config, runArgs, outputDir1, outputDir2, PrepareRunArgTransform.getOutputSchema());

    // Assert
    Schema outSchema = PrepareRunArgTransform.getOutputSchema();
    Assert.assertEquals(expectedConfigRecordSet(outSchema, "trusted-state-1"), outputs.get(0));
    Assert.assertEquals(expectedConfigRecordSet(outSchema, "trusted-state-2"), outputs.get(1));
  }

  @Test
  public void testSinkPrepareRunArgsOverrideUserSpoof() throws Exception {
    // Assign
    Schema inputSchema = Schema.recordOf("input", Schema.Field.of("id", Schema.of(Schema.Type.STRING)));
    File configFile = writeTempConfig("trusted-sink-v1");
    File outputDir = new File(TMP_FOLDER.newFolder(), "SinkPrepArgApp-out");
    List<StructuredRecord> input = Collections.singletonList(
      StructuredRecord.builder(inputSchema).set("id", "rec-1").build());
    DataStreamsConfig config = DataStreamsConfig.builder()
      .addStage(new ETLStage("source", MockSource.getPlugin(inputSchema, input)))
      .addStage(new ETLStage("transform", IdentityTransform.getPlugin()))
      .addStage(new ETLStage("sink", PrepareRunArgSink.getPlugin("s1", outputDir.getAbsolutePath(),
                                                                configFile.getAbsolutePath())))
      .addConnection("source", "transform")
      .addConnection("transform", "sink")
      .setCheckpointDir(checkpointDir)
      .setBatchInterval("1s")
      .build();
    Map<String, String> runArgs = ImmutableMap.of(
      PrepareRunArgSink.ARG_KEY, "spoofed-by-user",
      io.cdap.cdap.etl.common.Constants.CONSOLIDATE_STAGES, "false");
    Set<StructuredRecord> expected = expectedConfigRecordSet(PrepareRunArgSink.getOutputSchema(), "trusted-sink-v1");

    // Act
    Set<StructuredRecord> actual = runSinglePhaseAndCollect(
      "SinkPrepArgApp", config, runArgs, outputDir, PrepareRunArgSink.getOutputSchema());

    // Assert
    Assert.assertEquals(expected, actual);
  }

  @Test
  public void testPrepareRunFailureFailsPipelineStartup() throws Exception {
    // Assign
    Schema inputSchema = Schema.recordOf("input", Schema.Field.of("id", Schema.of(Schema.Type.STRING)));
    File configFile = writeTempConfig(PrepareRunArgTransform.FAIL_MARKER);
    File outputDir = new File(TMP_FOLDER.newFolder(), "fail-output");
    List<StructuredRecord> input = Collections.singletonList(
      StructuredRecord.builder(inputSchema).set("id", "1").build());
    DataStreamsConfig config = buildPreparedTransformConfig(
      MockSource.getPlugin(inputSchema, input), configFile, outputDir, null, null);
    ApplicationManager appManager = deployApplication(
      NamespaceId.DEFAULT.app("FailClosedPrepArgApp"), new AppRequest<>(APP_ARTIFACT, config));
    SparkManager sparkManager = appManager.getSparkManager(DataStreamsSparkLauncher.NAME);
    // Even with a spoofed user runtime argument, startup prepareRun() failure must fail closed.
    Map<String, String> spoofedArgs = ImmutableMap.of(
      PrepareRunArgTransform.ARG_KEY, "spoofed-by-user",
      io.cdap.cdap.etl.common.Constants.CONSOLIDATE_STAGES, "false");

    // Act
    List<StructuredRecord> actualOutput;
    try {
      sparkManager.start(spoofedArgs);
      sparkManager.waitForRun(ProgramRunStatus.FAILED, 2, TimeUnit.MINUTES);
      actualOutput = MockExternalSink.readOutput(outputDir.getAbsolutePath(), PrepareRunArgTransform.getOutputSchema());
    } finally {
      if (sparkManager.isRunning()) {
        sparkManager.stop();
        sparkManager.waitForStopped(1, TimeUnit.MINUTES);
      }
    }

    // Assert
    Assert.assertTrue(actualOutput.isEmpty());
  }

  private static Set<StructuredRecord> expectedConfigRecordSet(Schema schema, String configValue) {
    return Collections.singleton(
      StructuredRecord.builder(schema)
        .set("id", "rec-1")
        .set("config", configValue)
        .build());
  }

  private File writeTempConfig(String value) throws Exception {
    File file = TMP_FOLDER.newFile();
    Files.write(file.toPath(), value.getBytes(StandardCharsets.UTF_8));
    return file;
  }

  private DataStreamsConfig buildPreparedTransformConfig(io.cdap.cdap.etl.proto.v2.ETLPlugin sourcePlugin,
                                                         File configFile1, File outputDir1,
                                                         File configFile2, File outputDir2) {
    return buildPreparedTransformConfig(sourcePlugin, configFile1, outputDir1, configFile2, outputDir2, true);
  }

  private DataStreamsConfig buildPreparedTransformConfig(io.cdap.cdap.etl.proto.v2.ETLPlugin sourcePlugin,
                                                         File configFile1, File outputDir1,
                                                         File configFile2, File outputDir2,
                                                         boolean stopGracefully) {
    DataStreamsConfig.Builder builder = DataStreamsConfig.builder()
      .addStage(new ETLStage("source", sourcePlugin))
      .addStage(new ETLStage("transform", PrepareRunArgTransform.getPlugin(configFile1.getAbsolutePath())))
      .addStage(new ETLStage("sink", MockExternalSink.getPlugin(UUID.randomUUID().toString(), "s1",
                                                                outputDir1.getAbsolutePath())))
      .addConnection("source", "transform")
      .addConnection("transform", "sink")
      .setCheckpointDir(checkpointDir)
      .setBatchInterval("1s")
      .setStopGracefully(stopGracefully);
    if (configFile2 != null && outputDir2 != null) {
      // CombinerDag requires >=2 combinable sink branches from a common ancestor to consolidate
      // transforms and sinks into StreamingMultiSinkFunction / MultiSinkFunction.
      builder
        .addStage(new ETLStage("transform2", PrepareRunArgTransform.getPlugin(configFile2.getAbsolutePath())))
        .addStage(new ETLStage("sink2", MockExternalSink.getPlugin(UUID.randomUUID().toString(), "s2",
                                                                   outputDir2.getAbsolutePath())))
        .addConnection("source", "transform2")
        .addConnection("transform2", "sink2");
    }
    return builder.build();
  }

  private Set<StructuredRecord> runSinglePhaseAndCollect(String appName, DataStreamsConfig config,
                                                         Map<String, String> runArgs, File outputDir,
                                                         Schema outputSchema) throws Exception {
    return runConsolidatedAndCollect(appName, config, runArgs, outputDir, null, outputSchema).get(0);
  }

  private List<Set<StructuredRecord>> runConsolidatedAndCollect(String appName, DataStreamsConfig config,
                                                                Map<String, String> runArgs, File outputDir1,
                                                                File outputDir2, Schema outputSchema) throws Exception {
    ApplicationManager appManager = deployApplication(
      NamespaceId.DEFAULT.app(appName), new AppRequest<>(APP_ARTIFACT, config));
    SparkManager sparkManager = appManager.getSparkManager(DataStreamsSparkLauncher.NAME);
    try {
      return runAndCollectOutputs(sparkManager, runArgs, true, outputDir1, outputDir2, outputSchema);
    } finally {
      if (sparkManager.isRunning()) {
        sparkManager.stop();
        sparkManager.waitForStopped(1, TimeUnit.MINUTES);
      }
    }
  }

  private static List<Set<StructuredRecord>> runAndCollectOutputs(SparkManager sparkManager,
                                                                  Map<String, String> runArgs,
                                                                  boolean waitForGoodRun, File outputDir1,
                                                                  File outputDir2, Schema outputSchema)
    throws Exception {
    if (waitForGoodRun) {
      sparkManager.startAndWaitForGoodRun(runArgs, ProgramRunStatus.RUNNING, 2, TimeUnit.MINUTES);
    } else {
      sparkManager.startAndWaitForRun(runArgs, ProgramRunStatus.RUNNING, 2, TimeUnit.MINUTES);
    }
    waitForNonEmptyOutput(outputDir1, outputDir2, outputSchema);
    List<Set<StructuredRecord>> outputs = new ArrayList<>();
    outputs.add(new HashSet<>(MockExternalSink.readOutput(outputDir1.getAbsolutePath(), outputSchema)));
    if (outputDir2 != null) {
      outputs.add(new HashSet<>(MockExternalSink.readOutput(outputDir2.getAbsolutePath(), outputSchema)));
    }
    sparkManager.stop();
    sparkManager.waitForStopped(1, TimeUnit.MINUTES);
    return outputs;
  }

  private static void waitForNonEmptyOutput(File outputDir1, File outputDir2, Schema schema) throws Exception {
    Tasks.waitFor(true, () -> {
      if (MockExternalSink.readOutput(outputDir1.getAbsolutePath(), schema).isEmpty()) {
        return false;
      }
      if (outputDir2 != null && MockExternalSink.readOutput(outputDir2.getAbsolutePath(), schema).isEmpty()) {
        return false;
      }
      return true;
    }, 2, TimeUnit.MINUTES);
  }

  private static boolean hasCheckpointFiles(File dir) {
    File[] children = dir.listFiles();
    if (children == null) {
      return false;
    }
    for (File child : children) {
      if (child.isFile() && child.getName().startsWith("checkpoint-")) {
        return true;
      }
      if (child.isDirectory() && hasCheckpointFiles(child)) {
        return true;
      }
    }
    return false;
  }
}
