/*
 * Copyright © 2018-2020 Cask Data, Inc.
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

package io.cdap.cdap.runtime.spi.provisioner.dataproc;

import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.StatusCode;
import com.google.cloud.dataproc.v1.ClusterOperationMetadata;
import com.google.cloud.dataproc.v1.ClusterOperationStatus;
import com.google.cloud.dataproc.v1.ClusterStatus.State;
import com.google.common.collect.ImmutableMap;
import com.google.longrunning.Operation;
import com.sun.net.httpserver.HttpServer;
import com.google.protobuf.Any;
import com.google.protobuf.Timestamp;
import io.cdap.cdap.api.exception.ErrorCategory;
import io.cdap.cdap.api.exception.ErrorCategory.ErrorCategoryEnum;
import io.cdap.cdap.api.exception.ErrorType;
import io.cdap.cdap.runtime.spi.MockVersionInfo;
import io.cdap.cdap.runtime.spi.ProgramRunInfo;
import io.cdap.cdap.runtime.spi.RuntimeMonitorType;
import io.cdap.cdap.runtime.spi.SparkCompat;
import io.cdap.cdap.runtime.spi.common.DataprocImageVersion;
import io.cdap.cdap.runtime.spi.common.DataprocMetric;
import io.cdap.cdap.runtime.spi.common.DataprocUtils;
import io.cdap.cdap.runtime.spi.provisioner.Cluster;
import io.cdap.cdap.runtime.spi.provisioner.ClusterStatus;
import io.cdap.cdap.runtime.spi.runtimejob.DataprocRuntimeJobManager;
import io.cdap.cdap.runtime.spi.runtimejob.RuntimeJobManager;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import java.util.stream.Stream;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.runners.MockitoJUnitRunner;

/**
 * Tests for Dataproc provisioner
 */
@RunWith(MockitoJUnitRunner.class)
public class DataprocProvisionerTest {
  private static final String RESOURCE_MAX_PERCENT_KEY =
    "capacity-scheduler:yarn.scheduler.capacity.maximum-am-resource-percent";
  private static final String RESOURCE_MAX_PERCENT_VAL = "0.5";
  private static final String CLUSTER_META_DATA =
      "metadata-key1|metadata-val1;metadata-key2|metadata-val2";
  private static final String SERVICE_ACCOUNT = "service-account-1";
  private static final String TOKEN_ENDPOINT = "end-point1";

  @Mock
  private DataprocClient dataprocClient;
  @Mock
  private Cluster cluster;
  @Mock
  private Cluster cluster2;

  private DataprocProvisioner provisioner;
  @Captor
  private ArgumentCaptor<Map<String, String>> addedLabelsCaptor;

  MockProvisionerContext context = new MockProvisionerContext();

  @Before
  public void init() {
    provisioner = new DataprocProvisioner((conf, errorCategory) -> dataprocClient);
    MockProvisionerSystemContext provisionerSystemContext = new MockProvisionerSystemContext();

    // default system properties defined by DataprocProvisioner
    provisionerSystemContext.addProperty(DataprocConf.NETWORK, "old-network");
    provisionerSystemContext.addProperty(DataprocConf.STACKDRIVER_LOGGING_ENABLED, "true");
    provisionerSystemContext
      .addProperty(DataprocConf.CLUSTER_META_DATA, CLUSTER_META_DATA);
    provisionerSystemContext.addProperty(DataprocConf.SERVICE_ACCOUNT, SERVICE_ACCOUNT);
    provisionerSystemContext.addProperty(DataprocConf.TOKEN_ENDPOINT_KEY, TOKEN_ENDPOINT);

    // default system properties defined by AbstractDataprocProvisioner
    provisionerSystemContext
        .addProperty(RESOURCE_MAX_PERCENT_KEY, RESOURCE_MAX_PERCENT_VAL);
    provisionerSystemContext
        .addProperty("labels", "system-prop=value,user=system");
    // non-default system properties
    provisionerSystemContext.addProperty("non-system-default-key", "any-value");
    provisionerSystemContext.setCDAPVersion("6.4");

    provisioner.initialize(provisionerSystemContext);
  }

  @Test
  public void testRunKey() throws Exception {
    // test basic
    ProgramRunInfo programRunInfo = new ProgramRunInfo.Builder()
      .setNamespace("ns")
      .setApplication("app")
      .setVersion("1.0")
      .setProgramType("workflow")
      .setProgram("program")
      .setRun(UUID.randomUUID().toString())
      .build();
    Assert.assertEquals("cdap-app-" + programRunInfo.getRun(),
        new DataprocProvisioner().getRunKey(
            new MockProvisionerContext(programRunInfo)));

    // test lowercasing, stripping of invalid characters, and truncation
    programRunInfo = new ProgramRunInfo.Builder()
      .setNamespace("ns")
      .setApplication("My@Appl!cation")
      .setVersion("1.0")
      .setProgramType("workflow")
      .setProgram("program")
      .setRun(UUID.randomUUID().toString())
      .build();
    Assert.assertEquals("cdap-myapplcat-" + programRunInfo.getRun(),
        new DataprocProvisioner().getRunKey(
            new MockProvisionerContext(programRunInfo)));
  }

  @Test
  public void testDataprocConf() {
    Map<String, String> props = new HashMap<>();
    String scopes = String.format("%s,https://www.googleapis.com/auth/drive",
        DataprocConf.CLOUD_PLATFORM_SCOPE);

    props.put(DataprocConf.PROJECT_ID_KEY, "pid");
    props.put("accountKey", "key");
    props.put("region", "region1");
    props.put("zone", "region1-a");
    props.put("network", "network");
    props.put("spark:spark.reducer.maxSizeInFlight", "100");
    props.put("hadoop-env:MAPREDUCE_CLASSPATH", "xyz");
    props.put("dataproc:am.primary_only", "true");
    props.put("clusterMetaData",
        "metadata-key1|metadata-val1;metadata-key2|metadata-val2");
    props.put("clusterLabels", "label-key1|label-val1;label-key2|label-val2");
    props.put("token.endpoint", "point1");
    props.put("secureBootEnabled", "false");
    props.put("vTpmEnabled", "true");
    props.put("integrityMonitoringEnabled", "true");
    props.put("idleTTL", "20");
    props.put("clusterReuseRetryDelayMs", "20");
    props.put("clusterReuseRetryMaxMs", "200");
    props.put(DataprocConf.SCOPES, scopes);

    DataprocConf conf = DataprocConf.create(props);

    Assert.assertEquals("pid", conf.getProjectId());
    Assert.assertEquals("region1", conf.getRegion());
    Assert.assertEquals("region1-a", conf.getZone());
    Assert.assertEquals("point1", conf.getTokenEndpoint());
    Assert.assertEquals(20, conf.getIdleTtlMinutes());
    Map<String, String> clusterMetaData = conf.getClusterMetaData();
    Assert.assertEquals("metadata-val1", clusterMetaData.get("metadata-key1"));
    Assert.assertEquals("metadata-val2", clusterMetaData.get("metadata-key2"));

    Map<String, String> clusterLabels = conf.getClusterLabels();
    Assert.assertEquals("label-val1", clusterLabels.get("label-key1"));
    Assert.assertEquals("label-val2", clusterLabels.get("label-key2"));

    Map<String, String> dataprocProps = conf.getClusterProperties();
    Assert.assertEquals(3, dataprocProps.size());

    Assert.assertEquals("100",
        dataprocProps.get("spark:spark.reducer.maxSizeInFlight"));
    Assert.assertEquals("xyz",
        dataprocProps.get("hadoop-env:MAPREDUCE_CLASSPATH"));
    Assert.assertEquals("true", dataprocProps.get("dataproc:am.primary_only"));

    Assert.assertFalse(conf.isSecureBootEnabled());
    Assert.assertTrue(conf.isvTpmEnabled());
    Assert.assertTrue(conf.isIntegrityMonitoringEnabled());

    Assert.assertEquals(20, conf.getClusterReuseRetryDelayMs());
    Assert.assertEquals(200, conf.getClusterReuseRetryMaxMs());
    Assert.assertEquals(scopes, String.join(",", conf.getScopes()));
  }

  @Test
  public void testDataprocConfDefaultIdleTtl() {
    Map<String, String> props = new HashMap<>();
    props.put(DataprocConf.PROJECT_ID_KEY, "pid");
    props.put("accountKey", "key");
    props.put("region", "region1");
    DataprocConf conf = DataprocConf.create(props);
    Assert.assertEquals(30, conf.getIdleTtlMinutes());
  }

  @Test
  public void testAutoZone() {
    Map<String, String> props = new HashMap<>();
    props.put(DataprocConf.PROJECT_ID_KEY, "pid");
    props.put("accountKey", "key");
    props.put("region", "region1");
    props.put("zone", "auto-detect");
    props.put("network", "network");

    DataprocConf conf = DataprocConf.create(props);
    Assert.assertNull(conf.getZone());
  }

  @Test(expected = IllegalArgumentException.class)
  public void testInvalidZoneCheck() {
    Map<String, String> props = new HashMap<>();
    props.put(DataprocConf.PROJECT_ID_KEY, "pid");
    props.put("accountKey", "key");
    props.put("region", "region1");
    props.put("zone", "region2-a");
    props.put("network", "network");

    DataprocConf.create(props);
  }

  @Test
  public void testCreateContextProperties() {
    final String network = "test-network";
    context.addProperty(DataprocConf.NETWORK, network);

    Map<String, String> properties = provisioner.createContextProperties(
        context);

    Assert.assertEquals(network, properties.get(DataprocConf.NETWORK));
    Assert.assertEquals("true",
        properties.get(DataprocConf.STACKDRIVER_LOGGING_ENABLED));
    Assert.assertEquals(RESOURCE_MAX_PERCENT_VAL,
        properties.get(RESOURCE_MAX_PERCENT_KEY));
    Assert.assertEquals(CLUSTER_META_DATA,
        properties.get(DataprocConf.CLUSTER_META_DATA));
    Assert.assertEquals(SERVICE_ACCOUNT,
        properties.get(DataprocConf.SERVICE_ACCOUNT));
    Assert.assertEquals(TOKEN_ENDPOINT,
        properties.get(DataprocConf.TOKEN_ENDPOINT_KEY));
    Assert.assertNull(properties.get("non-system-default-key"));
  }

  @Test
  public void testCustomImageUri() {
    Map<String, String> props = new HashMap<>();
    String customUri = "https://www.googleapis.com/compute/v1/projects/p1/global/images/testimage";
    props.put(DataprocConf.CUSTOM_IMAGE_URI, customUri);
    props.put("accountKey", "key");
    props.put("projectId", "my project");
    props.put("zone", "region1-a");

    DataprocConf conf = DataprocConf.create(props);
    Assert.assertEquals(customUri, conf.getCustomImageUri());
  }

  @Test
  public void testGetImageVersion() {
    DataprocConf defaultConf = DataprocConf.create(ImmutableMap.of(
      "accountKey", "key",
      "projectId", "my project",
      "zone", "region1-a"
    ));
    DataprocConf explicitVersionConf = DataprocConf.create(ImmutableMap.of(
      "accountKey", "key",
      "projectId", "my project",
      "zone", "region1-a",
      DataprocConf.IMAGE_VERSION, "explicit"
    ));

    context.setSparkCompat(SparkCompat.SPARK3_2_12);
    Assert.assertEquals("2.3", provisioner.getImageVersion(context, defaultConf));
    Assert.assertEquals("explicit", provisioner.getImageVersion(context, explicitVersionConf));

    context.setAppCDAPVersionInfo(new MockVersionInfo("6.5.0"));
    Assert.assertEquals("2.3", provisioner.getImageVersion(context, defaultConf));
    Assert.assertEquals("explicit", provisioner.getImageVersion(context, explicitVersionConf));

    context.setAppCDAPVersionInfo(new MockVersionInfo("6.4.0"));
    Assert.assertEquals("2.3", provisioner.getImageVersion(context, defaultConf));
    Assert.assertEquals("explicit", provisioner.getImageVersion(context, explicitVersionConf));

    //Doublecheck we still get 2.1 for Spark 3 even with CDAP 6.4
    context.setSparkCompat(SparkCompat.SPARK3_2_12);
    Assert.assertEquals("2.3", provisioner.getImageVersion(context, defaultConf));

  }

  @Test
  public void testClusterCreateNoReuse() throws Exception {
    context.addProperty("accountKey", "testKey");
    context.addProperty(DataprocConf.PROJECT_ID_KEY, "testProject");
    context.addProperty("region", "testRegion");
    context.addProperty("idleTTL", "5");
    context.addProperty(DataprocConf.SKIP_DELETE, "true");
    context.setProfileName("testProfile");
    ProgramRunInfo programRunInfo = new ProgramRunInfo.Builder()
      .setNamespace("ns")
      .setApplication("app")
      .setVersion("1.0")
      .setProgramType("workflow")
      .setProgram("program")
      .setRun("runId")
      .build();
    context.setProgramRunInfo(programRunInfo);
    context.setSparkCompat(SparkCompat.SPARK3_2_12);
    context.setRuntimeMonitorType(RuntimeMonitorType.URL);
    context.addProperty(DataprocConf.CLUSTER_REUSE_ENABLED, "false");
    context.setErrorCategory(new ErrorCategory(ErrorCategoryEnum.PROVISIONING));

    Mockito.when(dataprocClient.getCluster("cdap-app-runId"))
        .thenReturn(Optional.empty());
    Mockito.when(dataprocClient.createCluster(Mockito.eq("cdap-app-runId"),
            Mockito.eq("2.3"), addedLabelsCaptor.capture(), Mockito.eq(false)))
      .thenReturn(ClusterOperationMetadata.getDefaultInstance());
    Cluster expectedCluster = new Cluster(
      "cdap-app-runId", ClusterStatus.CREATING, Collections.emptyList(), Collections.emptyMap());
    Assert.assertEquals(expectedCluster, provisioner.createCluster(context));
    HashMap<String, String> expectedLables = new HashMap<>();
    expectedLables.put("cdap-version", "6_4");
    expectedLables.put("system-prop", "value");
    expectedLables.put("user", "system");
    Assert.assertEquals(expectedLables,
        addedLabelsCaptor.getValue());
  }

  @Test
  public void testClusterReuseOnCreate() throws Exception {
    context.addProperty("accountKey", "testKey");
    context.addProperty(DataprocConf.PROJECT_ID_KEY, "testProject");
    context.addProperty("region", "testRegion");
    context.addProperty("idleTTL", "5");
    context.addProperty(DataprocConf.SKIP_DELETE, "true");
    context.setProfileName("testProfile");
    context.addProperty(DataprocConf.CLUSTER_REUSE_RETRY_DELAY_MS, "0");
    ProgramRunInfo programRunInfo = new ProgramRunInfo.Builder()
      .setNamespace("ns")
      .setApplication("app")
      .setVersion("1.0")
      .setProgramType("workflow")
      .setProgram("program")
      .setRun("runId")
      .build();
    context.setProgramRunInfo(programRunInfo);
    context.setErrorCategory(new ErrorCategory(ErrorCategoryEnum.PROVISIONING));

    //A. Check with existing client, probably after a retry
    Mockito.when(dataprocClient.getClusters(
            Collections.singletonMap(AbstractDataprocProvisioner.LABEL_RUN_KEY, "cdap-app-runId")))
        .thenAnswer(i -> Stream.of(cluster));
    Mockito.when(cluster.getStatus())
        .thenReturn(ClusterStatus.RUNNING);
    Assert.assertEquals(cluster, provisioner.createCluster(context));

    //B. With preallocated cluster in "bad" state new allocation should happen.
    Mockito.when(cluster.getStatus())
        .thenReturn(ClusterStatus.FAILED);
    Mockito.when(cluster2.getName())
        .thenReturn("cluster2");
    DataprocConf conf = DataprocConf.create(
        provisioner.createContextProperties(context));
    ImmutableMap<String, String> reuseClusterFilter = ImmutableMap.of(
        AbstractDataprocProvisioner.LABEL_VERSON, "6_4",
        AbstractDataprocProvisioner.LABEL_REUSE_KEY, conf.getClusterReuseKey(),
        AbstractDataprocProvisioner.LABEL_PROFILE, "testProfile");

    Mockito.when(dataprocClient.getClusters(Mockito.eq(reuseClusterFilter), Mockito.any()))
        //B.1. When there is no good cluster found, a retry should happen
        .thenAnswer(i -> {
          //Ensure we call the predicate
          Predicate clusterPredicate = i.getArgument(1, Predicate.class);
          com.google.cloud.dataproc.v1.Cluster updatingCluster = com.google.cloud.dataproc.v1.Cluster.newBuilder()
              .setStatus(com.google.cloud.dataproc.v1.ClusterStatus.newBuilder()
                  .setState(State.UPDATING))
              .build();
          com.google.cloud.dataproc.v1.Cluster deletingCluster = com.google.cloud.dataproc.v1.Cluster.newBuilder()
              .setStatus(com.google.cloud.dataproc.v1.ClusterStatus.newBuilder()
                  .setState(State.DELETING))
              .build();
          Assert.assertFalse(clusterPredicate.test(updatingCluster));
          Assert.assertFalse(clusterPredicate.test(deletingCluster));
          return Stream.empty();
        })
        //B.2. Finally a reuse cluster found
        .thenAnswer(i -> Stream.of(cluster2));

    Assert.assertEquals(cluster2, provisioner.createCluster(context));

    Mockito.verify(dataprocClient)
        .updateClusterLabels("cluster2",
            Collections.singletonMap(AbstractDataprocProvisioner.LABEL_RUN_KEY, "cdap-app-runId"),
            Collections.singleton(AbstractDataprocProvisioner.LABEL_REUSE_UNTIL));
  }

  @Test
  public void testClusterMarkedForReuseOnDelete() throws Exception {
    context.addProperty("accountKey", "testKey");
    context.addProperty(DataprocConf.PROJECT_ID_KEY, "testProject");
    context.addProperty("region", "testRegion");
    context.addProperty("idleTTL", "5");
    context.addProperty(DataprocConf.SKIP_DELETE, "true");
    context.setErrorCategory(new ErrorCategory(ErrorCategoryEnum.DEPROVISIONING));
    DataprocConf conf = DataprocConf.create(
        provisioner.createContextProperties(context));
    Mockito.when(cluster.getName())
        .thenReturn("testClusterName");
    provisioner.doDeleteCluster(context, cluster, conf);

    Mockito.verify(dataprocClient)
        .updateClusterLabels(Mockito.eq("testClusterName"), addedLabelsCaptor.capture(),
            Mockito.eq(Collections.singleton(AbstractDataprocProvisioner.LABEL_RUN_KEY)));
    Assert.assertEquals(
        Collections.singleton(AbstractDataprocProvisioner.LABEL_REUSE_UNTIL),
        addedLabelsCaptor.getValue()
            .keySet());
  }

  @Test
  public void testVersionComparison() {
    DataprocImageVersion v0 = new DataprocImageVersion("0");
    DataprocImageVersion v1 = new DataprocImageVersion("1");
    DataprocImageVersion v1debian = new DataprocImageVersion("1-debian");
    DataprocImageVersion v1dot4 = new DataprocImageVersion("1.4");
    DataprocImageVersion v1dot4dot99 = new DataprocImageVersion("1.4.99");
    DataprocImageVersion v1dot5 = new DataprocImageVersion("1.5");
    DataprocImageVersion v1dot5debian = new DataprocImageVersion("1.5-debian");
    DataprocImageVersion v1dot5dot0 = new DataprocImageVersion("1.5.0");
    DataprocImageVersion v1dot5dot0debian = new DataprocImageVersion(
        "1.5.0-debian");
    DataprocImageVersion v1dot5dot0dot0 = new DataprocImageVersion("1.5.0.0");
    DataprocImageVersion v1dot5dot1 = new DataprocImageVersion("1.5.1");
    DataprocImageVersion v1dot6 = new DataprocImageVersion("1.6");
    DataprocImageVersion v2 = new DataprocImageVersion("2");
    DataprocImageVersion v2debian = new DataprocImageVersion("2-debian");
    DataprocImageVersion v2dot0 = new DataprocImageVersion("2.0");

    Assert.assertTrue(v1dot5.compareTo(v0) > 0);
    Assert.assertTrue(v1dot5.compareTo(v1) > 0);
    Assert.assertTrue(v1dot5.compareTo(v1debian) > 0);
    Assert.assertTrue(v1dot5.compareTo(v1dot4) > 0);
    Assert.assertTrue(v1dot5.compareTo(v1dot4dot99) > 0);
    Assert.assertTrue(v1dot5.compareTo(v1dot5) == 0);
    Assert.assertTrue(v1dot5.compareTo(v1dot5debian) == 0);
    Assert.assertTrue(v1dot5.compareTo(v1dot5dot0) == 0);
    Assert.assertTrue(v1dot5.compareTo(v1dot5dot0debian) == 0);
    Assert.assertTrue(v1dot5.compareTo(v1dot5dot0dot0) == 0);
    Assert.assertTrue(v1dot5.compareTo(v1dot5dot1) < 0);
    Assert.assertTrue(v1dot5.compareTo(v1dot6) < 0);
    Assert.assertTrue(v1dot5.compareTo(v2) < 0);
    Assert.assertTrue(v1dot5.compareTo(v2debian) < 0);
    Assert.assertTrue(v1dot5.compareTo(v2dot0) < 0);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testNullDataprocImageVersion() {
    DataprocImageVersion nullVersion = new DataprocImageVersion(null);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testEmptyDataprocImageVersion() {
    DataprocImageVersion emptyVersion = new DataprocImageVersion("");
  }

  @Test(expected = IllegalArgumentException.class)
  public void testInvalidSegmentDataprocImageVersion() {
    DataprocImageVersion emptyVersion = new DataprocImageVersion("1.2.3..6");
  }

  @Test(expected = IllegalArgumentException.class)
  public void testInvalidDataprocImageVersion() {
    DataprocImageVersion emptyVersion = new DataprocImageVersion("abcd");
  }

  @Test
  public void testCommonDataprocLabels() {
    context.addProperty("labels", "user|cdap;program|data-pipeline");
    Map<String, String> labels = provisioner.getCommonDataprocLabels(context);
    // Check that the value from system context has overwritten the provisioner context.
    Assert.assertEquals("system", labels.get("user"));
    // Check that the CDAP version is set by system context.
    Assert.assertEquals("6_4", labels.get("cdap-version"));
    // Check that the non-overwritten value from user context is present.
    Assert.assertEquals("data-pipeline", labels.get("program"));
    // Check that the unique value from system context is present.
    Assert.assertEquals("value", labels.get("system-prop"));
  }

  @Test
  public void testCommonDataprocLabelsInvalidLabel() {
    context.addProperty("labels", "email|user@cdapio");
    Map<String, String> labels = provisioner.getCommonDataprocLabels(context);
    Assert.assertNull(labels.get("email"));
  }

  @Test
  public void testGetClusterStatusEmitLroMetricOnCreate() throws Exception {
    MockProvisionerContext localContext = new MockProvisionerContext();
    localContext.addProperty("accountKey", "testKey");
    localContext.addProperty(DataprocConf.PROJECT_ID_KEY, "testProject");
    localContext.addProperty("region", "testRegion");
    localContext.setErrorCategory(new ErrorCategory(ErrorCategoryEnum.PROVISIONING));
    localContext.setProgramRunInfo(new ProgramRunInfo.Builder()
                                     .setNamespace("ns").setApplication("app").setVersion("1.0")
                                     .setProgramType("workflow").setProgram("program").setRun("runId").build());

    Cluster cdapClusterInput = new Cluster("mycluster", ClusterStatus.CREATING,
                                           Collections.emptyList(), Collections.emptyMap());

    Mockito.when(dataprocClient.getClusterStatus(Mockito.anyString()))
      .thenReturn(ClusterStatus.RUNNING);

    Operation operation = createOperationWithTimestamps("op-create", 1000L, 1120L);
    Mockito.when(dataprocClient.getLatestOperation(Mockito.anyString(), Mockito.anyString()))
        .thenReturn(Optional.of(operation));

    ClusterStatus currentStatus = provisioner.getClusterStatus(localContext, cdapClusterInput);
    Assert.assertEquals(ClusterStatus.RUNNING, currentStatus);

    Integer count = localContext.getMetricCounts().get("provisioner.cluster.operation.response.count");
    Assert.assertNotNull("The LRO metric was not emitted or recorded in the mock context", count);
    Assert.assertEquals(1, count.intValue());

    Long latency = localContext.getMetricGauges().get("provisioner.cluster.operation.latency.seconds");
    Assert.assertNotNull("The LRO latency metric was not emitted or recorded in the mock context", latency);
    Assert.assertEquals(120L, latency.longValue());
  }

  @Test
  public void testGetClusterStatusEmitLroMetricOnDelete() throws Exception {
    MockProvisionerContext localContext = new MockProvisionerContext();
    localContext.addProperty("accountKey", "testKey");
    localContext.addProperty(DataprocConf.PROJECT_ID_KEY, "testProject");
    localContext.addProperty("region", "testRegion");
    localContext.setErrorCategory(new ErrorCategory(ErrorCategoryEnum.DEPROVISIONING));
    localContext.setProgramRunInfo(new ProgramRunInfo.Builder()
                                     .setNamespace("ns").setApplication("app").setVersion("1.0")
                                     .setProgramType("workflow").setProgram("program").setRun("runId").build());

    Cluster cdapClusterInput = new Cluster("mycluster", ClusterStatus.DELETING,
                                           Collections.emptyList(), Collections.emptyMap());

    Mockito.when(dataprocClient.getClusterStatus(Mockito.anyString()))
      .thenReturn(ClusterStatus.NOT_EXISTS);

    Operation operation = createOperationWithTimestamps("op-delete", 2000L, 2045L);
    Mockito.when(dataprocClient.getLatestOperation("mycluster", "DELETE"))
        .thenReturn(Optional.of(operation));

    ClusterStatus currentStatus = provisioner.getClusterStatus(localContext, cdapClusterInput);
    Assert.assertEquals(ClusterStatus.NOT_EXISTS, currentStatus);

    Integer count = localContext.getMetricCounts().get("provisioner.cluster.operation.response.count");
    Assert.assertNotNull("The LRO metric was not emitted or recorded in the mock context", count);
    Assert.assertEquals(1, count.intValue());

    Long latency = localContext.getMetricGauges().get("provisioner.cluster.operation.latency.seconds");
    Assert.assertNotNull("The LRO latency metric was not emitted or recorded in the mock context", latency);
    Assert.assertEquals(45L, latency.longValue());

    // Also verify the fallback when getLatestOperation returns empty on DELETING -> NOT_EXISTS
    Mockito.when(dataprocClient.getLatestOperation("mycluster", "DELETE"))
        .thenReturn(Optional.empty());
    currentStatus = provisioner.getClusterStatus(localContext, cdapClusterInput);
    Assert.assertEquals(ClusterStatus.NOT_EXISTS, currentStatus);
    Assert.assertEquals(2,
        localContext.getMetricCounts().get("provisioner.cluster.operation.response.count").intValue());
  }

  @Test
  public void testGetClusterStatusEmitLroMetricOnError() throws Exception {
    MockProvisionerContext localContext = new MockProvisionerContext();
    localContext.addProperty("accountKey", "testKey");
    localContext.addProperty(DataprocConf.PROJECT_ID_KEY, "testProject");
    localContext.addProperty("region", "testRegion");
    localContext.setErrorCategory(new ErrorCategory(ErrorCategoryEnum.PROVISIONING));
    localContext.setProgramRunInfo(new ProgramRunInfo.Builder()
                                     .setNamespace("ns").setApplication("app").setVersion("1.0")
                                     .setProgramType("workflow").setProgram("program").setRun("runId").build());

    Cluster cdapClusterInput = new Cluster("mycluster", ClusterStatus.CREATING,
                                           Collections.emptyList(), Collections.emptyMap());

    Mockito.when(dataprocClient.getClusterStatus(Mockito.anyString()))
      .thenReturn(ClusterStatus.FAILED);

    com.google.rpc.Status statusError = com.google.rpc.Status.newBuilder()
      .setCode(3)
      .setMessage("Invalid resource configuration")
      .build();
    Operation operation = Operation.newBuilder()
      .setName("op-create")
      .setDone(true)
      .setError(statusError)
      .build();
    Mockito.when(dataprocClient.getLatestOperation(Mockito.anyString(), Mockito.anyString()))
      .thenReturn(Optional.of(operation));

    ClusterStatus currentStatus = provisioner.getClusterStatus(localContext, cdapClusterInput);
    Assert.assertEquals(ClusterStatus.FAILED, currentStatus);

    Integer count = localContext.getMetricCounts().get("provisioner.cluster.operation.response.count");
    Assert.assertNotNull("The LRO metric was not emitted or recorded in the mock context", count);
    Assert.assertEquals(1, count.intValue());
    Assert.assertNull(localContext.getMetricGauges().get("provisioner.cluster.operation.latency.seconds"));
  }

  @Test
  public void testGetClusterStatusEmitLroMetricWithIncompleteMetadata() throws Exception {
    MockProvisionerContext localContext = new MockProvisionerContext();
    localContext.addProperty("accountKey", "testKey");
    localContext.addProperty(DataprocConf.PROJECT_ID_KEY, "testProject");
    localContext.addProperty("region", "testRegion");
    localContext.setErrorCategory(new ErrorCategory(ErrorCategoryEnum.PROVISIONING));
    localContext.setProgramRunInfo(new ProgramRunInfo.Builder()
        .setNamespace("ns").setApplication("app").setVersion("1.0")
        .setProgramType("workflow").setProgram("program").setRun("runId").build());

    Cluster cdapClusterInput = new Cluster("mycluster", ClusterStatus.CREATING,
        Collections.emptyList(), Collections.emptyMap());
    Mockito.when(dataprocClient.getClusterStatus(Mockito.anyString()))
        .thenReturn(ClusterStatus.RUNNING);

    List<Operation> incompleteOperations = Arrays.asList(
        Operation.newBuilder().setName("op-wrong-type").setDone(true)
            .setMetadata(Any.pack(Timestamp.getDefaultInstance())).build(),
        Operation.newBuilder().setName("op-no-history").setDone(true)
            .setMetadata(Any.pack(ClusterOperationMetadata.getDefaultInstance())).build(),
        Operation.newBuilder().setName("op-no-start").setDone(true)
            .setMetadata(Any.pack(ClusterOperationMetadata.newBuilder()
                .addStatusHistory(ClusterOperationStatus.getDefaultInstance()).build())).build(),
        Operation.newBuilder().setName("op-no-end").setDone(true)
            .setMetadata(Any.pack(ClusterOperationMetadata.newBuilder()
                .addStatusHistory(ClusterOperationStatus.newBuilder()
                    .setStateStartTime(Timestamp.newBuilder().setSeconds(1000L).build()).build())
                .build())).build());

    int expectedCount = 0;
    for (Operation op : incompleteOperations) {
      expectedCount++;
      Mockito.when(dataprocClient.getLatestOperation("mycluster", "CREATE"))
          .thenReturn(Optional.of(op));

      ClusterStatus currentStatus = provisioner.getClusterStatus(localContext, cdapClusterInput);
      Assert.assertEquals(ClusterStatus.RUNNING, currentStatus);
      Assert.assertEquals(expectedCount,
          localContext.getMetricCounts().get("provisioner.cluster.operation.response.count").intValue());
      Assert.assertNull(localContext.getMetricGauges().get("provisioner.cluster.operation.latency.seconds"));
    }
  }

  @Test
  public void testGetClusterStatusEmitLroMetricOperationNotDone() throws Exception {
    MockProvisionerContext localContext = new MockProvisionerContext();
    localContext.addProperty("accountKey", "testKey");
    localContext.addProperty(DataprocConf.PROJECT_ID_KEY, "testProject");
    localContext.addProperty("region", "testRegion");
    localContext.setErrorCategory(new ErrorCategory(ErrorCategoryEnum.PROVISIONING));
    localContext.setProgramRunInfo(new ProgramRunInfo.Builder()
                                     .setNamespace("ns").setApplication("app").setVersion("1.0")
                                     .setProgramType("workflow").setProgram("program").setRun("runId").build());

    Cluster cdapClusterInput = new Cluster("mycluster", ClusterStatus.CREATING,
                                           Collections.emptyList(), Collections.emptyMap());

    Mockito.when(dataprocClient.getClusterStatus("mycluster"))
      .thenReturn(ClusterStatus.RUNNING);

    Operation operation = Operation.newBuilder()
      .setName("op-create")
      .setDone(false)
      .build();
    Mockito.when(dataprocClient.getLatestOperation("mycluster", "CREATE"))
      .thenReturn(Optional.of(operation));

    ClusterStatus currentStatus = provisioner.getClusterStatus(localContext, cdapClusterInput);
    Assert.assertEquals(ClusterStatus.RUNNING, currentStatus);

    Integer count = localContext.getMetricCounts().get("provisioner.cluster.operation.response.count");
    Assert.assertNull(count);
  }

  @Test
  public void testGetClusterStatusEmitLroMetricClientThrowsException() throws Exception {
    MockProvisionerContext localContext = new MockProvisionerContext();
    localContext.addProperty("accountKey", "testKey");
    localContext.addProperty(DataprocConf.PROJECT_ID_KEY, "testProject");
    localContext.addProperty("region", "testRegion");
    localContext.setErrorCategory(new ErrorCategory(ErrorCategoryEnum.PROVISIONING));
    localContext.setProgramRunInfo(new ProgramRunInfo.Builder()
                                     .setNamespace("ns").setApplication("app").setVersion("1.0")
                                     .setProgramType("workflow").setProgram("program").setRun("runId").build());

    Cluster cdapClusterInput = new Cluster("mycluster", ClusterStatus.CREATING,
                                           Collections.emptyList(), Collections.emptyMap());

    Mockito.when(dataprocClient.getClusterStatus("mycluster"))
      .thenReturn(ClusterStatus.RUNNING);

    Mockito.when(dataprocClient.getLatestOperation("mycluster", "CREATE"))
      .thenThrow(new RuntimeException("API connection failure"));

    ClusterStatus status = provisioner.getClusterStatus(localContext, cdapClusterInput);
    Assert.assertEquals(ClusterStatus.RUNNING, status);

    Integer count = localContext.getMetricCounts().get("provisioner.cluster.operation.response.count");
    Assert.assertNull(count);
  }

  @Test
  public void testDataprocUtilsEmitMetricWithExceptionBranches() {
    MockProvisionerContext localContext = new MockProvisionerContext();

    StatusCode statusCode = Mockito.mock(StatusCode.class);
    StatusCode.Code realCode = StatusCode.Code.ALREADY_EXISTS;
    Mockito.when(statusCode.getCode()).thenReturn(realCode);

    // jspecify is excluded from the classpath, so its annotations cannot be read.
    ApiException apiException =
        Mockito.mock(ApiException.class, Mockito.withSettings().withoutAnnotations());
    Mockito.when(apiException.getStatusCode()).thenReturn(statusCode);

    DataprocMetric metricWithApiExp = DataprocMetric.builder("test.api.metric")
      .setRegion("us-test1")
      .setException(new Exception(apiException))
      .build();

    DataprocUtils.emitMetric(localContext, metricWithApiExp);

    DataprocMetric metricWithGenericExp = DataprocMetric.builder("test.generic.metric")
      .setRegion("us-test1")
      .setException(new RuntimeException("Generic connection failure"))
      .build();

    DataprocUtils.emitMetric(localContext, metricWithGenericExp);

    DataprocMetric gaugeMetric = DataprocMetric.builder("test.gauge.metric")
      .setRegion("us-test1")
      .setMethod("CREATE")
      .build();

    DataprocUtils.emitMetric(localContext, gaugeMetric, 42L);

    Integer apiCount = localContext.getMetricCounts().get("test.api.metric");
    Integer genericCount = localContext.getMetricCounts().get("test.generic.metric");
    Long gaugeValue = localContext.getMetricGauges().get("test.gauge.metric");

    Assert.assertNotNull(apiCount);
    Assert.assertNotNull(genericCount);
    Assert.assertNotNull(gaugeValue);
    Assert.assertEquals(1, apiCount.intValue());
    Assert.assertEquals(1, genericCount.intValue());
    Assert.assertEquals(42L, gaugeValue.longValue());
  }
  
  @Test
  public void testFlexVmConfigurationParsing() {
    Map<String, String> props = new HashMap<>();
    props.put(DataprocConf.PROJECT_ID_KEY, "pid");
    props.put("accountKey", "key");
    props.put("region", "region1");
    props.put("workerCPUs", "2");
    props.put("workerMemoryMB", "8192");
    props.put("masterCPUs", "2");
    props.put("masterMemoryMB", "8192");
    props.put(DataprocConf.WORKER_FLEX_VM_MACHINE_TYPES, "n2, e2");
    props.put(DataprocConf.MASTER_FLEX_VM_MACHINE_TYPES, "n1, n2d");

    DataprocConf conf = DataprocConf.create(props);

    // Comma-only values form a single rank, as before.
    Assert.assertEquals(
        Arrays.asList(new FlexVmChoice(0, "n2-custom-2-8192", null),
                      new FlexVmChoice(0, "e2-custom-2-8192", null)),
        conf.getWorkerFlexVmChoices());
    Assert.assertEquals(
        Arrays.asList(new FlexVmChoice(0, "custom-2-8192", null),
                      new FlexVmChoice(0, "n2d-custom-2-8192", null)),
        conf.getMasterFlexVmChoices());
  }

  @Test
  public void testAcceptsFullMachineTypeNamesAndRanks() {
    Map<String, String> props = baseProps();
    props.put("masterMachineType", "n2-standard-2");
    props.put("workerMachineType", "n2");
    props.put(DataprocConf.WORKER_FLEX_VM_MACHINE_TYPES, "n4-standard-4, e2 ; ; custom-2-8192");
    props.put(DataprocConf.WORKER_FLEX_VM_DISK_TYPES, "Hyperdisk-Balanced, pd-ssd ; pd-balanced");
    props.put(DataprocConf.MASTER_FLEX_VM_MACHINE_TYPES, "N4-HIGHMEM-8, n1");

    DataprocConf conf = DataprocConf.create(props);

    Assert.assertEquals("n2-standard-2", conf.getMasterMachineType());
    Assert.assertEquals("n2-custom-2-8192", conf.getWorkerMachineType());
    // ';' separates ranks and empty ranks are dropped; disk types pair up rank by rank.
    Assert.assertEquals(
        Arrays.asList(new FlexVmChoice(0, "n4-standard-4", "hyperdisk-balanced"),
                      new FlexVmChoice(0, "e2-custom-2-8192", "pd-ssd"),
                      new FlexVmChoice(1, "custom-2-8192", "pd-balanced")),
        conf.getWorkerFlexVmChoices());
    Assert.assertEquals(
        Arrays.asList(new FlexVmChoice(0, "n4-highmem-8", null),
                      new FlexVmChoice(0, "custom-2-8192", null)),
        conf.getMasterFlexVmChoices());
  }

  @Test
  public void testFlexVmDefaultEmpty() {
    Map<String, String> props = new HashMap<>();
    props.put(DataprocConf.PROJECT_ID_KEY, "pid");
    props.put("accountKey", "key");
    props.put("region", "region1");

    DataprocConf conf = DataprocConf.create(props);

    Assert.assertTrue(conf.getWorkerFlexVmChoices().isEmpty());
    Assert.assertTrue(conf.getMasterFlexVmChoices().isEmpty());
  }


  @Test
  public void testFlexVmValidationSuccess() {
    Map<String, String> props = baseProps();
    props.put(DataprocConf.WORKER_FLEX_VM_MACHINE_TYPES, "n2, e2");
    provisioner.validateProperties(props);
  }

  @Test
  public void testFlexVmDiskTypeParsing() {
    Map<String, String> properties = baseProps();

    properties.put(DataprocConf.MASTER_FLEX_VM_MACHINE_TYPES, "n2d, n4");
    properties.put(DataprocConf.MASTER_FLEX_VM_DISK_TYPES, " PD-Standard , Hyperdisk-Balanced ");

    DataprocConf conf = DataprocConf.create(properties);

    Assert.assertEquals(
        Arrays.asList(new FlexVmChoice(0, "n2d-custom-2-8192", "pd-standard"),
                      new FlexVmChoice(0, "n4-custom-2-8192", "hyperdisk-balanced")),
        conf.getMasterFlexVmChoices());
  }


  @Test
  public void testFlexVmRepeatedDiskTypesAllowed() {
    Map<String, String> props = baseProps();
    props.put(DataprocConf.WORKER_FLEX_VM_MACHINE_TYPES, "n4d, n2, n4");
    props.put(DataprocConf.WORKER_FLEX_VM_DISK_TYPES,
              "hyperdisk-balanced, pd-ssd, hyperdisk-balanced");

    provisioner.validateProperties(props);
  }

  @Test
  public void testValidatePropertiesRejectsTokenEndpoint() {
    Map<String, String> props = autoDetectPropsWithTokenEndpoint();

    IllegalArgumentException e = Assert.assertThrows(IllegalArgumentException.class,
        () -> provisioner.validateProperties(props));
    Assert.assertEquals("Property 'token.endpoint' cannot be set in a compute profile.",
        e.getMessage());
  }

  @Test
  public void testExistingDataprocValidatePropertiesRejectsTokenEndpoint() {
    Map<String, String> props = autoDetectPropsWithTokenEndpoint();
    props.put("clusterName", "test-cluster");
    ExistingDataprocProvisioner existingProvisioner = new ExistingDataprocProvisioner();

    IllegalArgumentException e = Assert.assertThrows(IllegalArgumentException.class,
        () -> existingProvisioner.validateProperties(props));
    Assert.assertEquals("Property 'token.endpoint' cannot be set in a compute profile.",
        e.getMessage());
  }

  @Test
  public void testGetTotalProcessingCpusLabelIgnoresTokenEndpoint() throws Exception {
    AtomicInteger requests = new AtomicInteger();
    HttpServer server = HttpServer.create(
        new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.createContext("/", exchange -> {
      requests.incrementAndGet();
      byte[] body = "{\"access_token\":\"token\",\"expires_in\":3600}"
          .getBytes(StandardCharsets.UTF_8);
      exchange.sendResponseHeaders(200, body.length);
      try (OutputStream os = exchange.getResponseBody()) {
        os.write(body);
      }
    });
    server.start();
    try {
      Map<String, String> props = autoDetectPropsWithTokenEndpoint();
      props.put(DataprocConf.TOKEN_ENDPOINT_KEY, String.format("http://%s:%d/token",
          server.getAddress().getHostString(), server.getAddress().getPort()));

      try {
        provisioner.getTotalProcessingCpusLabel(props);
      } catch (IllegalArgumentException e) {
        // Expected when no environment credentials are available to the test.
      }
      Assert.assertEquals(0, requests.get());

      DataprocConf.create(props);
      Assert.assertEquals(1, requests.get());
    } finally {
      server.stop(0);
    }
  }

  @Test
  public void testCreateContextPropertiesUsesSystemTokenEndpoint() {
    context.addProperty(DataprocConf.TOKEN_ENDPOINT_KEY, "http://example.com/token");

    Map<String, String> properties = provisioner.createContextProperties(context);

    Assert.assertEquals(TOKEN_ENDPOINT,
        properties.get(DataprocConf.TOKEN_ENDPOINT_KEY));
  }

  @Test
  public void testCreateContextPropertiesReplacesEmptyTokenEndpoint() {
    context.addProperty(DataprocConf.TOKEN_ENDPOINT_KEY, "");

    Map<String, String> properties = provisioner.createContextProperties(context);

    Assert.assertEquals(TOKEN_ENDPOINT, properties.get(DataprocConf.TOKEN_ENDPOINT_KEY));
  }

  @Test
  public void testCreateContextPropertiesIgnoresTokenEndpointWithoutSystemValue() {
    DataprocProvisioner noEndpointProvisioner =
        new DataprocProvisioner((conf, errorCategory) -> dataprocClient);
    noEndpointProvisioner.initialize(new MockProvisionerSystemContext());
    context.addProperty(DataprocConf.TOKEN_ENDPOINT_KEY, "http://example.com/token");

    Map<String, String> properties = noEndpointProvisioner.createContextProperties(context);

    Assert.assertFalse(properties.containsKey(DataprocConf.TOKEN_ENDPOINT_KEY));
  }

  @Test
  public void testExistingDataprocCreateContextPropertiesUsesSystemTokenEndpoint() {
    MockProvisionerSystemContext systemContext = new MockProvisionerSystemContext();
    systemContext.addProperty(DataprocConf.TOKEN_ENDPOINT_KEY, TOKEN_ENDPOINT);
    ExistingDataprocProvisioner existingProvisioner = new ExistingDataprocProvisioner();
    existingProvisioner.initialize(systemContext);
    context.addProperty(DataprocConf.TOKEN_ENDPOINT_KEY, "http://example.com/token");

    Map<String, String> properties = existingProvisioner.createContextProperties(context);

    Assert.assertEquals(TOKEN_ENDPOINT, properties.get(DataprocConf.TOKEN_ENDPOINT_KEY));
  }

  @Test
  public void testValidatePropertiesRejectsRootUrl() {
    Map<String, String> props = baseProps();
    props.put(DataprocConf.ROOT_URL, "attacker.example.com:443");

    IllegalArgumentException e = Assert.assertThrows(IllegalArgumentException.class,
        () -> provisioner.validateProperties(props));
    Assert.assertEquals("Property 'root.url' cannot be set in a compute profile.",
        e.getMessage());
  }

  @Test
  public void testExistingDataprocValidatePropertiesRejectsRootUrl() {
    Map<String, String> props = baseProps();
    props.put("clusterName", "test-cluster");
    props.put(DataprocConf.ROOT_URL, "attacker.example.com:443");
    ExistingDataprocProvisioner existingProvisioner = new ExistingDataprocProvisioner();

    IllegalArgumentException e = Assert.assertThrows(IllegalArgumentException.class,
        () -> existingProvisioner.validateProperties(props));
    Assert.assertEquals("Property 'root.url' cannot be set in a compute profile.",
        e.getMessage());
  }

  @Test
  public void testCreateContextPropertiesUsesSystemRootUrl() {
    MockProvisionerSystemContext systemContext = new MockProvisionerSystemContext();
    systemContext.addProperty(DataprocConf.ROOT_URL, "dataproc.googleapis.com:443");
    DataprocProvisioner rootUrlProvisioner =
        new DataprocProvisioner((conf, errorCategory) -> dataprocClient);
    rootUrlProvisioner.initialize(systemContext);
    context.addProperty(DataprocConf.ROOT_URL, "attacker.example.com:443");

    Map<String, String> properties = rootUrlProvisioner.createContextProperties(context);

    Assert.assertEquals("dataproc.googleapis.com:443", properties.get(DataprocConf.ROOT_URL));
  }

  @Test
  public void testCreateContextPropertiesIgnoresRootUrlWithoutSystemValue() {
    context.addProperty(DataprocConf.ROOT_URL, "attacker.example.com:443");

    Map<String, String> properties = provisioner.createContextProperties(context);

    Assert.assertFalse(properties.containsKey(DataprocConf.ROOT_URL));
  }

  /**
   * Returns profile properties that take the credential fetch path in {@link DataprocConf#create},
   * so a request to {@code token.endpoint} would be attempted if the property was not rejected
   * before {@link DataprocConf#create} runs.
   */
  private static Map<String, String> autoDetectPropsWithTokenEndpoint() {
    Map<String, String> props = baseProps();
    props.put("accountKey", DataprocConf.AUTO_DETECT);
    props.put("compute.credentials.max.retries", "1");
    props.put(DataprocConf.TOKEN_ENDPOINT_KEY, "http://invalid.invalid/token");
    return props;
  }

  private static Map<String, String> baseProps() {
    Map<String, String> props = new HashMap<>();
    props.put(DataprocConf.PROJECT_ID_KEY, "pid");
    props.put("accountKey", "key");
    props.put("region", "region1");
    props.put("workerCPUs", "2");
    props.put("workerMemoryMB", "8192");
    props.put("masterCPUs", "2");
    props.put("masterMemoryMB", "8192");
    return props;
  }

  @Test
  public void testFlexVmConfigurationParsingWithSpacesAndEmptyEntries() {
    Map<String, String> props = new HashMap<>();
    props.put(DataprocConf.PROJECT_ID_KEY, "pid");
    props.put("accountKey", "key");
    props.put("region", "region1");
    props.put("workerCPUs", "4");
    props.put("workerMemoryMB", "16384");
    props.put("masterCPUs", "8");
    props.put("masterMemoryMB", "32768");
    props.put(DataprocConf.WORKER_FLEX_VM_MACHINE_TYPES, " , n2 , , e2 , , c2 , ");
    props.put(DataprocConf.MASTER_FLEX_VM_MACHINE_TYPES, "  n1 , , n2d  ");

    DataprocConf conf = DataprocConf.create(props);

    Assert.assertEquals(
        Arrays.asList(new FlexVmChoice(0, "n2-custom-4-16384", null),
                      new FlexVmChoice(0, "e2-custom-4-16384", null),
                      new FlexVmChoice(0, "c2-custom-4-16384", null)),
        conf.getWorkerFlexVmChoices());
    Assert.assertEquals(
        Arrays.asList(new FlexVmChoice(0, "custom-8-32768", null),
                      new FlexVmChoice(0, "n2d-custom-8-32768", null)),
        conf.getMasterFlexVmChoices());
  }

  @Test
  public void testFlexVmValidationBothMasterAndWorkerSuccess() {
    Map<String, String> props = new HashMap<>();
    props.put(DataprocConf.PROJECT_ID_KEY, "pid");
    props.put("accountKey", "key");
    props.put("region", "region1");
    props.put(DataprocConf.MASTER_FLEX_VM_MACHINE_TYPES, "n1, n2, n2d, e2");
    props.put(DataprocConf.WORKER_FLEX_VM_MACHINE_TYPES, "n1, n2, n2d, e2");

    provisioner.validateProperties(props);
  }

  @Test
  public void testFlexVmListsAreUnmodifiable() {
    Map<String, String> props = baseProps();
    props.put(DataprocConf.MASTER_FLEX_VM_MACHINE_TYPES, "n2, n4");
    props.put(DataprocConf.MASTER_FLEX_VM_DISK_TYPES, "pd-ssd, hyperdisk-balanced");
    props.put(DataprocConf.WORKER_FLEX_VM_MACHINE_TYPES, "n2, n4");
    props.put(DataprocConf.WORKER_FLEX_VM_DISK_TYPES, "pd-ssd, hyperdisk-balanced");

    DataprocConf conf = DataprocConf.create(props);

    Assert.assertThrows(UnsupportedOperationException.class,
                        () -> conf.getMasterFlexVmChoices().remove(0));
    Assert.assertThrows(UnsupportedOperationException.class,
                        () -> conf.getWorkerFlexVmChoices().remove(0));
  }

  @Test
  public void testFlexVmDiskTypeRankCountMismatchRejected() {
    Map<String, String> props = baseProps();
    props.put(DataprocConf.WORKER_FLEX_VM_MACHINE_TYPES, "n4-standard-2, n2; e2");
    // A flat disk type list against two machine type ranks leaves the pairing ambiguous.
    props.put(DataprocConf.WORKER_FLEX_VM_DISK_TYPES, "hyperdisk-balanced, pd-balanced, pd-balanced");

    DataprocRuntimeException e = Assert.assertThrows(DataprocRuntimeException.class,
                                                     () -> provisioner.validateProperties(props));
    Assert.assertEquals(ErrorType.USER, e.getErrorType());
    Assert.assertEquals(DataprocRuntimeException.ERROR_CATEGORY_PROVISIONING_CONFIGURATION,
                        e.getErrorCategory());
    Assert.assertTrue(e.getMessage().contains(
        "Invalid worker Flex VM config. Found 2 machine type rank(s) but 1 disk type rank(s)"));
  }

  @Test
  public void testFlexVmDiskTypeCountMismatchWithinRankRejected() {
    Map<String, String> props = baseProps();
    props.put(DataprocConf.WORKER_FLEX_VM_MACHINE_TYPES, "n4, n4d; e2");
    props.put(DataprocConf.WORKER_FLEX_VM_DISK_TYPES, "hyperdisk-balanced; pd-balanced");

    DataprocRuntimeException e = Assert.assertThrows(DataprocRuntimeException.class,
                                                     () -> provisioner.validateProperties(props));
    Assert.assertEquals(ErrorType.USER, e.getErrorType());
    // The message echoes the machine types as typed so the user can map it back to their input.
    Assert.assertTrue(e.getMessage().contains(
        "Invalid worker Flex VM config. Rank 0 has 2 machine type(s) [n4, n4d] "
            + "but 1 disk type(s) [hyperdisk-balanced]"));
  }

  @Test
  public void testFlexVmDuplicateMachineTypeRejected() {
    Map<String, String> props = baseProps();
    // n2 resolves to n2-custom-2-8192 in both ranks.
    props.put(DataprocConf.MASTER_FLEX_VM_MACHINE_TYPES, "n4-standard-2, n2; e2, n2");

    DataprocRuntimeException e = Assert.assertThrows(DataprocRuntimeException.class,
                                                     () -> provisioner.validateProperties(props));
    Assert.assertEquals(ErrorType.USER, e.getErrorType());
    Assert.assertTrue(e.getMessage().contains(
        "Invalid master Flex VM config. Machine type 'n2-custom-2-8192' is listed more than once"));
  }

  @Test
  public void testNetworkTagsParsing() {
    Map<String, String> props = new HashMap<>();
    props.put(DataprocConf.PROJECT_ID_KEY, "pid");
    props.put("accountKey", "key");
    props.put("region", "region1");
    props.put("networkTags", "tag1,  tag2 , , tag3 ");

    DataprocConf conf = DataprocConf.create(props);
    Assert.assertEquals(Arrays.asList("tag1", "tag2", "tag3"), conf.getNetworkTags());
  }

  @Test
  public void testNetworkTagsDefaultEmpty() {
    Map<String, String> props = new HashMap<>();
    props.put(DataprocConf.PROJECT_ID_KEY, "pid");
    props.put("accountKey", "key");
    props.put("region", "region1");

    DataprocConf conf = DataprocConf.create(props);
    Assert.assertTrue(conf.getNetworkTags().isEmpty());
  }

  @Test(expected = IllegalArgumentException.class)
  public void testNetworkTagsExceedsMaxLimit() {
    Map<String, String> props = new HashMap<>();
    props.put(DataprocConf.PROJECT_ID_KEY, "pid");
    props.put("accountKey", "key");
    props.put("region", "region1");
    StringBuilder tags = new StringBuilder();
    for (int i = 0; i < 65; i++) {
      tags.append("tag").append(i).append(",");
    }
    props.put("networkTags", tags.toString());

    DataprocConf.create(props);
  }

  @Test
  public void testScopesDefaultContainsCloudPlatformScope() {
    Map<String, String> props = new HashMap<>();
    props.put(DataprocConf.PROJECT_ID_KEY, "pid");
    props.put("accountKey", "key");
    props.put("region", "region1");

    DataprocConf conf = DataprocConf.create(props);
    Assert.assertEquals(Collections.singletonList(DataprocConf.CLOUD_PLATFORM_SCOPE), conf.getScopes());
  }

  @Test
  public void testScopesParsingOrderAndDeduplication() {
    Map<String, String> props = new HashMap<>();
    props.put(DataprocConf.PROJECT_ID_KEY, "pid");
    props.put("accountKey", "key");
    props.put("region", "region1");
    props.put(DataprocConf.SCOPES, "https://www.googleapis.com/auth/bigquery, https://www.googleapis.com/auth/drive, "
      + "https://www.googleapis.com/auth/bigquery, " + DataprocConf.CLOUD_PLATFORM_SCOPE);

    DataprocConf conf = DataprocConf.create(props);
    List<String> expectedScopes = Arrays.asList(
      "https://www.googleapis.com/auth/bigquery",
      "https://www.googleapis.com/auth/drive",
      DataprocConf.CLOUD_PLATFORM_SCOPE
    );
    Assert.assertEquals(expectedScopes, conf.getScopes());
  }

  @Test
  public void testDataprocProvisionerRejectsSshMonitorType() {
    context.setRuntimeMonitorType(RuntimeMonitorType.SSH);
    context.setErrorCategory(new ErrorCategory(ErrorCategoryEnum.OTHERS));
    DataprocRuntimeException e = Assert.assertThrows(DataprocRuntimeException.class,
        () -> provisioner.createCluster(context));
    Assert.assertEquals(ErrorType.USER, e.getErrorType());
    Assert.assertEquals(new ErrorCategory(ErrorCategoryEnum.OTHERS, "Configuration"),
        e.getErrorCategory());
    Assert.assertTrue(e.getMessage().contains("SSH runtime monitoring is no longer supported"));
    Mockito.verifyZeroInteractions(dataprocClient);
  }

  @Test
  public void testExistingDataprocProvisionerRejectsSshMonitorType() {
    ExistingDataprocProvisioner existingProvisioner = new ExistingDataprocProvisioner();
    existingProvisioner.initialize(new MockProvisionerSystemContext());
    context.setRuntimeMonitorType(RuntimeMonitorType.SSH);
    DataprocRuntimeException e = Assert.assertThrows(DataprocRuntimeException.class,
        () -> existingProvisioner.createCluster(context));
    Assert.assertEquals(ErrorType.USER, e.getErrorType());
    Assert.assertEquals(DataprocRuntimeException.ERROR_CATEGORY_PROVISIONING_CONFIGURATION,
        e.getErrorCategory());
    Assert.assertTrue(e.getMessage().contains("SSH runtime monitoring is no longer supported"));
  }

  @Test
  public void testGetRuntimeJobManagerAlwaysPresent() {
    String dummyCreds = "{\"type\":\"authorized_user\",\"client_id\":\"id\","
        + "\"client_secret\":\"secret\",\"refresh_token\":\"token\"}";
    context.addProperty("accountKey", dummyCreds);
    context.addProperty(DataprocConf.PROJECT_ID_KEY, "testProject");
    context.addProperty("region", "us-central1");
    context.addProperty("runtime.job.manager", "false");
    context.setProgramRunInfo(new ProgramRunInfo.Builder()
        .setNamespace("ns").setApplication("app").setVersion("1.0")
        .setProgramType("workflow").setProgram("program").setRun("runId").build());

    Optional<RuntimeJobManager> managerOpt = provisioner.getRuntimeJobManager(context);
    Assert.assertTrue(managerOpt.isPresent());
    try (RuntimeJobManager manager = managerOpt.get()) {
      Assert.assertTrue(manager instanceof DataprocRuntimeJobManager);
    }

    ExistingDataprocProvisioner existingProvisioner = new ExistingDataprocProvisioner();
    MockProvisionerSystemContext existingSystemContext = new MockProvisionerSystemContext();
    existingSystemContext.setCDAPVersion("6.4");
    existingProvisioner.initialize(existingSystemContext);
    context.addProperty("clusterName", "existing-cluster");
    Optional<RuntimeJobManager> existingManagerOpt =
        existingProvisioner.getRuntimeJobManager(context);
    Assert.assertTrue(existingManagerOpt.isPresent());
    try (RuntimeJobManager existingManager = existingManagerOpt.get()) {
      Assert.assertTrue(existingManager instanceof DataprocRuntimeJobManager);
    }
  }

  private Operation createOperationWithTimestamps(String operationName,
      long startSeconds, long endSeconds) {
    ClusterOperationMetadata metadata = ClusterOperationMetadata.newBuilder()
        .addStatusHistory(ClusterOperationStatus.newBuilder()
            .setStateStartTime(Timestamp.newBuilder().setSeconds(startSeconds).build())
            .build())
        .setStatus(ClusterOperationStatus.newBuilder()
            .setStateStartTime(Timestamp.newBuilder().setSeconds(endSeconds).build())
            .build())
        .build();
    return Operation.newBuilder()
        .setName(operationName)
        .setDone(true)
        .setMetadata(Any.pack(metadata))
        .build();
  }
}
