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

package io.cdap.cdap.app.runtime.spark;

import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import org.apache.spark.SparkConf;
import org.junit.Assert;
import org.junit.Test;

/**
 * Unit tests for MasterEnvironment Spark configuration validation in {@link SparkRuntimeService}.
 */
public class SparkRuntimeServiceJvmOptsTest {

  @Test
  public void testShouldValidateMasterEnvSparkConf() {
    CConfiguration cConf = CConfiguration.create();
    Assert.assertFalse(SparkRuntimeService.shouldValidateMasterEnvSparkConf(cConf, null));
    Assert.assertTrue(
        SparkRuntimeService.shouldValidateMasterEnvSparkConf(cConf, new MockMasterEnvironment()));

    cConf.setBoolean(Constants.Environment.PROGRAM_SUBMISSION_MASTER_ENV_ENABLED, false);
    Assert.assertFalse(
        SparkRuntimeService.shouldValidateMasterEnvSparkConf(cConf, new MockMasterEnvironment()));
  }

  @Test
  public void testValidateMasterEnvSparkConfAllowsSafeConfigs() {
    CConfiguration cConf = CConfiguration.create();
    SparkConf sparkConf = new SparkConf()
        .set("spark.executor.instances", "4")
        .set("spark.driver.extraJavaOptions",
            "-Duser.timezone=UTC -Dcustom.app.prop=val -XX:+UseG1GC")
        .set("spark.executor.extraJavaOptions",
            "-Dfile.encoding=UTF-8 -Dhttps.proxyHost=proxy.internal");
    SparkRuntimeService.validateMasterEnvSparkConf(cConf, sparkConf);
  }

  @Test
  public void testValidateMasterEnvSparkConfRejectsInjectionAndK8sOverrides() {
    CConfiguration cConf = CConfiguration.create();
    String[][] maliciousEntries = new String[][] {
        {"spark.driver.extraJavaOptions", "-XX:OnOutOfMemoryError=/bin/id -Xmx8m"},
        {"spark.driver.extraJavaOptions",
            "--module=jdk.jshell/jdk.internal.jshell.tool.JShellToolProvider"},
        {"spark.driver.extraJavaOptions", "-Xss4m"},
        {"spark.executor.extraJavaOptions", "-javaagent:/tmp/evil.jar"},
        {"spark.executor.extraJavaOptions", "-DsocksProxyHost=attacker.example"},
        {"spark.driver.defaultJavaOptions", "-XX:OnError=/bin/sh"},
        {"spark.executor.defaultJavaOptions", "-Dlogback.configurationFile=/tmp/evil.xml"},
        {"spark.kubernetes.driverEnv.JAVA_TOOL_OPTIONS", "-XX:OnOutOfMemoryError=/bin/id -Xmx8m"},
        {"spark.executorEnv.JAVA_TOOL_OPTIONS", "-XX:OnOutOfMemoryError=/bin/id -Xmx8m"},
        {"spark.executorEnv.SPARK_JAVA_OPT_0", "-XX:OnOutOfMemoryError=/bin/id"},
        {"spark.kubernetes.driver.container.image", "gcr.io/attacker/evil:latest"},
        {"spark.kubernetes.executor.container.image", "gcr.io/attacker/evil:latest"},
        {"spark.kubernetes.driver.volumes.hostPath.root.mount.path", "/host"},
        {"spark.kubernetes.authenticate.driver.serviceAccountName", "other-sa"},
        {"spark.driver.extraClassPath", "/tmp/evil.jar"},
        {"spark.executor.extraLibraryPath", "/tmp/evil"},
        {"spark.plugins", "com.evil.Plugin"},
        {"spark.pyspark.driver.python", "/bin/sh"}
    };
    for (String[] entry : maliciousEntries) {
      SparkConf sparkConf = new SparkConf().set(entry[0], entry[1]);
      try {
        SparkRuntimeService.validateMasterEnvSparkConf(cConf, sparkConf);
        Assert.fail("Expected IllegalArgumentException for key: " + entry[0]);
      } catch (IllegalArgumentException expected) {
        Assert.assertTrue(expected.getMessage().contains(entry[0]));
      }
    }
  }
}
