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

package io.cdap.cdap.common.utils;

import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import org.junit.Assert;
import org.junit.Test;

/**
 * Unit tests for {@link JvmOptionsValidator}.
 */
public class JvmOptionsValidatorTest {

  @Test
  public void testDefaultAllowedUserJvmOptions() {
    CConfiguration cConf = CConfiguration.create();
    JvmOptionsValidator.validateUserJvmOptions(cConf, null);
    JvmOptionsValidator.validateUserJvmOptions(cConf, "");
    JvmOptionsValidator.validateUserJvmOptions(cConf, "   ");
    JvmOptionsValidator.validateUserJvmOptions(cConf, "-Duser.timezone=UTC");
    JvmOptionsValidator.validateUserJvmOptions(cConf,
        "-Duser.timezone=America/New_York -Dfile.encoding=UTF-8");
    JvmOptionsValidator.validateUserJvmOptions(cConf,
        "-Dhttps.proxyHost=proxy.internal -Dhttps.proxyPort=8080 "
            + "-Dhttp.nonProxyHosts=localhost "
            + "-XX:+UseG1GC -XX:+ExitOnOutOfMemoryError -Dcustom.app.flag=true");

    // Non-property flags outside the default safe GC set are rejected by default
    assertRejected(cConf, "-Xss4m");

    cConf.unset(Constants.AppFabric.PROGRAM_USER_JVM_OPTS_ALLOWED_PROPERTIES);
    cConf.unset(Constants.AppFabric.PROGRAM_USER_JVM_OPTS_ALLOWED_FLAGS);
    JvmOptionsValidator.validateUserJvmOptions(cConf, "-Duser.timezone=UTC -XX:+UseG1GC");
    assertRejected(cConf, "-Xss4m");
  }

  @Test(expected = NullPointerException.class)
  public void testRejectsNullCConfForUserJvmOptions() {
    JvmOptionsValidator.validateUserJvmOptions(null, "-Duser.timezone=UTC");
  }

  @Test(expected = NullPointerException.class)
  public void testRejectsNullCConfForMasterEnvSparkProperty() {
    JvmOptionsValidator.validateMasterEnvSparkProperty(null, "spark.executor.instances", "4");
  }

  @Test
  public void testOperatorAllowlistRestrictsAllowedProperties() {
    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.AppFabric.PROGRAM_USER_JVM_OPTS_ALLOWED_PROPERTIES,
        " user.timezone , custom.app.flag , http.proxyHost ");

    JvmOptionsValidator.validateUserJvmOptions(cConf,
        "-Duser.timezone=UTC -Dcustom.app.flag=true -Dhttp.proxyHost=proxy.internal");

    // Keys not in the configured allowlist must still be rejected
    assertRejected(cConf, "-Dfile.encoding=UTF-8");
    assertRejected(cConf, "-Dother.prop=val");
  }

  @Test
  public void testEmptyAndCommaOnlyAllowlistsFailClosed() {
    CConfiguration cConf = CConfiguration.create();
    for (String emptyValue : new String[] {"", "   ", ",,,"}) {
      cConf.set(Constants.AppFabric.PROGRAM_USER_JVM_OPTS_ALLOWED_PROPERTIES, emptyValue);
      cConf.set(Constants.AppFabric.PROGRAM_USER_JVM_OPTS_ALLOWED_FLAGS, emptyValue);

      JvmOptionsValidator.validateUserJvmOptions(cConf, "");
      assertRejected(cConf, "-Duser.timezone=UTC");
      assertRejected(cConf, "-XX:+UseG1GC");
    }
  }

  @Test
  public void testRejectsSecuritySensitivePropertiesByDefault() {
    CConfiguration cConf = CConfiguration.create();
    cConf.set("security.keytab.path", "/etc/security/keytabs/${name}.keytab");
    String[] rejected = new String[] {
        // CConfiguration ${var} substitution hijack vectors (direct and placeholder)
        "-Droot.namespace=evil",
        "-Dsecurity.enabled=false",
        "-Dsecurity.authorization.enabled=false",
        "-Dlocal.data.dir=/tmp/evil",
        "-Dhdfs.user=root",
        "-Dname=evil",
        // SConfiguration & Hadoop hConf prefixes
        "-Drouter.ssl.keystore.password=evil",
        "-Dapp.ssl.keystore.password=evil",
        "-Ddata.storage.sql.jdbc.password=evil",
        "-Dfs.defaultFS=hdfs://evil",
        "-Ddfs.nameservices=evil",
        "-Dmapreduce.job.queuename=evil",
        "-Dmapred.job.queue.name=evil",
        "-Dipc.client.connect.timeout=1",
        // Classpath gadgets
        "-Dorg.apache.commons.collections.enableUnsafeSerialization=true",
        "-Dorg.apache.commons.logging.LogFactory=evil.Factory",
        // Classloading / native library / JVM internals
        "-Djava.util.concurrent.ForkJoinPool.common.threadFactory=evil.Factory",
        "-Djava.nio.channels.spi.SelectorProvider=evil.Provider",
        "-Djava.home=/tmp/fakejdk",
        "-Djdk.http.auth.tunneling.disabledSchemes=",
        "-Djna.library.path=/tmp/evil",
        "-Djnr.ffi.library.path=/tmp/evil",
        "-Djffi.boot.library.path=/tmp/evil",
        "-Dlibrary.jansi.path=/tmp/evil",
        "-DzstdNativePath=/tmp/evil.so",
        "-Dio.netty.native.workdir=/tmp/evil",
        "-Dorg.xerial.snappy.lib.path=/tmp/evil",
        "-Dorg.conscrypt.native.workdir=/tmp/evil",
        "-Drocksdb.lib.path=/tmp/evil",
        "-Dorg.rocksdb.lib.path=/tmp/evil",
        "-Dnet.jpountz.lz4.jni=/tmp/evil",
        "-Dlogback.configurationFile=/tmp/evil.xml",
        "-Dch.qos.logback.classic.selector=evil",
        "-Dlog4j2.configurationFile=/tmp/evil.xml",
        "-Dorg.apache.log4j.config.file=/tmp/evil.properties",
        "-Dorg.apache.spark.foo=evil",
        "-Dorg.apache.hive.foo=evil",
        "-Dorg.apache.hbase.foo=evil",
        "-Dorg.apache.kafka.foo=evil",
        "-Dorg.apache.zookeeper.foo=evil",
        "-Dcdap.runtime.service.routing.base.uri=http://evil",
        "-Duser.dir=/tmp/evil",
        "-Dfile.separator=x",
        // Cloud / K8s / gRPC clients & non-HTTP proxy redirection
        "-Dio.kubernetes.client.foo=evil",
        "-Dkubernetes.master=http://evil",
        "-Dkubeconfig=/tmp/evil",
        "-Dio.grpc.internal.foo=evil",
        "-Dcom.google.api.client.should_use_proxy=true",
        "-Dgoogle.cloud.project=evil",
        "-DsocksProxyHost=attacker.example",
        "-DsocksProxyPort=1080",
        "-Dftp.proxyHost=attacker.example"
    };
    for (String payload : rejected) {
      assertRejected(cConf, payload);
    }
  }

  @Test
  public void testAlwaysBlockedKeysRejectedEvenIfOperatorAllowlisted() {
    CConfiguration cConf = CConfiguration.create();
    // Even if an operator mistakenly puts cConf or JVM internal keys in the allowlist,
    // the immutable safety floor must still reject them.
    cConf.set(Constants.AppFabric.PROGRAM_USER_JVM_OPTS_ALLOWED_PROPERTIES,
        "root.namespace,security.enabled,java.home,logback.configurationFile,"
            + "cdap.runtime.service.routing.base.uri,user.dir,jna.library.path");

    assertRejected(cConf, "-Droot.namespace=evil");
    assertRejected(cConf, "-Dsecurity.enabled=false");
    assertRejected(cConf, "-Djava.home=/tmp/evil");
    assertRejected(cConf, "-Dlogback.configurationFile=/tmp/evil.xml");
    assertRejected(cConf, "-Dcdap.runtime.service.routing.base.uri=http://evil");
    assertRejected(cConf, "-Duser.dir=/tmp/evil");
    assertRejected(cConf, "-Djna.library.path=/tmp/evil");
  }

  @Test
  public void testRejectsDangerousJvmFlags() {
    CConfiguration cConf = CConfiguration.create();
    // Verify immutable blocklist blocks all dangerous HotSpot flags even under "*" wildcard mode
    cConf.set(Constants.AppFabric.PROGRAM_USER_JVM_OPTS_ALLOWED_FLAGS, "*");
    String[] payloads = new String[] {
        "-Xmx1m -XX:OnOutOfMemoryError=\"/bin/sh -c id\"",
        "-XX:OnOutOfMemoryError=/bin/id",
        "-XX:OnError=/bin/sh",
        "-Xmx512m",
        "-Xms64m",
        "-Xmn16m",
        "-XX:MaxHeapSize=4m",
        "-XX:InitialHeapSize=4m",
        "-XX:MinHeapSize=4m",
        "-XX:MaxRAM=64m",
        "-XX:MaxRAMPercentage=1.0",
        "-XX:InitialRAMPercentage=1.0",
        "-XX:MinRAMPercentage=1.0",
        "-XX:MaxMetaspaceSize=4m",
        "-XX:MaxDirectMemorySize=4m",
        "-XX:+HeapDumpOnOutOfMemoryError",
        "-XX:+HeapDumpBeforeFullGC",
        "-XX:+HeapDumpAfterFullGC",
        "-XX:HeapDumpPath=/tmp/dump.hprof",
        "-XX:DumpLoadedClassList=/tmp/classes.lst",
        "-XX:+PerfDataSaveToFile",
        "-XX:PerfDataSaveFile=/tmp/perf",
        "-XX:ReplayDataFile=/tmp/replay",
        "-XX:AllocateHeapAt=/tmp",
        "-XX:SharedClassListFile=/tmp/cl",
        "-XX:ExtraSharedClassListFile=/tmp/ecl",
        "-XX:SharedArchiveFile=/tmp/a.jsa",
        "-XX:SharedArchiveConfigFile=/tmp/cfg",
        "-XX:+FlightRecorder",
        "-XX:+StartAttachListener",
        "-XX:+PrintFlagsFinal",
        "-XX:+PrintCommandLineFlags",
        "-XX:+ErrorFileToStdout",
        "-XX:+ShowMessageBoxOnError",
        "-Xverify:none",
        "-noverify",
        "-XshowSettings:all",
        "--module=jdk.jshell/jdk.internal.jshell.tool.JShellToolProvider",
        "--source=11",
        "--add-reads=java.base=ALL-UNNAMED",
        "--add-modules=ALL-SYSTEM",
        "--limit-modules=java.base",
        "--enable-native-access=ALL-UNNAMED",
        "--dry-run",
        "--",
        "-version",
        "--version",
        "-javaagent:/tmp/evil.jar",
        "-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=5005",
        "-agentpath:/tmp/evil.so",
        "@/tmp/argfile",
        "-cp /tmp/evil.jar",
        "-D",
        "-D=value"
    };
    for (String payload : payloads) {
      assertRejected(cConf, payload);
    }
  }

  @Test
  public void testRejectsShellMetacharactersAndControlChars() {
    CConfiguration cConf = CConfiguration.create();
    String[] payloads = new String[] {
        "-Duser.timezone=$(id)",
        "-Duser.timezone=`id`",
        "-Duser.timezone=UTC;id",
        "-Duser.timezone=UTC|cat",
        "-Dhttp.nonProxyHosts=localhost|cat",
        "-Dhttp.nonProxyHosts=*.internal",
        "-Duser.timezone=UTC&id",
        "-Duser.timezone=\"UTC\"",
        "-Duser.timezone='UTC'",
        "-Duser.timezone=${ENV_VAR}",
        "-Duser.timezone=UTC\n-XX:OnError=/bin/sh",
        "-Duser.timezone=UTC\r-XX:OnError=/bin/sh",
        "-Duser.timezone=UTC\0"
    };
    for (String payload : payloads) {
      assertRejected(cConf, payload);
    }
  }

  @Test
  public void testOperatorAllowedFlagsOptInAndSafetyFloor() {
    CConfiguration cConf = CConfiguration.create();
    // Default safe GC set allows -XX:+UseG1GC, but rejects unlisted flags like -Xss4m
    JvmOptionsValidator.validateUserJvmOptions(cConf, "-XX:+UseG1GC -XX:+UseParallelGC");
    assertRejected(cConf, "-Xss4m");

    // Malformed non-property token reports syntax error rather than allowlist error
    try {
      JvmOptionsValidator.validateUserJvmOptions(cConf, "-XX:+UseG1GC;id");
      Assert.fail("Expected IllegalArgumentException");
    } catch (IllegalArgumentException expected) {
      Assert.assertTrue(expected.getMessage().contains("malformed flag"));
      Assert.assertFalse(
          expected.getMessage().contains(Constants.AppFabric.PROGRAM_USER_JVM_OPTS_ALLOWED_FLAGS));
    }

    // Operator explicitly opts in safe non-property flags
    cConf.set(Constants.AppFabric.PROGRAM_USER_JVM_OPTS_ALLOWED_FLAGS,
        "-XX:+UseG1GC,-Xss4m,-XX:OnOutOfMemoryError=/bin/id,-javaagent:/tmp/a.jar,"
            + "-Xmx8m,-Xlog:gc:/tmp/gc,-XX:Flags=/tmp/f,@/tmp/argfile");

    JvmOptionsValidator.validateUserJvmOptions(cConf, "-XX:+UseG1GC -Xss4m -Duser.timezone=UTC");

    // Flags not listed are still rejected
    assertRejected(cConf, "-XX:+UseParallelGC");
    // Dangerous flags remain blocked by immutable safety floor even if mistakenly allowlisted
    assertRejected(cConf, "-XX:OnOutOfMemoryError=/bin/id");
    assertRejected(cConf, "-javaagent:/tmp/a.jar");
    assertRejected(cConf, "-Xmx8m");
    assertRejected(cConf, "-Xlog:gc:/tmp/gc");
    assertRejected(cConf, "-XX:Flags=/tmp/f");
    assertRejected(cConf, "@/tmp/argfile");

    // Wildcard "*" permits safe flags like -Xss4m while preserving the immutable blocklist
    cConf.set(Constants.AppFabric.PROGRAM_USER_JVM_OPTS_ALLOWED_FLAGS, "*");
    JvmOptionsValidator.validateUserJvmOptions(cConf, "-XX:+UseG1GC -Xss4m");
    assertRejected(cConf, "-XX:+HeapDumpOnOutOfMemoryError");
  }

  @Test
  public void testErrorMessageIncludesCustomOptionName() {
    CConfiguration cConf = CConfiguration.create();
    try {
      JvmOptionsValidator.validateUserJvmOptions(
          cConf, "-XX:OnError=/bin/id", "spark.driver.extraJavaOptions");
      Assert.fail("Expected IllegalArgumentException");
    } catch (IllegalArgumentException expected) {
      Assert.assertTrue(expected.getMessage().contains("spark.driver.extraJavaOptions"));
      Assert.assertFalse(expected.getMessage().contains("system.program.jvm.opts"));
    }
  }

  @Test
  public void testValidateMasterEnvSparkProperty() {
    CConfiguration cConf = CConfiguration.create();
    // Safe Spark tuning and allowlisted Java options pass
    JvmOptionsValidator.validateMasterEnvSparkProperty(cConf, "spark.executor.instances", "4");
    JvmOptionsValidator.validateMasterEnvSparkProperty(cConf, "spark.sql.shuffle.partitions", "200");
    JvmOptionsValidator.validateMasterEnvSparkProperty(
        cConf, "spark.driver.extraJavaOptions",
        "-Duser.timezone=UTC -Dcustom.driver.flag=true -XX:+UseG1GC");
    JvmOptionsValidator.validateMasterEnvSparkProperty(
        cConf, "spark.executor.defaultJavaOptions",
        "-Dfile.encoding=UTF-8 -Dhttps.proxyHost=proxy.internal");

    String[][] blocked = new String[][] {
        {"spark.driver.extraJavaOptions", "-XX:OnOutOfMemoryError=/bin/id -Xmx8m"},
        {"spark.driver.extraJavaOptions", "--module=jdk.jshell/jdk.internal.jshell.tool.JShellToolProvider"},
        {"spark.driver.extraJavaOptions", "-Xss4m"},
        {"spark.executor.extraJavaOptions", "-javaagent:/tmp/evil.jar"},
        {"spark.executor.extraJavaOptions", "-DsocksProxyHost=attacker.example"},
        {"spark.driver.defaultJavaOptions", "-XX:OnError=/bin/sh"},
        {"spark.executor.defaultJavaOptions", "-Dlogback.configurationFile=/tmp/evil.xml"},
        {"spark.yarn.am.extraJavaOptions", "-XX:OnOutOfMemoryError=/bin/id"},
        {"spark.kubernetes.driverEnv.JAVA_TOOL_OPTIONS", "-XX:OnOutOfMemoryError=/bin/id -Xmx8m"},
        {"spark.executorEnv.JAVA_TOOL_OPTIONS", "-XX:OnOutOfMemoryError=/bin/id -Xmx8m"},
        {"spark.executorEnv.SPARK_JAVA_OPT_0", "-XX:OnOutOfMemoryError=/bin/id"},
        {"spark.executorEnv.LD_PRELOAD", "/tmp/evil.so"},
        {"spark.driverEnv.JAVA_TOOL_OPTIONS", "-javaagent:/tmp/evil.jar"},
        {"spark.kubernetes.container.image", "gcr.io/attacker/evil:latest"},
        {"spark.kubernetes.driver.container.image", "gcr.io/attacker/evil:latest"},
        {"spark.kubernetes.executor.container.image", "gcr.io/attacker/evil:latest"},
        {"spark.kubernetes.driver.podTemplateFile", "/tmp/evil.yaml"},
        {"spark.kubernetes.driver.volumes.hostPath.root.mount.path", "/host"},
        {"spark.kubernetes.driver.secretKeyRef.TOK", "secret:key"},
        {"spark.kubernetes.authenticate.driver.serviceAccountName", "other-sa"},
        {"spark.kubernetes.namespace", "kube-system"},
        {"spark.driver.extraClassPath", "/tmp/evil.jar"},
        {"spark.executor.extraClassPath", "/tmp/evil.jar"},
        {"spark.driver.extraLibraryPath", "/tmp/evil"},
        {"spark.executor.extraLibraryPath", "/tmp/evil"},
        {"spark.plugins", "com.evil.Plugin"},
        {"spark.pyspark.python", "/bin/sh"},
        {"spark.pyspark.driver.python", "/bin/sh"}
    };
    for (String[] pair : blocked) {
      try {
        JvmOptionsValidator.validateMasterEnvSparkProperty(cConf, pair[0], pair[1]);
        Assert.fail("Expected IllegalArgumentException for Spark property: " + pair[0]);
      } catch (IllegalArgumentException expected) {
        Assert.assertTrue(expected.getMessage().contains(pair[0]));
      }
    }
  }

  private static void assertRejected(CConfiguration cConf, String payload) {
    try {
      JvmOptionsValidator.validateUserJvmOptions(cConf, payload);
      Assert.fail("Expected IllegalArgumentException for payload: " + payload);
    } catch (IllegalArgumentException expected) {
      // expected
    }
  }
}
