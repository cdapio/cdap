/*
 * Copyright © 2021 Cask Data, Inc.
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

package io.cdap.cdap.k8s.runtime;

import static io.cdap.cdap.k8s.runtime.KubeTwillPreparer.filterAndRemoveKeyPrefix;
import static org.mockito.Mockito.mock;

import com.sun.net.httpserver.HttpServer;
import io.cdap.cdap.master.environment.k8s.KubeMasterEnvironment;
import io.cdap.cdap.master.environment.k8s.PodInfo;
import io.cdap.cdap.master.spi.MasterOptionConstants;
import io.cdap.cdap.master.spi.environment.MasterEnvironmentContext;
import io.cdap.cdap.master.spi.environment.MasterEnvironmentRunnable;
import io.cdap.cdap.master.spi.twill.Completable;
import io.cdap.cdap.master.spi.twill.SecretDisk;
import io.cdap.cdap.master.spi.twill.StatefulDisk;
import io.kubernetes.client.openapi.ApiClient;
import io.kubernetes.client.openapi.models.V1Container;
import io.kubernetes.client.openapi.models.V1Deployment;
import io.kubernetes.client.openapi.models.V1Job;
import io.kubernetes.client.openapi.models.V1ObjectMeta;
import io.kubernetes.client.openapi.models.V1OwnerReference;
import io.kubernetes.client.openapi.models.V1PodSecurityContext;
import io.kubernetes.client.openapi.models.V1PodSpec;
import io.kubernetes.client.openapi.models.V1ProjectedVolumeSource;
import io.kubernetes.client.openapi.models.V1ResourceRequirements;
import io.kubernetes.client.openapi.models.V1SecretProjection;
import io.kubernetes.client.openapi.models.V1SecretVolumeSource;
import io.kubernetes.client.openapi.models.V1Volume;
import io.kubernetes.client.openapi.models.V1VolumeMount;
import io.kubernetes.client.openapi.models.V1VolumeProjection;
import java.io.File;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;
import org.apache.twill.api.AbstractTwillRunnable;
import org.apache.twill.api.Configs;
import org.apache.twill.api.ResourceSpecification;
import org.apache.twill.api.RunId;
import org.apache.twill.api.RuntimeSpecification;
import org.apache.twill.api.TwillSpecification;
import org.apache.twill.filesystem.LocalLocationFactory;
import org.apache.twill.filesystem.Location;
import org.apache.twill.filesystem.LocationFactory;
import org.apache.twill.internal.DefaultResourceSpecification;
import org.apache.twill.internal.DefaultRuntimeSpecification;
import org.hamcrest.CoreMatchers;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Tests for {@link KubeTwillPreparer}.
 */
public class KubeTwillPreparerTest {

  @Rule
  public TemporaryFolder temporaryFolder = new TemporaryFolder();

  private MasterEnvironmentContext createMasterEnvironmentContext() {
    return new MasterEnvironmentContext() {
      private final Map<String, String> configurations = getTwillConfigs();

      @Override
      public LocationFactory getLocationFactory() {
        return null;
      }

      @Override
      public Map<String, String> getConfigurations() {
        return configurations;
      }

      @Override
      public String[] getRunnableArguments(Class<? extends MasterEnvironmentRunnable> runnableClass,
                                           String... runnableArgs) {
        return new String[0];
      }
    };
  }

  private ResourceSpecification createResourceSpecification() {
    return new DefaultResourceSpecification(1, 100,
                                            1, 1, 1);
  }

  private TwillSpecification createTwillSpecification() throws Exception {
    return TwillSpecification.Builder.with()
      .setName("NAME")
      .withRunnable()
      .add(new MainRunnable(), createResourceSpecification())
      .withLocalFiles()
      .add("cConf.xml", new URI(""))
      .apply()
      .add(new SidecarRunnable(),
           createResourceSpecification())
      .withLocalFiles()
      .add("cConf.xml", new URI(""))
      .apply()
      .add(new SidecarRunnable2())
      .withLocalFiles()
      .add("cConf.xml", new URI(""))
      .apply()
      .anyOrder()
      .build();
  }

  private PodInfo createPodInfo() {
    return new PodInfo("test-pod-name", "test-pod-dir", "test-label-file.txt",
                       "test-name-file.txt", "test-pod-uid", "test-uid-file.txt", "test-namespace-file.txt",
                       "test-pod-namespace", Collections.emptyMap(), Collections.emptyList(),
                       "test-pod-service-account", "test-pod-runtime-class",
                       Collections.emptyList(), "test-pod-container-label", "test-pod-container-image",
                       Collections.emptyList(), Collections.emptyList(), new V1PodSecurityContext(),
                       "test-pod-image-pull-policy");
  }

  @Test
  public void testWithDependentRunnables() throws Exception {
    KubeTwillPreparer preparer = new KubeTwillPreparer(createMasterEnvironmentContext(), null, "default",
                                                       createPodInfo(), createTwillSpecification(), null, null,
                                                       null, null, null);

    // test catching main runnable depends on itself
    try {
      preparer.dependentRunnableNames(MainRunnable.class.getSimpleName(), MainRunnable.class.getSimpleName());
      Assert.fail("Expected IllegalArgumentException exception but got no exception");
    } catch (Exception ex) {
      Assert.assertThat(ex, CoreMatchers.instanceOf(IllegalArgumentException.class));
    }

    // test catching empty dependent runnables
    try {
      preparer.dependentRunnableNames(MainRunnable.class.getSimpleName());
      Assert.fail("Expected IllegalArgumentException exception but got no exception");
    } catch (Exception ex) {
      Assert.assertThat(ex, CoreMatchers.instanceOf(IllegalArgumentException.class));
    }

    // test catching missing dependency
    try {
      preparer.dependentRunnableNames(MainRunnable.class.getSimpleName(), SidecarRunnable.class.getSimpleName());
      Assert.fail("Expected IllegalArgumentException exception but got no exception");
    } catch (Exception ex) {
      Assert.assertThat(ex, CoreMatchers.instanceOf(IllegalArgumentException.class));
      Assert.assertThat(ex.toString(), CoreMatchers.containsString(SidecarRunnable2.class.getSimpleName()));
    }

    // test catching missing runnable in twill specification
    try {
      preparer.dependentRunnableNames(MainRunnable.class.getSimpleName(),
                                      SidecarRunnable.class.getSimpleName(),
                                      SidecarRunnable2.class.getSimpleName(), "missing-runnable");
      Assert.fail("Expected IllegalArgumentException exception but got no exception");
    } catch (Exception ex) {
      Assert.assertThat(ex, CoreMatchers.instanceOf(IllegalArgumentException.class));
      Assert.assertThat(ex.toString(), CoreMatchers.containsString("missing-runnable"));
    }

    // test valid dependency
    preparer.dependentRunnableNames(MainRunnable.class.getSimpleName(), SidecarRunnable.class.getSimpleName(),
                                    SidecarRunnable2.class.getSimpleName());
  }

  @Test
  public void testCreateDefaultResourceSpecification() throws Exception {
    KubeTwillPreparer preparer = new KubeTwillPreparer(createMasterEnvironmentContext(), null, "default",
                                                       createPodInfo(), createTwillSpecification(), null, null,
                                                       null, null, null);
    ResourceSpecification resourceSpecification = new DefaultResourceSpecification(1, 100, 1, 1, 1);
    Map<String, String> config = new HashMap<>();
    config.put(MasterOptionConstants.RUNTIME_NAMESPACE, "system");
    preparer.withConfiguration(config);
    V1ResourceRequirements gotResourceRequirements = preparer.createResourceRequirements(resourceSpecification);
    Assert.assertEquals("1", gotResourceRequirements.getRequests().get("cpu").toSuffixedString());
    Assert.assertEquals("100Mi", gotResourceRequirements.getRequests().get("memory").toSuffixedString());
  }

  @Test
  public void testCreateDefaultSystemResourceSpecification() throws Exception {
    KubeTwillPreparer preparer = new KubeTwillPreparer(createMasterEnvironmentContext(), null, "default",
                                                       createPodInfo(), createTwillSpecification(), null, null,
                                                       null, null, null);
    Map<String, String> config = new HashMap<>();
    config.put(MasterOptionConstants.RUNTIME_NAMESPACE, "system");
    preparer.withConfiguration(config);

    ResourceSpecification resourceSpecification = new DefaultResourceSpecification(1, 100, 1, 1, 1);
    V1ResourceRequirements gotResourceRequirements = preparer.createResourceRequirements(resourceSpecification);
    Assert.assertEquals("1", gotResourceRequirements.getRequests().get("cpu").toSuffixedString());
    Assert.assertEquals("100Mi", gotResourceRequirements.getRequests().get("memory").toSuffixedString());
  }

  @Test
  public void testOwnerReferencesNotSetOnUserRuns() throws Exception {
    V1OwnerReference ownerReference = new V1OwnerReference()
        .apiVersion("apps/v1")
        .kind("ReplicaSet")
        .name("system-worker");
    PodInfo podInfo = new PodInfo("test-pod-name", "test-pod-dir", "test-label-file.txt",
        "test-name-file.txt", "test-pod-uid", "test-uid-file.txt", "test-namespace-file.txt",
        "test-pod-namespace", Collections.emptyMap(), Collections.singletonList(ownerReference),
        "test-pod-service-account", "test-pod-runtime-class",
        Collections.emptyList(), "test-pod-container-label", "test-pod-container-image",
        Collections.emptyList(), Collections.emptyList(), new V1PodSecurityContext(),
        "test-pod-image-pull-policy");

    KubeTwillPreparer preparer = new KubeTwillPreparer(createMasterEnvironmentContext(),
        null, "default", podInfo, createTwillSpecification(),
        null, null, null, null, null);
    Map<String, String> config = new HashMap<>();
    config.put(MasterOptionConstants.RUNTIME_NAMESPACE, "ns1");
    preparer.withConfiguration(config);

    V1ObjectMeta objectMeta = preparer.createResourceMetadata(V1Job.class, "runnable", 0, true);
    Assert.assertTrue(objectMeta.getOwnerReferences().isEmpty());
  }

  @Test
  public void testCreateResourceSpecificationWithCustomResourceMultipliers() throws Exception {
    MasterEnvironmentContext masterEnvironmentContext = createMasterEnvironmentContext();
    masterEnvironmentContext.getConfigurations().put(KubeTwillPreparer.CPU_MULTIPLIER, "0.5");
    masterEnvironmentContext.getConfigurations().put(KubeTwillPreparer.MEMORY_MULTIPLIER, "0.25");
    KubeTwillPreparer preparer = new KubeTwillPreparer(masterEnvironmentContext, null, "default",
                                                       createPodInfo(), createTwillSpecification(), null, null,
                                                       null, null, null);
    Map<String, String> config = new HashMap<>();
    config.put(MasterOptionConstants.RUNTIME_NAMESPACE, "system");
    preparer.withConfiguration(config);
    ResourceSpecification resourceSpecification = new DefaultResourceSpecification(1, 100, 1, 1, 1);
    V1ResourceRequirements gotResourceRequirements = preparer.createResourceRequirements(resourceSpecification);
    Assert.assertEquals("500m", gotResourceRequirements.getRequests().get("cpu").toSuffixedString());
    Assert.assertEquals("25Mi", gotResourceRequirements.getRequests().get("memory").toSuffixedString());
  }

  @Test
  public void testCreateDefaultUserResourceSpecification() throws Exception {
    MasterEnvironmentContext masterEnvironmentContext = createMasterEnvironmentContext();
    KubeTwillPreparer preparer = new KubeTwillPreparer(masterEnvironmentContext, null, "default",
                                                       createPodInfo(), createTwillSpecification(), null, null,
                                                       null, null, null);
    Map<String, String> config = new HashMap<>();
    config.put(MasterOptionConstants.RUNTIME_NAMESPACE, "non-system-namespace");
    preparer.withConfiguration(config);

    ResourceSpecification resourceSpecification = new DefaultResourceSpecification(1, 100, 1, 1, 1);
    V1ResourceRequirements gotResourceRequirements = preparer.createResourceRequirements(resourceSpecification);
    Assert.assertEquals("500m", gotResourceRequirements.getRequests().get("cpu").toSuffixedString());
    Assert.assertEquals("50Mi", gotResourceRequirements.getRequests().get("memory").toSuffixedString());
    Assert.assertEquals("1", gotResourceRequirements.getLimits().get("cpu").toSuffixedString());
    Assert.assertEquals("100Mi", gotResourceRequirements.getLimits().get("memory").toSuffixedString());
  }

  @Test
  public void testCreateUserResourceSpecificationWithCustomResourceMultipliers() throws Exception {
    MasterEnvironmentContext masterEnvironmentContext = createMasterEnvironmentContext();
    masterEnvironmentContext.getConfigurations().put(KubeTwillPreparer.PROGRAM_CPU_MULTIPLIER, "0.3");
    masterEnvironmentContext.getConfigurations().put(KubeTwillPreparer.PROGRAM_MEMORY_MULTIPLIER, "0.7");
    KubeTwillPreparer preparer = new KubeTwillPreparer(masterEnvironmentContext, null, "default",
                                                       createPodInfo(), createTwillSpecification(), null, null,
                                                       null, null, null);
    Map<String, String> config = new HashMap<>();
    config.put(MasterOptionConstants.RUNTIME_NAMESPACE, "non-system-namespace");
    preparer.withConfiguration(config);

    ResourceSpecification resourceSpecification = new DefaultResourceSpecification(1, 100, 1, 1, 1);
    V1ResourceRequirements gotResourceRequirements = preparer.createResourceRequirements(resourceSpecification);
    Assert.assertEquals("300m", gotResourceRequirements.getRequests().get("cpu").toSuffixedString());
    Assert.assertEquals("70Mi", gotResourceRequirements.getRequests().get("memory").toSuffixedString());
    Assert.assertEquals("1", gotResourceRequirements.getLimits().get("cpu").toSuffixedString());
    Assert.assertEquals("100Mi", gotResourceRequirements.getLimits().get("memory").toSuffixedString());
  }

  @Test(expected = IllegalArgumentException.class)
  public void testCreateUserResourceSpecificationInvalidProgramCpuMultiplier() throws Exception {
    MasterEnvironmentContext masterEnvironmentContext = createMasterEnvironmentContext();
    masterEnvironmentContext.getConfigurations().put(KubeTwillPreparer.PROGRAM_CPU_MULTIPLIER, "2");
    KubeTwillPreparer preparer = new KubeTwillPreparer(masterEnvironmentContext, null, "default",
                                                       createPodInfo(), createTwillSpecification(), null, null,
                                                       null, null, null);
    Map<String, String> config = new HashMap<>();
    config.put(MasterOptionConstants.RUNTIME_NAMESPACE, "non-system-namespace");
    preparer.withConfiguration(config);

    ResourceSpecification resourceSpecification = new DefaultResourceSpecification(1, 100, 1, 1, 1);
    preparer.createResourceRequirements(resourceSpecification);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testCreateUserResourceSpecificationInvalidProgramMemoryMultiplier() throws Exception {
    MasterEnvironmentContext masterEnvironmentContext = createMasterEnvironmentContext();
    masterEnvironmentContext.getConfigurations()
        .put(KubeTwillPreparer.PROGRAM_MEMORY_MULTIPLIER, "2");
    KubeTwillPreparer preparer = new KubeTwillPreparer(masterEnvironmentContext,
        null, "default",
        createPodInfo(), createTwillSpecification(), null, null,
        null, null, null);
    Map<String, String> config = new HashMap<>();
    config.put(MasterOptionConstants.RUNTIME_NAMESPACE, "non-system-namespace");
    preparer.withConfiguration(config);

    ResourceSpecification resourceSpecification = new DefaultResourceSpecification(
        1, 100, 1, 1, 1);
    preparer.createResourceRequirements(resourceSpecification);
  }

  @Test
  public void testCreatePodSpecUserNameSpace() throws Exception {
    MasterEnvironmentContext masterEnvironmentContext = createMasterEnvironmentContext();
    KubeTwillPreparer preparer = new KubeTwillPreparer(masterEnvironmentContext,
        null, "default",
        createPodInfo(), createTwillSpecification(), createRunId("abc-123"),
        null,
        null, null, null);
    preparer.withConfiguration(
        Collections.singletonMap(MasterOptionConstants.RUNTIME_NAMESPACE,
            "non-system"));
    RuntimeSpecification runtimeSpec = new DefaultRuntimeSpecification(
        MainRunnable.class.getSimpleName(), null, createResourceSpecification(),
        Collections.emptyList());

    V1PodSpec podSpec = preparer.createPodSpec(new LocalLocationFactory().create("yes"),
        Collections.singletonMap(MainRunnable.class.getSimpleName(),
            runtimeSpec));
    Set<String> configmapsNames = podSpec.getVolumes().stream()
        .map(V1Volume::getName)
        .collect(Collectors.toSet());

    Assert.assertTrue(configmapsNames.contains("cdap-config-abc-123"));
    Assert.assertTrue(podSpec.getContainers().get(0).getVolumeMounts().stream()
        .anyMatch(v -> v.getName().equals("cdap-config-abc-123") && v.getMountPath().equals("/config")));
  }

  @Test
  public void testCreatePodSpecSystemNameSpace() throws Exception {
    MasterEnvironmentContext masterEnvironmentContext = createMasterEnvironmentContext();
    KubeTwillPreparer preparer = new KubeTwillPreparer(masterEnvironmentContext,
        null, "default",
        createPodInfo(), createTwillSpecification(), createRunId("abc-123"),
        null,
        null, null, null);
    preparer.withConfiguration(
        Collections.singletonMap(MasterOptionConstants.RUNTIME_NAMESPACE,
            "system"));
    RuntimeSpecification runtimeSpec = new DefaultRuntimeSpecification(
        MainRunnable.class.getSimpleName(), null, createResourceSpecification(),
        Collections.emptyList());

    V1PodSpec podSpec = preparer.createPodSpec(new LocalLocationFactory().create("yes"),
        Collections.singletonMap(MainRunnable.class.getSimpleName(),
            runtimeSpec));
    Set<String> configmapsNames = podSpec.getVolumes().stream()
        .map(V1Volume::getName)
        .collect(Collectors.toSet());

    Assert.assertFalse(configmapsNames.contains("cdap-config-abc-123"));
    Assert.assertFalse(podSpec.getContainers().get(0).getVolumeMounts().stream()
        .anyMatch(v -> v.getName().equals("cdap-config-abc-123") && v.getMountPath().equals("/config")));
  }

  @Test
  public void testCreatePodSpecSystemNamespaceWithConfigmapOption()
      throws Exception {
    MasterEnvironmentContext masterEnvironmentContext = createMasterEnvironmentContext();
    KubeTwillPreparer preparer = new KubeTwillPreparer(masterEnvironmentContext,
        null, "default",
        createPodInfo(), createTwillSpecification(), createRunId("abc-123"),
        null,
        null, null, null);
    preparer.withConfiguration(
        Collections.singletonMap(MasterOptionConstants.RUNTIME_NAMESPACE,
            "system"));
    preparer.setShouldLocalizeConfigurationAsConfigmap(true);
    RuntimeSpecification runtimeSpec = new DefaultRuntimeSpecification(
        MainRunnable.class.getSimpleName(), null, createResourceSpecification(),
        Collections.emptyList());

    V1PodSpec podSpec = preparer.createPodSpec(new LocalLocationFactory().create("yes"),
        Collections.singletonMap(MainRunnable.class.getSimpleName(),
            runtimeSpec));
    Set<String> configmapsNames = podSpec.getVolumes().stream()
        .map(V1Volume::getName)
        .collect(Collectors.toSet());

    Assert.assertTrue(configmapsNames.contains("cdap-config-abc-123"));
    Assert.assertTrue(podSpec.getContainers().get(0).getVolumeMounts().stream()
        .anyMatch(v -> v.getName().equals("cdap-config-abc-123") && v.getMountPath().equals("/config")));
  }

  @Test
  public void testResourceNameCleanse() {
    // Trailing '-' is stripped
    Assert.assertEquals("name", KubeTwillPreparer.cleanse("name-1",
        5));
    // Leading '-' removed
    Assert.assertEquals("name", KubeTwillPreparer.cleanse("--name",
        6));
    // '_' is replaced with '-'
    Assert.assertEquals("name-1", KubeTwillPreparer.cleanse("name_1",
        6));
  }

  @Test
  public void testBasicFilteringAndPrefixRemoval() {
    Map<String, String> original = new HashMap<>();
    original.put("k8s.liveness.init.delay.seconds", "10");
    original.put("gcp.liveness.init.delay.seconds", "100");
    original.put("app.version", "1.0");
    original.put("k8s.liveness.period.seconds", "2");

    String prefix = "k8s.";
    Map<String, String> expected = new HashMap<>();
    expected.put("liveness.init.delay.seconds", "10");
    expected.put("liveness.period.seconds", "2");

    Map<String, String> actual = filterAndRemoveKeyPrefix(original, prefix);

    Assert.assertEquals("The resulting map size should match the expected size.", expected.size(), actual.size());
    Assert.assertEquals("The filtered map should contain the correct entries with prefixes removed.", expected, actual);
  }


  @Test
  public void testBuildDeploymentKeepsKubernetesDefaults() throws Exception {
    V1Deployment deployment = buildDeployment(createSystemNamespacePreparer());

    // Other workloads rely on the RollingUpdate default.
    Assert.assertNull(deployment.getSpec().getStrategy());
  }

  @Test
  public void testBuildDeploymentWithRecreateStrategy() throws Exception {
    KubeTwillPreparer preparer = createSystemNamespacePreparer();
    preparer.withConfiguration(
        Collections.singletonMap(KubeMasterEnvironment.K8S_DEPLOYMENT_STRATEGY, "Recreate"));

    V1Deployment deployment = buildDeployment(preparer);

    Assert.assertNotNull(deployment.getSpec().getStrategy());
    Assert.assertEquals("Recreate", deployment.getSpec().getStrategy().getType());
  }

  @Test
  public void testRollingUpdateStrategyOverridesRecreate() throws Exception {
    KubeTwillPreparer preparer = createSystemNamespacePreparer();
    preparer.withConfiguration(
        Collections.singletonMap(KubeMasterEnvironment.K8S_DEPLOYMENT_STRATEGY, "Recreate"));
    preparer.withConfiguration(
        Collections.singletonMap(KubeMasterEnvironment.K8S_DEPLOYMENT_STRATEGY, "RollingUpdate"));

    Assert.assertEquals("RollingUpdate",
        buildDeployment(preparer).getSpec().getStrategy().getType());
  }

  @Test
  public void testConfigurationWithoutStrategyKeepsRecreate() throws Exception {
    KubeTwillPreparer preparer = createSystemNamespacePreparer();
    preparer.withConfiguration(
        Collections.singletonMap(KubeMasterEnvironment.K8S_DEPLOYMENT_STRATEGY, "Recreate"));
    preparer.withConfiguration(
        Collections.singletonMap(MasterOptionConstants.RUNTIME_NAMESPACE, "system"));

    Assert.assertEquals("Recreate", buildDeployment(preparer).getSpec().getStrategy().getType());
  }

  @Test
  public void testInvalidDeploymentStrategyIsRejected() throws Exception {
    KubeTwillPreparer preparer = createSystemNamespacePreparer();
    try {
      preparer.withConfiguration(
          Collections.singletonMap(KubeMasterEnvironment.K8S_DEPLOYMENT_STRATEGY, "recreate"));
      Assert.fail("Expected IllegalArgumentException");
    } catch (IllegalArgumentException e) {
      Assert.assertThat(e.getMessage(),
          CoreMatchers.containsString(KubeMasterEnvironment.K8S_DEPLOYMENT_STRATEGY));
    }
    // A rejected value leaves the default strategy in place.
    Assert.assertNull(buildDeployment(preparer).getSpec().getStrategy());
  }

  private KubeTwillPreparer createSystemNamespacePreparer() throws Exception {
    KubeTwillPreparer preparer = new KubeTwillPreparer(createMasterEnvironmentContext(),
        null, "default", createPodInfo(), createTwillSpecification(), createRunId("abc-123"),
        null, null, null, null);
    preparer.withConfiguration(
        Collections.singletonMap(MasterOptionConstants.RUNTIME_NAMESPACE, "system"));
    return preparer;
  }

  private V1Deployment buildDeployment(KubeTwillPreparer preparer) throws Exception {
    // A single instance mirrors the task worker manager proxy, which is the only caller that opts into
    // the Recreate strategy.
    RuntimeSpecification runtimeSpec = new DefaultRuntimeSpecification(
        MainRunnable.class.getSimpleName(), null,
        new DefaultResourceSpecification(1, 100, 1, 1, 1), Collections.emptyList());
    V1ObjectMeta metadata = preparer.createResourceMetadata(V1Deployment.class,
        MainRunnable.class.getSimpleName(), 0, false);

    return preparer.buildDeployment(metadata,
        Collections.singletonMap(MainRunnable.class.getSimpleName(), runtimeSpec),
        new LocalLocationFactory().create("yes"));
  }

  @Test
  public void testJvmOptionsRejectControlCharacters() throws Exception {
    KubeTwillPreparer preparer = new KubeTwillPreparer(createMasterEnvironmentContext(), null,
        "default", createPodInfo(), createTwillSpecification(), null, null, null, null, null);

    // Valid operator options (including GC wildcards and <LOG_DIR>) must be accepted
    preparer.setJVMOptions("-XX:+UseG1GC -Xlog:gc*:file=<LOG_DIR>/gc.log");
    preparer.setJVMOptions(MainRunnable.class.getSimpleName(), "-Duser.timezone=UTC");
    preparer.addJVMOptions("-XX:+ExitOnOutOfMemoryError");

    String[] malicious = new String[] {
        "-Dfoo=bar\n-XX:OnError=/bin/sh",
        "-Dfoo=bar\r-XX:OnError=/bin/sh",
        "-Dfoo=bar\0"
    };
    for (String payload : malicious) {
      try {
        preparer.setJVMOptions(payload);
        Assert.fail("Expected IllegalArgumentException in setJVMOptions for: " + payload);
      } catch (IllegalArgumentException expected) {
        // expected
      }
      try {
        preparer.setJVMOptions(MainRunnable.class.getSimpleName(), payload);
        Assert.fail("Expected IllegalArgumentException in setJVMOptions(runnable) for: " + payload);
      } catch (IllegalArgumentException expected) {
        // expected
      }
      try {
        preparer.addJVMOptions(payload);
        Assert.fail("Expected IllegalArgumentException in addJVMOptions for: " + payload);
      } catch (IllegalArgumentException expected) {
        // expected
      }
    }

    try {
      preparer.setJVMOptions(null);
      Assert.fail("Expected IllegalArgumentException for null setJVMOptions");
    } catch (IllegalArgumentException expected) {
      // expected
    }
    try {
      preparer.setJVMOptions(MainRunnable.class.getSimpleName(), null);
      Assert.fail("Expected IllegalArgumentException for null setJVMOptions(runnable)");
    } catch (IllegalArgumentException expected) {
      // expected
    }
    try {
      preparer.addJVMOptions(null);
      Assert.fail("Expected IllegalArgumentException for null addJVMOptions");
    } catch (IllegalArgumentException expected) {
      // expected
    }
  }

  @Test
  public void testHostSecretVolumesStrippedFromUntrustedContainersAndMountedOnTrustedSidecar()
      throws Exception {
    List<V1Volume> hostVolumes = Arrays.asList(
        new V1Volume().name(KubeMasterEnvironment.SECURITY_CONFIG_NAME)
            .secret(new V1SecretVolumeSource().secretName("cdap-security-secret")),
        new V1Volume().name("cdap-se-vol-0")
            .secret(new V1SecretVolumeSource().secretName("custom-host-secret")),
        new V1Volume().name("projected-secret")
            .projected(new V1ProjectedVolumeSource().addSourcesItem(
                new V1VolumeProjection().secret(
                    new V1SecretProjection().name("projected-host-secret")))),
        new V1Volume().name("cdap-conf"));
    List<V1VolumeMount> hostMounts = Arrays.asList(
        new V1VolumeMount().name(KubeMasterEnvironment.SECURITY_CONFIG_NAME)
            .mountPath("/etc/cdap/security"),
        new V1VolumeMount().name("cdap-se-vol-0").mountPath("/etc/cdap/custom-secret"),
        new V1VolumeMount().name("projected-secret").mountPath("/etc/cdap/projected"),
        new V1VolumeMount().name("cdap-conf").mountPath("/etc/cdap/conf"));
    PodInfo podInfoWithSecrets = new PodInfo(
        "test-pod-name", "test-pod-dir", "test-label-file.txt", "test-name-file.txt",
        "test-pod-uid", "test-uid-file.txt", "test-namespace-file.txt", "test-pod-namespace",
        Collections.emptyMap(), Collections.emptyList(), "test-pod-service-account",
        "test-pod-runtime-class", hostVolumes, "test-pod-container-label",
        "test-pod-container-image", hostMounts, Collections.emptyList(),
        new V1PodSecurityContext(), "test-pod-image-pull-policy");

    // 1. Non-system pod: main container must NOT receive cdap-security or cdap-se-vol-0, while
    //    the trusted file-localizer initContainer retains them.
    KubeTwillPreparer userPreparer = new KubeTwillPreparer(createMasterEnvironmentContext(),
        null, "default", podInfoWithSecrets, createTwillSpecification(), createRunId("user-1"),
        null, null, null, null);
    userPreparer.withConfiguration(
        Collections.singletonMap(MasterOptionConstants.RUNTIME_NAMESPACE, "tenantA"));
    RuntimeSpecification mainSpec = new DefaultRuntimeSpecification(
        MainRunnable.class.getSimpleName(), null, createResourceSpecification(),
        Collections.emptyList());
    V1PodSpec userPodSpec = userPreparer.createPodSpec(new LocalLocationFactory().create("yes"),
        Collections.singletonMap(MainRunnable.class.getSimpleName(), mainSpec));

    Set<String> userInitMounts = userPodSpec.getInitContainers().get(0).getVolumeMounts().stream()
        .map(V1VolumeMount::getName).collect(Collectors.toSet());
    Assert.assertTrue(userInitMounts.contains(KubeMasterEnvironment.SECURITY_CONFIG_NAME));
    Assert.assertTrue(userInitMounts.contains("cdap-se-vol-0"));

    Set<String> userMainMounts = userPodSpec.getContainers().get(0).getVolumeMounts().stream()
        .map(V1VolumeMount::getName).collect(Collectors.toSet());
    Assert.assertFalse("User container must not mount cdap-security",
        userMainMounts.contains(KubeMasterEnvironment.SECURITY_CONFIG_NAME));
    Assert.assertFalse("User container must not mount cdap-se-vol-* host secrets",
        userMainMounts.contains("cdap-se-vol-0"));
    Assert.assertFalse("User container must not mount projected secret volumes",
        userMainMounts.contains("projected-secret"));

    // 1b. Non-system pod calling withSecretDisk for a non-master secret or even cdap-security must
    //     never receive master security volumes (cdap-security or cdap-se-vol-*).
    userPreparer.withSecretDisk(MainRunnable.class.getSimpleName(),
        new SecretDisk("tenant-secret", "/etc/cdap/tenant-secret"),
        new SecretDisk(KubeMasterEnvironment.SECURITY_CONFIG_NAME, "/etc/cdap/security"));
    V1PodSpec userWithSecretDiskPodSpec = userPreparer.createPodSpec(
        new LocalLocationFactory().create("yes"),
        Collections.singletonMap(MainRunnable.class.getSimpleName(), mainSpec));
    Set<String> userSecretDiskMounts = userWithSecretDiskPodSpec.getContainers().get(0)
        .getVolumeMounts().stream().map(V1VolumeMount::getName).collect(Collectors.toSet());
    Assert.assertTrue("Non-master tenant secret disk may still be mounted",
        userSecretDiskMounts.contains("tenant-secret"));
    Assert.assertFalse("Non-system pod must not mount cdap-security",
        userSecretDiskMounts.contains(KubeMasterEnvironment.SECURITY_CONFIG_NAME));
    Assert.assertFalse("Non-system pod must not mount cdap-se-vol-* host secrets",
        userSecretDiskMounts.contains("cdap-se-vol-0"));

    // 2. Worker pod (system namespace) with untrusted main runnable + trusted sidecar opting into
    //    withSecretDisk: untrusted main container gets neither secret volume; trusted sidecar gets
    //    both cdap-security and cdap-se-vol-0.
    TwillSpecification workerTwillSpec = TwillSpecification.Builder.with()
        .setName("WORKER")
        .withRunnable()
        .add(new MainRunnable(), createResourceSpecification())
        .withLocalFiles().add("cConf.xml", new URI("")).apply()
        .add(new SidecarRunnable(), createResourceSpecification())
        .withLocalFiles().add("cConf.xml", new URI("")).apply()
        .anyOrder()
        .build();
    KubeTwillPreparer workerPreparer = new KubeTwillPreparer(createMasterEnvironmentContext(),
        null, "default", podInfoWithSecrets, workerTwillSpec, createRunId("worker-1"),
        null, null, null, null);
    workerPreparer.withConfiguration(
        Collections.singletonMap(MasterOptionConstants.RUNTIME_NAMESPACE,
            KubeMasterEnvironment.SYSTEM_NAMESPACE));
    workerPreparer.dependentRunnableNames(MainRunnable.class.getSimpleName(),
        SidecarRunnable.class.getSimpleName());
    workerPreparer.withSecretDisk(MainRunnable.class.getSimpleName(),
        new SecretDisk("cdap-worker-secret", "/etc/cdap/worker-secret"));
    workerPreparer.withSecretDisk(SidecarRunnable.class.getSimpleName(),
        new SecretDisk(KubeMasterEnvironment.SECURITY_CONFIG_NAME, "/etc/cdap/security"));

    RuntimeSpecification sidecarSpec = new DefaultRuntimeSpecification(
        SidecarRunnable.class.getSimpleName(), null, createResourceSpecification(),
        Collections.emptyList());
    Map<String, RuntimeSpecification> workerSpecs = new LinkedHashMap<>();
    workerSpecs.put(MainRunnable.class.getSimpleName(), mainSpec);
    workerSpecs.put(SidecarRunnable.class.getSimpleName(), sidecarSpec);

    V1PodSpec workerPodSpec = workerPreparer.createPodSpec(
        new LocalLocationFactory().create("yes"), workerSpecs);
    Map<String, Set<String>> mountsByContainer = new HashMap<>();
    for (V1Container container : workerPodSpec.getContainers()) {
      mountsByContainer.put(container.getName(), container.getVolumeMounts().stream()
          .map(V1VolumeMount::getName).collect(Collectors.toSet()));
    }
    Set<String> workerMainMounts = mountsByContainer.get(
        KubeTwillPreparer.cleanse(MainRunnable.class.getSimpleName(), 254));
    Set<String> workerSidecarMounts = mountsByContainer.get(
        KubeTwillPreparer.cleanse(SidecarRunnable.class.getSimpleName(), 254));
    Assert.assertTrue("Worker container with worker secret disk receives only its own secret",
        workerMainMounts.contains("cdap-worker-secret"));
    Assert.assertFalse("Untrusted worker container must not mount cdap-security",
        workerMainMounts.contains(KubeMasterEnvironment.SECURITY_CONFIG_NAME));
    Assert.assertFalse("Untrusted worker container must not mount cdap-se-vol-*",
        workerMainMounts.contains("cdap-se-vol-0"));
    Assert.assertFalse("Untrusted worker container must not mount projected host secrets",
        workerMainMounts.contains("projected-secret"));
    Assert.assertTrue("Trusted sidecar must mount cdap-security",
        workerSidecarMounts.contains(KubeMasterEnvironment.SECURITY_CONFIG_NAME));
    Assert.assertTrue("Trusted sidecar must mount cdap-se-vol-*",
        workerSidecarMounts.contains("cdap-se-vol-0"));
  }

  private static Map<String, String> getTwillConfigs() {
    HashMap<String, String> cConf = new HashMap<>();
    cConf.put(Configs.Keys.JAVA_RESERVED_MEMORY_MB, "1024");
    cConf.put(Configs.Keys.HEAP_RESERVED_MIN_RATIO, "0.5");
    return cConf;
  }

  private RunId createRunId(String id) {
    return () -> id;
  }

  public static class MainRunnable extends AbstractTwillRunnable {

    @Override
    public void run() {

    }
  }

  public static class SidecarRunnable extends AbstractTwillRunnable {

    @Override
    public void run() {

    }
  }

  public static class SidecarRunnable2 extends AbstractTwillRunnable {
    @Override
    public void run() {

    }
  }

  @Completable
  public static class CompletableJobRunnable extends AbstractTwillRunnable {
    @Override
    public void run() {

    }
  }

  @Test
  public void testStartCreatesJobDeploymentStatefulSetAndConfigMap() throws Exception {
    File confFile = temporaryFolder.newFile("cConf.xml");
    Files.write(confFile.toPath(), "<configuration/>".getBytes(StandardCharsets.UTF_8));
    List<String> requests = new CopyOnWriteArrayList<>();
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    try {
      server.createContext("/", exchange -> {
        String path = exchange.getRequestURI().getPath();
        requests.add(exchange.getRequestMethod() + " " + path);
        byte[] reqBytes = exchange.getRequestBody().readAllBytes();
        byte[] body;
        if (path.endsWith("/jobs")) {
          body = ("{\"apiVersion\":\"batch/v1\",\"kind\":\"Job\","
              + "\"metadata\":{\"name\":\"res-name\",\"uid\":\"uid-1\",\"namespace\":\"default\"}}")
              .getBytes(StandardCharsets.UTF_8);
        } else if (path.endsWith("/configmaps")) {
          body = "{}".getBytes(StandardCharsets.UTF_8);
        } else {
          body = reqBytes.length > 0 ? reqBytes : "{}".getBytes(StandardCharsets.UTF_8);
        }
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(200, body.length);
        try (OutputStream os = exchange.getResponseBody()) {
          os.write(body);
        }
      });
      server.start();

      ApiClient apiClient = new ApiClient()
          .setBasePath("http://127.0.0.1:" + server.getAddress().getPort());
      LocationFactory locFactory = new LocalLocationFactory(temporaryFolder.newFolder("locs"));
      KubeTwillControllerFactory ctrlFactory = (t, m, timeout, unit) -> mock(KubeTwillController.class);

      // 1. Job + ConfigMap
      TwillSpecification jobSpec = TwillSpecification.Builder.with()
          .setName("jobapp")
          .withRunnable()
          .add(new CompletableJobRunnable(), createResourceSpecification())
          .withLocalFiles().add("cConf.xml", confFile.toURI()).apply()
          .anyOrder().build();
      Location jobLoc = locFactory.create("job");
      jobLoc.mkdirs();
      KubeTwillPreparer jobPreparer = new KubeTwillPreparer(
          createMasterEnvironmentContext(), apiClient, "default", createPodInfo(), jobSpec,
          createRunId("run-1"), jobLoc, "cdap-", Collections.emptyMap(), ctrlFactory);
      jobPreparer.withConfiguration(
          Collections.singletonMap(MasterOptionConstants.RUNTIME_NAMESPACE, "system"));
      jobPreparer.setShouldLocalizeConfigurationAsConfigmap(true);
      jobPreparer.start();

      // 2. Deployment
      TwillSpecification depSpec = TwillSpecification.Builder.with()
          .setName("depapp")
          .withRunnable()
          .add(new MainRunnable(), createResourceSpecification())
          .noLocalFiles()
          .anyOrder().build();
      Location depLoc = locFactory.create("dep");
      depLoc.mkdirs();
      KubeTwillPreparer depPreparer = new KubeTwillPreparer(
          createMasterEnvironmentContext(), apiClient, "default", createPodInfo(), depSpec,
          createRunId("run-2"), depLoc, "cdap-", Collections.emptyMap(), ctrlFactory);
      depPreparer.start();

      // 3. StatefulSet with StatefulDisk (exercises V1VolumeResourceRequirements)
      Location stsLoc = locFactory.create("sts");
      stsLoc.mkdirs();
      KubeTwillPreparer stsPreparer = new KubeTwillPreparer(
          createMasterEnvironmentContext(), apiClient, "default", createPodInfo(), depSpec,
          createRunId("run-3"), stsLoc, "cdap-", Collections.emptyMap(), ctrlFactory);
      stsPreparer.withStatefulRunnable(MainRunnable.class.getSimpleName(), false,
          new StatefulDisk("disk1", 10, "/data"));
      stsPreparer.start();

      Assert.assertTrue(requests.contains("POST /apis/batch/v1/namespaces/default/jobs"));
      Assert.assertTrue(requests.contains("POST /api/v1/namespaces/default/configmaps"));
      Assert.assertTrue(requests.contains("POST /apis/apps/v1/namespaces/default/deployments"));
      Assert.assertTrue(requests.contains("POST /apis/apps/v1/namespaces/default/statefulsets"));
    } finally {
      server.stop(0);
    }
  }
}
