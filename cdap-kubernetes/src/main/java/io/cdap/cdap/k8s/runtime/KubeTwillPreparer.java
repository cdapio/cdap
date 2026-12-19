/*
 * Copyright © 2019-2021 Cask Data, Inc.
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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.hash.Hashing;
import com.google.common.io.Resources;
import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.google.gson.reflect.TypeToken;
import io.cdap.cdap.k8s.util.ProbeFactory;
import io.cdap.cdap.k8s.util.ProbeFactory.ProbeName;
import io.cdap.cdap.k8s.util.WorkloadIdentityUtil;
import io.cdap.cdap.master.environment.k8s.KubeMasterEnvironment;
import io.cdap.cdap.master.environment.k8s.PodInfo;
import io.cdap.cdap.master.spi.MasterOptionConstants;
import io.cdap.cdap.master.spi.environment.MasterEnvironmentContext;
import io.cdap.cdap.master.spi.environment.MasterEnvironmentRunnable;
import io.cdap.cdap.master.spi.twill.Completable;
import io.cdap.cdap.master.spi.twill.DependentTwillPreparer;
import io.cdap.cdap.master.spi.twill.ExtendedTwillPreparer;
import io.cdap.cdap.master.spi.twill.SecretDisk;
import io.cdap.cdap.master.spi.twill.SecureTwillPreparer;
import io.cdap.cdap.master.spi.twill.SecurityContext;
import io.cdap.cdap.master.spi.twill.StatefulDisk;
import io.cdap.cdap.master.spi.twill.StatefulTwillPreparer;
import io.kubernetes.client.common.KubernetesObject;
import io.kubernetes.client.custom.Quantity;
import io.kubernetes.client.openapi.ApiClient;
import io.kubernetes.client.openapi.ApiException;
import io.kubernetes.client.openapi.apis.AppsV1Api;
import io.kubernetes.client.openapi.apis.BatchV1Api;
import io.kubernetes.client.openapi.apis.CoreV1Api;
import io.kubernetes.client.openapi.models.V1ConfigMapBuilder;
import io.kubernetes.client.openapi.models.V1ConfigMapVolumeSourceBuilder;
import io.kubernetes.client.openapi.models.V1Container;
import io.kubernetes.client.openapi.models.V1ContainerBuilder;
import io.kubernetes.client.openapi.models.V1Deployment;
import io.kubernetes.client.openapi.models.V1DeploymentBuilder;
import io.kubernetes.client.openapi.models.V1DeploymentStrategy;
import io.kubernetes.client.openapi.models.V1DownwardAPIVolumeFile;
import io.kubernetes.client.openapi.models.V1DownwardAPIVolumeSource;
import io.kubernetes.client.openapi.models.V1EmptyDirVolumeSource;
import io.kubernetes.client.openapi.models.V1EnvVar;
import io.kubernetes.client.openapi.models.V1Job;
import io.kubernetes.client.openapi.models.V1JobBuilder;
import io.kubernetes.client.openapi.models.V1LabelSelector;
import io.kubernetes.client.openapi.models.V1ObjectFieldSelector;
import io.kubernetes.client.openapi.models.V1ObjectMeta;
import io.kubernetes.client.openapi.models.V1ObjectMetaBuilder;
import io.kubernetes.client.openapi.models.V1OwnerReference;
import io.kubernetes.client.openapi.models.V1OwnerReferenceBuilder;
import io.kubernetes.client.openapi.models.V1PersistentVolumeClaim;
import io.kubernetes.client.openapi.models.V1PersistentVolumeClaimBuilder;
import io.kubernetes.client.openapi.models.V1PodSpec;
import io.kubernetes.client.openapi.models.V1PodSpecBuilder;
import io.kubernetes.client.openapi.models.V1Probe;
import io.kubernetes.client.openapi.models.V1ResourceRequirements;
import io.kubernetes.client.openapi.models.V1ResourceRequirementsBuilder;
import io.kubernetes.client.openapi.models.V1CapabilitiesBuilder;
import io.kubernetes.client.openapi.models.V1SeccompProfileBuilder;
import io.kubernetes.client.openapi.models.V1SecurityContext;
import io.kubernetes.client.openapi.models.V1SecurityContextBuilder;
import io.kubernetes.client.openapi.models.V1StatefulSet;
import io.kubernetes.client.openapi.models.V1StatefulSetBuilder;
import io.kubernetes.client.openapi.models.V1Volume;
import io.kubernetes.client.openapi.models.V1VolumeMount;
import io.kubernetes.client.openapi.models.V1VolumeMountBuilder;
import io.kubernetes.client.openapi.models.V1VolumeResourceRequirements;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.Writer;
import java.lang.annotation.Annotation;
import java.lang.reflect.Type;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.twill.api.ClassAcceptor;
import org.apache.twill.api.Configs;
import org.apache.twill.api.LocalFile;
import org.apache.twill.api.ResourceSpecification;
import org.apache.twill.api.RunId;
import org.apache.twill.api.RuntimeSpecification;
import org.apache.twill.api.SecureStore;
import org.apache.twill.api.TwillController;
import org.apache.twill.api.TwillPreparer;
import org.apache.twill.api.TwillRunnable;
import org.apache.twill.api.TwillRunnableSpecification;
import org.apache.twill.api.TwillSpecification;
import org.apache.twill.api.logging.LogEntry;
import org.apache.twill.api.logging.LogHandler;
import org.apache.twill.filesystem.Location;
import org.apache.twill.internal.Constants;
import org.apache.twill.internal.DefaultLocalFile;
import org.apache.twill.internal.DefaultRuntimeSpecification;
import org.apache.twill.internal.DefaultTwillSpecification;
import org.apache.twill.internal.LogOnlyEventHandler;
import org.apache.twill.internal.TwillRuntimeSpecification;
import org.apache.twill.internal.json.TwillRuntimeSpecificationAdapter;
import org.apache.twill.internal.utils.Paths;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Kubernetes version of a TwillRunner.
 *
 * <p>Runs a program in Kubernetes by creating a config-map of the app spec and program options
 * resources that are expected to be found in the local files of the RuntimeSpecification for the
 * TwillRunnable. A deployment is created that mounts the created config-map.
 *
 * <p>Most of these operations are no-ops as many of these methods and pretty closely coupled to the
 * Hadoop implementation and have no analogy in Kubernetes.
 *
 * <p>If {@link TwillSpecification} contains multiple {@link TwillRunnable}, the first runnable will be
 * treated as the main container, and the rest will be treated as sidecar containers.
 * TODO (CDAP-18058): This assumption needs to be changed by using {@link TwillSpecification.PlacementPolicy}.
 */
class KubeTwillPreparer implements DependentTwillPreparer, StatefulTwillPreparer,
    SecureTwillPreparer, ExtendedTwillPreparer {

  private static final Logger LOG = LoggerFactory.getLogger(KubeTwillPreparer.class);

  @VisibleForTesting
  static final String CPU_MULTIPLIER = "master.environment.k8s.container.cpu.multiplier";
  @VisibleForTesting
  static final String MEMORY_MULTIPLIER = "master.environment.k8s.container.memory.multiplier";
  private static final String DEFAULT_MULTIPLIER = "1.0";
  private static final String JAVA_OPTS_KEY = "OPTS";
  private static final String JAVA_OPTS_DELIM = " ";
  private static final String FILE_LOCALIZER_JVM_OPTS = "master.environment.k8s.file.localizer.container.jvm.opts";
  private static final String FILE_LOCALIZER_DEFAULT_JVM_OPTS = "-XX:+UseG1GC -XX:+ExitOnOutOfMemoryError";

  @VisibleForTesting
  static final String PROGRAM_CPU_MULTIPLIER = "program.k8s.container.cpu.multiplier";
  private static final String DEFAULT_PROGRAM_CPU_MULTIPLIER = "0.5";
  @VisibleForTesting
  static final String PROGRAM_MEMORY_MULTIPLIER = "program.k8s.container.memory.multiplier";
  private static final String DEFAULT_PROGRAM_MEMORY_MULTIPLIER = "0.5";
  // Configmap that stores localized config files
  private static final String CONFIGMAP_MOUNTPATH = "/config";
  public static final String CONFIGMAP_NAME_PREFIX = "cdap-config-";
  public static final String GCE_METADATA_HOST_ENV_VAR = "GCE_METADATA_HOST";
  // Deployment strategy types accepted for KubeMasterEnvironment.K8S_DEPLOYMENT_STRATEGY
  private static final String DEPLOYMENT_STRATEGY_RECREATE = "Recreate";
  private static final String DEPLOYMENT_STRATEGY_ROLLING_UPDATE = "RollingUpdate";

  private final MasterEnvironmentContext masterEnvContext;
  private final ApiClient apiClient;
  private final BatchV1Api batchV1Api;
  private final CoreV1Api coreV1Api;
  private final String kubeNamespace;
  private final PodInfo podInfo;
  private final List<String> arguments;
  private final Map<String, List<String>> runnableArgs;
  private final Map<String, StatefulRunnable> statefulRunnables;
  private final List<URI> resources;
  private final Set<String> runnables;
  private final Map<String, Map<String, String>> environments;
  private final RunId twillRunId;
  private final Location appLocation;
  private final KubeTwillControllerFactory controllerFactory;
  private final TwillSpecification twillSpec;
  private final String resourcePrefix;
  private final Map<String, String> extraLabels;
  private final Map<String, SecretDiskRunnable> secretDiskRunnables;
  private final Set<String> withNamespaceWorkloadIdentityRunnables;
  private final Map<String, V1SecurityContext> containerSecurityContexts;
  private final Map<String, Set<String>> readonlyDisks;
  private final Map<String, Map<String, String>> runnableConfigs;
  private final Map<String, StringBuilder> runnableJvmOptions;
  private final Map<String, Map<ProbeName, V1Probe>> containerProbes;
  private final String cdapInstallNamespace;
  private final boolean workloadIdentityEnabled;
  private final long workloadIdentityKsaTtl;
  private final String workloadIdentityPool;

  private String schedulerQueue;
  private String mainRunnableName;
  private Set<String> dependentRunnableNames;
  private String serviceAccountName;
  private String programRuntimeNamespace;
  private String workloadIdentityServiceAccount;
  private boolean runtimeCleanupDisabled;
  private String cdapRuntimeNamespace;
  private StringBuilder globalJvmOptions;
  private final V1EmptyDirVolumeSource workDirVolumeSource;
  private boolean shouldLocalizeConfigurationAsConfigmap;
  private String deploymentStrategy;

  KubeTwillPreparer(MasterEnvironmentContext masterEnvContext, ApiClient apiClient,
      String kubeNamespace,
      PodInfo podInfo, TwillSpecification spec, RunId twillRunId, Location appLocation,
      String resourcePrefix, Map<String, String> extraLabels,
      KubeTwillControllerFactory controllerFactory) {
    this.masterEnvContext = masterEnvContext;
    this.apiClient = apiClient;
    this.batchV1Api = new BatchV1Api(apiClient);
    this.coreV1Api = new CoreV1Api(apiClient);
    this.kubeNamespace = kubeNamespace;
    this.programRuntimeNamespace = kubeNamespace;
    this.podInfo = podInfo;
    this.runnables = spec.getRunnables().keySet();
    this.arguments = new ArrayList<>();
    this.runnableArgs = runnables.stream()
        .collect(Collectors.toMap(r -> r, r -> new ArrayList<>()));
    this.statefulRunnables = new HashMap<>();
    this.resources = new ArrayList<>();
    this.controllerFactory = controllerFactory;
    this.environments = runnables.stream().collect(Collectors.toMap(r -> r, r -> new HashMap<>()));
    this.twillRunId = twillRunId;
    this.appLocation = appLocation;
    this.twillSpec = spec;
    this.resourcePrefix = resourcePrefix;
    this.extraLabels = extraLabels == null ? Collections.emptyMap() :
        extraLabels.entrySet().stream()
            .collect(Collectors.toMap(Map.Entry::getKey, e -> asLabel(e.getValue())));
    this.dependentRunnableNames = new HashSet<>();
    this.serviceAccountName = null;
    this.secretDiskRunnables = new HashMap<>();
    this.withNamespaceWorkloadIdentityRunnables = new HashSet<>();
    this.containerSecurityContexts = new HashMap<>();
    this.readonlyDisks = new HashMap<>();
    this.runnableConfigs = runnables.stream()
        .collect(Collectors.toMap(r -> r, r -> new HashMap<>()));
    // Convert inherited JVM options from pod info.
    List<V1EnvVar> inheritedEnvVars = podInfo.getContainerEnvironments();
    Optional<V1EnvVar> javaOptsEnvVar = inheritedEnvVars == null ? Optional.empty()
        : inheritedEnvVars.stream().filter(i -> JAVA_OPTS_KEY.equals(i.getName())).findFirst();
    this.runnableJvmOptions = runnables.stream().collect(Collectors.toMap(r -> r, r -> {
      StringBuilder builder = new StringBuilder();
      if (javaOptsEnvVar.isPresent()) {
        builder.append(javaOptsEnvVar.get().getValue());
      }
      return builder;
    }));
    this.workloadIdentityServiceAccount = null;
    Map<String, String> cConf = masterEnvContext.getConfigurations();
    this.cdapInstallNamespace = cConf.getOrDefault(KubeMasterEnvironment.NAMESPACE_KEY,
        KubeMasterEnvironment.DEFAULT_NAMESPACE);
    this.workloadIdentityEnabled = Boolean.parseBoolean(
        cConf.get(KubeMasterEnvironment.WORKLOAD_IDENTITY_ENABLED));
    String confTtlStr = cConf.get(
        KubeMasterEnvironment.WORKLOAD_IDENTITY_SERVICE_ACCOUNT_TOKEN_TTL_SECONDS);
    this.workloadIdentityKsaTtl = WorkloadIdentityUtil.convertWorkloadIdentityTTLFromString(
        confTtlStr);
    this.workloadIdentityPool = cConf.get(KubeMasterEnvironment.WORKLOAD_IDENTITY_POOL);
    this.cdapRuntimeNamespace = null;
    this.globalJvmOptions = new StringBuilder();
    this.workDirVolumeSource = new V1EmptyDirVolumeSource();
    this.containerProbes = new HashMap<>();
  }

  @Override
  public ExtendedTwillPreparer setWorkdirSizeLimit(int sizeLimitInMiB) {
    workDirVolumeSource.setSizeLimit(new Quantity(String.format("%dMi", sizeLimitInMiB)));
    return this;
  }

  @Override
  public ExtendedTwillPreparer setShouldLocalizeConfigurationAsConfigmap(
      boolean shouldLocalizeConfigurationAsConfigmap) {
    this.shouldLocalizeConfigurationAsConfigmap = shouldLocalizeConfigurationAsConfigmap;
    return this;
  }

  @Override
  public ExtendedTwillPreparer addProbes(String runnableName, Map<String, String> probeConf) {
    containerProbes.putIfAbsent(runnableName, new HashMap<>());
    Map<String, String> k8sProbeConf = filterAndRemoveKeyPrefix(probeConf, ProbeFactory.PROBE_ENV);
    Arrays.stream(k8sProbeConf.get(ProbeFactory.PROBE_NAME_CSV).split(","))
        .map(String::trim)
        .forEach(probeName -> containerProbes.get(runnableName).put(
            ProbeName.valueOf(probeName.toUpperCase()),
            ProbeFactory.createV1Probe(
                filterAndRemoveKeyPrefix(k8sProbeConf, String.format("%s.", probeName)))));
    return this;
  }

  @Override
  public StatefulTwillPreparer withReadonlyDisk(String runnableName, String diskName) {
    readonlyDisks.putIfAbsent(runnableName, new HashSet<>());
    readonlyDisks.get(runnableName).add(diskName);
    return this;
  }

  /**
   * A call overwrites the values provided in the previous call.
   */
  @Override
  public DependentTwillPreparer dependentRunnableNames(String mainRunnableName,
      String... dependentRunnableName) {
    if (mainRunnableName == null || dependentRunnableName == null
        || dependentRunnableName.length == 0) {
      throw new IllegalArgumentException(
          "Main or dependent runnable names cannot be null or empty");
    }

    Set<String> allRunnables = new HashSet<>(Arrays.asList(dependentRunnableName));
    if (allRunnables.contains(mainRunnableName)) {
      throw new IllegalArgumentException("Main runnable cannot depend on itself");
    }
    allRunnables.add(mainRunnableName);

    Set<String> missing = twillSpec.getRunnables().keySet().stream()
        .filter(s -> !allRunnables.contains(s))
        .collect(Collectors.toSet());

    if (!missing.isEmpty()) {
      throw new IllegalArgumentException(String.format("Specify dependency for runnables %s",
          missing));
    }

    missing = allRunnables.stream()
        .filter(s -> !twillSpec.getRunnables().containsKey(s))
        .collect(Collectors.toSet());
    if (!missing.isEmpty()) {
      throw new IllegalArgumentException(String.format("Missing runnables %s in Twill application",
          missing));
    }

    this.mainRunnableName = mainRunnableName;
    this.dependentRunnableNames = new HashSet<>(Arrays.asList(dependentRunnableName));

    return this;
  }

  /**
   * Currently, KubeTwillPreparer only supports one StatefulRunnables for a Twill application.
   * Therefore, the provided {@link StatefulDisk} applies to all the containers that correspond to
   * Twill runnables.
   */
  @Override
  public KubeTwillPreparer withStatefulRunnable(String runnableName, boolean orderedStart,
      StatefulDisk... disks) {
    if (!twillSpec.getRunnables().containsKey(runnableName)) {
      throw new IllegalArgumentException("Runnable " + runnableName + " not found");
    }

    if (Arrays.stream(disks).map(StatefulDisk::getName).collect(Collectors.toSet()).size()
        != disks.length) {
      throw new IllegalArgumentException("Each stateful disk must have unique name");
    }
    if (Arrays.stream(disks).map(StatefulDisk::getMountPath).collect(Collectors.toSet()).size()
        != disks.length) {
      throw new IllegalArgumentException("Each stateful disk must have unique mount path");
    }

    if (statefulRunnables.entrySet().size() > 1 && !statefulRunnables.containsKey(runnableName)) {
      throw new IllegalArgumentException(
          "Multiple statefulRunnables for a Twill application is not supported");
    }

    statefulRunnables.put(runnableName, new StatefulRunnable(orderedStart, Arrays.asList(disks)));
    return this;
  }

  @Override
  public SecureTwillPreparer withSecretDisk(String runnableName, SecretDisk... secretDisks) {
    secretDiskRunnables.put(runnableName, new SecretDiskRunnable(Arrays.asList(secretDisks)));
    return this;
  }

  @Override
  public SecureTwillPreparer withNamespacedWorkloadIdentity(String runnableName) {
    withNamespaceWorkloadIdentityRunnables.add(runnableName);
    return this;
  }

  @Override
  public SecureTwillPreparer withSecurityContext(String runnableName,
      SecurityContext securityContext) {
    if (securityContext.getIdentity() != null) {
      setIdentity(runnableName, securityContext.getIdentity());
    }

    if (securityContext.getUserId() != null || securityContext.getGroupId() != null) {
      V1SecurityContextBuilder builder = new V1SecurityContextBuilder();
      if (securityContext.getUserId() != null) {
        builder.withRunAsUser(securityContext.getUserId());
      }
      if (securityContext.getGroupId() != null) {
        builder.withRunAsGroup(securityContext.getGroupId());
      }
      containerSecurityContexts.put(runnableName, builder.build());
    }
    return this;
  }

  /**
   * Use {@link KubeMasterEnvironment#NAMESPACE_PROPERTY} if given as the namespace the program runs
   * on.
   */
  @Override
  public TwillPreparer withConfiguration(Map<String, String> config) {
    if (config.containsKey(KubeMasterEnvironment.NAMESPACE_PROPERTY)) {
      programRuntimeNamespace = config.get(KubeMasterEnvironment.NAMESPACE_PROPERTY);
    }
    if (config.containsKey(
        KubeTwillRunnerService.WORKLOAD_IDENTITY_GCP_SERVICE_ACCOUNT_EMAIL_PROPERTY)) {
      workloadIdentityServiceAccount = config
          .get(KubeTwillRunnerService.WORKLOAD_IDENTITY_GCP_SERVICE_ACCOUNT_EMAIL_PROPERTY);
    }
    if (config.containsKey(KubeTwillRunnerService.RUNTIME_CLEANUP_DISABLED)) {
      runtimeCleanupDisabled = Boolean.parseBoolean(
          config.get(KubeTwillRunnerService.RUNTIME_CLEANUP_DISABLED));
    }
    if (config.containsKey(MasterOptionConstants.RUNTIME_NAMESPACE)) {
      cdapRuntimeNamespace = config.get(MasterOptionConstants.RUNTIME_NAMESPACE);
    }
    deploymentStrategy = parseDeploymentStrategy(config);
    for (String runnableName : runnables) {
      withEnv(runnableName, config);
    }
    return this;
  }

  @Override
  public TwillPreparer withConfiguration(String runnableName, Map<String, String> config) {
    Map<String, String> configMap = runnableConfigs.get(runnableName);
    if (configMap == null) {
      throw new IllegalArgumentException("Runnable " + runnableName + " not found");
    }

    if (config != null) {
      configMap.putAll(config);
    }
    return this;
  }

  /**
   * Returns the Deployment strategy type from {@link KubeMasterEnvironment#K8S_DEPLOYMENT_STRATEGY}
   * in the given configuration, or the current one if the configuration doesn't set it. A
   * {@code null} result leaves the Kubernetes default, RollingUpdate.
   */
  @Nullable
  private String parseDeploymentStrategy(Map<String, String> config) {
    String value = config.get(KubeMasterEnvironment.K8S_DEPLOYMENT_STRATEGY);
    if (value == null) {
      return deploymentStrategy;
    }
    if (DEPLOYMENT_STRATEGY_RECREATE.equals(value)
        || DEPLOYMENT_STRATEGY_ROLLING_UPDATE.equals(value)) {
      return value;
    }
    throw new IllegalArgumentException(String.format(
        "Invalid value '%s' for %s. It must be either %s or %s.", value,
        KubeMasterEnvironment.K8S_DEPLOYMENT_STRATEGY, DEPLOYMENT_STRATEGY_RECREATE,
        DEPLOYMENT_STRATEGY_ROLLING_UPDATE));
  }

  @Override
  public TwillPreparer addLogHandler(LogHandler handler) {
    // no-op
    return this;
  }

  @Override
  public TwillPreparer setUser(String user) {
    // no-op
    return this;
  }

  @Override
  public TwillPreparer setSchedulerQueue(String schedulerQueue) {
    this.schedulerQueue = schedulerQueue;
    return this;
  }

  @Override
  public TwillPreparer setJVMOptions(String options) {
    validateJvmOptions(options);
    globalJvmOptions = new StringBuilder(options);
    return this;
  }

  @Override
  public TwillPreparer setJVMOptions(String runnableName, String options) {
    validateJvmOptions(options);
    runnableJvmOptions.put(runnableName, new StringBuilder(options));
    return this;
  }

  @Override
  public TwillPreparer addJVMOptions(String options) {
    validateJvmOptions(options);
    globalJvmOptions.append(JAVA_OPTS_DELIM).append(options);
    return this;
  }

  private static void validateJvmOptions(String options) {
    if (options == null) {
      throw new IllegalArgumentException("JVM options cannot be null.");
    }
    for (int i = 0; i < options.length(); i++) {
      char c = options.charAt(i);
      if ((c < 0x20 && c != '\t') || c == 0x7F) {
        throw new IllegalArgumentException(
            "JVM options must not contain control characters such as newlines or NUL bytes.");
      }
    }
  }

  @Override
  public TwillPreparer enableDebugging(String... runnables) {
    return enableDebugging(false, runnables);
  }

  @Override
  public TwillPreparer enableDebugging(boolean doSuspend, String... runnables) {
    return this;
  }

  @Override
  public TwillPreparer withApplicationArguments(String... args) {
    return withApplicationArguments(Arrays.asList(args));
  }

  @Override
  public TwillPreparer withApplicationArguments(Iterable<String> args) {
    args.forEach(arguments::add);
    return this;
  }

  @Override
  public TwillPreparer withArguments(String runnableName, String... args) {
    return withArguments(runnableName, Arrays.asList(args));
  }

  @Override
  public TwillPreparer withArguments(String runnableName, Iterable<String> args) {
    List<String> runnableArgs = this.runnableArgs.get(runnableName);
    if (runnableArgs == null) {
      throw new IllegalArgumentException("Runnable " + runnableName + " not found");
    }
    args.forEach(runnableArgs::add);
    return this;
  }

  @Override
  public TwillPreparer withDependencies(Class<?>... classes) {
    return withDependencies(Arrays.asList(classes));
  }

  @Override
  public TwillPreparer withDependencies(Iterable<Class<?>> classes) {
    // no-op
    return this;
  }

  @Override
  public TwillPreparer withResources(URI... resources) {
    return withResources(Arrays.asList(resources));
  }

  @Override
  public TwillPreparer withResources(Iterable<URI> resources) {
    for (URI resource : resources) {
      this.resources.add(resource);
    }
    return this;
  }

  @Override
  public TwillPreparer withClassPaths(String... classPaths) {
    return withClassPaths(Arrays.asList(classPaths));
  }

  @Override
  public TwillPreparer withClassPaths(Iterable<String> classPaths) {
    return this;
  }

  @Override
  public TwillPreparer withEnv(Map<String, String> env) {
    for (String runnableName : runnables) {
      withEnv(runnableName, env);
    }
    return this;
  }

  @Override
  public TwillPreparer withEnv(String runnableName, Map<String, String> env) {
    Map<String, String> runnableEnv = environments.get(runnableName);
    if (runnableEnv == null) {
      throw new IllegalArgumentException("Runnable " + runnableName + " not found");
    }
    runnableEnv.putAll(env);
    return this;
  }

  @Override
  public TwillPreparer withApplicationClassPaths(String... classPaths) {
    return this;
  }

  @Override
  public TwillPreparer withApplicationClassPaths(Iterable<String> classPaths) {
    return this;
  }

  @Override
  public TwillPreparer withBundlerClassAcceptor(ClassAcceptor classAcceptor) {
    return this;
  }

  @Override
  public TwillPreparer withMaxRetries(String runnableName, int maxRetries) {
    return this;
  }

  @Override
  public TwillPreparer addSecureStore(SecureStore secureStore) {
    return this;
  }

  @Override
  public TwillPreparer setLogLevel(LogEntry.Level logLevel) {
    return setLogLevels(Collections.singletonMap(Logger.ROOT_LOGGER_NAME, logLevel));
  }

  @Override
  public TwillPreparer setLogLevels(Map<String, LogEntry.Level> logLevels) {
    return this;
  }

  @Override
  public TwillPreparer setLogLevels(String runnableName,
      Map<String, LogEntry.Level> logLevelsForRunnable) {
    return this;
  }

  @Override
  public TwillPreparer setClassLoader(String classLoaderClassName) {
    return this;
  }

  @Override
  public TwillController start() {
    return start(60, TimeUnit.SECONDS);
  }

  private void validateSpecification() {
    if (this.twillSpec.getRunnables().isEmpty()) {
      throw new RuntimeException("No Twill runnables has been specified");
    }

    if (this.mainRunnableName == null && this.twillSpec.getRunnables().size() > 1) {
      throw new RuntimeException("Dependency among Twill runnables has not been specified");
    }
  }

  @Override
  public TwillController start(long timeout, TimeUnit timeoutUnit) {
    validateSpecification();
    try {
      Path runtimeConfigDir = Files.createTempDirectory(Constants.Files.RUNTIME_CONFIG_JAR);
      Location runtimeConfigLocation;
      try {
        saveSpecification(twillSpec, runtimeConfigDir.resolve(Constants.Files.TWILL_SPEC));
        saveArguments(arguments, runnableArgs, runtimeConfigDir.resolve(Constants.Files.ARGUMENTS));
        runtimeConfigLocation = createRuntimeConfigJar(runtimeConfigDir);
      } finally {
        Paths.deleteRecursively(runtimeConfigDir);
      }

      RuntimeSpecification mainRuntimeSpec = getMainRuntimeSpecification(twillSpec.getRunnables());
      StatefulRunnable statefulRunnable = statefulRunnables.get(mainRuntimeSpec.getName());
      Type resourceType = statefulRunnable == null ? V1Deployment.class : V1StatefulSet.class;

      // Check if ContainerRuntime annotation is present on the twill runnable. If its present, that twill runnable
      // would be submitted as kubernetes job
      ClassLoader contextClassLoader = Optional.ofNullable(
              Thread.currentThread().getContextClassLoader())
          .orElse(getClass().getClassLoader());
      for (Annotation annotation : contextClassLoader
          .loadClass(mainRuntimeSpec.getRunnableSpecification().getClassName()).getAnnotations()) {
        if (annotation.annotationType().equals(Completable.class)) {
          resourceType = V1Job.class;
        }
      }

      V1ObjectMeta metadata = createResourceMetadata(resourceType, mainRuntimeSpec.getName(),
          timeoutUnit.toMillis(timeout), runtimeCleanupDisabled);
      KubernetesObject obj;
      if (V1Job.class.equals(resourceType)) {
        obj = createJob(metadata, twillSpec.getRunnables(), runtimeConfigLocation);
      } else if (V1Deployment.class.equals(resourceType)) {
        obj = createDeployment(metadata, twillSpec.getRunnables(), runtimeConfigLocation);
      } else {
        obj = createStatefulSet(metadata, twillSpec.getRunnables(), runtimeConfigLocation,
            statefulRunnable);
      }

      if (shouldLocalizeConfigAsConfigmap(cdapRuntimeNamespace) && obj != null) {
        // We only create a per-run configmap new user programs didn't already exist
        createConfigMap(obj);
      }

      metadata = obj != null ? obj.getMetadata() : metadata;
      return controllerFactory.create(resourceType, metadata, timeout, timeoutUnit);
    } catch (Exception e) {
      try {
        appLocation.delete(true);
      } catch (IOException ex) {
        e.addSuppressed(ex);
      }
      String errorMsg = "Unable to create Kubernetes resource while attempting to start program.";
      if (e instanceof ApiException) {
        ApiException ex = (ApiException) e;
        errorMsg += String.format("Error code: %d, body: %s", ex.getCode(), ex.getResponseBody());
      }
      throw new RuntimeException(errorMsg, e);
    }
  }

  private void setIdentity(String runnableName, String identity) {
    if (!twillSpec.getRunnables().containsKey(runnableName)) {
      throw new IllegalArgumentException("Runnable " + runnableName + " not found");
    }
    // In Kubernetes, the identity represents the service account used to run the pod.
    // The service account cannot be set at a container level, so we simply set it for all containers and throw an
    // exception if there are multiple calls to withIdentity with different names.
    if (serviceAccountName != null && !serviceAccountName.equals(identity)) {
      throw new IllegalArgumentException(
          "KubeTwillPreparer does not support setting per-container service accounts.");
    }
    serviceAccountName = identity;
  }

  /**
   * Creates a {@link V1ObjectMeta} for the given resource type.
   */
  @VisibleForTesting
  V1ObjectMeta createResourceMetadata(Type resourceType, String runnableName,
      long startTimeoutMillis,
      boolean runtimeCleanupDisabled) {
    String resourceName = getResourceName(twillSpec.getName(), twillRunId,
        getMaxLength(resourceType));

    // labels have more strict requirements around valid character sets,
    // so use annotations to store the app name.
    V1ObjectMetaBuilder objectMetaBuilder = new V1ObjectMetaBuilder()
        .withName(resourceName)
        .withNamespace(programRuntimeNamespace)
        .addToLabels(extraLabels)
        .addToLabels(podInfo.getContainerLabelName(), runnableName)
        .addToLabels(KubeMasterEnvironment.NAMESPACE_PROPERTY, programRuntimeNamespace)
        .addToAnnotations(KubeTwillRunnerService.APP_LABEL, twillSpec.getName())
        .addToAnnotations(KubeTwillRunnerService.START_TIMEOUT_ANNOTATION,
            Long.toString(startTimeoutMillis));
    if (runtimeCleanupDisabled) {
      objectMetaBuilder.addToAnnotations(KubeTwillRunnerService.RUNTIME_CLEANUP_DISABLED,
          Boolean.TRUE.toString());
    }

    // Only set owner reference if preparing an app in the system namespace.
    // For user program runs, we don't want owner references. Owner reference will mean that
    // a deletion of the system worker that launched the run (happens on app-fabric restart)
    // will cause the k8s job to also be deleted
    if (isSystemNamespace(cdapRuntimeNamespace) && kubeNamespace.equals(programRuntimeNamespace)) {
      objectMetaBuilder.withOwnerReferences(podInfo.getOwnerReferences());
    }
    return objectMetaBuilder.build();
  }

  /**
   * Returns maximum length of the resource name based on resource type.
   *
   * @param resourceType resource type
   */
  private int getMaxLength(Type resourceType) {
    // For StatefulSet, it generates a label for each pod, with format of [statefulset_name]-[10_chars_hash],
    // hence the allowed resource name has to be <= 52
    int maxLength = 52;
    if (resourceType.equals(V1Deployment.class)) {
      maxLength = 240;
    }
    if (resourceType.equals(V1Job.class)) {
      maxLength = 254;
    }
    return maxLength;
  }

  /**
   * Returns the name for the resource to be deployed in Kubernetes.
   */
  private String getResourceName(String appName, RunId runId, int maxLength) {
    String fullName = resourcePrefix + appName + "-" + runId;
    // Don't trim when cleansing the name
    fullName = cleanse(fullName, Integer.MAX_VALUE);

    if (fullName.length() <= maxLength) {
      return fullName;
    }

    // Generates a hash and takes the first 5 bytes of it. It should be unique enough in our use case.
    String hash = "-" + Hashing.sha256().hashString(fullName, StandardCharsets.UTF_8).toString()
        .substring(0, 10);
    return fullName.substring(0, maxLength - hash.length()) + hash;
  }

  /**
   * label values must be 63 characters or less and consist of alphanumeric, '.', '_', or '-'.
   */
  private String asLabel(String val) {
    return cleanse(val, 63);
  }

  /**
   * Kubernetes names must be lowercase alphanumeric, or '-'. Some are less restrictive, but those
   * characters should always be ok. They should also start and end with an alphanumeric.
   */
  @VisibleForTesting
  static String cleanse(String val, int maxLength) {
    // Replace characters that are not alphanumeric or '=' with '-'
    String cleansed = val.replaceAll("[^A-Za-z0-9\\-]", "-").toLowerCase();
    // Truncate to maxLength if needed
    cleansed = cleansed.length() > maxLength ? cleansed.substring(0, maxLength) : cleansed;
    // Remove leading and trailing '-'
    cleansed = StringUtils.stripEnd(cleansed, "-");
    return StringUtils.stripStart(cleansed, "-");
  }

  /**
   * Creates per-run configmap containing config files.
   */
  private void createConfigMap(KubernetesObject o) throws ApiException, IOException {
    String configMapName = CONFIGMAP_NAME_PREFIX + twillRunId.getId();
    V1OwnerReference ownerReference = new V1OwnerReferenceBuilder().withApiVersion(
            o.getApiVersion())
        .withUid(o.getMetadata().getUid()).withKind(o.getKind()).withName(o.getMetadata().getName())
        .build();
    V1ConfigMapBuilder builder = new V1ConfigMapBuilder()
        .withMetadata(new V1ObjectMeta().name(configMapName).labels(extraLabels)
            .addOwnerReferencesItem(ownerReference));
    String runnableName = getMainRuntimeSpecification(twillSpec.getRunnables()).getName();
    for (LocalFile localFile : twillSpec.getRunnables().get(runnableName).getLocalFiles()) {
      // Only add xml config files to the configmap. We skip over jars as they are too large store in a
      // configmap (max size = 1 MB. See https://kubernetes.io/docs/concepts/configuration/configmap).
      if (!localFile.getName().endsWith(".xml")) {
        continue;
      }
      builder.addToBinaryData(localFile.getName(),
          Files.readAllBytes(java.nio.file.Paths.get(localFile.getURI())));
    }
    coreV1Api.createNamespacedConfigMap(programRuntimeNamespace, builder.build()).execute();
  }

  /**
   * Deploys a {@link V1Job} to for runnable execution in Kubernetes.
   *
   * @return a {@link V1Job} if job was created, null if it already exists
   * @throws KubeAPIException if job creation failed
   */
  @Nullable
  private KubernetesObject createJob(V1ObjectMeta metadata,
      Map<String, RuntimeSpecification> runtimeSpecs,
      Location runtimeConfigLocation) throws KubeAPIException {
    int parallelism = getMainRuntimeSpecification(runtimeSpecs).getResourceSpecification()
        .getInstances();
    V1Job job = new V1JobBuilder()
        .withMetadata(metadata)
        .withNewSpec()
        .withManualSelector(true)
        .withSelector(new V1LabelSelector().matchLabels(metadata.getLabels()))
        .withParallelism(parallelism)
        .withCompletions(parallelism)
        .withBackoffLimit(0)
        .withNewTemplate()
        .withMetadata(metadata)
        .withSpec(createPodSpec(runtimeConfigLocation, runtimeSpecs, "Never",
            Collections.singletonList(KubeMasterEnvironment.DISABLE_POD_DELETION)))
        .endTemplate()
        .endSpec()
        .build();
    try {
      job = batchV1Api.createNamespacedJob(programRuntimeNamespace, job)
          .pretty("true")
          .execute();
      LOG.debug("Created Job {} in Kubernetes.", metadata.getName());
      return job;
    } catch (ApiException e) {
      if (e.getCode() == HttpURLConnection.HTTP_CONFLICT) {
        LOG.warn("The kubernetes job already exists : {}. Ignoring resubmission of the job.",
            e.getResponseBody());
        return null;
      } else {
        throw new KubeAPIException("Failed to create kubernetes job", e);
      }
    }
  }

  /**
   * Deploys a {@link V1Deployment} to for runnable execution in Kubernetes.
   *
   * @return a {@link V1Deployment} if deployment was created, null if it already exists
   * @throws KubeAPIException if deployment creation failed
   */
  @Nullable
  private KubernetesObject createDeployment(V1ObjectMeta metadata,
      Map<String, RuntimeSpecification> runtimeSpecs,
      Location runtimeConfigLocation) throws KubeAPIException {
    AppsV1Api appsApi = new AppsV1Api(apiClient);

    V1Deployment deployment = buildDeployment(metadata, runtimeSpecs, runtimeConfigLocation);

    try {
      deployment = appsApi.createNamespacedDeployment(programRuntimeNamespace, deployment)
          .pretty("true")
          .execute();
      LOG.info("Created Deployment {} in Kubernetes", metadata.getName());
      return deployment;
    } catch (ApiException e) {
      if (e.getCode() == HttpURLConnection.HTTP_CONFLICT) {
        LOG.warn(
            "The kubernetes deployment already exists : {}. Ignoring resubmission of the deployment.",
            e.getResponseBody());
        return null;
      } else {
        throw new KubeAPIException("Failed to create deployment", e);
      }
    }
  }

  /**
   * Deploys a {@link V1StatefulSet} to for runnable execution in Kubernetes.
   *
   * @return a {@link V1StatefulSet} if statefulset was created, null if it already exists
   * @throws KubeAPIException if statefulset creation failed
   */
  @Nullable
  private KubernetesObject createStatefulSet(V1ObjectMeta metadata,
      Map<String, RuntimeSpecification> runtimeSpecs,
      Location runtimeConfigLocation,
      StatefulRunnable statefulRunnable) throws KubeAPIException {
    AppsV1Api appsApi = new AppsV1Api(apiClient);

    V1StatefulSet statefulSet = buildStatefulSet(metadata, runtimeSpecs, runtimeConfigLocation,
        statefulRunnable);

    try {
      statefulSet = appsApi.createNamespacedStatefulSet(programRuntimeNamespace, statefulSet)
          .pretty("true")
          .execute();
      LOG.info("Created StatefulSet {} in Kubernetes", metadata.getName());
      return statefulSet;
    } catch (ApiException e) {
      if (e.getCode() == HttpURLConnection.HTTP_CONFLICT) {
        LOG.warn(
            "The kubernetes statefulset already exists : {}. Ignoring resubmission of the statefulset.",
            e.getResponseBody());
        return null;
      } else {
        throw new KubeAPIException("Failed to create kubernetes statefulset", e);
      }
    }
  }

  /**
   * Return a {@link V1Deployment} object for the {@link TwillRunnable} represented by the
   * given {@link RuntimeSpecification}.
   */
  @VisibleForTesting
  V1Deployment buildDeployment(V1ObjectMeta metadata,
      Map<String, RuntimeSpecification> runtimeSpecs, Location runtimeConfigLocation) {
    int replicas = getMainRuntimeSpecification(runtimeSpecs).getResourceSpecification()
        .getInstances();
    // Null keeps the Kubernetes default, RollingUpdate, which starts the new pod before it deletes
    // the old one, even at one replica. Recreate deletes the old pod first.
    V1DeploymentStrategy strategy =
        deploymentStrategy == null ? null : new V1DeploymentStrategy().type(deploymentStrategy);
    return new V1DeploymentBuilder()
        .withMetadata(metadata)
        .withNewSpec()
        .withSelector(new V1LabelSelector().matchLabels(metadata.getLabels()))
        .withReplicas(replicas)
        .withStrategy(strategy)
        .withNewTemplate()
        .withMetadata(metadata)
        .withSpec(createPodSpec(runtimeConfigLocation, runtimeSpecs))
        .endTemplate()
        .endSpec()
        .build();
  }

  /**
   * Returns a {@link V1StatefulSet} object for the {@link TwillRunnable} represented by the given
   * {@link RuntimeSpecification}.
   */
  private V1StatefulSet buildStatefulSet(V1ObjectMeta metadata,
      Map<String, RuntimeSpecification> runtimeSpecs,
      Location runtimeConfigLocation, StatefulRunnable statefulRunnable) {
    List<StatefulDisk> disks = statefulRunnable.getStatefulDisks();

    int replicas = getMainRuntimeSpecification(runtimeSpecs).getResourceSpecification()
        .getInstances();
    return new V1StatefulSetBuilder()
        .withMetadata(metadata)
        .withNewSpec()
        .withSelector(new V1LabelSelector().matchLabels(metadata.getLabels()))
        .withReplicas(replicas)
        .withPodManagementPolicy(statefulRunnable.isOrderedStart() ? "OrderedReady" : "Parallel")
        .addAllToVolumeClaimTemplates(
            disks.stream().map(this::createPvc).collect(Collectors.toList()))
        .withNewTemplate()
        .withMetadata(metadata)
        .withSpec(createPodSpec(runtimeConfigLocation, runtimeSpecs,
            disks.stream().map(this::createDiskMount).toArray(V1VolumeMount[]::new)))
        .endTemplate()
        .endSpec()
        .build();
  }

  /**
   * Calculates the max heap size for a given total RAM size based on configurations.
   */
  private int computeMaxHeapSize(V1ResourceRequirements resourceRequirements) {
    // Gets the memory from either the requests or the limits
    Quantity memory = Optional.ofNullable(resourceRequirements.getRequests())
        .map(m -> m.get("memory"))
        .orElse(Optional.ofNullable(resourceRequirements.getLimits()).map(m -> m.get("memory"))
            .orElse(null));

    if (memory == null) {
      throw new IllegalArgumentException("No memory settings in the given resource requirements");
    }
    int memoryMB = (int) (memory.getNumber().longValue() >> 20);

    Map<String, String> cConf = masterEnvContext.getConfigurations();
    int reservedMemoryMB = Integer.parseInt(cConf.get(Configs.Keys.JAVA_RESERVED_MEMORY_MB));
    double minHeapRatio = Double.parseDouble(cConf.get(Configs.Keys.HEAP_RESERVED_MIN_RATIO));
    return org.apache.twill.internal.utils.Resources.computeMaxHeapSize(memoryMB, reservedMemoryMB,
        minHeapRatio);
  }

  /**
   * Creates and saves a {@link TwillRunnableSpecification} to a given path.
   */
  private void saveSpecification(TwillSpecification spec, Path targetFile) throws IOException {
    Map<String, Collection<LocalFile>> runnableLocalFiles = populateRunnableLocalFiles(spec);

    // Rewrite LocalFiles inside twillSpec
    Map<String, RuntimeSpecification> runtimeSpec = spec.getRunnables().entrySet().stream()
        .map(e -> new AbstractMap.SimpleImmutableEntry<>(
            e.getKey(), new DefaultRuntimeSpecification(e.getValue().getName(),
            e.getValue().getRunnableSpecification(),
            e.getValue().getResourceSpecification(),
            runnableLocalFiles.get(e.getKey()))))
        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));

    LOG.debug("Saving twill specification for {} to {}", spec.getName(), targetFile);
    TwillSpecification newTwillSpec = new DefaultTwillSpecification(spec.getName(), runtimeSpec,
        spec.getOrders(),
        spec.getPlacementPolicies(),
        new LogOnlyEventHandler().configure());
    TwillRuntimeSpecification twillRuntimeSpec = new TwillRuntimeSpecification(
        newTwillSpec, appLocation.getLocationFactory().getHomeLocation().getName(),
        appLocation.toURI(), "", twillRunId, twillSpec.getName(), "",
        Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(),
        Collections.emptyMap());

    try (Writer writer = Files.newBufferedWriter(targetFile, StandardCharsets.UTF_8)) {
      TwillRuntimeSpecificationAdapter.create().toJson(twillRuntimeSpec, writer);
    }
  }

  /**
   * Saves the application and runnable arguments to the given path.
   */
  private void saveArguments(List<String> appArgs,
      Map<String, List<String>> runnableArgs, Path targetFile) throws IOException {
    LOG.debug("Save twill arguments to {}", targetFile);
    Gson gson = new Gson();
    JsonObject jsonObj = new JsonObject();
    jsonObj.add("arguments", gson.toJsonTree(appArgs));
    jsonObj.add("runnableArguments",
        gson.toJsonTree(runnableArgs, new TypeToken<Map<String, List<String>>>() {
        }.getType()));
    try (Writer writer = Files.newBufferedWriter(targetFile, StandardCharsets.UTF_8)) {
      gson.toJson(jsonObj, writer);
    }
  }

  /**
   * Creates a jar from the runtime config directory and upload it to a {@link Location}.
   */
  private Location createRuntimeConfigJar(Path dir) throws IOException {
    LOG.debug("Create and upload {}", dir);

    // Jar everything under the given directory, which contains different files needed by AM/runnable containers
    Location location = createTempLocation(Constants.Files.RUNTIME_CONFIG_JAR);
    try (
        JarOutputStream jarOutput = new JarOutputStream(location.getOutputStream());
        DirectoryStream<Path> stream = Files.newDirectoryStream(dir)
    ) {
      for (Path path : stream) {
        jarOutput.putNextEntry(new JarEntry(path.getFileName().toString()));
        Files.copy(path, jarOutput);
        jarOutput.closeEntry();
      }
    }

    return location;
  }

  /**
   * Based on the given {@link TwillSpecification}, upload LocalFiles to {@link Location}s.
   *
   * @param spec The {@link TwillSpecification} for populating resource.
   */
  private Map<String, Collection<LocalFile>> populateRunnableLocalFiles(TwillSpecification spec)
      throws IOException {
    Map<String, Collection<LocalFile>> localFiles = new HashMap<>();
    String locationScheme = appLocation.toURI().getScheme();

    for (Map.Entry<String, RuntimeSpecification> entry : spec.getRunnables().entrySet()) {
      String runnableName = entry.getKey();
      Collection<LocalFile> runnableFiles = localFiles.computeIfAbsent(runnableName,
          k -> new ArrayList<>());

      for (LocalFile localFile : entry.getValue().getLocalFiles()) {
        if (localFile.getName().endsWith(".xml") && shouldLocalizeConfigAsConfigmap(cdapRuntimeNamespace)) {
          // Skip over xml config files as they are stored on the per-run configmap for user programs
          continue;
        }
        Location location;

        URI uri = localFile.getURI();
        if (locationScheme.equals(uri.getScheme())) {
          // If the source file location is having the same scheme as the target location, no need to copy
          location = appLocation.getLocationFactory().create(uri);
        } else {
          URL url = uri.toURL();
          LOG.debug("Create and copy {} : {}", runnableName, url);
          // Preserves original suffix for expansion.
          location = copyFromUrl(url,
              createTempLocation(Paths.addExtension(url.getFile(), localFile.getName())));
          LOG.debug("Done {} : {}", runnableName, url);
        }

        runnableFiles.add(
            new DefaultLocalFile(localFile.getName(), location.toURI(), location.lastModified(),
                location.length(), localFile.isArchive(), localFile.getPattern()));
      }
    }

    return localFiles;
  }


  private Location copyFromUrl(URL url, Location target) throws IOException {
    try (OutputStream os = new BufferedOutputStream(target.getOutputStream())) {
      Resources.copy(url, os);
      return target;
    }
  }

  private Location createTempLocation(String fileName) throws IOException {
    String suffix = Paths.getExtension(fileName);
    String name = fileName.substring(0, fileName.length() - suffix.length() - 1);
    return appLocation.append(name).getTempFile('.' + suffix);
  }

  /**
   * Creates a {@link V1PodSpec} for specifying pod information for running the given runnable.
   *
   * @param runtimeConfigLocation the {@link Location} containing the runtime config archive
   * @param runtimeSpecs the specification for the {@link TwillRunnable} and its resources
   *     requirements
   * @param extraMounts volumes to be mounted
   * @return a {@link V1PodSpec}
   */
  @VisibleForTesting
  V1PodSpec createPodSpec(Location runtimeConfigLocation,
      Map<String, RuntimeSpecification> runtimeSpecs,
      V1VolumeMount... extraMounts) {
    return createPodSpec(runtimeConfigLocation, runtimeSpecs, "Always",
        new ArrayList<>(), extraMounts);
  }

  /**
   * Creates a {@link V1PodSpec} for specifying pod information for running the given runnable.
   *
   * @param runtimeConfigLocation the {@link Location} containing the runtime config archive
   * @param runtimeSpecs the specification for the {@link TwillRunnable} and its resources
   *     requirements
   * @param restartPolicy pod restart policy
   * @param extraMounts volumes to be mounted
   * @return a {@link V1PodSpec}
   */
  private V1PodSpec createPodSpec(Location runtimeConfigLocation,
      Map<String, RuntimeSpecification> runtimeSpecs,
      String restartPolicy, List<String> args, V1VolumeMount... extraMounts) {
    V1Volume podInfoVolume = createPodInfoVolume(podInfo);
    final V1Volume workDirVolume = new V1Volume().name("workdir").emptyDir(workDirVolumeSource);

    final String workDir = "/workDir-" + twillRunId.getId();

    List<V1Volume> volumes = new ArrayList<>();
    volumes.add(podInfoVolume);
    volumes.add(workDirVolume);
    List<V1Volume> secretVolumes = podInfo.getVolumes().stream()
        .filter(this::isSecretVolume)
        .collect(Collectors.toList());
    String configMapName = CONFIGMAP_NAME_PREFIX + twillRunId.getId();
    if (isSystemNamespace(cdapRuntimeNamespace)) {
      // Add all volumes from the current pod
      volumes.addAll(podInfo.getVolumes());
    } else {
      // Add secrets for user program runs.
      volumes.addAll(secretVolumes);
    }
    if (shouldLocalizeConfigAsConfigmap(cdapRuntimeNamespace)) {
      // Add configmap volume containing localized per-run config files.
      V1Volume configMapVolume = new V1Volume().name(configMapName)
          .configMap(new V1ConfigMapVolumeSourceBuilder().withName(configMapName).build());
      volumes.add(configMapVolume);
    }

    RuntimeSpecification mainRuntimeSpec = getMainRuntimeSpecification(runtimeSpecs);
    String runnableName = mainRuntimeSpec.getName();
    final V1ResourceRequirements initContainerResourceRequirements =
        createResourceRequirements(mainRuntimeSpec.getResourceSpecification());

    // Setup the container environment. Inherit everything from the current pod except workload identity env vars.
    Map<String, String> initContainerEnvirons = podInfo.getContainerEnvironments().stream()
        .filter(
            envVar -> !envVar.getName().equals(WorkloadIdentityUtil.WORKLOAD_IDENTITY_ENV_VAR_KEY))
        .collect(Collectors.toMap(V1EnvVar::getName, V1EnvVar::getValue));
    // Add all environments of the main runnable for the init container except GCE_METADATA_HOST.
    // Since GCE_METADATA_HOST is used to override the metadata server only in the main runnable.
    if (environments.get(runnableName) != null) {
      Map<String, String> envs = environments.get(runnableName).entrySet().stream()
          .filter(entry -> !entry.getKey().equals(GCE_METADATA_HOST_ENV_VAR))
          .collect(Collectors.toMap(Map.Entry::getKey,
              Map.Entry::getValue));
      initContainerEnvirons.putAll(envs);
    }
    // Add JVM options to environment.
    initContainerEnvirons.put(JAVA_OPTS_KEY, masterEnvContext.getConfigurations()
        .getOrDefault(FILE_LOCALIZER_JVM_OPTS, FILE_LOCALIZER_DEFAULT_JVM_OPTS));

    Set<String> secretVolumeNames = secretVolumes.stream().map(V1Volume::getName)
        .collect(Collectors.toSet());
    List<V1VolumeMount> volumeMounts = new ArrayList<>();
    if (isSystemNamespace(cdapRuntimeNamespace)) {
      // Add volume mounts to the container. Add those from the current pod to mount cdap and hadoop conf.
      volumeMounts.addAll(podInfo.getContainerVolumeMounts());
    } else {
      // For user programs, include host secret mounts only on the trusted init container below.
      podInfo.getContainerVolumeMounts().stream()
          .filter(m -> secretVolumeNames.contains(m.getName())).forEach(volumeMounts::add);
    }
    if (shouldLocalizeConfigAsConfigmap(cdapRuntimeNamespace)) {
      // Mount localized per-run config files.
      volumeMounts.add(new V1VolumeMountBuilder()
          .withName(configMapName)
          .withMountPath(CONFIGMAP_MOUNTPATH)
          .build());
    }
    volumeMounts.add(new V1VolumeMount().name(podInfoVolume.getName())
        .mountPath(podInfo.getPodInfoDir()).readOnly(true));
    // Add the working directory the file localization by the init container
    volumeMounts.add(new V1VolumeMount().name("workdir").mountPath(workDir));
    volumeMounts.addAll(Arrays.asList(extraMounts));

    // Add workload identity volume, volume mount, and environment variable if applicable.
    // If running in the installation namespace, always mount workload identity ConfigMap.
    if (workloadIdentityEnabled && WorkloadIdentityUtil.shouldMountWorkloadIdentity(
        cdapInstallNamespace,
        programRuntimeNamespace,
        workloadIdentityServiceAccount)) {
      volumes.add(WorkloadIdentityUtil.generateWorkloadIdentityVolume(
          workloadIdentityKsaTtl,
          workloadIdentityPool));
      volumeMounts.add(WorkloadIdentityUtil.generateWorkloadIdentityVolumeMount());

      V1EnvVar workloadIdentityEnvVar = WorkloadIdentityUtil.generateWorkloadIdentityEnvVar();
      initContainerEnvirons.put(workloadIdentityEnvVar.getName(),
          workloadIdentityEnvVar.getValue());
    }

    // Mount all volumes including host secrets for the init container, as it runs trusted
    // localization code before any application container starts.
    final List<V1VolumeMount> initContainerVolumeMounts = new ArrayList<>(volumeMounts);
    // Strip all host secret volumes (both cdap-security and any custom secret volumes such as
    // cdap-se-vol-*) from application containers by default. Trusted runnables that opt in via
    // withSecretDisk receive their secret disks and non-duplicate host secret mounts in
    // addSecreteVolMountIfNeeded.
    final List<V1VolumeMount> containerVolumeMounts =
        volumeMounts.stream()
            .filter(v -> !secretVolumeNames.contains(v.getName()))
            .collect(Collectors.toList());
    final List<V1VolumeMount> hostSecretVolumeMounts =
        isSystemNamespace(cdapRuntimeNamespace)
            ? volumeMounts.stream()
                .filter(v -> secretVolumeNames.contains(v.getName())
                    && !v.getName().equals(KubeMasterEnvironment.SECURITY_CONFIG_NAME))
                .collect(Collectors.toList())
            : Collections.emptyList();

    V1PodSpecBuilder podSpecBuilder = new V1PodSpecBuilder();
    if (schedulerQueue != null) {
      podSpecBuilder = podSpecBuilder.withPriorityClassName(schedulerQueue);
    }
    if (serviceAccountName == null) {
      serviceAccountName = podInfo.getServiceAccountName();
    }

    List<String> containerArgs = new ArrayList<>(args);
    if (shouldLocalizeConfigAsConfigmap(cdapRuntimeNamespace)) {
      // Pass the per-run configmap mount path to MasterEnvironmentMain as extraConfPath arg
      containerArgs.add(String.format("--conf=%s", CONFIGMAP_MOUNTPATH));
    }

    return podSpecBuilder
        .withServiceAccountName(serviceAccountName)
        .withRuntimeClassName(podInfo.getRuntimeClassName())
        .addAllToVolumes(volumes)
        .withInitContainers(createContainer("file-localizer", podInfo.getContainerImage(),
            podInfo.getImagePullPolicy(), workDir, initContainerResourceRequirements,
            initContainerVolumeMounts, initContainerEnvirons, FileLocalizer.class,
            Stream.concat(Stream.of(runtimeConfigLocation.toURI().toString(),
                    mainRuntimeSpec.getName()), containerArgs.stream())
                .toArray(String[]::new)))
        .withContainers(createContainers(runtimeSpecs, workDir, containerVolumeMounts,
            hostSecretVolumeMounts, containerArgs))
        .withSecurityContext(podInfo.getSecurityContext())
        .withRestartPolicy(restartPolicy)
        .build();
  }

  private List<V1Container> createContainers(Map<String, RuntimeSpecification> runtimeSpecs,
      String workDir, List<V1VolumeMount> volumeMounts,
      List<V1VolumeMount> hostSecretVolumeMounts, List<String> args) {
    // Setup the container environment. Inherit everything from the current pod except workload identity env vars.
    Map<String, String> environs = podInfo.getContainerEnvironments().stream()
        .filter(
            envVar -> !envVar.getName().equals(WorkloadIdentityUtil.WORKLOAD_IDENTITY_ENV_VAR_KEY))
        .collect(Collectors.toMap(V1EnvVar::getName, V1EnvVar::getValue));

    final List<V1Container> containers = new ArrayList<>();
    RuntimeSpecification mainRuntimeSpec = getMainRuntimeSpecification(runtimeSpecs);
    String runnableName = mainRuntimeSpec.getName();
    environs.putAll(environments.get(runnableName));
    String jvmOpts = globalJvmOptions.toString() + JAVA_OPTS_DELIM + runnableJvmOptions.get(runnableName).toString();
    // Add JVM options to environment.
    environs.put(JAVA_OPTS_KEY, jvmOpts);
    // Add workload identity environment variable if applicable.
    if (workloadIdentityEnabled && WorkloadIdentityUtil.shouldMountWorkloadIdentity(
        cdapInstallNamespace, programRuntimeNamespace, workloadIdentityServiceAccount)
        && !withNamespaceWorkloadIdentityRunnables.contains(runnableName)) {
      V1EnvVar workloadIdentityEnvVar = WorkloadIdentityUtil.generateWorkloadIdentityEnvVar();
      environs.put(workloadIdentityEnvVar.getName(), workloadIdentityEnvVar.getValue());
    }

    List<V1VolumeMount> mounts;

    mounts = addSecreteVolMountIfNeeded(mainRuntimeSpec, volumeMounts, hostSecretVolumeMounts);
    containers.add(createContainer(mainRuntimeSpec.getName(), podInfo.getContainerImage(),
        podInfo.getImagePullPolicy(),
        workDir,
        createResourceRequirements(mainRuntimeSpec.getResourceSpecification()),
        mounts, environs, KubeTwillLauncher.class,
        Stream.concat(Stream.of(mainRuntimeSpec.getName()), args.stream())
            .toArray(String[]::new)));

    for (String name : this.dependentRunnableNames) {
      RuntimeSpecification spec = runtimeSpecs.get(name);
      // Add all environments for the runnable
      environs.putAll(environments.get(name));
      // Add JVM options to environment.
      environs.put(JAVA_OPTS_KEY, jvmOpts);
      // remove GCE_METADATA_HOST_ENV_VAR from the dependent runnable container.
      Map<String, String> envs = environs.entrySet().stream()
          .filter(entry -> !entry.getKey().equals(GCE_METADATA_HOST_ENV_VAR))
          .collect(Collectors.toMap(Map.Entry::getKey,
              Map.Entry::getValue));
      // Add workload identity environment variable in the dependent runnable if applicable.
      if (workloadIdentityEnabled && WorkloadIdentityUtil.shouldMountWorkloadIdentity(
          cdapInstallNamespace, programRuntimeNamespace, workloadIdentityServiceAccount)
          && !withNamespaceWorkloadIdentityRunnables.contains(name)) {
        V1EnvVar workloadIdentityEnvVar = WorkloadIdentityUtil.generateWorkloadIdentityEnvVar();
        envs.put(workloadIdentityEnvVar.getName(), workloadIdentityEnvVar.getValue());
      }
      mounts = addSecreteVolMountIfNeeded(spec, volumeMounts, hostSecretVolumeMounts);
      containers.add(
          createContainer(name, podInfo.getContainerImage(), podInfo.getImagePullPolicy(), workDir,
              createResourceRequirements(spec.getResourceSpecification()),
              mounts, envs, KubeTwillLauncher.class,
              Stream.concat(Stream.of(name), args.stream()).toArray(String[]::new)));
    }

    return containers;
  }

  private RuntimeSpecification getMainRuntimeSpecification(
      Map<String, RuntimeSpecification> runtimeSpecs) {
    if (runtimeSpecs.size() > 1) {
      return runtimeSpecs.get(mainRunnableName);
    }
    return runtimeSpecs.values().iterator().next();
  }

  /**
   * Creates a {@link V1Container} specification for running a {@link MasterEnvironmentRunnable} in
   * a container.
   */
  private V1Container createContainer(String name, String containerImage, String imagePullPolicy,
      String workDir,
      V1ResourceRequirements resourceRequirements,
      List<V1VolumeMount> volumeMounts,
      Map<String, String> environments,
      Class<? extends MasterEnvironmentRunnable> runnableClass, String... args) {
    Map<String, String> environs = new HashMap<>(environments);

    // Set the environments for controlling the working directory
    environs.put("CDAP_LOCAL_DIR", workDir);
    environs.put("CDAP_TEMP_DIR", "tmp");

    // Set the process memory is through the JAVA_HEAPMAX variable.
    environs.put("JAVA_HEAPMAX",
        String.format("-Xmx%dm", computeMaxHeapSize(resourceRequirements)));
    List<V1EnvVar> containerEnvironments = environs.entrySet().stream()
        .map(e -> new V1EnvVar().name(e.getKey()).value(e.getValue()))
        .collect(Collectors.toList());

    V1ContainerBuilder builder = new V1ContainerBuilder();
    V1SecurityContext baseSecurityContext = containerSecurityContexts.getOrDefault(
        name, new V1SecurityContext());
    V1SecurityContext restrictedSecurityContext = new V1SecurityContextBuilder(baseSecurityContext)
        .withAllowPrivilegeEscalation(false)
        .withRunAsNonRoot(true)
        .withSeccompProfile(new V1SeccompProfileBuilder().withType("RuntimeDefault").build())
        .withCapabilities(new V1CapabilitiesBuilder().addToDrop("ALL").build())
        .build();
    builder.withSecurityContext(restrictedSecurityContext);

    List<V1VolumeMount> containerVolumeMounts = new ArrayList<>();
    for (V1VolumeMount mount : volumeMounts) {
      if (readonlyDisks.containsKey(name) && readonlyDisks.get(name).contains(mount.getName())) {
        containerVolumeMounts.add(new V1VolumeMount()
            .readOnly(true)
            .name(mount.getName())
            .mountPath(mount.getMountPath())
            .mountPropagation(mount.getMountPropagation())
            .subPath(mount.getSubPath())
            .subPathExpr(mount.getSubPathExpr())
        );
      } else {
        containerVolumeMounts.add(mount);
      }
    }

    if (containerProbes.containsKey(name)){
      containerProbes.get(name).forEach((probeName, probeObj) -> {
        switch (probeName) {
          case LIVENESS:
            builder.withLivenessProbe(probeObj);
            break;
          case READINESS:
            builder.withReadinessProbe(probeObj);
            break;
          case STARTUP:
            builder.withStartupProbe(probeObj);
            break;
          default:
            throw new IllegalArgumentException(
                String.format("Unsupported k8s Probe type : %s", probeName));
        }
      });
    }

    return builder
        .withName(cleanse(name, 254))
        .withImage(containerImage)
        .withWorkingDir(workDir)
        .withResources(resourceRequirements)
        .withImagePullPolicy(imagePullPolicy)
        .addAllToVolumeMounts(containerVolumeMounts)
        .addAllToEnv(containerEnvironments)
        .addToArgs(masterEnvContext.getRunnableArguments(runnableClass, args))
        .build();
  }

  /**
   * Creates a {@link V1ResourceRequirements} based on the given {@link ResourceSpecification}. If
   * the namespace has a resource quota, the objects must also specify resource limits.
   */
  @VisibleForTesting
  V1ResourceRequirements createResourceRequirements(ResourceSpecification resourceSpec) {
    Map<String, String> cConf = masterEnvContext.getConfigurations();
    float cpuMultiplier = Float.parseFloat(cConf.getOrDefault(CPU_MULTIPLIER, DEFAULT_MULTIPLIER));
    float memoryMultiplier = Float.parseFloat(
        cConf.getOrDefault(MEMORY_MULTIPLIER, DEFAULT_MULTIPLIER));

    V1ResourceRequirementsBuilder requirementsBuilder = new V1ResourceRequirementsBuilder();

    // Use separate multiplier for user pods
    // System pods have the 'system' namespace
    if (!isSystemNamespace(cdapRuntimeNamespace)) {
      // For job type use program multipliers.
      cpuMultiplier = Float.parseFloat(
          cConf.getOrDefault(PROGRAM_CPU_MULTIPLIER, DEFAULT_PROGRAM_CPU_MULTIPLIER));
      memoryMultiplier = Float.parseFloat(
          cConf.getOrDefault(PROGRAM_MEMORY_MULTIPLIER, DEFAULT_PROGRAM_MEMORY_MULTIPLIER));

      if (!(cpuMultiplier > 0 && cpuMultiplier <= 1)) {
        throw new IllegalArgumentException(
            String.format("CPU multiplier %f should be greater than 0 and less than or equal to 1.",
                cpuMultiplier));
      }
      if (!(memoryMultiplier > 0 && memoryMultiplier <= 1)) {
        throw new IllegalArgumentException(
            String.format("Memory multiplier %f should be greater than 0 "
                + "and less than or equal to 1.", memoryMultiplier));
      }

      requirementsBuilder
          .addToLimits("cpu",
              new Quantity(String.format("%dm", resourceSpec.getVirtualCores() * 1000)))
          .addToLimits("memory", new Quantity(String.format("%dMi", resourceSpec.getMemorySize())));
    }

    int cpuToRequest = (int) (resourceSpec.getVirtualCores() * 1000 * cpuMultiplier);
    int memoryToRequest = (int) (resourceSpec.getMemorySize() * memoryMultiplier);

    requirementsBuilder.addToRequests("cpu", new Quantity(String.format("%dm", cpuToRequest)))
        .addToRequests("memory", new Quantity(String.format("%dMi", memoryToRequest)));

    LOG.info("Using CPU multiplier {} and memory multiplier {} for program in namespace '{}'",
        cpuMultiplier,
        memoryMultiplier, cdapRuntimeNamespace);

    return requirementsBuilder.build();

  }

  /**
   * Returns whether the given namespace is the system namespace.
   *
   * @param namespace a namespace ID
   */
  private boolean isSystemNamespace(String namespace) {
    return KubeMasterEnvironment.SYSTEM_NAMESPACE.equals(namespace);
  }

  /**
   * Returns whether config files should be localized as k8s configmaps.
   *
   * @param namespace a namespace ID
   */
  private boolean shouldLocalizeConfigAsConfigmap(String namespace) {
    return !isSystemNamespace(namespace)
           || shouldLocalizeConfigurationAsConfigmap;
  }

  /**
   * Creates a {@link V1Volume} for localizing pod information via downward API.
   */
  private V1Volume createPodInfoVolume(PodInfo podInfo) {
    return new V1Volume()
        .name("pod-info")
        .downwardAPI(
            new V1DownwardAPIVolumeSource()
                .addItemsItem(new V1DownwardAPIVolumeFile()
                    .fieldRef(new V1ObjectFieldSelector().fieldPath("metadata.name"))
                    .path(podInfo.getNameFile()))
                .addItemsItem(new V1DownwardAPIVolumeFile()
                    .fieldRef(new V1ObjectFieldSelector().fieldPath("metadata.labels"))
                    .path(podInfo.getLabelsFile()))
                .addItemsItem(new V1DownwardAPIVolumeFile()
                    .fieldRef(new V1ObjectFieldSelector().fieldPath("metadata.uid"))
                    .path(podInfo.getUidFile()))
                .addItemsItem(new V1DownwardAPIVolumeFile()
                    .fieldRef(new V1ObjectFieldSelector().fieldPath("metadata.namespace"))
                    .path(podInfo.getNamespaceFile()))
        );
  }

  /**
   * Creates a {@link V1PersistentVolumeClaim} with the given disk information.
   *
   * @param disk the disk information
   * @return a {@link V1PersistentVolumeClaim}
   */
  private V1PersistentVolumeClaim createPvc(StatefulDisk disk) {
    return new V1PersistentVolumeClaimBuilder()
        .withMetadata(new V1ObjectMeta().name(cleanse(disk.getName(), 254)))
        .withNewSpec()
        .addToAccessModes("ReadWriteOnce")
        .withResources(
            new V1VolumeResourceRequirements()
                .requests(Collections.singletonMap("storage",
                    Quantity.fromString(String.format("%dGi", disk.getDiskSizeGB())))))
        .endSpec()
        .build();
  }

  /**
   * Creates a {@link V1VolumeMount} with the given disk information.
   */
  private V1VolumeMount createDiskMount(StatefulDisk disk) {
    return new V1VolumeMount().name(cleanse(disk.getName(), 254)).mountPath(disk.getMountPath());
  }

  /**
   * Returns {@code true} if {@code volume} is backed by a Kubernetes secret (directly or via a
   * projected volume source) or uses a reserved master security volume name.
   */
  private boolean isSecretVolume(V1Volume volume) {
    if (volume.getSecret() != null || isMasterSecurityVolumeName(volume.getName())) {
      return true;
    }
    return volume.getProjected() != null
        && volume.getProjected().getSources() != null
        && volume.getProjected().getSources().stream().anyMatch(s -> s.getSecret() != null);
  }

  /**
   * Returns {@code true} if {@code volumeName} names a master internal-authentication secret
   * volume ({@code cdap-security} or {@code cdap-se-vol-*}).
   */
  private boolean isMasterSecurityVolumeName(@Nullable String volumeName) {
    return KubeMasterEnvironment.SECURITY_CONFIG_NAME.equals(volumeName)
        || (volumeName != null && volumeName.startsWith("cdap-se-vol-"));
  }

  private List<V1VolumeMount> addSecreteVolMountIfNeeded(RuntimeSpecification runtimeSpec,
      List<V1VolumeMount> mounts, List<V1VolumeMount> hostSecretVolumeMounts) {
    List<V1VolumeMount> updatedMounts = new ArrayList<>(mounts);
    // Add explicitly declared secret disks for runnables opting in via withSecretDisk.
    // Master security volumes and host secret mounts (such as cdap-se-vol-*) are restricted
    // strictly to system-namespace runnables that explicitly mount cdap-security (e.g.
    // ArtifactLocalizer sidecar, TaskWorkerManager, SystemWorker, and system programs).
    boolean systemNamespace = isSystemNamespace(cdapRuntimeNamespace);
    if (secretDiskRunnables.containsKey(runtimeSpec.getName())) {
      Set<String> mountedSecretNames = new HashSet<>();
      for (SecretDisk secretDisk : secretDiskRunnables.get(runtimeSpec.getName())
          .getSecretDisks()) {
        String secretName = secretDisk.getName();
        if (!systemNamespace && isMasterSecurityVolumeName(secretName)) {
          continue;
        }
        String mountPath = secretDisk.getPath();
        mountedSecretNames.add(secretName);
        updatedMounts.add(new V1VolumeMount().name(secretName).mountPath(mountPath).readOnly(true));
      }
      if (systemNamespace
          && mountedSecretNames.contains(KubeMasterEnvironment.SECURITY_CONFIG_NAME)) {
        for (V1VolumeMount hostSecretMount : hostSecretVolumeMounts) {
          if (!mountedSecretNames.contains(hostSecretMount.getName())) {
            updatedMounts.add(hostSecretMount);
          }
        }
      }
    }
    return updatedMounts;
  }


  /**
   * Class to hold information about stateful runnable.
   */
  private static final class StatefulRunnable {

    private final boolean orderedStart;
    private final List<StatefulDisk> statefulDisks;

    private StatefulRunnable(boolean orderedStart, List<StatefulDisk> statefulDisks) {
      this.orderedStart = orderedStart;
      this.statefulDisks = new ArrayList<>(statefulDisks);
    }

    boolean isOrderedStart() {
      return orderedStart;
    }

    List<StatefulDisk> getStatefulDisks() {
      return statefulDisks;
    }
  }

  /**
   * Class to hold information about secret disk runnables.
   */
  private static final class SecretDiskRunnable {

    private final List<SecretDisk> secretDisks;

    private SecretDiskRunnable(List<SecretDisk> secretDisks) {
      this.secretDisks = secretDisks;
    }

    List<SecretDisk> getSecretDisks() {
      return secretDisks;
    }
  }

  /**
   * Get {@link Map} of properties prefixed with the string provided as an input.
   * Property names in the mapping are trimmed to remove the prefix.
   *
   * @param originalMap
   * @param prefix
   * @return
   */
  public static Map<String, String> filterAndRemoveKeyPrefix(Map<String, String> originalMap,
      String prefix) {

    return originalMap.entrySet().stream()
        .filter(entry -> entry.getKey().startsWith(prefix))
        .collect(Collectors.toMap(
            entry -> entry.getKey().substring(prefix.length()),
            Map.Entry::getValue
        ));
  }
}
