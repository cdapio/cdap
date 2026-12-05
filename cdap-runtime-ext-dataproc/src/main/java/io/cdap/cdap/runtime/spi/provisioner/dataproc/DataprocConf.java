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

import com.google.auth.Credentials;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.common.base.Splitter;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableSet;
import io.cdap.cdap.api.exception.ErrorType;
import io.cdap.cdap.runtime.spi.common.DataprocUtils;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigInteger;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

/**
 * Configuration for Dataproc.
 */
final class DataprocConf {

  static final String CLOUD_PLATFORM_SCOPE = "https://www.googleapis.com/auth/cloud-platform";
  private static final ImmutableSet<URI> ALLOWED_TOKEN_URIS = ImmutableSet.of(
      URI.create("https://oauth2.googleapis.com/token"),
      URI.create("https://accounts.google.com/o/oauth2/token"));

  static final String ACCOUNT_KEY = "accountKey";
  static final String TOKEN_ENDPOINT_KEY = "token.endpoint";
  static final String PROJECT_ID_KEY = "projectId";
  static final String AUTO_DETECT = "auto-detect";
  static final String NETWORK = "network";
  static final String NETWORK_HOST_PROJECT_ID = "networkHostProjectId";
  static final String PREFER_EXTERNAL_IP = "preferExternalIP";
  static final String STACKDRIVER_LOGGING_ENABLED = "stackdriverLoggingEnabled";
  static final String STACKDRIVER_MONITORING_ENABLED = "stackdriverMonitoringEnabled";
  static final String COMPONENT_GATEWAY_ENABLED = "componentGatewayEnabled";
  static final String SKIP_DELETE = "skipDelete";
  static final String IMAGE_VERSION = "imageVersion";
  static final String CUSTOM_IMAGE_URI = "customImageUri";
  static final String ENCRYPTION_KEY_NAME = "encryptionKeyName";
  // The property name for the GCE cluster meta data
  // It can be overridden by profile runtime arguments (system.profile.properties.clusterMetaData)
  static final String CLUSTER_META_DATA = "clusterMetaData";
  static final String CLUSTER_LABELS = "clusterLabels";
  // The property name for the serviceAccount that is passed to Dataproc when creating the Dataproc Cluster
  // Dataproc will pass it to GCE when creating the GCE cluster.
  // It can be overridden by profile runtime arguments (system.profile.properties.serviceAccount)
  static final String SERVICE_ACCOUNT = "serviceAccount";
  static final String SCOPES = "scopes";
  static final String ROOT_URL = "root.url";

  static final String GCS_BUCKET = "gcsBucket";
  static final String TEMP_BUCKET = "tempBucket";

  static final Pattern CLUSTER_PROPERTIES_PATTERN = Pattern.compile("^[a-zA-Z0-9\\-]+:");
  static final String NETWORK_TAGS = "networkTags";
  static final int MAX_NETWORK_TAGS = 64;

  static final String SECURE_BOOT_ENABLED = "secureBootEnabled";
  static final String VTPM_ENABLED = "vTpmEnabled";
  static final String INTEGRITY_MONITORING_ENABLED = "integrityMonitoringEnabled";
  // Controls cluster reuse
  static final String CLUSTER_REUSE_ENABLED = "clusterReuseEnabled";
  // If cluster reuse is enabled, defines how much idle time should be left for cluster to be considered reusable
  // E.g. with cluster idle timeout of 5 minutes and threshold of 3 minutes, cluster will be reusable for
  // 2 minutes (5-3) after last job completion
  static final String CLUSTER_REUSE_THRESHOLD_MINUTES = "clusterReuseThresholdMinutes";
  static final int CLUSTER_REUSE_THRESHOLD_MINUTES_DEFAULT = 3;
  /**
   * With pipelines chained with triggers it's possible that next pipeline starts before
   * previous pipeline cluster was released. To ensure we don't create an extra cluster
   * in such scenario, we retry reuse lookup up to 3 seconds with 1000ms delay (default).
   * Also if there is a cluster update operation going (e.g. a label change) we give
   * up to 40 seconds for it to finish.
   */
  static final String CLUSTER_REUSE_RETRY_DELAY_MS = "clusterReuseRetryDelayMs";
  static final long CLUSTER_REUSE_RETRY_DELAY_MS_DEFAULT = 1000;
  static final String CLUSTER_REUSE_RETRY_MAX_MS = "clusterReuseRetryMaxMs";
  static final long CLUSTER_REUSE_RETRY_MAX_DEFAULT = 3000;
  static final String CLUSTER_REUSE_UPDATE_MAX_MS = "clusterReuseUpdateMaxMs";
  static final long CLUSTER_REUSE_UPDATE_MAX_DEFAULT = 40000;
  static final String CLUSTER_IDLE_TTL_MINUTES = "idleTTL";
  static final int CLUSTER_IDLE_TTL_MINUTES_DEFAULT = 30;
  static final String PREDEFINED_AUTOSCALE_ENABLED = "enablePredefinedAutoScaling";
  static final String WORKER_NUM_NODES = "workerNumNodes";
  static final String SECONDARY_WORKER_NUM_NODES = "secondaryWorkerNumNodes";
  static final String AUTOSCALING_POLICY = "autoScalingPolicy";

  public static final String COMPUTE_HTTP_REQUEST_CONNECTION_TIMEOUT = "compute.request.connection.timeout.millis";
  private static final int COMPUTE_HTTP_REQUEST_CONNECTION_TIMEOUT_DEFAULT = 20000;
  public static final String COMPUTE_HTTP_REQUEST_READ_TIMEOUT = "compute.request.read.timeout.millis";
  private static final int COMPUTE_HTTP_REQUEST_READ_TIMEOUT_DEFAULT = 20000;
  private static final String COMPUTE_CREDENTIALS_MAX_RETRIES_KEY = "compute.credentials.max.retries";
  private static final int COMPUTE_CREDENTIALS_MAX_RETRIES_DEFAULT = 50;

  public static final String MASTER_FLEX_VM_MACHINE_TYPES = "masterFlexVmMachineTypes";
  public static final String WORKER_FLEX_VM_MACHINE_TYPES = "workerFlexVmMachineTypes";
  public static final String MASTER_FLEX_VM_DISK_TYPES = "masterFlexVmDiskTypes";
  public static final String WORKER_FLEX_VM_DISK_TYPES = "workerFlexVmDiskTypes";

  private static final Splitter COMMA_SPLITTER =
    Splitter.on(',').trimResults().omitEmptyStrings();
  private static final Splitter RANK_SPLITTER =
    Splitter.on(';').trimResults().omitEmptyStrings();

  private final String accountKey;
  private final String region;
  private final String zone;
  private final String projectId;
  private final String network;
  private final String networkHostProjectId;
  private final String subnet;
  private final String imageVersion;
  private final String customImageUri;
  private final String rootUrl;

  private final int masterNumNodes;
  private final int masterCpus;
  private final int masterMemoryMb;
  private final int masterDiskGb;
  private final String masterDiskType;
  private final String masterMachineType;
  private final List<FlexVmChoice> masterFlexVmChoices;

  private final int workerNumNodes;
  private final int secondaryWorkerNumNodes;
  private final int workerCpus;
  private final int workerMemoryMb;
  private final int workerDiskGb;
  private final String workerDiskType;
  private final String workerMachineType;
  private final List<FlexVmChoice> workerFlexVmChoices;

  private final long pollCreateDelay;
  private final long pollCreateJitter;
  private final long pollDeleteDelay;
  private final long pollInterval;

  private final String encryptionKeyName;
  private final String gcsBucket;
  private final String tempBucket;

  private final String serviceAccount;
  private final boolean preferExternalIp;
  private final boolean stackdriverLoggingEnabled;
  private final boolean stackdriverMonitoringEnabled;
  private final boolean componentGatewayEnabled;
  private final boolean skipDelete;
  private final Map<String, String> clusterProperties;

  private final Map<String, String> clusterMetaData;
  private final Map<String, String> clusterLabels;
  private final List<String> networkTags;
  private final List<String> scopes;
  private final String initActions;
  private final String autoScalingPolicy;
  private final int idleTtlMinutes;

  private final boolean secureBootEnabled;
  private final boolean vTpmEnabled;
  private final boolean integrityMonitoringEnabled;

  private final String tokenEndpoint;
  private final int computeCredentialsMaxRetries;
  private final Supplier<Map<String, String>> tokenAuthHeadersSupplier;

  private final boolean clusterReuseEnabled;
  private final long clusterReuseThresholdMinutes;
  private final long clusterReuseRetryDelayMs;
  private final long clusterReuseRetryMaxMs;
  private final long clusterReuseUpdateMaxMs;
  private final String clusterReuseKey;
  private final boolean enablePredefinedAutoScaling;

  private final boolean disableLocalCaching;
  private final boolean gcsCacheEnabled;

  private final int computeReadTimeout;
  private final int computeConnectionTimeout;

  private DataprocConf(@Nullable String accountKey, String region, String zone, String projectId,
      @Nullable String networkHostProjectId, @Nullable String network, @Nullable String subnet,
      int masterNumNodes, int masterCpus, int masterMemoryMb,
      int masterDiskGb, String masterDiskType, @Nullable String masterMachineType,
      List<FlexVmChoice> masterFlexVmChoices,
      int workerNumNodes, int secondaryWorkerNumNodes, int workerCpus, int workerMemoryMb,
      int workerDiskGb, String workerDiskType, @Nullable String workerMachineType,
      List<FlexVmChoice> workerFlexVmChoices,
      long pollCreateDelay, long pollCreateJitter, long pollDeleteDelay, long pollInterval,
      @Nullable String encryptionKeyName, @Nullable String gcsBucket,
      @Nullable String tempBucket, @Nullable String serviceAccount, boolean preferExternalIp,
      boolean stackdriverLoggingEnabled, boolean stackdriverMonitoringEnabled,
      boolean componentGatewayEnable, boolean skipDelete,
      @Nullable String imageVersion,
      @Nullable String customImageUri,
      @Nullable Map<String, String> clusterMetaData,
      @Nullable Map<String, String> clusterLabels, List<String> networkTags,
      List<String> scopes, @Nullable String initActions,
      Map<String, String> clusterProperties, @Nullable String autoScalingPolicy, int idleTtlMinutes,
      @Nullable String tokenEndpoint, int computeCredentialsMaxRetries,
      Supplier<Map<String, String>> tokenAuthHeadersSupplier, boolean secureBootEnabled,
      boolean vTpmEnabled, boolean integrityMonitoringEnabled, boolean clusterReuseEnabled,
      long clusterReuseThresholdMinutes, long clusterReuseRetryDelayMs, long clusterReuseRetryMaxMs,
      long clusterReuseUpdateMaxMs, @Nullable String clusterReuseKey,
      boolean enablePredefinedAutoScaling, int computeReadTimeout, int computeConnectionTimeout,
      @Nullable String rootUrl, boolean gcsCacheEnabled, boolean disableLocalCaching) {
    this.accountKey = accountKey;
    this.region = region;
    this.zone = zone;
    this.projectId = projectId;
    this.tempBucket = tempBucket;
    this.scopes = scopes;
    this.clusterReuseEnabled = clusterReuseEnabled;
    this.clusterReuseThresholdMinutes = clusterReuseThresholdMinutes;
    this.clusterReuseRetryDelayMs = clusterReuseRetryDelayMs;
    this.clusterReuseRetryMaxMs = clusterReuseRetryMaxMs;
    this.clusterReuseUpdateMaxMs = clusterReuseUpdateMaxMs;
    this.clusterReuseKey = clusterReuseKey;
    this.networkHostProjectId =
        Strings.isNullOrEmpty(networkHostProjectId) ? projectId : networkHostProjectId;
    this.network = network;
    this.subnet = subnet;
    this.masterNumNodes = masterNumNodes;
    this.masterCpus = masterCpus;
    this.masterMemoryMb = masterMemoryMb;
    this.masterDiskGb = masterDiskGb;
    this.masterDiskType = masterDiskType;
    this.masterMachineType = masterMachineType;
    this.masterFlexVmChoices = masterFlexVmChoices;
    this.workerNumNodes = workerNumNodes;
    this.secondaryWorkerNumNodes = secondaryWorkerNumNodes;
    this.workerCpus = workerCpus;
    this.workerMemoryMb = workerMemoryMb;
    this.workerDiskGb = workerDiskGb;
    this.workerDiskType = workerDiskType;
    this.workerMachineType = workerMachineType;
    this.workerFlexVmChoices = workerFlexVmChoices;
    this.pollCreateDelay = pollCreateDelay;
    this.pollCreateJitter = pollCreateJitter;
    this.pollDeleteDelay = pollDeleteDelay;
    this.pollInterval = pollInterval;
    this.encryptionKeyName = encryptionKeyName;
    this.gcsBucket = gcsBucket;
    this.serviceAccount = serviceAccount;
    this.preferExternalIp = preferExternalIp;
    this.stackdriverLoggingEnabled = stackdriverLoggingEnabled;
    this.stackdriverMonitoringEnabled = stackdriverMonitoringEnabled;
    this.componentGatewayEnabled = componentGatewayEnable;
    this.skipDelete = skipDelete;
    this.imageVersion = imageVersion;
    this.customImageUri = customImageUri;
    this.clusterMetaData = clusterMetaData;
    this.clusterLabels = clusterLabels;
    this.networkTags = networkTags;
    this.initActions = initActions;
    this.clusterProperties = clusterProperties;
    this.autoScalingPolicy = autoScalingPolicy;
    this.idleTtlMinutes = idleTtlMinutes;
    this.tokenEndpoint = tokenEndpoint;
    this.computeCredentialsMaxRetries = computeCredentialsMaxRetries;
    this.tokenAuthHeadersSupplier = tokenAuthHeadersSupplier;
    this.secureBootEnabled = secureBootEnabled;
    this.vTpmEnabled = vTpmEnabled;
    this.integrityMonitoringEnabled = integrityMonitoringEnabled;
    this.enablePredefinedAutoScaling = enablePredefinedAutoScaling;
    this.computeReadTimeout = computeReadTimeout;
    this.computeConnectionTimeout = computeConnectionTimeout;
    this.rootUrl = rootUrl;
    this.gcsCacheEnabled = gcsCacheEnabled;
    this.disableLocalCaching = disableLocalCaching;
  }

  String getRegion() {
    return region;
  }

  @Nullable
  String getZone() {
    return zone;
  }

  String getProjectId() {
    return projectId;
  }

  @Nullable
  String getNetwork() {
    return network;
  }

  String getNetworkHostProjectId() {
    return networkHostProjectId;
  }

  @Nullable
  String getSubnet() {
    return subnet;
  }

  int getMasterNumNodes() {
    return masterNumNodes;
  }

  int getMasterDiskGb() {
    return masterDiskGb;
  }

  String getMasterDiskType() {
    return masterDiskType;
  }

  int getTotalMasterCpus() {
    return masterCpus * masterNumNodes;
  }

  int getWorkerNumNodes() {
    return workerNumNodes;
  }

  int getSecondaryWorkerNumNodes() {
    return secondaryWorkerNumNodes;
  }

  int getWorkerDiskGb() {
    return workerDiskGb;
  }

  String getWorkerDiskType() {
    return workerDiskType;
  }

  String getMasterMachineType() {
    return getMachineType(masterMachineType, masterCpus, masterMemoryMb);
  }

  String getWorkerMachineType() {
    return getMachineType(workerMachineType, workerCpus, workerMemoryMb);
  }

  /**
   * Returns the master Flex VM choices in rank order, or an empty list if Flex VM is not
   * configured for the master.
   */
  public List<FlexVmChoice> getMasterFlexVmChoices() {
    return masterFlexVmChoices;
  }

  /**
   * Returns the worker Flex VM choices in rank order, or an empty list if Flex VM is not
   * configured for the workers.
   */
  public List<FlexVmChoice> getWorkerFlexVmChoices() {
    return workerFlexVmChoices;
  }

  int getTotalWorkerCpus() {
    if (enablePredefinedAutoScaling) {
      return workerCpus
          * (PredefinedAutoScaling.getMaxSecondaryWorkerInstances()
          + PredefinedAutoScaling.getPrimaryWorkerInstances());
    }

    return workerCpus * (workerNumNodes + secondaryWorkerNumNodes);
  }

  @Nullable
  String getImageVersion() {
    return imageVersion;
  }

  @Nullable
  public String getCustomImageUri() {
    return customImageUri;
  }

  long getPollCreateDelay() {
    return pollCreateDelay;
  }

  long getPollCreateJitter() {
    return pollCreateJitter;
  }

  long getPollDeleteDelay() {
    return pollDeleteDelay;
  }

  long getPollInterval() {
    return pollInterval;
  }

  @Nullable
  String getEncryptionKeyName() {
    return encryptionKeyName;
  }

  @Nullable
  String getGcsBucket() {
    return gcsBucket;
  }

  @Nullable
  String getTempBucket() {
    return tempBucket;
  }

  @Nullable
  String getServiceAccount() {
    return serviceAccount;
  }

  boolean isPreferExternalIp() {
    return preferExternalIp;
  }

  boolean isStackdriverLoggingEnabled() {
    return stackdriverLoggingEnabled;
  }

  boolean isStackdriverMonitoringEnabled() {
    return stackdriverMonitoringEnabled;
  }

  boolean isComponentGatewayEnabled() {
    return componentGatewayEnabled;
  }

  public boolean isSkipDelete() {
    return skipDelete;
  }

  Map<String, String> getClusterMetaData() {
    return clusterMetaData;
  }

  Map<String, String> getClusterLabels() {
    return clusterLabels;
  }

  List<String> getNetworkTags() {
    return Collections.unmodifiableList(networkTags);
  }

  List<String> getScopes() {
    return Collections.unmodifiableList(scopes);
  }

  List<String> getInitActions() {
    if (Strings.isNullOrEmpty(initActions)) {
      return Collections.emptyList();
    }
    return Arrays.stream(initActions.split(","))
        .map(String::trim).collect(Collectors.toList());
  }

  Map<String, String> getClusterProperties() {
    return clusterProperties;
  }

  @Nullable
  String getAutoScalingPolicy() {
    return autoScalingPolicy;
  }

  public int getIdleTtlMinutes() {
    return idleTtlMinutes;
  }

  @Nullable
  public String getTokenEndpoint() {
    return tokenEndpoint;
  }

  public boolean isSecureBootEnabled() {
    return secureBootEnabled;
  }

  public boolean isvTpmEnabled() {
    return vTpmEnabled;
  }

  public boolean isIntegrityMonitoringEnabled() {
    return integrityMonitoringEnabled;
  }

  public boolean isClusterReuseEnabled() {
    return clusterReuseEnabled;
  }

  public long getClusterReuseThresholdMinutes() {
    return clusterReuseThresholdMinutes;
  }

  public long getClusterReuseRetryDelayMs() {
    return clusterReuseRetryDelayMs;
  }

  public long getClusterReuseRetryMaxMs() {
    return clusterReuseRetryMaxMs;
  }

  public long getClusterReuseUpdateMaxMs() {
    return clusterReuseUpdateMaxMs;
  }

  public boolean isPredefinedAutoScaleEnabled() {
    return enablePredefinedAutoScaling;
  }

  public boolean isDisableLocalCaching() {
    return disableLocalCaching;
  }

  public int getComputeReadTimeout() {
    return computeReadTimeout;
  }

  public int getComputeConnectionTimeout() {
    return computeConnectionTimeout;
  }

  public String getRootUrl() {
    return rootUrl;
  }

  /**
   * Returns a key that represents cluster configuration.
   *
   * @return a key that should be used along with the profile name to filter clusters with the same
   *     configuration. Always returns a value if cluster reuse is enabled, returns null otherwise.
   */
  @Nullable
  public String getClusterReuseKey() {
    return clusterReuseKey;
  }

  /**
   * Returns GoogleCredentials for use with Compute.
   *
   * @return GoogleCredentials for use with Compute
   * @throws IOException if there was an error fetching default compute credentials or reading or
   *     validating the account key
   */
  GoogleCredentials getComputeCredential() throws IOException {
    if (accountKey == null) {
      return ComputeEngineCredentials.getOrCreate(
          tokenEndpoint, computeCredentialsMaxRetries, tokenAuthHeadersSupplier);
    }

    ServiceAccountCredentials credentials;
    try (InputStream is = new ByteArrayInputStream(accountKey.getBytes(StandardCharsets.UTF_8))) {
      credentials = ServiceAccountCredentials.fromStream(is);
    }

    if (!ALLOWED_TOKEN_URIS.contains(credentials.getTokenServerUri())) {
      throw new IOException(
          "Invalid account key: untrusted token_uri in service account credentials. "
              + "Only trusted Google OAuth2 token URIs are supported.");
    }

    if (!Credentials.GOOGLE_DEFAULT_UNIVERSE.equals(credentials.getUniverseDomain())) {
      throw new IOException(
          "Invalid account key: unsupported universe_domain in service account credentials. "
              + "Only " + Credentials.GOOGLE_DEFAULT_UNIVERSE + " is supported.");
    }

    // Reset tokenServerUri and universeDomain to null so ServiceAccountCredentials.Builder
    // applies the library's canonical defaults (oauth2.googleapis.com/token and googleapis.com).
    return credentials.toBuilder()
        .setTokenServerUri(null)
        .setUniverseDomain(null)
        .build()
        .createScoped(Collections.singleton(CLOUD_PLATFORM_SCOPE));
  }

  private static String getMachineType(@Nullable String type, int cpus, int memoryMb) {
    // A full machine type always contains a hyphen (n2-standard-2, custom-2-8192) while a family
    // never does (n1, n2d, e2), so full names skip the derivation below and are used as given.
    if (type != null && type.contains("-")) {
      return type.toLowerCase(Locale.ROOT);
    }
    // n1 is of format custom-cpu-memory
    // other types are of format type-custom-cpu-memory. For example, n2d-custom-4-16
    String typePrefix = type == null || type.isEmpty() || "n1".equals(type.toLowerCase())
        ? "" : type.toLowerCase() + "-";
    return String.format("%scustom-%d-%d", typePrefix, cpus, memoryMb);
  }

  /**
   * Create the conf from a property map while also performing validation.
   *
   * @throws IllegalArgumentException if it is an invalid config
   */
  static DataprocConf create(Map<String, String> properties) {
    return create(properties, Collections::emptyMap);
  }

  /**
   * Create the conf from a property map while also performing validation, supplying authentication
   * headers when contacting a remote token endpoint.
   *
   * @param properties provisioner context properties
   * @param tokenAuthHeadersSupplier supplier of HTTP headers for remote token-endpoint requests
   * @return validated {@link DataprocConf}
   * @throws IllegalArgumentException if it is an invalid config
   */
  static DataprocConf create(Map<String, String> properties,
      @Nullable Supplier<Map<String, String>> tokenAuthHeadersSupplier) {
    Supplier<Map<String, String>> effectiveAuthHeadersSupplier =
        tokenAuthHeadersSupplier != null ? tokenAuthHeadersSupplier : Collections::emptyMap;
    String accountKey = getString(properties, ACCOUNT_KEY);
    if (accountKey == null || AUTO_DETECT.equals(accountKey)) {
      accountKey = null;
      String endPoint = getString(properties, TOKEN_ENDPOINT_KEY);
      int maxRetries = getInt(properties, COMPUTE_CREDENTIALS_MAX_RETRIES_KEY,
          COMPUTE_CREDENTIALS_MAX_RETRIES_DEFAULT);
      try {
        ComputeEngineCredentials.getOrCreate(endPoint, maxRetries, effectiveAuthHeadersSupplier);
      } catch (IOException e) {
        throw new IllegalArgumentException("Unable to get credentials from the environment. "
            + "Please explicitly set the account key.", e);
      }
    }
    String projectId = getString(properties, PROJECT_ID_KEY);
    if (projectId == null || AUTO_DETECT.equals(projectId)) {
      projectId = DataprocUtils.getSystemProjectId(
          (url -> (HttpURLConnection) url.openConnection()),
          DataprocRuntimeException.ERROR_CATEGORY_PROVISIONING_CONFIGURATION);
    }

    String zone = getString(properties, "zone");
    String region = getString(properties, "region");
    if (region == null || AUTO_DETECT.equals(region)) {
      // See if the user specified a zone.
      // If it does, derived region from the provided zone; otherwise, use the system zone.
      if (zone == null || AUTO_DETECT.equals(zone)) {
        region = DataprocUtils.getRegionFromZone(DataprocUtils.getSystemZone(
            (url) -> (HttpURLConnection) url.openConnection()));
      } else {
        region = DataprocUtils.getRegionFromZone(zone);
      }
    }

    if (zone == null || AUTO_DETECT.equals(zone)) {
      // Region is always set so that zone can be omitted
      zone = null;
    } else {
      // Make sure the zone provided match with the region
      if (!zone.startsWith(region + "-")) {
        throw new IllegalArgumentException(
            "Provided zone " + zone + " is not in the region " + region);
      }
    }
    final String networkHostProjectId = getString(properties, NETWORK_HOST_PROJECT_ID);
    String network = getString(properties, NETWORK);
    if (network == null || AUTO_DETECT.equals(network)) {
      network = null;
    }
    final String subnet = getString(properties, "subnet");

    int masterNumNodes = getInt(properties, "masterNumNodes", 1);
    if (masterNumNodes != 1 && masterNumNodes != 3) {
      throw new IllegalArgumentException(
          String.format("Invalid config 'masterNumNodes' = %d. Master nodes must be either 1 or 3.",
              masterNumNodes));
    }

    int workerNumNodes = getInt(properties, WORKER_NUM_NODES, 2);
    int secondaryWorkerNumNodes = getInt(properties, SECONDARY_WORKER_NUM_NODES, 0);
    String autoScalingPolicy = getString(properties, AUTOSCALING_POLICY);

    boolean enablePredefinedAutoScaling =
        Boolean.parseBoolean(properties.getOrDefault(PREDEFINED_AUTOSCALE_ENABLED, "false"));

    if (enablePredefinedAutoScaling) {
      workerNumNodes = PredefinedAutoScaling.getPrimaryWorkerInstances();
      secondaryWorkerNumNodes = PredefinedAutoScaling.getMinSecondaryWorkerInstances();
      autoScalingPolicy = ""; // The policy will be created while cluster provisioning
    }

    if (workerNumNodes == 1) {
      throw new IllegalArgumentException(
          "Invalid config 'workerNumNodes' = 1. Worker nodes must either be zero for a single node cluster, "

              + "or at least 2 for a multi node cluster.");
    }

    if (secondaryWorkerNumNodes < 0) {
      throw new IllegalArgumentException(
          String.format(
              "Invalid config 'secondaryWorkerNumNodes' = %d. The value must be 0 or greater.",
              secondaryWorkerNumNodes));
    }
    // TODO: more extensive validation. Each cpu number has a different allowed memory range
    // for example, 1 cpu requires memory from 3.5gb to 6.5gb in .25gb increments
    // 3 cpu requires memory from 3.6gb to 26gb in .25gb increments
    final int masterCpus = getInt(properties, "masterCPUs", 4);
    final int workerCpus = getInt(properties, "workerCPUs", 4);
    final int masterMemoryMb = getInt(properties, "masterMemoryMB", 15 * 1024);
    final int workerMemoryMb = getInt(properties, "workerMemoryMB", 15 * 1024);

    final int masterDiskGb = getInt(properties, "masterDiskGB", 1000);
    String masterDiskType = getString(properties, "masterDiskType");
    final String masterMachineType = getString(properties, "masterMachineType");
    if (masterDiskType == null) {
      masterDiskType = "pd-standard";
    }
    final List<FlexVmChoice> masterFlexVmChoices = buildFlexVmChoices("master",
        parseRankedList(properties, MASTER_FLEX_VM_MACHINE_TYPES),
        parseRankedList(properties, MASTER_FLEX_VM_DISK_TYPES), masterCpus, masterMemoryMb);
    final int workerDiskGb = getInt(properties, "workerDiskGB", 1000);
    String workerDiskType = getString(properties, "workerDiskType");
    final String workerMachineType = getString(properties, "workerMachineType");
    if (workerDiskType == null) {
      workerDiskType = "pd-standard";
    }
    final List<FlexVmChoice> workerFlexVmChoices = buildFlexVmChoices("worker",
        parseRankedList(properties, WORKER_FLEX_VM_MACHINE_TYPES),
        parseRankedList(properties, WORKER_FLEX_VM_DISK_TYPES), workerCpus, workerMemoryMb);

    final long pollCreateDelay = getLong(properties, "pollCreateDelay", 60);
    final long pollCreateJitter = getLong(properties, "pollCreateJitter", 20);
    final long pollDeleteDelay = getLong(properties, "pollDeleteDelay", 30);
    final long pollInterval = getLong(properties, "pollInterval", 2);

    final String serviceAccount = getString(properties, "serviceAccount");
    final boolean preferExternalIp = Boolean.parseBoolean(properties.get(PREFER_EXTERNAL_IP));
    // By default stackdriver is enabled. This is for backward compatibility
    final boolean stackdriverLoggingEnabled = Boolean.parseBoolean(
        properties.getOrDefault(STACKDRIVER_LOGGING_ENABLED,
            "true"));
    final boolean stackdriverMonitoringEnabled = Boolean.parseBoolean(
        properties.getOrDefault(STACKDRIVER_MONITORING_ENABLED,
            "true"));
    final boolean componentGatewayEnabled = Boolean.parseBoolean(
        properties.get(COMPONENT_GATEWAY_ENABLED));
    final boolean skipDelete = Boolean.parseBoolean(properties.get(SKIP_DELETE));

    final Map<String, String> clusterPropOverrides =
        DataprocUtils.parseKeyValueConfig(getString(properties, "clusterProperties"), ";", "=");

    Map<String, String> clusterProps = properties.entrySet().stream()
        .filter(e -> CLUSTER_PROPERTIES_PATTERN.matcher(e.getKey()).find())
        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    clusterProps.putAll(clusterPropOverrides);

    final String imageVersion = getString(properties, IMAGE_VERSION);
    final String customImageUri = getString(properties, CUSTOM_IMAGE_URI);
    final String gcpCmekKeyName = getString(properties, ENCRYPTION_KEY_NAME);
    final String gcpCmekBucket = getString(properties, GCS_BUCKET);
    final String tempBucket = getString(properties, TEMP_BUCKET);

    final Map<String, String> clusterMetaData = Collections.unmodifiableMap(
        DataprocUtils.parseKeyValueConfig(getString(properties, CLUSTER_META_DATA), ";", "\\|"));

    final Map<String, String> clusterLabels = Collections.unmodifiableMap(
        DataprocUtils.parseKeyValueConfig(getString(properties, CLUSTER_LABELS), ";", "\\|"));

    final List<String> networkTags = getStringList(properties, NETWORK_TAGS);
    if (networkTags.size() > MAX_NETWORK_TAGS) {
      throw new IllegalArgumentException(
          "Number of network tags cannot be more than " + MAX_NETWORK_TAGS);
    }

    final String initActions = getString(properties, "initActions");
    final int idleTtl = getInt(properties,
        CLUSTER_IDLE_TTL_MINUTES, CLUSTER_IDLE_TTL_MINUTES_DEFAULT);

    final String tokenEndpoint = getString(properties, TOKEN_ENDPOINT_KEY);
    final int computeCredentialsMaxRetries = getInt(properties, COMPUTE_CREDENTIALS_MAX_RETRIES_KEY,
        COMPUTE_CREDENTIALS_MAX_RETRIES_DEFAULT);
    final boolean secureBootEnabled = Boolean.parseBoolean(
        properties.getOrDefault(SECURE_BOOT_ENABLED, "false"));
    final boolean vTpmEnabled = Boolean.parseBoolean(
        properties.getOrDefault(VTPM_ENABLED, "false"));
    final boolean integrityMonitoringEnabled = Boolean.parseBoolean(
        properties.getOrDefault(INTEGRITY_MONITORING_ENABLED, "false"));

    final boolean clusterReuseEnabled = Boolean.parseBoolean(
        properties.getOrDefault(CLUSTER_REUSE_ENABLED, "true"));
    final int clusterReuseThresholdMinutes = getInt(properties, CLUSTER_REUSE_THRESHOLD_MINUTES,
        CLUSTER_REUSE_THRESHOLD_MINUTES_DEFAULT);
    final long clusterReuseRetryDelayMs = getLong(properties, CLUSTER_REUSE_RETRY_DELAY_MS,
        CLUSTER_REUSE_RETRY_DELAY_MS_DEFAULT);
    final long clusterReuseRetryMaxMs = getLong(properties, CLUSTER_REUSE_RETRY_MAX_MS,
        CLUSTER_REUSE_RETRY_MAX_DEFAULT);
    final long clusterReuseUpdateMaxMs = getLong(properties, CLUSTER_REUSE_UPDATE_MAX_MS,
        CLUSTER_REUSE_UPDATE_MAX_DEFAULT);
    String clusterReuseKey = null;
    if (clusterReuseEnabled) {
      try {
        MessageDigest digest = MessageDigest.getInstance("SHA-1");
        digest.update(properties.entrySet()
            .stream()
            .sorted(Map.Entry.comparingByKey())
            .map(e -> e.getKey() + "=" + e.getValue())
            .collect(Collectors.joining(","))
            .getBytes(StandardCharsets.UTF_8)
        );
        clusterReuseKey = String.format("%040x", new BigInteger(1, digest.digest()));
      } catch (NoSuchAlgorithmException e) {
        throw new IllegalStateException("SHA-1 algorithm is not available for cluster reuse", e);
      }
    }
    final int computeReadTimeout = getInt(properties, COMPUTE_HTTP_REQUEST_READ_TIMEOUT,
        COMPUTE_HTTP_REQUEST_READ_TIMEOUT_DEFAULT);
    final int computeConnectionTimeout = getInt(properties, COMPUTE_HTTP_REQUEST_CONNECTION_TIMEOUT,
        COMPUTE_HTTP_REQUEST_CONNECTION_TIMEOUT_DEFAULT);
    final String rootUrl = getString(properties, ROOT_URL);

    // If false, artifacts will not be cached in GCS regardless of cConf setting.
    final boolean gcsCacheEnabled = Boolean.parseBoolean(
        properties.getOrDefault(DataprocUtils.GCS_CACHE_ENABLED, "true"));
    // If true, artifacts will not be cached locally.
    final boolean disableLocalCaching =
        Boolean.parseBoolean(properties.getOrDefault(DataprocUtils.LOCAL_CACHE_DISABLED,
            "false"));

    Set<String> scopesSet = new LinkedHashSet<>(getStringList(properties, SCOPES));
    scopesSet.add(CLOUD_PLATFORM_SCOPE);
    final List<String> scopes = Collections.unmodifiableList(new ArrayList<>(scopesSet));

    return new DataprocConf(accountKey, region, zone, projectId, networkHostProjectId, network,
        subnet,
        masterNumNodes, masterCpus, masterMemoryMb, masterDiskGb,
        masterDiskType, masterMachineType, masterFlexVmChoices,
        workerNumNodes, secondaryWorkerNumNodes, workerCpus, workerMemoryMb, workerDiskGb,
        workerDiskType, workerMachineType, workerFlexVmChoices,
        pollCreateDelay, pollCreateJitter, pollDeleteDelay, pollInterval,
        gcpCmekKeyName, gcpCmekBucket, tempBucket, serviceAccount, preferExternalIp,
        stackdriverLoggingEnabled, stackdriverMonitoringEnabled,
        componentGatewayEnabled, skipDelete,
        imageVersion, customImageUri, clusterMetaData, clusterLabels, networkTags,
        scopes, initActions, clusterProps, autoScalingPolicy, idleTtl,
        tokenEndpoint, computeCredentialsMaxRetries, effectiveAuthHeadersSupplier,
        secureBootEnabled, vTpmEnabled, integrityMonitoringEnabled,
        clusterReuseEnabled, clusterReuseThresholdMinutes, clusterReuseRetryDelayMs,
        clusterReuseRetryMaxMs, clusterReuseUpdateMaxMs, clusterReuseKey,
        enablePredefinedAutoScaling, computeReadTimeout, computeConnectionTimeout, rootUrl,
        gcsCacheEnabled, disableLocalCaching);
  }

  // the UI never sends nulls, it only sends empty strings.
  @Nullable
  private static String getString(Map<String, String> properties, String key) {
    String val = properties.get(key);
    if (val != null && val.isEmpty()) {
      return null;
    }
    return val;
  }

  private static int getInt(Map<String, String> properties, String key, int defaultVal) {
    String valStr = properties.get(key);
    if (valStr == null || valStr.isEmpty()) {
      return defaultVal;
    }
    try {
      int val = Integer.parseInt(valStr);
      if (val < 0) {
        throw new IllegalArgumentException(
            String.format("Invalid config '%s' = '%s'. Must be a positive integer.", key, valStr));
      }
      return val;
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(
          String.format("Invalid config '%s' = '%s'. Must be a valid, positive integer.", key,
              valStr));
    }
  }

  private static long getLong(Map<String, String> properties, String key, long defaultVal) {
    String valStr = properties.get(key);
    if (valStr == null || valStr.isEmpty()) {
      return defaultVal;
    }
    try {
      long val = Long.parseLong(valStr);
      if (val < 0) {
        throw new IllegalArgumentException(
            String.format("Invalid config '%s' = '%s'. Must be a positive long.", key, valStr));
      }
      return val;
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(
          String.format("Invalid config '%s' = '%s'. Must be a valid, positive long.", key,
              valStr));
    }
  }

  /**
   * Builds the Flex VM choices of an instance group from its ranked machine and disk types, in
   * rank order. Disk types are optional; when given there must be one disk type rank per machine
   * type rank and, within each rank, one disk type per machine type in the same order. Each
   * resolved machine type may appear only once across all ranks.
   *
   * @param groupName the instance group name ("master" or "worker") used in error messages
   * @throws DataprocRuntimeException if the disk type counts do not match the machine types or a
   *     machine type is listed more than once
   */
  private static List<FlexVmChoice> buildFlexVmChoices(String groupName,
      List<List<String>> rankedMachineTypes, List<List<String>> rankedDiskTypes,
      int cpus, int memoryMb) {
    if (!rankedDiskTypes.isEmpty()) {
      validateFlexVmDiskTypeCounts(groupName, rankedMachineTypes, rankedDiskTypes);
    }

    List<FlexVmChoice> flexVmChoices = new ArrayList<>();
    Set<String> distinctMachineTypes = new HashSet<>();
    for (int rank = 0; rank < rankedMachineTypes.size(); rank++) {
      List<String> machineTypes = rankedMachineTypes.get(rank);
      for (int i = 0; i < machineTypes.size(); i++) {
        String machineType = getMachineType(machineTypes.get(i), cpus, memoryMb);
        if (!distinctMachineTypes.add(machineType)) {
          throw flexVmConfigurationError(groupName, String.format(
              "Machine type '%s' is listed more than once. "
                  + "Each machine type can appear only once across all ranks.", machineType));
        }
        String diskType = rankedDiskTypes.isEmpty() ? null : rankedDiskTypes.get(rank).get(i);
        flexVmChoices.add(new FlexVmChoice(rank, machineType, diskType));
      }
    }
    return Collections.unmodifiableList(flexVmChoices);
  }

  /**
   * Ensures the disk types have the same number of ranks as the machine types and, within each
   * rank, exactly one disk type per machine type.
   */
  private static void validateFlexVmDiskTypeCounts(String groupName,
      List<List<String>> rankedMachineTypes, List<List<String>> rankedDiskTypes) {
    if (rankedDiskTypes.size() != rankedMachineTypes.size()) {
      throw flexVmConfigurationError(groupName, String.format(
          "Found %d machine type rank(s) but %d disk type rank(s). "
              + "Disk types must use the same ';' separated ranks as the machine types.",
          rankedMachineTypes.size(), rankedDiskTypes.size()));
    }
    for (int rank = 0; rank < rankedMachineTypes.size(); rank++) {
      List<String> machineTypes = rankedMachineTypes.get(rank);
      List<String> diskTypes = rankedDiskTypes.get(rank);
      if (diskTypes.size() != machineTypes.size()) {
        throw flexVmConfigurationError(groupName, String.format(
            "Rank %d has %d machine type(s) %s but %d disk type(s) %s. "
                + "Each rank must have exactly one disk type per machine type, in the same order.",
            rank, machineTypes.size(), machineTypes, diskTypes.size(), diskTypes));
      }
    }
  }

  private static DataprocRuntimeException flexVmConfigurationError(String groupName,
      String detail) {
    String errorMessage = String.format("Invalid %s Flex VM config. %s", groupName, detail);
    return new DataprocRuntimeException.Builder()
      .withErrorCategory(DataprocRuntimeException.ERROR_CATEGORY_PROVISIONING_CONFIGURATION)
      .withErrorReason(errorMessage)
      .withErrorMessage(errorMessage)
      .withErrorType(ErrorType.USER)
      .build();
  }

  /**
   * Parses a property where ';' separates ranks and ',' separates the values within a rank,
   * normalized to lower case.
   * For example, "n4-standard-4, n2; e2" gives rank 0 = [n4-standard-4, n2] and rank 1 = [e2].
   */
  private static List<List<String>> parseRankedList(Map<String, String> properties, String key) {
    String val = getString(properties, key);
    if (Strings.isNullOrEmpty(val)) {
      return Collections.emptyList();
    }
    return RANK_SPLITTER.splitToList(val.toLowerCase(Locale.ROOT)).stream()
      .map(COMMA_SPLITTER::splitToList)
      .filter(group -> !group.isEmpty())
      .collect(Collectors.toList());
  }

  /**
   * Parses a comma-separated string property into a trimmed list of strings,
   * or returns an empty list if null/empty.
   */
  private static List<String> getStringList(Map<String, String> properties, String key) {
    String val = getString(properties, key);
    return Strings.isNullOrEmpty(val)
      ? Collections.emptyList()
      : COMMA_SPLITTER.splitToList(val);
  }
}
