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

package io.cdap.cdap.internal.app.services;

import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.EndpointAuthPolicyFragment;
import io.cdap.cdap.common.security.auth.EndpointAuthRule;
import io.cdap.cdap.common.security.auth.ServiceEndpointAuthPolicy;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.proto.id.NamespaceId;
import java.util.Collections;
import java.util.Objects;

/**
 * Co-located {@link EndpointAuthPolicyFragment} supplier for {@code NamespaceId.SYSTEM} user-space
 * services hosted by {@link ServiceHttpServer} (such as {@code pipeline/studio},
 * {@code dataprep/service}, and {@code delta/assessor}).
 *
 * <p>Scopes dynamic raw-path rules strictly to the hosting system service's
 * {@code /v3/namespaces/system/apps/<appName>/services/<serviceName>/methods/} prefix so workers
 * and remote runtimes can invoke only allowlisted read-only connection, OAuth credential read,
 * dataprep config, and delta assessor offset/state callbacks, while all other endpoints remain
 * restricted to direct {@link CallerTrustTier#SYSTEM} and {@link CallerTrustTier#EXTERNAL_USER}
 * callers. Dynamic predicates evaluate against undecoded raw path segments supplied by
 * {@code RequestAuthenticator} so percent-encoded slashes ({@code %2F}) cannot split segments.
 */
final class SystemServiceEndpointAuthPolicyFragment {

  private static final String PIPELINE_APP = "pipeline";
  private static final String STUDIO_SERVICE = "studio";
  private static final String DATAPREP_APP = "dataprep";
  private static final String DATAPREP_SERVICE = "service";
  private static final String DELTA_APP = "delta";
  private static final String ASSESSOR_SERVICE = "assessor";

  private final EndpointAuthPolicyFragment fragment;

  /**
   * Builds the {@link EndpointAuthPolicyFragment} for a {@code NamespaceId.SYSTEM} service.
   *
   * @param appName system application name (e.g. {@code "pipeline"}, {@code "dataprep"},
   *     {@code "delta"})
   * @param serviceName system service name (e.g. {@code "studio"}, {@code "service"},
   *     {@code "assessor"})
   */
  SystemServiceEndpointAuthPolicyFragment(String appName, String serviceName) {
    Objects.requireNonNull(appName, "appName");
    Objects.requireNonNull(serviceName, "serviceName");
    String methodsBase = String.format(
        "%s/namespaces/%s/apps/%s/services/%s/methods/",
        Constants.Gateway.API_VERSION_3, NamespaceId.SYSTEM.getNamespace(), appName, serviceName);
    String methodPrefix = methodsBase + "v1/";

    // Allow /namespaces/system on the hosting system service route prefix while StrictCredentialVerifier
    // continues binding every /contexts/<ns> segment strictly to the caller's bound namespace (never
    // exempting "system"). TASK_DELEGATION carries no per-connection or per-OAuth scope, so Studio
    // connection and OAuth reads exclude TASK_DELEGATION while keeping worker-wrapped EXTERNAL_USER
    // and scoped RUNTIME callers.
    EndpointAuthRule delegatedStudioReadRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(
            CallerTrustTier.SYSTEM,
            CallerTrustTier.EXTERNAL_USER,
            CallerTrustTier.RUNTIME)
        .allowWorkerWrappedExternal(
            WorkerScope.TASK_WORKER,
            WorkerScope.PREVIEW_RUNNER)
        .allowSystemNamespace()
        .build();
    // Studio connection listing (2-segment contexts/<ns>/connections) excludes RUNTIME (matching
    // TrustTierAccessPolicy) and TASK_DELEGATION (which has no per-connection scope).
    EndpointAuthRule delegatedConnectionListRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(
            CallerTrustTier.SYSTEM,
            CallerTrustTier.EXTERNAL_USER)
        .allowWorkerWrappedExternal(
            WorkerScope.TASK_WORKER,
            WorkerScope.PREVIEW_RUNNER)
        .allowSystemNamespace()
        .build();
    // Dataprep directive config is non-secret read-only configuration needed by both user-delegated
    // and system-delegated tasks as well as remote runtimes.
    EndpointAuthRule delegatedDataprepConfigRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(
            CallerTrustTier.SYSTEM,
            CallerTrustTier.EXTERNAL_USER,
            CallerTrustTier.RUNTIME)
        .allowWorkerWrappedExternal(
            WorkerScope.TASK_WORKER,
            WorkerScope.PREVIEW_RUNNER)
        .allowWorkerWrappedTaskDelegation(
            WorkerScope.TASK_WORKER,
            WorkerScope.PREVIEW_RUNNER)
        .allowSystemNamespace()
        .build();
    EndpointAuthRule runtimeCallbackRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(
            CallerTrustTier.SYSTEM,
            CallerTrustTier.EXTERNAL_USER,
            CallerTrustTier.RUNTIME)
        .allowSystemNamespace()
        .requireBoundApplication()
        .build();

    this.fragment = new EndpointAuthPolicyFragment.Builder(
        "system-service-" + appName + "-" + serviceName)
        .addDynamicRule(
            (method, rawPath) -> "GET".equalsIgnoreCase(method)
                && (isStudioConnectionGetPath(appName, serviceName, methodPrefix, rawPath)
                    || isStudioOAuthCredentialReadPath(appName, serviceName, methodPrefix,
                        rawPath)),
            delegatedStudioReadRule)
        .addDynamicRule(
            (method, rawPath) -> "GET".equalsIgnoreCase(method)
                && isStudioConnectionListPath(appName, serviceName, methodPrefix, rawPath),
            delegatedConnectionListRule)
        .addDynamicRule(
            (method, rawPath) -> "GET".equalsIgnoreCase(method)
                && isDataprepConfigPath(appName, serviceName, methodsBase, rawPath),
            delegatedDataprepConfigRule)
        .addDynamicRule(
            (method, rawPath) -> ("GET".equalsIgnoreCase(method) || "PUT".equalsIgnoreCase(method))
                && isDeltaAssessorStatePath(appName, serviceName, methodPrefix, rawPath),
            runtimeCallbackRule)
        .build();
  }

  /**
   * Returns a {@link ServiceEndpointAuthPolicy} wrapping this fragment.
   *
   * @return service endpoint auth policy
   */
  ServiceEndpointAuthPolicy toPolicy() {
    return new ServiceEndpointAuthPolicy(Collections.singletonList(fragment));
  }

  /**
   * Returns {@code true} when {@code rawPath} targets the {@code pipeline/studio} single-connection
   * read endpoint ({@code contexts/<ns>/connections/<connection>}) with single non-empty segments
   * and no extra action subpaths (such as {@code /browse}, {@code /sample}, {@code /test}, or
   * {@code /specification}).
   */
  private boolean isStudioConnectionGetPath(String appName, String serviceName,
      String methodPrefix, String rawPath) {
    if (!PIPELINE_APP.equals(appName) || !STUDIO_SERVICE.equals(serviceName)) {
      return false;
    }
    String contextsPrefix = methodPrefix + "contexts/";
    if (!rawPath.startsWith(contextsPrefix)) {
      return false;
    }
    String rest = rawPath.substring(contextsPrefix.length());
    String[] segments = rest.split("/", -1);
    return segments.length == 3
        && !segments[0].isEmpty()
        && "connections".equals(segments[1])
        && !segments[2].isEmpty();
  }

  /**
   * Returns {@code true} when {@code rawPath} targets the {@code pipeline/studio} connection
   * listing endpoint ({@code contexts/<ns>/connections}) with a single non-empty namespace segment.
   */
  private boolean isStudioConnectionListPath(String appName, String serviceName,
      String methodPrefix, String rawPath) {
    if (!PIPELINE_APP.equals(appName) || !STUDIO_SERVICE.equals(serviceName)) {
      return false;
    }
    String contextsPrefix = methodPrefix + "contexts/";
    if (!rawPath.startsWith(contextsPrefix)) {
      return false;
    }
    String rest = rawPath.substring(contextsPrefix.length());
    String[] segments = rest.split("/", -1);
    return segments.length == 2
        && !segments[0].isEmpty()
        && "connections".equals(segments[1]);
  }

  /**
   * Returns {@code true} when {@code rawPath} matches {@code pipeline/studio}'s
   * {@code <methodPrefix>oauth/provider/<provider>/credential/<credential>} with non-empty
   * single-segment provider and credential identifiers and no trailing segments (so
   * {@code /authurl} and {@code /valid} remain restricted to direct {@code SYSTEM} and
   * {@code EXTERNAL_USER} callers).
   */
  private boolean isStudioOAuthCredentialReadPath(String appName, String serviceName,
      String methodPrefix, String rawPath) {
    if (!PIPELINE_APP.equals(appName) || !STUDIO_SERVICE.equals(serviceName)) {
      return false;
    }
    String prefix = methodPrefix + "oauth/provider/";
    if (!rawPath.startsWith(prefix)) {
      return false;
    }
    String rest = rawPath.substring(prefix.length());
    String[] segments = rest.split("/", -1);
    return segments.length == 3
        && !segments[0].isEmpty()
        && "credential".equals(segments[1])
        && !segments[2].isEmpty();
  }

  /**
   * Returns {@code true} when {@code rawPath} targets the {@code dataprep/service} directive config
   * endpoint ({@code <methodsBase>config}).
   */
  private boolean isDataprepConfigPath(String appName, String serviceName,
      String methodsBase, String rawPath) {
    return DATAPREP_APP.equals(appName)
        && DATAPREP_SERVICE.equals(serviceName)
        && (methodsBase + "config").equals(rawPath);
  }

  /**
   * Returns {@code true} when {@code rawPath} matches {@code delta/assessor}'s anchored offset or
   * state callback templates:
   * {@code contexts/<ns>/apps/<app>/generations/<gen>/instances/<inst>/offset} or
   * {@code contexts/<ns>/apps/<app>/generations/<gen>/instances/<inst>/states/<key>}.
   */
  private boolean isDeltaAssessorStatePath(String appName, String serviceName,
      String methodPrefix, String rawPath) {
    if (!DELTA_APP.equals(appName) || !ASSESSOR_SERVICE.equals(serviceName)) {
      return false;
    }
    String contextsPrefix = methodPrefix + "contexts/";
    if (!rawPath.startsWith(contextsPrefix)) {
      return false;
    }
    String rest = rawPath.substring(contextsPrefix.length());
    String[] segments = rest.split("/", -1);
    if (segments.length < 8) {
      return false;
    }
    boolean headerMatches = !segments[0].isEmpty()
        && "apps".equals(segments[1])
        && !segments[2].isEmpty()
        && "generations".equals(segments[3])
        && !segments[4].isEmpty()
        && "instances".equals(segments[5])
        && !segments[6].isEmpty();
    if (!headerMatches) {
      return false;
    }
    if (segments.length == 8) {
      return "offset".equals(segments[7]);
    }
    return segments.length == 9
        && "states".equals(segments[7])
        && !segments[8].isEmpty();
  }
}
