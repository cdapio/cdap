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
import java.util.function.Predicate;

/**
 * Co-located {@link EndpointAuthPolicyFragment} supplier for {@code NamespaceId.SYSTEM} user-space
 * services hosted by {@link ServiceHttpServer} (such as {@code pipeline/studio},
 * {@code dataprep/service}, and {@code delta/assessor}).
 *
 * <p>Scopes dynamic path rules strictly to the hosting system service's
 * {@code /v3/namespaces/system/apps/<appName>/services/<serviceName>/methods/} prefix so workers
 * and remote runtimes can invoke only allowlisted connection, OAuth credential read, dataprep
 * config, and delta assessor offset/state callbacks, while all other endpoints remain restricted to
 * direct {@link CallerTrustTier#SYSTEM} and {@link CallerTrustTier#EXTERNAL_USER} callers.
 */
public final class SystemServiceEndpointAuthPolicyFragment {

  private final EndpointAuthPolicyFragment fragment;

  /**
   * Builds the {@link EndpointAuthPolicyFragment} for a {@code NamespaceId.SYSTEM} service.
   *
   * @param appName system application name (e.g. {@code "pipeline"}, {@code "dataprep"},
   *     {@code "delta"})
   * @param serviceName system service name (e.g. {@code "studio"}, {@code "service"},
   *     {@code "assessor"})
   */
  public SystemServiceEndpointAuthPolicyFragment(String appName, String serviceName) {
    Objects.requireNonNull(appName, "appName");
    Objects.requireNonNull(serviceName, "serviceName");
    String methodsBase = String.format(
        "%s/namespaces/%s/apps/%s/services/%s/methods/",
        Constants.Gateway.API_VERSION_3, NamespaceId.SYSTEM.getNamespace(), appName, serviceName);
    String methodPrefix = methodsBase + "v1/";

    EndpointAuthRule delegatedReadRule = new EndpointAuthRule.Builder()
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
        .build();
    EndpointAuthRule runtimeCallbackRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(
            CallerTrustTier.SYSTEM,
            CallerTrustTier.EXTERNAL_USER,
            CallerTrustTier.RUNTIME)
        .build();

    Predicate<String> anchoredConnectionsPath = path -> isAnchoredConnectionsPath(methodPrefix,
        path);
    Predicate<String> oauthCredentialReadPath = path -> isOAuthCredentialReadPath(methodPrefix,
        path);
    Predicate<String> dataprepConfigPath = path ->
        "dataprep".equals(appName) && "service".equals(serviceName)
            && (methodsBase + "config").equals(path);
    Predicate<String> deltaAssessorStatePath = path ->
        isDeltaAssessorStatePath(appName, serviceName, methodPrefix, path);

    this.fragment = new EndpointAuthPolicyFragment.Builder(
        "system-service-" + appName + "-" + serviceName)
        .addDynamicRule(
            (method, path) ->
                (("GET".equalsIgnoreCase(method) || "POST".equalsIgnoreCase(method))
                    && anchoredConnectionsPath.test(path))
                || ("GET".equalsIgnoreCase(method) && oauthCredentialReadPath.test(path)),
            delegatedReadRule)
        .addDynamicRule(
            (method, path) ->
                ("GET".equalsIgnoreCase(method) && dataprepConfigPath.test(path))
                || (("GET".equalsIgnoreCase(method) || "PUT".equalsIgnoreCase(method))
                    && deltaAssessorStatePath.test(path)),
            runtimeCallbackRule)
        .build();
  }

  /**
   * Returns the immutable {@link EndpointAuthPolicyFragment} for this system service.
   *
   * @return endpoint auth policy fragment
   */
  public EndpointAuthPolicyFragment getFragment() {
    return fragment;
  }

  /**
   * Returns a {@link ServiceEndpointAuthPolicy} wrapping this fragment.
   *
   * @return service endpoint auth policy
   */
  public ServiceEndpointAuthPolicy toPolicy() {
    return new ServiceEndpointAuthPolicy(Collections.singletonList(fragment));
  }

  /**
   * Returns {@code true} when {@code path} targets {@code contexts/<ns>/connections} or a path
   * under {@code contexts/<ns>/connections/}.
   */
  private boolean isAnchoredConnectionsPath(String methodPrefix, String path) {
    String contextsPrefix = methodPrefix + "contexts/";
    if (!path.startsWith(contextsPrefix)) {
      return false;
    }
    int nextSlash = path.indexOf('/', contextsPrefix.length());
    if (nextSlash <= contextsPrefix.length()) {
      return false;
    }
    String afterNamespace = path.substring(nextSlash);
    return "/connections".equals(afterNamespace) || afterNamespace.startsWith("/connections/");
  }

  /**
   * Returns {@code true} when {@code path} matches
   * {@code <methodPrefix>oauth/provider/<provider>/credential/<credential>} with non-empty
   * single-segment provider and credential identifiers and no extra trailing segments (so
   * {@code /authurl} and {@code /valid} remain restricted to direct {@code SYSTEM} and
   * {@code EXTERNAL_USER} callers).
   */
  private boolean isOAuthCredentialReadPath(String methodPrefix, String path) {
    String prefix = methodPrefix + "oauth/provider/";
    if (!path.startsWith(prefix)) {
      return false;
    }
    String rest = path.substring(prefix.length());
    String[] segments = rest.split("/", -1);
    return segments.length == 3
        && !segments[0].isEmpty()
        && "credential".equals(segments[1])
        && !segments[2].isEmpty();
  }

  /**
   * Returns {@code true} when {@code path} targets a {@code delta/assessor} offset or state
   * callback path under {@code contexts/}.
   */
  private boolean isDeltaAssessorStatePath(String appName, String serviceName,
      String methodPrefix, String path) {
    if (!"delta".equals(appName) || !"assessor".equals(serviceName)) {
      return false;
    }
    String contextsPrefix = methodPrefix + "contexts/";
    if (!path.startsWith(contextsPrefix)) {
      return false;
    }
    return path.endsWith("/offset") || path.contains("/states/");
  }
}
