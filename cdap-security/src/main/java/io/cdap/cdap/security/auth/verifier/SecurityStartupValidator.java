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

package io.cdap.cdap.security.auth.verifier;

import com.google.inject.Inject;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.security.auth.AuthenticationMode;
import io.cdap.cdap.security.impersonation.SecurityUtil;
import io.cdap.cdap.security.spi.encryption.CipherException;
import java.io.IOException;
import java.util.Locale;
import java.util.Objects;
import org.apache.hadoop.security.UserGroupInformation;

/**
 * Injectable startup validator that enforces fail-fast security configuration invariants whenever
 * {@code security.enabled=true}.
 */
public final class SecurityStartupValidator {

  private final CConfiguration cConf;
  private final CredentialCipherService cipherService;

  /**
   * Creates a {@link SecurityStartupValidator}.
   *
   * @param cConf cluster configuration
   * @param cipherService unified credential AEAD service
   */
  @Inject
  public SecurityStartupValidator(CConfiguration cConf, CredentialCipherService cipherService) {
    this.cConf = Objects.requireNonNull(cConf, "cConf");
    this.cipherService = Objects.requireNonNull(cipherService, "cipherService");
  }

  /**
   * Validates master service security configuration and executes the eager AEAD cipher
   * self-test, enforcing Kubernetes worker isolation whenever {@code distributed} is {@code true}.
   * Non-Kubernetes distributed deployments (such as YARN) should call
   * {@link #validateMasterServiceStartup(boolean, boolean)}.
   *
   * @param distributed {@code true} when running in distributed mode with Kubernetes worker
   *     isolation
   * @throws IllegalStateException if any mandatory security invariant is violated
   */
  public void validateMasterServiceStartup(boolean distributed) {
    validateMasterServiceStartup(distributed, distributed);
  }

  /**
   * Validates master service security configuration and executes the eager AEAD cipher
   * self-test, optionally enforcing Kubernetes worker/preview isolation invariants.
   *
   * @param distributed {@code true} when running in distributed (K8s/YARN) mode
   * @param enforceK8sWorkerIsolation {@code true} when running in Kubernetes where TaskWorker and
   *     PreviewRunner pods isolate untrusted user code
   * @throws IllegalStateException if any mandatory security invariant is violated
   */
  public void validateMasterServiceStartup(boolean distributed, boolean enforceK8sWorkerIsolation) {
    boolean securityEnabled = cConf.getBoolean(Constants.Security.ENABLED);
    boolean internalAuthEnabled = SecurityUtil.isInternalAuthEnabled(cConf);
    if (!securityEnabled) {
      if (internalAuthEnabled) {
        throw new IllegalStateException(
            Constants.Security.INTERNAL_AUTH_ENABLED + " cannot be true when "
                + Constants.Security.ENABLED + " is false");
      }
      return;
    }

    if (!internalAuthEnabled) {
      throw new IllegalStateException(
          Constants.Security.INTERNAL_AUTH_ENABLED + " must be true when "
              + Constants.Security.ENABLED + " is true");
    }

    if (!cConf.getBoolean(Constants.Security.Authentication.PROPAGATE_USER_CREDENTIAL)) {
      throw new IllegalStateException(
          Constants.Security.Authentication.PROPAGATE_USER_CREDENTIAL + " must be true when "
              + Constants.Security.ENABLED + " is true");
    }

    if (!cipherService.isEncryptionEnabled()) {
      throw new IllegalStateException(
          "A non-NONE user credential AEAD cipher is mandatory when "
              + Constants.Security.ENABLED + " is true (both PROXY and MANAGED modes)");
    }

    try {
      cipherService.verifySelfTest();
    } catch (CipherException e) {
      throw new IllegalStateException("Eager user credential AEAD cipher self-test failed", e);
    }

    validateMasterUserNotRuntime();

    if (distributed) {
      validateDistributedIsolationSettings(enforceK8sWorkerIsolation);
    }
  }

  /**
   * Validates Router perimeter security configuration at startup, including fail-closed
   * {@code PROXY} mode header checks.
   *
   * @throws IllegalStateException if Router configuration is insecure or incomplete
   */
  public void validateRouterStartup() {
    validateMasterServiceStartup(false);
    validateProxyUserIdHeader();
  }

  /**
   * Validates that {@code security.authentication.proxy.user.identity.header} is explicitly
   * configured and does not collide with any reserved internal CDAP security header whenever
   * {@code security.enabled=true} and {@code security.authentication.mode=PROXY}.
   *
   * @throws IllegalStateException if the proxy identity header configuration is missing or collides
   *     with a reserved internal header
   */
  public void validateProxyUserIdHeader() {
    if (!cConf.getBoolean(Constants.Security.ENABLED)) {
      return;
    }

    AuthenticationMode mode = cConf.getEnum(Constants.Security.Authentication.MODE,
        AuthenticationMode.MANAGED);
    if (mode != AuthenticationMode.PROXY) {
      return;
    }

    String proxyHeader = cConf.getTrimmed(Constants.Security.Authentication.PROXY_USER_ID_HEADER);
    if (proxyHeader == null || proxyHeader.isEmpty()) {
      throw new IllegalStateException(
          Constants.Security.Authentication.PROXY_USER_ID_HEADER
              + " must be explicitly configured when security.authentication.mode=PROXY");
    }
    String normalizedHeader = proxyHeader.toLowerCase(Locale.ROOT);
    if (Constants.Security.Headers.RESERVED_INTERNAL_HEADERS.contains(normalizedHeader)) {
      throw new IllegalStateException(
          Constants.Security.Authentication.PROXY_USER_ID_HEADER
              + " must not collide with internal CDAP security headers (" + proxyHeader + ")");
    }
  }

  /**
   * Rejects running master services under an OS username literally named {@code "runtime"}, which
   * would collide with the central legacy v2 runtime-token guard.
   */
  private void validateMasterUserNotRuntime() {
    try {
      String currentUser = UserGroupInformation.getCurrentUser().getShortUserName();
      if (Constants.Security.Authentication.RUNTIME_IDENTITY.equals(currentUser)) {
        throw new IllegalStateException(
            "Master services must not execute under OS username '"
                + Constants.Security.Authentication.RUNTIME_IDENTITY + "'");
      }
    } catch (IOException e) {
      throw new IllegalStateException("Failed to determine current master OS username", e);
    }
  }

  /**
   * Enforces distributed worker and program isolation settings so untrusted user code never runs
   * inside secret-bearing master containers or mounts {@code cdap-secret}. Kubernetes worker
   * isolation checks (disabling native-profile user program launch, task worker pool, and isolated
   * preview runners) are only enforced when {@code enforceK8sWorkerIsolation} is {@code true}, so
   * secured YARN clusters can continue launching user programs on the native YARN profile.
   */
  private void validateDistributedIsolationSettings(boolean enforceK8sWorkerIsolation) {
    if (cConf.getBoolean(Constants.Twill.Security.WORKER_MOUNT_SECRET, true)) {
      throw new IllegalStateException(
          Constants.Twill.Security.WORKER_MOUNT_SECRET
              + " must be false in distributed mode when security is enabled");
    }
    if (!enforceK8sWorkerIsolation) {
      return;
    }
    if (!cConf.getBoolean(Constants.AppFabric.USER_PROGRAM_LAUNCH_DISABLED, false)) {
      throw new IllegalStateException(
          Constants.AppFabric.USER_PROGRAM_LAUNCH_DISABLED
              + " must be true in distributed mode when security is enabled");
    }
    if (!cConf.getBoolean(Constants.TaskWorker.POOL_ENABLE, false)) {
      throw new IllegalStateException(
          Constants.TaskWorker.POOL_ENABLE
              + " must be true in distributed mode when security is enabled");
    }
    if (cConf.getBoolean(Constants.Preview.ENABLED, true)
        && cConf.getInt(Constants.Preview.CONTAINER_COUNT, 0) < 1) {
      throw new IllegalStateException(
          Constants.Preview.CONTAINER_COUNT
              + " must be >= 1 in distributed mode when preview and security are enabled");
    }
  }
}
