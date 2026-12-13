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

package io.cdap.cdap.internal.app.worker.sidecar;

import io.cdap.cdap.api.service.ServiceUnavailableException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.security.auth.SidecarWorkerRoleTokenSupplier;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import java.io.IOException;
import java.time.Clock;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;

/**
 * Mints short-lived HMAC-signed {@code TASK_WORKER} or {@code PREVIEW_RUNNER} role tokens for the
 * co-located untrusted worker container inside the {@link ArtifactLocalizerService} loopback
 * sidecar.
 *
 * <p>Role issuance is strictly limited to {@link UserIdentity.IdentifierType#TASK_WORKER} and
 * {@link UserIdentity.IdentifierType#PREVIEW_RUNNER}; {@code SYSTEM} or unset roles are never
 * issued.
 */
final class WorkerTokenIssuer {

  private static final long MAX_WORKER_ROLE_TOKEN_TTL_MS = TimeUnit.HOURS.toMillis(1);

  private final UserIdentity.IdentifierType workerRole;
  private final String canonicalPrincipal;
  private final String podId;
  @Nullable
  private final String scopedNamespace;
  private final long ttlMillis;
  private final TokenManager tokenManager;
  private final Codec<AccessToken> accessTokenCodec;
  private final TokenClaimsCodec claimsCodec;
  private final Clock clock;

  /**
   * Creates a {@link WorkerTokenIssuer} for a configured worker sidecar role.
   *
   * @param cConf cluster configuration
   * @param tokenManager HMAC token manager backed by the sidecar's secret keyfile
   * @param accessTokenCodec exposed access-token codec
   * @param claimsCodec deterministic claims codec
   * @throws IllegalArgumentException if {@code security.authentication.sidecar.worker.role} is not
   *     {@code TASK_WORKER} or {@code PREVIEW_RUNNER}
   */
  WorkerTokenIssuer(CConfiguration cConf, TokenManager tokenManager,
      Codec<AccessToken> accessTokenCodec, TokenClaimsCodec claimsCodec) {
    this(cConf, tokenManager, accessTokenCodec, claimsCodec, Clock.systemUTC());
  }

  /**
   * Package-private constructor allowing deterministic clock injection in tests.
   */
  WorkerTokenIssuer(CConfiguration cConf, TokenManager tokenManager,
      Codec<AccessToken> accessTokenCodec, TokenClaimsCodec claimsCodec, Clock clock) {
    Objects.requireNonNull(cConf, "cConf");
    this.tokenManager = Objects.requireNonNull(tokenManager, "tokenManager");
    this.accessTokenCodec = Objects.requireNonNull(accessTokenCodec, "accessTokenCodec");
    this.claimsCodec = Objects.requireNonNull(claimsCodec, "claimsCodec");
    this.clock = Objects.requireNonNull(clock, "clock");

    UserIdentity.IdentifierType parsedRole = resolveWorkerSidecarRole(cConf);
    if (parsedRole == null) {
      throw new IllegalArgumentException(
          "WorkerTokenIssuer requires " + Constants.Security.Authentication.SIDECAR_WORKER_ROLE
              + " to be TASK_WORKER or PREVIEW_RUNNER");
    }
    this.workerRole = parsedRole;
    this.canonicalPrincipal = parsedRole == UserIdentity.IdentifierType.TASK_WORKER
        ? Constants.Security.Authentication.TASK_WORKER_IDENTITY
        : Constants.Security.Authentication.PREVIEW_RUNNER_IDENTITY;
    String configuredPodId = cConf.getTrimmed(Constants.Security.Authentication.SIDECAR_POD_ID);
    if (configuredPodId == null || configuredPodId.isEmpty()) {
      String hostname = System.getenv("HOSTNAME");
      configuredPodId = hostname == null ? null : hostname.trim();
    }
    this.podId = (configuredPodId == null || configuredPodId.isEmpty())
        ? "sidecar-" + UUID.randomUUID()
        : configuredPodId;
    String configuredNs =
        cConf.getTrimmed(Constants.Security.Authentication.SIDECAR_SCOPED_NAMESPACE);
    this.scopedNamespace = (configuredNs == null || configuredNs.isEmpty())
        ? null
        : configuredNs;
    long configuredTtl = cConf.getLong(
        Constants.Security.Authentication.WORKER_ROLE_TOKEN_TTL_MS,
        Constants.Security.Authentication.DEFAULT_WORKER_ROLE_TOKEN_TTL_MS);
    if (configuredTtl <= 0L || configuredTtl > MAX_WORKER_ROLE_TOKEN_TTL_MS) {
      throw new IllegalArgumentException(
          "Worker role token TTL must be in (0, " + MAX_WORKER_ROLE_TOKEN_TTL_MS + "] ms: "
              + configuredTtl);
    }
    this.ttlMillis = configuredTtl;
  }

  /**
   * Resolves the configured worker sidecar role if and only if it is {@code TASK_WORKER} or
   * {@code PREVIEW_RUNNER}; returns {@code null} for unset, blank, or {@code SYSTEM} roles.
   *
   * @param cConf cluster configuration
   * @return {@code TASK_WORKER}, {@code PREVIEW_RUNNER}, or {@code null}
   * @throws IllegalArgumentException if an unrecognized non-empty role is configured
   */
  @Nullable
  static UserIdentity.IdentifierType resolveWorkerSidecarRole(CConfiguration cConf) {
    String raw = cConf.getTrimmed(Constants.Security.Authentication.SIDECAR_WORKER_ROLE);
    if (raw == null || raw.isEmpty() || "SYSTEM".equalsIgnoreCase(raw)) {
      return null;
    }
    String normalized = raw.toUpperCase(Locale.ROOT);
    if (UserIdentity.IdentifierType.TASK_WORKER.name().equals(normalized)) {
      return UserIdentity.IdentifierType.TASK_WORKER;
    }
    if (UserIdentity.IdentifierType.PREVIEW_RUNNER.name().equals(normalized)) {
      return UserIdentity.IdentifierType.PREVIEW_RUNNER;
    }
    throw new IllegalArgumentException(
        "Unsupported sidecar worker role '" + raw + "' for "
            + Constants.Security.Authentication.SIDECAR_WORKER_ROLE);
  }

  /**
   * Mints a fresh signed worker role token carrying {@code pod:<podId>} and optional
   * {@code ns:<scopedNamespace>} claims.
   *
   * @return serializable role token payload for {@code GET /v3Internal/sidecar/role-token}
   * @throws IOException if token encoding fails
   */
  SidecarWorkerRoleTokenSupplier.RoleTokenPayload issueRoleToken() throws IOException {
    if (!tokenManager.isRunning()) {
      throw new ServiceUnavailableException(Constants.Service.ARTIFACT_LOCALIZER,
          "TokenManager is not running");
    }
    long now = clock.millis();
    if (now > Long.MAX_VALUE - ttlMillis) {
      throw new IllegalStateException("Worker role token expiration timestamp overflow");
    }
    long expiration = now + ttlMillis;
    List<String> claims = claimsCodec.encodeWorkerRoleClaims(podId, scopedNamespace);
    UserIdentity identity = new UserIdentity(canonicalPrincipal, workerRole, claims, now,
        expiration);
    AccessToken signed = tokenManager.signIdentifier(identity);
    String encoded = Base64.getEncoder().encodeToString(accessTokenCodec.encode(signed));
    return new SidecarWorkerRoleTokenSupplier.RoleTokenPayload(
        canonicalPrincipal, encoded, expiration);
  }

  /**
   * Returns the immutable role type served by this issuer.
   *
   * @return {@code TASK_WORKER} or {@code PREVIEW_RUNNER}
   */
  UserIdentity.IdentifierType getWorkerRole() {
    return workerRole;
  }
}
