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
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.security.auth.TaskDelegationTokenIssuer;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.auth.context.SystemInternalTokenIssuer;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;

/**
 * Default {@link TaskDelegationTokenIssuer} minting short-lived, read-only
 * {@link UserIdentity.IdentifierType#TASK_DELEGATION} tokens and operation-scoped
 * {@link UserIdentity.IdentifierType#TASK_DISPATCH} caller-attestation tokens signed via
 * {@link SystemInternalTokenIssuer}.
 */
public final class DefaultTaskDelegationTokenIssuer implements TaskDelegationTokenIssuer {

  /** Maximum allowed lifetime for short-lived {@code TASK_DISPATCH} admission tokens (15 min). */
  static final long MAX_TASK_DISPATCH_TTL_MS = TimeUnit.MINUTES.toMillis(15);

  /** Maximum allowed lifetime for {@code TASK_DELEGATION} tokens (24 hours). */
  static final long MAX_TASK_DELEGATION_TTL_MS = TimeUnit.HOURS.toMillis(24);

  private final SystemInternalTokenIssuer systemTokenIssuer;
  private final TokenClaimsCodec claimsCodec;

  /**
   * Public Guice constructor injecting the shared {@link SystemInternalTokenIssuer} and
   * {@link TokenClaimsCodec}.
   *
   * @param systemTokenIssuer shared master identity resolver and HMAC token issuer
   * @param claimsCodec deterministic claim encoder
   */
  @Inject
  public DefaultTaskDelegationTokenIssuer(SystemInternalTokenIssuer systemTokenIssuer,
      TokenClaimsCodec claimsCodec) {
    this.systemTokenIssuer = Objects.requireNonNull(systemTokenIssuer, "systemTokenIssuer");
    this.claimsCodec = Objects.requireNonNull(claimsCodec, "claimsCodec");
  }

  @Override
  public Credential mintTaskDelegationToken(String taskId, String namespace,
      @Nullable String onBehalfOfUser, @Nullable String allowedSecureKey, long ttlMs)
      throws IOException {
    validateTtl(ttlMs, MAX_TASK_DELEGATION_TTL_MS);
    List<String> claims = claimsCodec.encodeTaskDelegationClaims(
        taskId, namespace, onBehalfOfUser, allowedSecureKey);
    return signCredential(
        Constants.Security.Authentication.TASK_DELEGATION_IDENTITY,
        UserIdentity.IdentifierType.TASK_DELEGATION,
        claims,
        ttlMs);
  }

  @Override
  public Credential mintTaskDispatchToken(String taskId, String namespace, long ttlMs)
      throws IOException {
    validateTtl(ttlMs, MAX_TASK_DISPATCH_TTL_MS);
    List<String> claims = claimsCodec.encodeTaskDispatchClaims(taskId, namespace);
    return signCredential(
        resolveSystemUserId(),
        UserIdentity.IdentifierType.TASK_DISPATCH,
        claims,
        ttlMs);
  }

  @Override
  public Credential mintWorkerTokenDispatchToken(String requestId, long ttlMs) throws IOException {
    validateTtl(ttlMs, MAX_TASK_DISPATCH_TTL_MS);
    List<String> claims = claimsCodec.encodeWorkerTokenDispatchClaims(requestId);
    return signCredential(
        resolveSystemUserId(),
        UserIdentity.IdentifierType.TASK_DISPATCH,
        claims,
        ttlMs);
  }

  /**
   * Validates that {@code ttlMs} is strictly positive and does not exceed {@code maxTtlMs}.
   */
  private static void validateTtl(long ttlMs, long maxTtlMs) {
    if (ttlMs <= 0L || ttlMs > maxTtlMs) {
      throw new IllegalArgumentException(
          "Token TTL must be in (0, " + maxTtlMs + "] ms: " + ttlMs);
    }
  }

  /**
   * Resolves the local CDAP system service short identity via {@link SystemInternalTokenIssuer},
   * translating {@link UncheckedIOException} back to {@link IOException}.
   */
  private String resolveSystemUserId() throws IOException {
    try {
      return systemTokenIssuer.resolveSystemUserId();
    } catch (UncheckedIOException e) {
      throw e.getCause();
    }
  }

  /**
   * Signs and Base64-encodes an internal credential via {@link SystemInternalTokenIssuer}.
   */
  private Credential signCredential(String username, UserIdentity.IdentifierType type,
      List<String> claims, long ttlMs) throws IOException {
    try {
      String encoded = systemTokenIssuer.encodeSignedToken(username, type, claims, ttlMs);
      return new Credential(encoded, Credential.CredentialType.INTERNAL);
    } catch (UncheckedIOException e) {
      throw e.getCause();
    }
  }
}
