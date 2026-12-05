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
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.security.auth.TaskDelegationTokenIssuer;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.impersonation.SecurityUtil;
import java.io.IOException;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import javax.annotation.Nullable;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.authentication.util.KerberosName;

/**
 * Default {@link TaskDelegationTokenIssuer} minting short-lived, read-only
 * {@link UserIdentity.IdentifierType#TASK_DELEGATION} tokens and non-replayable
 * {@link UserIdentity.IdentifierType#TASK_DISPATCH} caller-attestation tokens signed by
 * {@link TokenManager}.
 */
public final class DefaultTaskDelegationTokenIssuer implements TaskDelegationTokenIssuer {

  private final CConfiguration cConf;
  private final TokenManager tokenManager;
  private final Codec<AccessToken> accessTokenCodec;
  private final TokenClaimsCodec claimsCodec;

  /**
   * Package-private Guice constructor injecting exposed interfaces only.
   *
   * @param cConf cluster configuration
   * @param tokenManager token manager signing delegation and dispatch tokens
   * @param accessTokenCodec exposed {@code Codec<AccessToken>}
   * @param claimsCodec deterministic claim encoder
   */
  @Inject
  DefaultTaskDelegationTokenIssuer(CConfiguration cConf, TokenManager tokenManager,
      Codec<AccessToken> accessTokenCodec, TokenClaimsCodec claimsCodec) {
    this.cConf = Objects.requireNonNull(cConf, "cConf");
    this.tokenManager = Objects.requireNonNull(tokenManager, "tokenManager");
    this.accessTokenCodec = Objects.requireNonNull(accessTokenCodec, "accessTokenCodec");
    this.claimsCodec = Objects.requireNonNull(claimsCodec, "claimsCodec");
  }

  @Override
  public Credential mintTaskDelegationToken(String taskId, String namespace,
      @Nullable String onBehalfOfUser, @Nullable String allowedSecureKey, long ttlMs)
      throws IOException {
    if (ttlMs <= 0L) {
      throw new IllegalArgumentException("Task delegation token TTL must be positive");
    }
    List<String> claims = claimsCodec.encodeTaskDelegationClaims(
        taskId, namespace, onBehalfOfUser, allowedSecureKey);
    long now = System.currentTimeMillis();
    UserIdentity identity = new UserIdentity(
        Constants.Security.Authentication.TASK_DELEGATION_IDENTITY,
        UserIdentity.IdentifierType.TASK_DELEGATION,
        claims,
        now,
        now + ttlMs);
    AccessToken token = tokenManager.signIdentifier(identity);
    String encoded = Base64.getEncoder().encodeToString(accessTokenCodec.encode(token));
    return new Credential(encoded, Credential.CredentialType.INTERNAL);
  }

  @Override
  public Credential mintTaskDispatchToken(String taskId, long ttlMs) throws IOException {
    if (ttlMs <= 0L) {
      throw new IllegalArgumentException("Task dispatch token TTL must be positive");
    }
    Objects.requireNonNull(taskId, "taskId");
    String systemIdentity = resolveSystemIdentity();
    long now = System.currentTimeMillis();
    UserIdentity identity = new UserIdentity(
        systemIdentity,
        UserIdentity.IdentifierType.TASK_DISPATCH,
        Collections.emptyList(),
        now,
        now + ttlMs);
    AccessToken token = tokenManager.signIdentifier(identity);
    String encoded = Base64.getEncoder().encodeToString(accessTokenCodec.encode(token));
    return new Credential(encoded, Credential.CredentialType.INTERNAL);
  }

  /**
   * Resolves the local CDAP system service short identity matching the allowlist checked by
   * {@code TaskWorkerClientAuthHttpHandler}.
   */
  private String resolveSystemIdentity() throws IOException {
    if (SecurityUtil.isKerberosEnabled(cConf) && UserGroupInformation.isSecurityEnabled()) {
      return new KerberosName(SecurityUtil.getMasterPrincipal(cConf)).getShortName();
    }
    return UserGroupInformation.getCurrentUser().getShortUserName();
  }
}
