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

package io.cdap.cdap.common.security.auth;

import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Principal;
import java.util.Objects;
import java.util.Optional;
import javax.annotation.Nullable;

/**
 * Immutable representation of a cryptographically verified caller established by a
 * {@link CredentialVerifier}.
 */
public final class VerifiedCaller {

  private final CallerTrustTier trustTier;
  private final String principalName;
  @Nullable
  private final Credential credential;
  @Nullable
  private final WorkerScope delegatedViaWorker;
  @Nullable
  private final ProgramRunId boundRunId;
  @Nullable
  private final String boundNamespace;
  @Nullable
  private final String podId;
  @Nullable
  private final String taskId;
  @Nullable
  private final String onBehalfOfUser;
  @Nullable
  private final String allowedSecureKey;
  @Nullable
  private final String allowedOAuthCredential;
  private final boolean readOnlyDelegation;
  @Nullable
  private final String userIp;
  private final boolean legacyRuntimeToken;
  @Nullable
  private final String credentialDigest;

  private VerifiedCaller(Builder builder) {
    this.trustTier = Objects.requireNonNull(builder.trustTier, "trustTier");
    this.principalName = Objects.requireNonNull(builder.principalName, "principalName");
    this.credential = builder.credential;
    this.delegatedViaWorker = builder.delegatedViaWorker;
    this.boundRunId = builder.boundRunId;
    this.boundNamespace = builder.boundNamespace;
    this.podId = builder.podId;
    this.taskId = builder.taskId;
    this.onBehalfOfUser = builder.onBehalfOfUser;
    this.allowedSecureKey = builder.allowedSecureKey;
    this.allowedOAuthCredential = builder.allowedOAuthCredential;
    this.readOnlyDelegation = builder.readOnlyDelegation;
    this.userIp = builder.userIp;
    this.legacyRuntimeToken = builder.legacyRuntimeToken;
    this.credentialDigest = builder.credentialDigest;
  }

  /**
   * Creates a {@link Builder} initialized with all fields copied from {@code source}.
   *
   * @param source verified caller to copy
   * @return builder pre-populated with all fields from {@code source}
   */
  public static Builder copy(VerifiedCaller source) {
    return new Builder(Objects.requireNonNull(source, "source"));
  }

  /**
   * Returns the verified trust tier of this caller.
   *
   * @return caller trust tier
   */
  public CallerTrustTier getTrustTier() {
    return trustTier;
  }

  /**
   * Returns the verified principal username (empty string for {@link CallerTrustTier#ANONYMOUS}).
   *
   * @return verified principal name
   */
  public String getPrincipalName() {
    return principalName;
  }

  /**
   * Returns the verified Layer-1 credential (ciphertext for encrypted external credentials, or
   * signed token for internal/managed credentials), never a plaintext external bearer token.
   *
   * @return optional Layer-1 credential
   */
  public Optional<Credential> getCredential() {
    return Optional.ofNullable(credential);
  }

  /**
   * Returns the worker scope if this caller arrived via a Layer-2 {@code w1:} worker-wrapped
   * credential.
   *
   * @return optional worker scope
   */
  public Optional<WorkerScope> getDelegatedViaWorker() {
    return Optional.ofNullable(delegatedViaWorker);
  }

  /**
   * Returns {@code true} if the credential arrived wrapped for an untrusted worker.
   *
   * @return {@code true} if worker-delegated
   */
  public boolean isDelegatedViaWorker() {
    return delegatedViaWorker != null;
  }

  /**
   * Returns the bound {@link ProgramRunId} for {@link CallerTrustTier#RUNTIME} callers.
   *
   * @return optional bound run ID
   */
  public Optional<ProgramRunId> getBoundRunId() {
    return Optional.ofNullable(boundRunId);
  }

  /**
   * Returns the bound namespace for {@link CallerTrustTier#RUNTIME},
   * {@link CallerTrustTier#TASK_DELEGATION}, worker-wrapped, or namespace-scoped worker callers.
   *
   * @return optional bound namespace
   */
  public Optional<String> getBoundNamespace() {
    return Optional.ofNullable(boundNamespace);
  }

  /**
   * Returns the pod identifier claim embedded in worker role tokens.
   *
   * @return optional pod ID
   */
  public Optional<String> getPodId() {
    return Optional.ofNullable(podId);
  }

  /**
   * Returns the task/poller identifier bound to a worker-wrapped credential or task delegation.
   *
   * @return optional task ID
   */
  public Optional<String> getTaskId() {
    return Optional.ofNullable(taskId);
  }

  /**
   * Returns the optional on-behalf-of user carried in a {@link CallerTrustTier#TASK_DELEGATION}
   * token.
   *
   * @return optional on-behalf-of username
   */
  public Optional<String> getOnBehalfOfUser() {
    return Optional.ofNullable(onBehalfOfUser);
  }

  /**
   * Returns the single secure key name permitted for a {@link CallerTrustTier#TASK_DELEGATION}
   * source-control PAT task, if granted.
   *
   * @return optional allowed secure key name
   */
  public Optional<String> getAllowedSecureKey() {
    return Optional.ofNullable(allowedSecureKey);
  }

  /**
   * Returns the single OAuth {@code provider/credential} pair permitted for a short-lived
   * exchanged {@link CallerTrustTier#RUNTIME} token, if granted.
   *
   * @return optional {@code provider/credential} pair
   */
  public Optional<String> getAllowedOAuthCredential() {
    return Optional.ofNullable(allowedOAuthCredential);
  }

  /**
   * Returns {@code true} if this caller is a read-only task delegation ({@code scope:RO}).
   *
   * @return {@code true} for read-only delegation
   */
  public boolean isReadOnlyDelegation() {
    return readOnlyDelegation;
  }

  /**
   * Returns the client IP associated with the request, if present.
   *
   * @return optional user IP
   */
  public Optional<String> getUserIp() {
    return Optional.ofNullable(userIp);
  }

  /**
   * Returns {@code true} if this caller authenticated using a legacy v2 {@code (INTERNAL, "runtime")}
   * token during upgrade cutover.
   *
   * @return {@code true} for legacy v2 runtime tokens
   */
  public boolean isLegacyRuntimeToken() {
    return legacyRuntimeToken;
  }

  /**
   * Returns an in-memory, non-reversible SHA-256 digest of the cryptographically verified
   * underlying credential (for example, the decrypted bearer token inside a randomized AEAD
   * ciphertext), if computed by the {@link CredentialVerifier}. Never serialized or logged.
   *
   * @return optional verified credential digest
   */
  public Optional<String> getCredentialDigest() {
    return Optional.ofNullable(credentialDigest);
  }

  /**
   * Constructs a {@link Principal} carrying this caller's verified principal name and Layer-1
   * credential.
   *
   * @return verified {@link Principal}
   */
  public Principal toPrincipal() {
    return new Principal(principalName, Principal.PrincipalType.USER, credential);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof VerifiedCaller)) {
      return false;
    }
    VerifiedCaller that = (VerifiedCaller) o;
    return readOnlyDelegation == that.readOnlyDelegation
        && legacyRuntimeToken == that.legacyRuntimeToken
        && trustTier == that.trustTier
        && Objects.equals(principalName, that.principalName)
        && credentialsEqual(credential, that.credential)
        && delegatedViaWorker == that.delegatedViaWorker
        && Objects.equals(boundRunId, that.boundRunId)
        && Objects.equals(boundNamespace, that.boundNamespace)
        && Objects.equals(podId, that.podId)
        && Objects.equals(taskId, that.taskId)
        && Objects.equals(onBehalfOfUser, that.onBehalfOfUser)
        && Objects.equals(allowedSecureKey, that.allowedSecureKey)
        && Objects.equals(allowedOAuthCredential, that.allowedOAuthCredential)
        && Objects.equals(userIp, that.userIp)
        && Objects.equals(credentialDigest, that.credentialDigest);
  }

  @Override
  public int hashCode() {
    return Objects.hash(trustTier, principalName,
        credential == null ? null : credential.getType(),
        credential == null ? null : credential.getValue(),
        delegatedViaWorker, boundRunId,
        boundNamespace, podId, taskId, onBehalfOfUser, allowedSecureKey, allowedOAuthCredential,
        readOnlyDelegation, userIp, legacyRuntimeToken, credentialDigest);
  }

  /**
   * Value-based equality for {@link Credential} (which uses identity equality in {@code cdap-proto}).
   */
  private static boolean credentialsEqual(@Nullable Credential left, @Nullable Credential right) {
    if (left == right) {
      return true;
    }
    if (left == null || right == null) {
      return false;
    }
    return left.getType() == right.getType()
        && Objects.equals(left.getValue(), right.getValue());
  }

  @Override
  public String toString() {
    return "VerifiedCaller{"
        + "trustTier=" + trustTier
        + ", principalName='" + principalName + '\''
        + ", delegatedViaWorker=" + delegatedViaWorker
        + ", boundRunId=" + boundRunId
        + ", boundNamespace='" + boundNamespace + '\''
        + ", podId='" + podId + '\''
        + ", taskId='" + taskId + '\''
        + ", readOnlyDelegation=" + readOnlyDelegation
        + ", legacyRuntimeToken=" + legacyRuntimeToken
        + '}';
  }

  /**
   * Builder for creating immutable {@link VerifiedCaller} instances.
   */
  public static final class Builder {

    private final CallerTrustTier trustTier;
    private final String principalName;
    @Nullable
    private Credential credential;
    @Nullable
    private WorkerScope delegatedViaWorker;
    @Nullable
    private ProgramRunId boundRunId;
    @Nullable
    private String boundNamespace;
    @Nullable
    private String podId;
    @Nullable
    private String taskId;
    @Nullable
    private String onBehalfOfUser;
    @Nullable
    private String allowedSecureKey;
    @Nullable
    private String allowedOAuthCredential;
    private boolean readOnlyDelegation;
    @Nullable
    private String userIp;
    private boolean legacyRuntimeToken;
    @Nullable
    private String credentialDigest;

    /**
     * Creates a builder with the required trust tier and verified principal name.
     *
     * @param trustTier verified trust tier
     * @param principalName verified principal name (use empty string for anonymous)
     */
    public Builder(CallerTrustTier trustTier, String principalName) {
      this.trustTier = Objects.requireNonNull(trustTier, "trustTier");
      this.principalName = Objects.requireNonNull(principalName, "principalName");
    }

    /**
     * Copy constructor initializing all builder fields from an existing {@link VerifiedCaller}.
     */
    private Builder(VerifiedCaller source) {
      this.trustTier = source.trustTier;
      this.principalName = source.principalName;
      this.credential = source.credential;
      this.delegatedViaWorker = source.delegatedViaWorker;
      this.boundRunId = source.boundRunId;
      this.boundNamespace = source.boundNamespace;
      this.podId = source.podId;
      this.taskId = source.taskId;
      this.onBehalfOfUser = source.onBehalfOfUser;
      this.allowedSecureKey = source.allowedSecureKey;
      this.allowedOAuthCredential = source.allowedOAuthCredential;
      this.readOnlyDelegation = source.readOnlyDelegation;
      this.userIp = source.userIp;
      this.legacyRuntimeToken = source.legacyRuntimeToken;
      this.credentialDigest = source.credentialDigest;
    }

    /**
     * Sets the Layer-1 verified credential.
     *
     * @param credential Layer-1 credential or {@code null}
     * @return this builder
     */
    public Builder setCredential(@Nullable Credential credential) {
      this.credential = credential;
      return this;
    }

    /**
     * Sets the worker scope for Layer-2 worker-wrapped credentials.
     *
     * @param delegatedViaWorker worker scope or {@code null}
     * @return this builder
     */
    public Builder setDelegatedViaWorker(@Nullable WorkerScope delegatedViaWorker) {
      this.delegatedViaWorker = delegatedViaWorker;
      return this;
    }

    /**
     * Sets the bound {@link ProgramRunId} for runtime callers and automatically populates the
     * bound namespace if unset.
     *
     * @param boundRunId bound program run ID or {@code null}
     * @return this builder
     */
    public Builder setBoundRunId(@Nullable ProgramRunId boundRunId) {
      this.boundRunId = boundRunId;
      if (boundRunId != null && this.boundNamespace == null) {
        this.boundNamespace = boundRunId.getNamespace();
      }
      return this;
    }

    /**
     * Sets the bound namespace claim.
     *
     * @param boundNamespace namespace name or {@code null}
     * @return this builder
     */
    public Builder setBoundNamespace(@Nullable String boundNamespace) {
      this.boundNamespace = boundNamespace;
      return this;
    }

    /**
     * Sets the pod identifier claim from a worker role token.
     *
     * @param podId pod name or {@code null}
     * @return this builder
     */
    public Builder setPodId(@Nullable String podId) {
      this.podId = podId;
      return this;
    }

    /**
     * Sets the task or poller identifier claim.
     *
     * @param taskId task ID or {@code null}
     * @return this builder
     */
    public Builder setTaskId(@Nullable String taskId) {
      this.taskId = taskId;
      return this;
    }

    /**
     * Sets the on-behalf-of user for task delegation tokens.
     *
     * @param onBehalfOfUser original user ID or {@code null}
     * @return this builder
     */
    public Builder setOnBehalfOfUser(@Nullable String onBehalfOfUser) {
      this.onBehalfOfUser = onBehalfOfUser;
      return this;
    }

    /**
     * Sets the single allowed secure key name for Git PAT source-control task delegations.
     *
     * @param allowedSecureKey secure key name or {@code null}
     * @return this builder
     */
    public Builder setAllowedSecureKey(@Nullable String allowedSecureKey) {
      this.allowedSecureKey = allowedSecureKey;
      return this;
    }

    /**
     * Sets the single allowed OAuth {@code provider/credential} pair for an exchanged
     * {@link CallerTrustTier#RUNTIME} token.
     *
     * @param allowedOAuthCredential {@code provider/credential} string or {@code null}
     * @return this builder
     */
    public Builder setAllowedOAuthCredential(@Nullable String allowedOAuthCredential) {
      this.allowedOAuthCredential = allowedOAuthCredential;
      return this;
    }

    /**
     * Sets whether this caller is a read-only task delegation.
     *
     * @param readOnlyDelegation {@code true} if read-only scope is present
     * @return this builder
     */
    public Builder setReadOnlyDelegation(boolean readOnlyDelegation) {
      this.readOnlyDelegation = readOnlyDelegation;
      return this;
    }

    /**
     * Sets the client IP associated with the request.
     *
     * @param userIp client IP string or {@code null}
     * @return this builder
     */
    public Builder setUserIp(@Nullable String userIp) {
      this.userIp = userIp;
      return this;
    }

    /**
     * Marks whether this caller authenticated with a legacy v2 runtime token during cutover.
     *
     * @param legacyRuntimeToken {@code true} for legacy v2 runtime tokens
     * @return this builder
     */
    public Builder setLegacyRuntimeToken(boolean legacyRuntimeToken) {
      this.legacyRuntimeToken = legacyRuntimeToken;
      return this;
    }

    /**
     * Sets an in-memory, non-reversible digest of the verified underlying credential secret for
     * cache-key stability across randomized AEAD ciphertexts.
     *
     * @param credentialDigest digest string or {@code null}
     * @return this builder
     */
    public Builder setCredentialDigest(@Nullable String credentialDigest) {
      this.credentialDigest = credentialDigest;
      return this;
    }

    /**
     * Builds the immutable {@link VerifiedCaller}.
     *
     * @return verified caller instance
     */
    public VerifiedCaller build() {
      return new VerifiedCaller(this);
    }
  }
}
