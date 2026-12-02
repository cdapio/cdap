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

import com.google.inject.Inject;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.ProgramRunId;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import javax.annotation.Nullable;

/**
 * Deterministic, length-prefixed encoder and decoder for structured security claims carried inside
 * {@code UserIdentity.groups} (schema v2 compatible without introducing delimiter ambiguity).
 */
public final class TokenClaimsCodec {

  private static final String RUN_PREFIX = "run:";
  private static final String POD_PREFIX = "pod:";
  private static final String NS_PREFIX = "ns:";
  private static final String TASK_PREFIX = "task:";
  private static final String OBO_PREFIX = "obo:";
  private static final String KEY_PREFIX = "key:";
  private static final String SCOPE_RO = "scope:RO";

  /**
   * Creates a {@link TokenClaimsCodec}.
   */
  @Inject
  public TokenClaimsCodec() {
  }

  /**
   * Encodes a {@link ProgramRunId} claim for {@code RUNTIME} tokens using length-prefixed UTF-8
   * segments so colons or other special characters in identifiers cannot cause delimiter injection.
   *
   * @param runId program run identifier
   * @return single claim string suitable for {@code UserIdentity.groups}
   */
  public String encodeRunClaim(ProgramRunId runId) {
    Objects.requireNonNull(runId, "runId");
    String[] parts = new String[]{
        runId.getNamespace(),
        runId.getApplication(),
        runId.getVersion(),
        runId.getType().name(),
        runId.getProgram(),
        runId.getRun()
    };
    StringBuilder sb = new StringBuilder(RUN_PREFIX);
    for (String part : parts) {
      byte[] utf8 = part.getBytes(StandardCharsets.UTF_8);
      sb.append(utf8.length).append(':').append(part).append('|');
    }
    return sb.toString();
  }

  /**
   * Builds the full group-claim list for a run-bound {@code RUNTIME} token.
   *
   * @param runId bound program run identifier
   * @return immutable list of claims
   */
  public List<String> encodeRuntimeClaims(ProgramRunId runId) {
    return Collections.singletonList(encodeRunClaim(runId));
  }

  /**
   * Builds the group-claim list for a sidecar-minted worker role token ({@code TASK_WORKER} or
   * {@code PREVIEW_RUNNER}).
   *
   * @param podId non-empty pod identifier
   * @param scopedNamespace optional bound namespace for namespace-scoped task worker pools
   * @return immutable list of claims
   */
  public List<String> encodeWorkerRoleClaims(String podId, @Nullable String scopedNamespace) {
    validateNonEmptyClaimValue(podId, "podId");
    List<String> claims = new ArrayList<>(2);
    claims.add(POD_PREFIX + podId);
    if (scopedNamespace != null && !scopedNamespace.isEmpty()) {
      validateNonEmptyClaimValue(scopedNamespace, "scopedNamespace");
      claims.add(NS_PREFIX + scopedNamespace);
    }
    return Collections.unmodifiableList(claims);
  }

  /**
   * Builds the group-claim list for a short-lived read-only {@code TASK_DELEGATION} token.
   *
   * @param taskId unique task execution ID
   * @param namespace bound target namespace
   * @param onBehalfOfUser optional originating user ID
   * @param allowedSecureKey optional exact secure key name permitted for Git PAT tasks
   * @return immutable list of claims
   */
  public List<String> encodeTaskDelegationClaims(String taskId, String namespace,
      @Nullable String onBehalfOfUser, @Nullable String allowedSecureKey) {
    validateNonEmptyClaimValue(taskId, "taskId");
    validateNonEmptyClaimValue(namespace, "namespace");
    List<String> claims = new ArrayList<>(5);
    claims.add(TASK_PREFIX + taskId);
    claims.add(NS_PREFIX + namespace);
    claims.add(SCOPE_RO);
    if (onBehalfOfUser != null && !onBehalfOfUser.isEmpty()) {
      validateNonEmptyClaimValue(onBehalfOfUser, "onBehalfOfUser");
      claims.add(OBO_PREFIX + onBehalfOfUser);
    }
    if (allowedSecureKey != null && !allowedSecureKey.isEmpty()) {
      validateNonEmptyClaimValue(allowedSecureKey, "allowedSecureKey");
      claims.add(KEY_PREFIX + allowedSecureKey);
    }
    return Collections.unmodifiableList(claims);
  }

  /**
   * Parses structured claims from a verified token's {@code UserIdentity.groups} collection.
   *
   * @param groups group strings carried on {@code UserIdentity}
   * @return parsed immutable {@link ParsedClaims}
   * @throws IllegalArgumentException if any recognized claim is malformed or duplicated
   */
  public ParsedClaims parseClaims(Collection<String> groups) {
    ProgramRunId runId = null;
    String podId = null;
    String namespace = null;
    String taskId = null;
    String onBehalfOf = null;
    String allowedSecureKey = null;
    boolean readOnlyScope = false;

    for (String entry : groups) {
      if (entry == null) {
        continue;
      }
      if (entry.startsWith(RUN_PREFIX)) {
        if (runId != null) {
          throw new IllegalArgumentException("Duplicate run claim in token");
        }
        runId = decodeRunClaim(entry);
      } else if (entry.startsWith(POD_PREFIX)) {
        if (podId != null) {
          throw new IllegalArgumentException("Duplicate pod claim in token");
        }
        podId = extractNonEmptySuffix(entry, POD_PREFIX);
      } else if (entry.startsWith(NS_PREFIX)) {
        if (namespace != null) {
          throw new IllegalArgumentException("Duplicate namespace claim in token");
        }
        namespace = extractNonEmptySuffix(entry, NS_PREFIX);
      } else if (entry.startsWith(TASK_PREFIX)) {
        if (taskId != null) {
          throw new IllegalArgumentException("Duplicate task claim in token");
        }
        taskId = extractNonEmptySuffix(entry, TASK_PREFIX);
      } else if (entry.startsWith(OBO_PREFIX)) {
        if (onBehalfOf != null) {
          throw new IllegalArgumentException("Duplicate obo claim in token");
        }
        onBehalfOf = extractNonEmptySuffix(entry, OBO_PREFIX);
      } else if (entry.startsWith(KEY_PREFIX)) {
        if (allowedSecureKey != null) {
          throw new IllegalArgumentException("Duplicate key claim in token");
        }
        allowedSecureKey = extractNonEmptySuffix(entry, KEY_PREFIX);
      } else if (SCOPE_RO.equals(entry)) {
        readOnlyScope = true;
      }
    }

    return new ParsedClaims(runId, podId, namespace, taskId, onBehalfOf, allowedSecureKey,
        readOnlyScope);
  }

  /**
   * Decodes a length-prefixed {@code run:...} claim back into a {@link ProgramRunId}.
   */
  private ProgramRunId decodeRunClaim(String claim) {
    byte[] raw = claim.substring(RUN_PREFIX.length()).getBytes(StandardCharsets.UTF_8);
    String[] parts = new String[6];
    int offset = 0;
    for (int i = 0; i < 6; i++) {
      int colonIdx = indexOfByte(raw, (byte) ':', offset);
      if (colonIdx <= offset) {
        throw new IllegalArgumentException("Malformed run claim length prefix");
      }
      int byteLen;
      try {
        byteLen = Integer.parseInt(
            new String(raw, offset, colonIdx - offset, StandardCharsets.UTF_8));
      } catch (NumberFormatException e) {
        throw new IllegalArgumentException("Invalid run claim segment length", e);
      }
      int start = colonIdx + 1;
      int end = start + byteLen;
      if (byteLen < 0 || end >= raw.length || raw[end] != (byte) '|') {
        throw new IllegalArgumentException("Malformed run claim segment boundary");
      }
      parts[i] = new String(raw, start, byteLen, StandardCharsets.UTF_8);
      offset = end + 1;
    }
    if (offset != raw.length) {
      throw new IllegalArgumentException("Trailing bytes in run claim");
    }
    ProgramType programType = ProgramType.valueOf(parts[3]);
    return new ProgramRunId(new ApplicationId(parts[0], parts[1], parts[2]),
        programType, parts[4], parts[5]);
  }

  /**
   * Finds the first occurrence of {@code target} in {@code bytes} at or after {@code fromIndex}.
   */
  private int indexOfByte(byte[] bytes, byte target, int fromIndex) {
    for (int i = fromIndex; i < bytes.length; i++) {
      if (bytes[i] == target) {
        return i;
      }
    }
    return -1;
  }

  /**
   * Extracts and validates the non-empty suffix after a recognized claim prefix.
   */
  private String extractNonEmptySuffix(String claim, String prefix) {
    String value = claim.substring(prefix.length());
    validateNonEmptyClaimValue(value, prefix);
    return value;
  }

  /**
   * Rejects empty or control-character claim values.
   */
  private void validateNonEmptyClaimValue(String value, String fieldName) {
    if (value == null || value.isEmpty()) {
      throw new IllegalArgumentException("Empty token claim value for " + fieldName);
    }
    for (int i = 0; i < value.length(); i++) {
      char c = value.charAt(i);
      if (c <= 0x1F || c == 0x7F) {
        throw new IllegalArgumentException("Control character in token claim for " + fieldName);
      }
    }
  }

  /**
   * Immutable holder for structured claims decoded from {@code UserIdentity.groups}.
   */
  public static final class ParsedClaims {

    @Nullable
    private final ProgramRunId boundRunId;
    @Nullable
    private final String podId;
    @Nullable
    private final String namespace;
    @Nullable
    private final String taskId;
    @Nullable
    private final String onBehalfOfUser;
    @Nullable
    private final String allowedSecureKey;
    private final boolean readOnlyScope;

    ParsedClaims(@Nullable ProgramRunId boundRunId, @Nullable String podId,
        @Nullable String namespace, @Nullable String taskId, @Nullable String onBehalfOfUser,
        @Nullable String allowedSecureKey, boolean readOnlyScope) {
      this.boundRunId = boundRunId;
      this.podId = podId;
      this.namespace = namespace;
      this.taskId = taskId;
      this.onBehalfOfUser = onBehalfOfUser;
      this.allowedSecureKey = allowedSecureKey;
      this.readOnlyScope = readOnlyScope;
    }

    /**
     * Returns the bound {@link ProgramRunId}, if present.
     *
     * @return optional program run ID
     */
    public Optional<ProgramRunId> getBoundRunId() {
      return Optional.ofNullable(boundRunId);
    }

    /**
     * Returns the pod identifier claim, if present.
     *
     * @return optional pod ID
     */
    public Optional<String> getPodId() {
      return Optional.ofNullable(podId);
    }

    /**
     * Returns the bound namespace claim, if present.
     *
     * @return optional namespace
     */
    public Optional<String> getNamespace() {
      return Optional.ofNullable(namespace);
    }

    /**
     * Returns the bound task identifier claim, if present.
     *
     * @return optional task ID
     */
    public Optional<String> getTaskId() {
      return Optional.ofNullable(taskId);
    }

    /**
     * Returns the optional on-behalf-of username claim.
     *
     * @return optional username
     */
    public Optional<String> getOnBehalfOfUser() {
      return Optional.ofNullable(onBehalfOfUser);
    }

    /**
     * Returns the single permitted secure key name claim, if present.
     *
     * @return optional secure key name
     */
    public Optional<String> getAllowedSecureKey() {
      return Optional.ofNullable(allowedSecureKey);
    }

    /**
     * Returns {@code true} if the {@code scope:RO} read-only claim is present.
     *
     * @return {@code true} when read-only scope is set
     */
    public boolean isReadOnlyScope() {
      return readOnlyScope;
    }
  }
}
