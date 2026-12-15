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

import com.google.gson.Gson;
import com.google.gson.JsonParseException;
import io.cdap.cdap.proto.element.EntityType;
import io.cdap.cdap.proto.id.EntityId;
import io.cdap.cdap.proto.id.ProgramRunId;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import javax.annotation.Nullable;

/**
 * Deterministic encoder and decoder for structured security claims carried inside
 * {@code UserIdentity.groups} (schema v2 compatible without introducing delimiter ambiguity) and
 * canonical JSON {@link ProgramRunId} usernames carried on {@code RUNTIME} tokens.
 */
public final class TokenClaimsCodec {

  /**
   * Operation claim value authorizing {@code POST /v3Internal/worker/run} task dispatch calls.
   */
  public static final String TASK_DISPATCH_OP_RUN = "run";

  /**
   * Operation claim value authorizing {@code GET /v3Internal/worker/token} metadata token calls.
   */
  public static final String TASK_DISPATCH_OP_TOKEN = "token";

  private static final Gson GSON = new Gson();
  // Number of 100-ns intervals from UUID epoch (1582-10-15) to Unix epoch (1970-01-01).
  private static final long UUID_EPOCH_OFFSET_100NS = 0x01b21dd213814000L;

  private static final String POD_PREFIX = "pod:";
  private static final String NS_PREFIX = "ns:";
  private static final String TASK_PREFIX = "task:";
  private static final String OBO_PREFIX = "obo:";
  private static final String KEY_PREFIX = "key:";
  private static final String OAUTH_PREFIX = "oauth:";
  private static final String OP_PREFIX = "op:";
  private static final String SCOPE_RO = "scope:RO";

  /**
   * Encodes a {@link ProgramRunId} into the canonical JSON username format carried on
   * {@code UserIdentity.IdentifierType#RUNTIME} tokens.
   *
   * @param runId program run identifier
   * @return JSON-serialized {@link ProgramRunId}
   */
  public String encodeRuntimeUsername(ProgramRunId runId) {
    return GSON.toJson(Objects.requireNonNull(runId, "runId"));
  }

  /**
   * Parses and validates a JSON-serialized {@link ProgramRunId} from a {@code RUNTIME} token's
   * {@code UserIdentity.username}, enforcing symmetric {@link EntityType#fromIdParts(Iterable)}
   * round-tripping, safe version and program identifiers, and a canonical non-negative time-based
   * UUID.
   *
   * @param username raw {@code UserIdentity.username} from a signed {@code RUNTIME} token
   * @return validated {@link ProgramRunId}, or {@link Optional#empty()} if malformed
   */
  public Optional<ProgramRunId> parseRuntimeRunId(@Nullable String username) {
    if (username == null || username.isEmpty()) {
      return Optional.empty();
    }
    try {
      ProgramRunId runId = GSON.fromJson(username, ProgramRunId.class);
      return isWellFormedProgramRunId(runId) ? Optional.of(runId) : Optional.empty();
    } catch (JsonParseException | IllegalArgumentException e) {
      return Optional.empty();
    }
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
   * Builds the group-claim list for a short-lived {@code TASK_DISPATCH} admission token authorizing
   * {@code POST /v3Internal/worker/run} for {@code taskId} in {@code namespace}.
   *
   * @param taskId unique task dispatch ID
   * @param namespace non-blank target namespace (must not have leading or trailing whitespace)
   * @return immutable list of claims
   */
  public List<String> encodeTaskDispatchClaims(String taskId, String namespace) {
    validateNonEmptyClaimValue(taskId, "taskId");
    validateNonEmptyClaimValue(namespace, "namespace");
    if (!namespace.equals(namespace.trim())) {
      throw new IllegalArgumentException(
          "namespace claim must not have leading or trailing whitespace");
    }
    List<String> claims = new ArrayList<>(3);
    claims.add(OP_PREFIX + TASK_DISPATCH_OP_RUN);
    claims.add(TASK_PREFIX + taskId);
    claims.add(NS_PREFIX + namespace);
    return Collections.unmodifiableList(claims);
  }

  /**
   * Builds the group-claim list for a short-lived {@code TASK_DISPATCH} admission token authorizing
   * {@code GET /v3Internal/worker/token}. Disjoint from {@link #TASK_DISPATCH_OP_RUN} so
   * task-execution dispatch tokens cannot be replayed against the metadata token endpoint.
   *
   * @param requestId unique request identifier
   * @return immutable list of claims
   */
  public List<String> encodeWorkerTokenDispatchClaims(String requestId) {
    validateNonEmptyClaimValue(requestId, "requestId");
    List<String> claims = new ArrayList<>(2);
    claims.add(OP_PREFIX + TASK_DISPATCH_OP_TOKEN);
    claims.add(TASK_PREFIX + requestId);
    return Collections.unmodifiableList(claims);
  }

  /**
   * Builds the group-claim list granting a short-lived exchanged {@code RUNTIME} token single-hop
   * read access to one allowlisted OAuth {@code (provider, credential)} pair.
   *
   * @param provider non-empty OAuth provider name without {@code '/'}
   * @param credential non-empty OAuth credential ID without {@code '/'}
   * @return immutable singleton claim list
   */
  public List<String> encodeRuntimeOAuthClaims(String provider, String credential) {
    validateNonEmptyClaimValue(provider, "oauthProvider");
    validateNonEmptyClaimValue(credential, "oauthCredential");
    if (provider.indexOf('/') >= 0 || credential.indexOf('/') >= 0) {
      throw new IllegalArgumentException("OAuth claim components must not contain '/'");
    }
    return Collections.singletonList(OAUTH_PREFIX + provider + "/" + credential);
  }

  /**
   * Parses structured claims from a verified token's {@code UserIdentity.groups} collection.
   *
   * @param groups group strings carried on {@code UserIdentity}
   * @return parsed immutable {@link ParsedClaims}
   * @throws IllegalArgumentException if any recognized claim is malformed or duplicated
   */
  public ParsedClaims parseClaims(@Nullable Collection<String> groups) {
    if (groups == null) {
      return new ParsedClaims(null, null, null, null, null, null, null, false);
    }
    Map<String, String> uniqueClaims = new HashMap<>();
    boolean readOnlyScope = false;

    for (String entry : groups) {
      if (entry == null) {
        continue;
      }
      if (entry.startsWith(POD_PREFIX)) {
        recordUniqueClaim(uniqueClaims, "pod", entry, POD_PREFIX);
      } else if (entry.startsWith(NS_PREFIX)) {
        recordUniqueClaim(uniqueClaims, "namespace", entry, NS_PREFIX);
      } else if (entry.startsWith(TASK_PREFIX)) {
        recordUniqueClaim(uniqueClaims, "task", entry, TASK_PREFIX);
      } else if (entry.startsWith(OBO_PREFIX)) {
        recordUniqueClaim(uniqueClaims, "obo", entry, OBO_PREFIX);
      } else if (entry.startsWith(KEY_PREFIX)) {
        recordUniqueClaim(uniqueClaims, "key", entry, KEY_PREFIX);
      } else if (entry.startsWith(OAUTH_PREFIX)) {
        validateOAuthClaimPair(recordUniqueClaim(uniqueClaims, "oauth", entry, OAUTH_PREFIX));
      } else if (entry.startsWith(OP_PREFIX)) {
        recordUniqueClaim(uniqueClaims, "op", entry, OP_PREFIX);
      } else if (SCOPE_RO.equals(entry)) {
        readOnlyScope = true;
      }
    }

    return new ParsedClaims(uniqueClaims.get("pod"), uniqueClaims.get("namespace"),
        uniqueClaims.get("task"), uniqueClaims.get("obo"), uniqueClaims.get("key"),
        uniqueClaims.get("oauth"), uniqueClaims.get("op"), readOnlyScope);
  }

  /**
   * Extracts the non-empty suffix for a single-valued claim and rejects duplicates.
   */
  private String recordUniqueClaim(Map<String, String> uniqueClaims, String claimName, String entry,
      String prefix) {
    String value = extractNonEmptySuffix(entry, prefix);
    if (uniqueClaims.put(claimName, value) != null) {
      throw new IllegalArgumentException("Duplicate " + claimName + " claim in token");
    }
    return value;
  }

  /**
   * Validates that {@code runId} round-trips symmetrically through {@link EntityType#fromIdParts}
   * and carries safe version, program name, and canonical non-negative time-based UUID fields.
   */
  private boolean isWellFormedProgramRunId(@Nullable ProgramRunId runId) {
    if (runId == null || runId.getEntityType() != EntityType.PROGRAM_RUN) {
      return false;
    }
    try {
      EntityId rebuilt = EntityType.PROGRAM_RUN.fromIdParts(runId.toIdParts());
      if (!runId.equals(rebuilt) || !rebuilt.equals(runId)) {
        return false;
      }
      return isValidAppVersion(runId.getVersion())
          && isValidProgramName(runId.getProgram())
          && isCanonicalTimeBasedUuid(runId.getRun());
    } catch (IllegalArgumentException | NullPointerException e) {
      return false;
    }
  }

  /**
   * Checks that {@code version} is a valid CDAP application version and not a path traversal
   * segment ({@code "."} or {@code ".."}).
   */
  private boolean isValidAppVersion(@Nullable String version) {
    return version != null
        && !".".equals(version)
        && !"..".equals(version)
        && EntityId.isValidVersionId(version);
  }

  /**
   * Checks that {@code program} uses only safe ASCII RFC 3986 pchar characters (excluding
   * {@code ':'} and {@code '%'}) and is not a path traversal segment.
   */
  private boolean isValidProgramName(@Nullable String program) {
    if (program == null || program.isEmpty() || ".".equals(program) || "..".equals(program)) {
      return false;
    }
    for (int i = 0; i < program.length(); i++) {
      char c = program.charAt(i);
      boolean allowed = (c >= 'A' && c <= 'Z')
          || (c >= 'a' && c <= 'z')
          || (c >= '0' && c <= '9')
          || c == '.' || c == '_' || c == '-' || c == '$' || c == '~'
          || c == '!' || c == '&' || c == '\'' || c == '(' || c == ')'
          || c == '*' || c == '+' || c == ',' || c == ';' || c == '=' || c == '@';
      if (!allowed) {
        return false;
      }
    }
    return true;
  }

  /**
   * Checks that {@code run} is a canonical lowercase RFC 4122 version-1 time-based UUID with a
   * non-negative Unix timestamp.
   */
  private boolean isCanonicalTimeBasedUuid(@Nullable String run) {
    if (run == null) {
      return false;
    }
    UUID uuid;
    try {
      uuid = UUID.fromString(run);
    } catch (IllegalArgumentException e) {
      return false;
    }
    if (!uuid.toString().equals(run)) {
      return false;
    }
    return uuid.version() == 1
        && uuid.variant() == 2
        && uuid.timestamp() >= UUID_EPOCH_OFFSET_100NS;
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
   * Validates that an {@code oauth:} claim contains exactly one {@code '/'} separating non-empty
   * provider and credential segments.
   */
  private void validateOAuthClaimPair(String oauthValue) {
    int slash = oauthValue.indexOf('/');
    if (slash <= 0 || slash == oauthValue.length() - 1
        || oauthValue.indexOf('/', slash + 1) >= 0) {
      throw new IllegalArgumentException("Malformed oauth claim in token");
    }
  }

  /**
   * Immutable holder for structured claims decoded from {@code UserIdentity.groups}.
   */
  public static final class ParsedClaims {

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
    @Nullable
    private final String allowedOAuthCredential;
    @Nullable
    private final String operation;
    private final boolean readOnlyScope;

    ParsedClaims(@Nullable String podId, @Nullable String namespace, @Nullable String taskId,
        @Nullable String onBehalfOfUser, @Nullable String allowedSecureKey,
        @Nullable String allowedOAuthCredential, @Nullable String operation,
        boolean readOnlyScope) {
      this.podId = podId;
      this.namespace = namespace;
      this.taskId = taskId;
      this.onBehalfOfUser = onBehalfOfUser;
      this.allowedSecureKey = allowedSecureKey;
      this.allowedOAuthCredential = allowedOAuthCredential;
      this.operation = operation;
      this.readOnlyScope = readOnlyScope;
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
     * Returns the bound task or dispatch request identifier claim, if present.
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
     * Returns the single permitted OAuth {@code provider/credential} claim granted on an exchanged
     * {@code RUNTIME} token, if present.
     *
     * @return optional {@code provider/credential} pair
     */
    public Optional<String> getAllowedOAuthCredential() {
      return Optional.ofNullable(allowedOAuthCredential);
    }

    /**
     * Returns the operation scope claim (for example {@code "run"} or {@code "token"} on
     * {@code TASK_DISPATCH} tokens), if present.
     *
     * @return optional operation scope
     */
    public Optional<String> getOperation() {
      return Optional.ofNullable(operation);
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
