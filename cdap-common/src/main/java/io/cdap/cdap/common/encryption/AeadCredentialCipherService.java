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

package io.cdap.cdap.common.encryption;

import com.google.gson.Gson;
import com.google.gson.JsonParseException;
import com.google.gson.annotations.SerializedName;
import com.google.inject.Inject;
import com.google.inject.name.Named;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants.Security.Authentication;
import io.cdap.cdap.common.conf.Constants.Security.Encryption;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.spi.encryption.CipherException;
import io.cdap.cdap.security.spi.encryption.CipherOperationException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.Arrays;
import java.util.Base64;
import java.util.Objects;

/**
 * Default AEAD implementation of {@link CredentialCipherService} using verbatim UTF-8 length-
 * prefixed associated data and versioned {@code w1:} worker envelopes without concrete-cipher
 * {@code instanceof} branching.
 */
public final class AeadCredentialCipherService implements CredentialCipherService {

  private static final String NOOP_CIPHER_NAME = "NONE";
  private static final String USER_CREDENTIAL_AD_PREFIX = "v1|user-cred|";
  private static final String WORKER_ENVELOPE_AD_PREFIX = "v1|worker-wrap|";
  private static final int EXTERNAL_PAYLOAD_VERSION = 1;
  private static final int WORKER_PAYLOAD_VERSION = 1;
  private static final String SELF_TEST_PLAINTEXT = "cdap-credential-cipher-self-test";
  private static final String SELF_TEST_AD_VALID = "v1|self-test|valid";
  private static final String SELF_TEST_AD_WRONG = "v1|self-test|wrong";
  private static final Gson GSON = new Gson();

  private final AeadCipher cipher;
  private final boolean encryptionEnabled;
  private final Clock clock;

  /**
   * Guice-injected constructor computing the unified encryption enablement state from
   * {@link CConfiguration} and {@link SConfiguration}.
   *
   * @param cConf cluster configuration
   * @param sConf secure configuration
   * @param cipher bound user credential {@link AeadCipher}
   */
  @Inject
  AeadCredentialCipherService(CConfiguration cConf, SConfiguration sConf,
      @Named(UserCredentialAeadEncryptionModule.USER_CREDENTIAL_ENCRYPTION) AeadCipher cipher) {
    this(cipher, resolveEncryptionEnabled(cConf, sConf), Clock.systemUTC());
  }

  /**
   * Package-private constructor for explicit cipher and clock injection in tests.
   *
   * @param cipher AEAD cipher implementation
   * @param encryptionEnabled whether encryption is enabled
   * @param clock clock used for envelope expiry checks
   */
  AeadCredentialCipherService(AeadCipher cipher, boolean encryptionEnabled, Clock clock) {
    this.cipher = Objects.requireNonNull(cipher, "cipher");
    this.encryptionEnabled = encryptionEnabled;
    this.clock = Objects.requireNonNull(clock, "clock");
  }

  @Override
  public boolean isEncryptionEnabled() {
    return encryptionEnabled;
  }

  @Override
  public void verifySelfTest() throws CipherException {
    if (!encryptionEnabled) {
      throw new CipherOperationException(
          "User credential AEAD encryption is not enabled; configure a non-NONE AEAD cipher");
    }
    byte[] ciphertext = cipher.encrypt(
        SELF_TEST_PLAINTEXT.getBytes(StandardCharsets.UTF_8),
        SELF_TEST_AD_VALID.getBytes(StandardCharsets.UTF_8));
    if (ciphertext == null
        || Arrays.equals(SELF_TEST_PLAINTEXT.getBytes(StandardCharsets.UTF_8), ciphertext)) {
      throw new CipherOperationException(
          "AEAD cipher self-test failed: ciphertext matches plaintext (non-encrypting cipher)");
    }
    byte[] roundTrip = cipher.decrypt(
        ciphertext, SELF_TEST_AD_VALID.getBytes(StandardCharsets.UTF_8));
    if (!Arrays.equals(SELF_TEST_PLAINTEXT.getBytes(StandardCharsets.UTF_8), roundTrip)) {
      throw new CipherOperationException(
          "AEAD cipher self-test failed: decrypted plaintext mismatch");
    }
    try {
      cipher.decrypt(ciphertext, SELF_TEST_AD_WRONG.getBytes(StandardCharsets.UTF_8));
    } catch (CipherException expected) {
      return;
    }
    throw new CipherOperationException(
        "AEAD cipher self-test failed: cipher did not enforce associated data authentication");
  }

  @Override
  public Credential wrapExternalCredential(String userId, String rawToken, long ttlMs)
      throws CipherException {
    requireEncryptionEnabled();
    validateUserId(userId);
    Objects.requireNonNull(rawToken, "rawToken");
    if (rawToken.isEmpty()) {
      throw new CipherOperationException("External credential token must not be empty");
    }
    if (ttlMs <= 0L) {
      throw new CipherOperationException("External credential TTL must be positive");
    }
    long now = clock.millis();
    long expiryEpochMs = (Long.MAX_VALUE - now < ttlMs) ? Long.MAX_VALUE : now + ttlMs;
    ExternalCredentialPayload payload = new ExternalCredentialPayload(
        EXTERNAL_PAYLOAD_VERSION, rawToken, expiryEpochMs);
    byte[] plainBytes = GSON.toJson(payload).getBytes(StandardCharsets.UTF_8);
    byte[] associatedData = buildUserCredentialAssociatedData(userId);
    String encoded = cipher.encryptToBase64(plainBytes, associatedData);
    return new Credential(encoded, Credential.CredentialType.EXTERNAL_ENCRYPTED);
  }

  @Override
  public Credential unwrapExternalCredential(String userId, Credential encrypted)
      throws CipherException {
    requireEncryptionEnabled();
    validateUserId(userId);
    Objects.requireNonNull(encrypted, "encrypted");
    if (encrypted.getType() != Credential.CredentialType.EXTERNAL_ENCRYPTED) {
      throw new CipherOperationException("Expected EXTERNAL_ENCRYPTED credential");
    }
    String value = encrypted.getValue();
    if (value == null || value.isEmpty() || isWorkerWrappedValue(value)) {
      throw new CipherOperationException("Invalid encrypted external credential format");
    }
    byte[] cipherBytes = decodeBase64Strict(value);
    byte[] associatedData = buildUserCredentialAssociatedData(userId);
    byte[] plainBytes = cipher.decrypt(cipherBytes, associatedData);
    ExternalCredentialPayload payload;
    try {
      payload = GSON.fromJson(new String(plainBytes, StandardCharsets.UTF_8),
          ExternalCredentialPayload.class);
    } catch (JsonParseException e) {
      throw new CipherOperationException("Malformed encrypted external credential payload", e);
    }
    if (payload == null || !payload.isValid(clock)) {
      throw new CipherOperationException("Invalid or expired encrypted external credential");
    }
    return new Credential(payload.token, Credential.CredentialType.EXTERNAL);
  }

  @Override
  public WrappedWorkerCredential wrapForWorker(WorkerScope scope, String userId, Credential inner,
      WorkerWrapContext context) throws CipherException {
    requireEncryptionEnabled();
    Objects.requireNonNull(scope, "scope");
    Objects.requireNonNull(inner, "inner");
    Objects.requireNonNull(context, "context");
    validateUserId(userId);
    String innerValue = inner.getValue();
    if (innerValue == null || innerValue.isEmpty()) {
      throw new CipherOperationException("Inner credential value must not be empty");
    }
    if (inner.getType() == Credential.CredentialType.EXTERNAL_BEARER) {
      throw new CipherOperationException(
          "Raw EXTERNAL_BEARER credentials must be user-bound encrypted before worker wrapping");
    }
    if (isWorkerWrappedValue(innerValue)) {
      throw new CipherOperationException("Cannot double-wrap an already worker-wrapped credential");
    }
    long now = clock.millis();
    if (context.getExpiryEpochMs() <= now) {
      throw new CipherOperationException("Worker envelope expiry must be in the future");
    }

    // Verify and re-wrap EXTERNAL_ENCRYPTED inner credentials with the worker envelope's expiry
    // so long tasks/previews do not expire mid-run and both envelopes expire together.
    if (inner.getType() == Credential.CredentialType.EXTERNAL_ENCRYPTED) {
      Credential decryptedInner = unwrapExternalCredential(userId, inner);
      long innerTtlMs = Math.max(1L, context.getExpiryEpochMs() - now);
      innerValue = wrapExternalCredential(userId, decryptedInner.getValue(), innerTtlMs).getValue();
    }

    WorkerEnvelopePayload payload = new WorkerEnvelopePayload(
        WORKER_PAYLOAD_VERSION,
        inner.getType().name(),
        innerValue,
        context.getExpiryEpochMs(),
        context.getNamespace(),
        context.getTaskId());
    byte[] plainBytes = GSON.toJson(payload).getBytes(StandardCharsets.UTF_8);
    byte[] associatedData = buildWorkerEnvelopeAssociatedData(scope, userId);
    String encodedCiphertext = cipher.encryptToBase64(plainBytes, associatedData);
    String wireValue = scope.getWireEnvelopePrefix() + encodedCiphertext;
    Credential.CredentialType wireType = inner.getType() == Credential.CredentialType.INTERNAL
        ? Credential.CredentialType.INTERNAL
        : Credential.CredentialType.EXTERNAL_ENCRYPTED;
    return new WrappedWorkerCredential(wireType, wireValue, scope);
  }

  @Override
  public UnwrappedWorkerCredential unwrapForWorker(String userId, String wrappedValue)
      throws CipherException {
    requireEncryptionEnabled();
    validateUserId(userId);
    Objects.requireNonNull(wrappedValue, "wrappedValue");
    if (!isWorkerWrappedValue(wrappedValue)) {
      throw new CipherOperationException("Value is not a valid w1 worker credential envelope");
    }

    String remainder = wrappedValue.substring(WORKER_ENVELOPE_PREFIX.length());
    int colonIdx = remainder.indexOf(':');
    if (colonIdx <= 0 || colonIdx >= remainder.length() - 1) {
      throw new CipherOperationException("Malformed w1 worker credential envelope");
    }
    String roleCode = remainder.substring(0, colonIdx);
    String encodedCiphertext = remainder.substring(colonIdx + 1);
    WorkerScope scope = WorkerScope.fromWireCode(roleCode)
        .orElseThrow(() -> new CipherOperationException("Unknown worker envelope role code"));

    byte[] cipherBytes = decodeBase64Strict(encodedCiphertext);
    byte[] associatedData = buildWorkerEnvelopeAssociatedData(scope, userId);
    byte[] plainBytes = cipher.decrypt(cipherBytes, associatedData);

    WorkerEnvelopePayload payload;
    try {
      payload = GSON.fromJson(new String(plainBytes, StandardCharsets.UTF_8),
          WorkerEnvelopePayload.class);
    } catch (JsonParseException e) {
      throw new CipherOperationException("Malformed worker envelope payload", e);
    }
    if (payload == null || !payload.isValid(clock)) {
      throw new CipherOperationException("Invalid or expired worker envelope payload");
    }

    Credential.CredentialType innerType;
    try {
      innerType = Credential.CredentialType.valueOf(payload.credentialType);
    } catch (IllegalArgumentException e) {
      throw new CipherOperationException("Unknown inner credential type in worker envelope", e);
    }
    if (isWorkerWrappedValue(payload.credentialValue)) {
      throw new CipherOperationException("Nested worker envelope is not allowed");
    }

    return new UnwrappedWorkerCredential(scope, new Credential(payload.credentialValue, innerType),
        payload.expiryEpochMs, payload.namespace, payload.taskId);
  }

  @Override
  public boolean isWorkerWrappedValue(String credentialValue) {
    return Objects.requireNonNull(credentialValue, "credentialValue")
        .startsWith(WORKER_ENVELOPE_PREFIX);
  }

  /**
   * Returns {@code true} if user credential encryption is enabled by either the legacy
   * {@link SConfiguration} flag ({@link Authentication#USER_CREDENTIAL_ENCRYPTION_ENABLED}, which
   * takes precedence in {@code UserCredentialAeadCipherProvider} regardless of the
   * {@link CConfiguration} cipher name) or a non-{@code NONE} cipher configured in
   * {@link CConfiguration} ({@link Encryption#USER_CREDENTIAL_ENCRYPTION_CIPHER_NAME}).
   */
  private static boolean resolveEncryptionEnabled(CConfiguration cConf, SConfiguration sConf) {
    if (sConf.getBoolean(Authentication.USER_CREDENTIAL_ENCRYPTION_ENABLED, false)) {
      return true;
    }
    String cipherName = cConf.getTrimmed(Encryption.USER_CREDENTIAL_ENCRYPTION_CIPHER_NAME);
    return cipherName != null
        && !cipherName.isEmpty()
        && !NOOP_CIPHER_NAME.equalsIgnoreCase(cipherName);
  }

  /**
   * Fails closed if encryption is disabled.
   */
  private void requireEncryptionEnabled() throws CipherOperationException {
    if (!encryptionEnabled) {
      throw new CipherOperationException(
          "Credential AEAD encryption is disabled; operation rejected fail-closed");
    }
  }

  /**
   * Validates that {@code userId} is non-empty and free of ASCII control characters without
   * altering case or whitespace (preserving verbatim UTF-8 identity binding).
   */
  private void validateUserId(String userId) throws CipherOperationException {
    Objects.requireNonNull(userId, "userId");
    if (userId.isEmpty()) {
      throw new CipherOperationException("User ID must not be empty");
    }
    for (int i = 0; i < userId.length(); i++) {
      char c = userId.charAt(i);
      if (c <= 0x1F || c == 0x7F) {
        throw new CipherOperationException("User ID contains illegal control characters");
      }
    }
  }

  /**
   * Builds deterministic length-prefixed associated data for user-bound encrypted external
   * credentials: {@code v1|user-cred|<utf8ByteLen(userId)>:<userId>}.
   */
  private byte[] buildUserCredentialAssociatedData(String userId) {
    return buildLengthPrefixedAd(USER_CREDENTIAL_AD_PREFIX, userId);
  }

  /**
   * Builds deterministic length-prefixed associated data for worker-wrapped envelopes:
   * {@code v1|worker-wrap|<role>|<utf8ByteLen(userId)>:<userId>}.
   */
  private byte[] buildWorkerEnvelopeAssociatedData(WorkerScope scope, String userId) {
    return buildLengthPrefixedAd(WORKER_ENVELOPE_AD_PREFIX + scope.getWireCode() + "|", userId);
  }

  /**
   * Concatenates {@code prefix + utf8Bytes.length + ":"} with verbatim {@code userId} UTF-8 bytes.
   */
  private byte[] buildLengthPrefixedAd(String prefix, String userId) {
    byte[] userBytes = userId.getBytes(StandardCharsets.UTF_8);
    byte[] headerBytes = (prefix + userBytes.length + ":").getBytes(StandardCharsets.UTF_8);
    byte[] ad = new byte[headerBytes.length + userBytes.length];
    System.arraycopy(headerBytes, 0, ad, 0, headerBytes.length);
    System.arraycopy(userBytes, 0, ad, headerBytes.length, userBytes.length);
    return ad;
  }

  /**
   * Decodes Base64 strictly and converts malformed inputs into {@link CipherOperationException}.
   */
  private byte[] decodeBase64Strict(String base64) throws CipherOperationException {
    try {
      return Base64.getDecoder().decode(base64);
    } catch (IllegalArgumentException e) {
      throw new CipherOperationException("Invalid Base64 ciphertext", e);
    }
  }

  /**
   * Compact JSON representation serialized inside a user-bound {@code EXTERNAL_ENCRYPTED} AEAD
   * envelope so every encrypted external credential enforces an authenticated TTL.
   */
  private static final class ExternalCredentialPayload {
    @SerializedName("v")
    private final int version;
    @SerializedName("t")
    private final String token;
    @SerializedName("exp")
    private final long expiryEpochMs;

    private ExternalCredentialPayload(int version, String token, long expiryEpochMs) {
      this.version = version;
      this.token = token;
      this.expiryEpochMs = expiryEpochMs;
    }

    /**
     * Returns {@code true} if the payload matches the expected schema version, carries a non-empty
     * token, and has not expired relative to {@code clock}.
     */
    private boolean isValid(Clock clock) {
      return version == EXTERNAL_PAYLOAD_VERSION
          && token != null && !token.isEmpty()
          && clock.millis() <= expiryEpochMs;
    }
  }

  /**
   * Compact JSON representation serialized inside a {@code w1:} worker AEAD envelope.
   */
  private static final class WorkerEnvelopePayload {
    @SerializedName("v")
    private final int version;
    @SerializedName("t")
    private final String credentialType;
    @SerializedName("c")
    private final String credentialValue;
    @SerializedName("exp")
    private final long expiryEpochMs;
    @SerializedName("ns")
    private final String namespace;
    @SerializedName("tid")
    private final String taskId;

    private WorkerEnvelopePayload(int version, String credentialType, String credentialValue,
        long expiryEpochMs, String namespace, String taskId) {
      this.version = version;
      this.credentialType = credentialType;
      this.credentialValue = credentialValue;
      this.expiryEpochMs = expiryEpochMs;
      this.namespace = namespace;
      this.taskId = taskId;
    }

    /**
     * Returns {@code true} if all required envelope fields are present with the expected schema
     * version and the envelope has not expired relative to {@code clock}.
     */
    private boolean isValid(Clock clock) {
      return version == WORKER_PAYLOAD_VERSION
          && credentialType != null && !credentialType.isEmpty()
          && credentialValue != null && !credentialValue.isEmpty()
          && namespace != null && !namespace.isEmpty()
          && taskId != null && !taskId.isEmpty()
          && clock.millis() <= expiryEpochMs;
    }
  }
}
