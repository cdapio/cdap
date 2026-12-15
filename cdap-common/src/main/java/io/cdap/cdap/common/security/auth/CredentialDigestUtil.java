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

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import javax.annotation.Nullable;

/**
 * Shared domain-separated SHA-256 digest helpers used to derive stable, non-reversible cache
 * fingerprints for verified credentials across randomized AEAD ciphertexts.
 */
public final class CredentialDigestUtil {

  private static final String EXTERNAL_ENCRYPTED_DOMAIN = "external-encrypted\0";
  private static final String HMAC_EXTERNAL_DOMAIN = "hmac-external\0";
  private static final String RAW_CREDENTIAL_DOMAIN = "raw-credential\0";

  private CredentialDigestUtil() {
  }

  /**
   * Computes a domain-separated SHA-256 Base64 digest over a decrypted external bearer credential.
   *
   * @param plaintextValue decrypted external bearer token value
   * @return non-reversible Base64 SHA-256 digest
   */
  public static String sha256ExternalEncrypted(@Nullable String plaintextValue) {
    return sha256Base64(EXTERNAL_ENCRYPTED_DOMAIN, plaintextValue);
  }

  /**
   * Computes a domain-separated SHA-256 Base64 digest over a verified HMAC {@code EXTERNAL}
   * identity's username and sorted groups.
   *
   * @param username verified username
   * @param groups verified group claims
   * @return non-reversible Base64 SHA-256 digest
   */
  public static String sha256HmacExternal(String username, Collection<String> groups) {
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      digest.update(HMAC_EXTERNAL_DOMAIN.getBytes(StandardCharsets.UTF_8));
      digest.update(username.getBytes(StandardCharsets.UTF_8));
      List<String> sortedGroups = new ArrayList<>(groups);
      Collections.sort(sortedGroups);
      for (String group : sortedGroups) {
        digest.update((byte) 0);
        digest.update(group.getBytes(StandardCharsets.UTF_8));
      }
      return Base64.getEncoder().encodeToString(digest.digest());
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 unavailable", e);
    }
  }

  /**
   * Computes a domain-separated SHA-256 Base64 digest over a raw wire credential string.
   *
   * @param rawValue raw credential string
   * @return non-reversible Base64 SHA-256 digest
   */
  public static String sha256RawCredential(@Nullable String rawValue) {
    return sha256Base64(RAW_CREDENTIAL_DOMAIN, rawValue);
  }

  /**
   * Computes a SHA-256 Base64 digest prefixed by an explicit domain separator.
   */
  private static String sha256Base64(String domainPrefix, @Nullable String value) {
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      digest.update(domainPrefix.getBytes(StandardCharsets.UTF_8));
      if (value != null) {
        digest.update(value.getBytes(StandardCharsets.UTF_8));
      }
      return Base64.getEncoder().encodeToString(digest.digest());
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 unavailable", e);
    }
  }
}
