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

import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.spi.authentication.UnauthenticatedException;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Objects;
import javax.annotation.Nullable;

/**
 * {@link CredentialVerifier} for {@link ChannelAuthenticationMode#PER_RUN_TOKEN} servers
 * (Dataproc local {@code MessagingHttpService}, {@code ArtifactFetcherService},
 * {@code SparkDriverHttpService}, and {@code SparkExecutionService}).
 *
 * <p>Validates the presented secret in constant time via {@link MessageDigest#isEqual(byte[], byte[])}.
 */
public final class PerRunTokenVerifier implements CredentialVerifier {

  private static final String RUNTIME_LOCAL_PRINCIPAL = "runtime-local";

  private final byte[] expectedTokenUtf8;

  /**
   * Creates a {@link PerRunTokenVerifier} bound to the given non-empty per-run or per-submission
   * secret.
   *
   * @param expectedToken non-empty secret string expected in {@code X-CDAP-Runtime-Token}
   */
  public PerRunTokenVerifier(String expectedToken) {
    Objects.requireNonNull(expectedToken, "expectedToken");
    String trimmed = expectedToken.trim();
    if (trimmed.isEmpty()) {
      throw new IllegalArgumentException("Per-run token must not be empty");
    }
    this.expectedTokenUtf8 = trimmed.getBytes(StandardCharsets.UTF_8);
  }

  @Override
  public VerifiedCaller verify(AuthenticationRequest request, EndpointAuthRule rule)
      throws UnauthenticatedException, UnauthorizedException {
    String runtimeHeader = request.getRuntimeTokenHeader();
    String authHeader = request.getAuthorizationHeader();
    boolean runtimeHeaderBlank = isBlank(runtimeHeader);
    boolean authHeaderBlank = isBlank(authHeader);
    if (rule.isAllowAnonymous() && runtimeHeaderBlank && authHeaderBlank) {
      return new VerifiedCaller.Builder(CallerTrustTier.ANONYMOUS, "")
          .setUserIp(request.getUserIp())
          .build();
    }

    String presented = !runtimeHeaderBlank
        ? extractTokenValue(runtimeHeader)
        : extractTokenValue(authHeader);
    if (presented == null
        || !MessageDigest.isEqual(expectedTokenUtf8, presented.getBytes(StandardCharsets.UTF_8))) {
      throw new UnauthenticatedException("Unauthorized");
    }

    VerifiedCaller caller = new VerifiedCaller.Builder(
        CallerTrustTier.SYSTEM, RUNTIME_LOCAL_PRINCIPAL)
        .setCredential(new Credential(presented, Credential.CredentialType.INTERNAL))
        .setUserIp(request.getUserIp())
        .build();
    if (!rule.isAllowed(caller)) {
      throw new UnauthorizedException("Forbidden");
    }
    return caller;
  }

  /**
   * Extracts the token value from either {@code "<scheme> <value>"} or a bare secret header.
   */
  @Nullable
  private String extractTokenValue(@Nullable String header) {
    if (header == null) {
      return null;
    }
    String trimmed = header.trim();
    if (trimmed.isEmpty()) {
      return null;
    }
    int spaceIdx = trimmed.indexOf(' ');
    String value = (spaceIdx > 0 && spaceIdx < trimmed.length() - 1)
        ? trimmed.substring(spaceIdx + 1).trim()
        : trimmed;
    if (value.isEmpty()) {
      return null;
    }
    for (int i = 0; i < value.length(); i++) {
      char c = value.charAt(i);
      if (c <= 0x20 || c == 0x7F) {
        return null;
      }
    }
    return value;
  }

  /**
   * Returns {@code true} if {@code header} is {@code null} or contains only whitespace.
   */
  private boolean isBlank(@Nullable String header) {
    return header == null || header.trim().isEmpty();
  }
}
