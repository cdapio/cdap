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
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import java.io.IOException;
import javax.annotation.Nullable;

/**
 * Issues a short-lived user credential when an already-verified {@link CallerTrustTier#SYSTEM}
 * service hop impersonates a target user (e.g. via {@code X-CDAP-Impersonation-User}).
 */
public interface ImpersonationCredentialIssuer {

  /**
   * Issues a short-lived {@code EXTERNAL} or encrypted {@code EXTERNAL_ENCRYPTED}
   * {@link Credential} for {@code impersonatedUser}, or returns {@code null} when internal
   * authentication / signing is disabled.
   *
   * @param impersonatedUser trimmed non-empty target username
   * @return issued user credential, or {@code null} when signing is inactive
   * @throws UnauthorizedException if cross-user impersonation is forbidden under the active
   *     authentication configuration or runtime profile
   * @throws IOException if signing or encrypting the impersonation credential fails
   */
  @Nullable
  Credential issueImpersonationCredential(String impersonatedUser)
      throws UnauthorizedException, IOException;
}
