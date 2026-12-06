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

/**
 * {@link CredentialVerifier} for {@link ChannelAuthenticationMode#USER_PROGRAM_SERVICE} servers
 * (non-system-namespace user {@code ServiceHttpServer} and {@code SparkHttpServiceServer}).
 *
 * <p>Never populates a control-plane {@link Credential} on the
 * returned {@link VerifiedCaller} so user-written HTTP handlers cannot harvest or replay caller
 * credentials.
 */
public final class UserProgramServiceVerifier implements CredentialVerifier {

  @Override
  public VerifiedCaller verify(AuthenticationRequest request, EndpointAuthRule rule) {
    String userId = request.getUserId();
    String trimmedUserId = userId == null ? "" : userId.trim();
    if (trimmedUserId.isEmpty()) {
      return new VerifiedCaller.Builder(CallerTrustTier.ANONYMOUS, "")
          .setUserIp(request.getUserIp())
          .build();
    }
    // Intentionally omit credentials so user-namespace services cannot replay caller credentials.
    return new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, trimmedUserId)
        .setUserIp(request.getUserIp())
        .build();
  }
}
