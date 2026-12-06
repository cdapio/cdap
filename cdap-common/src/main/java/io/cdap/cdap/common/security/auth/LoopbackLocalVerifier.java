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

import io.cdap.cdap.security.spi.authentication.UnauthenticatedException;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.net.UnknownHostException;
import javax.annotation.Nullable;

/**
 * {@link CredentialVerifier} for {@link ChannelAuthenticationMode#LOOPBACK_LOCAL} servers
 * ({@code ArtifactLocalizerService} sidecar and in-process preview dataset servers).
 *
 * <p>Enforces fail-fast loopback bind address validation at server build time and verifies that
 * every peer connection originates from a loopback address.
 */
public final class LoopbackLocalVerifier implements CredentialVerifier {

  private static final String LOOPBACK_PRINCIPAL = "loopback-local";

  @Override
  public void validateBindAddress(@Nullable String bindHost) {
    if (bindHost == null || bindHost.trim().isEmpty()) {
      throw new IllegalStateException(
          "LOOPBACK_LOCAL server requires an explicit loopback bind address");
    }
    try {
      InetAddress[] addrs = InetAddress.getAllByName(bindHost.trim());
      if (addrs.length == 0) {
        throw new IllegalStateException(
            "Failed to resolve bind address for LOOPBACK_LOCAL server: " + bindHost);
      }
      for (InetAddress addr : addrs) {
        if (!addr.isLoopbackAddress()) {
          throw new IllegalStateException(
              "LOOPBACK_LOCAL server must bind strictly to a loopback address, got: " + bindHost);
        }
      }
    } catch (UnknownHostException e) {
      throw new IllegalStateException(
          "Failed to resolve bind address for LOOPBACK_LOCAL server: " + bindHost, e);
    }
  }

  @Override
  public VerifiedCaller verify(AuthenticationRequest request, EndpointAuthRule rule)
      throws UnauthenticatedException, UnauthorizedException {
    SocketAddress remote = request.getRemoteAddress();
    if (!(remote instanceof InetSocketAddress)) {
      throw new UnauthenticatedException("Unauthorized");
    }
    InetAddress peer = ((InetSocketAddress) remote).getAddress();
    if (peer == null || !peer.isLoopbackAddress()) {
      throw new UnauthenticatedException("Unauthorized");
    }

    VerifiedCaller caller = new VerifiedCaller.Builder(CallerTrustTier.SYSTEM, LOOPBACK_PRINCIPAL)
        .setUserIp(request.getUserIp())
        .build();
    if (!rule.isAllowed(caller)) {
      throw new UnauthorizedException("Forbidden");
    }
    return caller;
  }
}
