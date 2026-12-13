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

package io.cdap.cdap.security.auth.context;

import com.google.inject.Inject;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.internal.remote.InternalAuthenticator;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Principal;
import java.util.Objects;
import java.util.function.BiConsumer;

/**
 * Master-service {@link InternalAuthenticator} that always signs a fresh {@code INTERNAL} token
 * for the local master service identity without reading or propagating end-user
 * {@code SecurityRequestContext} state.
 */
final class SystemInternalAuthenticator implements InternalAuthenticator {

  private static final long TOKEN_TTL_MS = 5L * 60L * 1000L;

  private final SystemInternalTokenIssuer tokenIssuer;

  /**
   * Package-private Guice constructor.
   *
   * @param tokenIssuer shared system token issuer
   */
  @Inject
  SystemInternalAuthenticator(SystemInternalTokenIssuer tokenIssuer) {
    this.tokenIssuer = Objects.requireNonNull(tokenIssuer, "tokenIssuer");
  }

  @Override
  public void applyInternalAuthenticationHeaders(BiConsumer<String, String> setHeader) {
    Principal systemPrincipal = tokenIssuer.mintSystemPrincipal(TOKEN_TTL_MS);
    Credential credential = Objects.requireNonNull(systemPrincipal.getFullCredential(),
        "systemPrincipal credential");
    setHeader.accept(Constants.Security.Headers.USER_ID, systemPrincipal.getName());
    setHeader.accept(Constants.Security.Headers.RUNTIME_TOKEN,
        credential.getType().getQualifiedName() + " " + credential.getValue());
  }
}
