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

package io.cdap.cdap.common.internal.remote;

import com.google.inject.Inject;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.security.auth.WorkerRoleTokenSupplier;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Principal;
import java.io.IOException;
import java.util.Objects;
import java.util.function.BiConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@link InternalAuthenticator} for worker pod background services ({@code TaskWorker} and
 * {@code PreviewRunner}) that authenticates outbound control-plane calls exclusively with the
 * pod's sidecar-issued worker role token and never reads {@code SecurityRequestContext}.
 */
public final class WorkerRoleInternalAuthenticator implements InternalAuthenticator {

  private static final Logger LOG =
      LoggerFactory.getLogger(WorkerRoleInternalAuthenticator.class);

  private final boolean internalAuthEnabled;
  private final WorkerRoleTokenSupplier roleTokenSupplier;

  /**
   * Creates a {@link WorkerRoleInternalAuthenticator}.
   *
   * @param cConf cluster configuration
   * @param roleTokenSupplier singleton sidecar role token supplier
   */
  @Inject
  public WorkerRoleInternalAuthenticator(CConfiguration cConf,
      WorkerRoleTokenSupplier roleTokenSupplier) {
    this.internalAuthEnabled = cConf.getBoolean(Constants.Security.INTERNAL_AUTH_ENABLED);
    this.roleTokenSupplier = Objects.requireNonNull(roleTokenSupplier, "roleTokenSupplier");
  }

  @Override
  public void applyInternalAuthenticationHeaders(BiConsumer<String, String> setHeader) {
    if (!internalAuthEnabled) {
      return;
    }
    try {
      Principal rolePrincipal = roleTokenSupplier.getRolePrincipal();
      Credential credential = rolePrincipal.getFullCredential();
      if (credential == null || credential.getValue() == null) {
        throw new IllegalStateException("Worker role principal is missing signed credential");
      }
      setHeader.accept(Constants.Security.Headers.USER_ID, rolePrincipal.getName());
      setHeader.accept(Constants.Security.Headers.RUNTIME_TOKEN,
          credential.getType().getQualifiedName() + " " + credential.getValue());
    } catch (IOException e) {
      LOG.debug("Failed to obtain worker role token from sidecar: {}", e.getMessage());
      throw new IllegalStateException("Unable to authenticate worker request via sidecar", e);
    }
  }
}
