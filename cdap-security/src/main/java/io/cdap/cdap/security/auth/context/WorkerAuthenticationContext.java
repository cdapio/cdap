/*
 * Copyright © 2021-2026 Cask Data, Inc.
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
import io.cdap.cdap.common.security.auth.WorkerRoleTokenSupplier;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import java.io.IOException;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Authentication context for untrusted worker pods ({@code TaskWorker} and {@code PreviewRunner}).
 *
 * <p>Propagates the active request's wrapped credential from {@link SecurityRequestContext} when
 * present; otherwise acquires a signed worker role token from the co-located sidecar via
 * {@link WorkerRoleTokenSupplier}.
 */
public class WorkerAuthenticationContext implements AuthenticationContext {

  private static final Logger LOG = LoggerFactory.getLogger(WorkerAuthenticationContext.class);

  /**
   * Legacy placeholder retained strictly during Phase 2 dual-accept before deletion in Phase 4.
   */
  public static final String EMPTY_WORKER_CREDENTIAL = "empty-worker-user-credential";

  private static final Principal EMPTY_PRINCIPAL = new Principal("empty-worker-user-id",
      Principal.PrincipalType.USER,
      new Credential(EMPTY_WORKER_CREDENTIAL,
          Credential.CredentialType.INTERNAL));

  @Nullable
  private volatile WorkerRoleTokenSupplier workerRoleTokenSupplier;

  /**
   * Default constructor used by Guice.
   */
  @Inject
  WorkerAuthenticationContext() {
  }

  /**
   * Optionally injects the pod's singleton {@link WorkerRoleTokenSupplier}.
   *
   * @param workerRoleTokenSupplier sidecar worker role token supplier
   */
  @Inject(optional = true)
  void setWorkerRoleTokenSupplier(@Nullable WorkerRoleTokenSupplier workerRoleTokenSupplier) {
    this.workerRoleTokenSupplier = workerRoleTokenSupplier;
  }

  @Override
  public Principal getPrincipal() {
    String userId = SecurityRequestContext.getUserId();
    Credential userCredential = SecurityRequestContext.getUserCredential();
    if (userId != null && userCredential != null) {
      return new Principal(userId, Principal.PrincipalType.USER, userCredential);
    }
    WorkerRoleTokenSupplier supplier = workerRoleTokenSupplier;
    if (supplier != null) {
      try {
        return supplier.getRolePrincipal();
      } catch (IOException e) {
        LOG.debug("Sidecar worker role token unavailable: {}", e.getMessage());
      }
    }
    return EMPTY_PRINCIPAL;
  }
}
