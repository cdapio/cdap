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

package io.cdap.cdap.data2.datafabric.dataset.service;

import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.ImpersonationCredentialIssuer;
import io.cdap.cdap.common.security.auth.InternalCallAuthorizer;
import io.cdap.cdap.common.security.auth.InternalSystemContextRunner;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.netty.handler.codec.http.HttpRequest;
import java.util.List;
import java.util.Objects;

/**
 * Enforces {@code SYSTEM}-only admission and binds the target impersonated user into both
 * {@code SecurityRequestContext} and {@code VerifiedCallerContext} via
 * {@link InternalSystemContextRunner#runAsExternalUser} whenever an internal
 * {@link DatasetService} request carries {@link Constants.Security.Headers#IMPERSONATION_USER}.
 *
 * <p>Binding the impersonated principal for the duration of the downstream service call ensures
 * every primary and secondary authorization check (owner checks, dataset type/module checks,
 * system-dataset read exemptions, and admin operation executor propagation) executes consistently
 * as the impersonated user rather than as {@code SYSTEM}.
 */
final class DatasetImpersonationEnforcer {

  private final InternalCallAuthorizer internalCallAuthorizer;
  private final ImpersonationCredentialIssuer credentialIssuer;
  private final InternalSystemContextRunner contextRunner;

  /**
   * Functional interface for a checked value-returning service operation.
   *
   * @param <T> return value type
   */
  @FunctionalInterface
  interface CheckedCallable<T> {
    T call() throws Exception;
  }

  /**
   * Functional interface for a checked void service operation.
   */
  @FunctionalInterface
  interface CheckedRunnable {
    void run() throws Exception;
  }

  /**
   * Creates a {@link DatasetImpersonationEnforcer}.
   *
   * @param internalCallAuthorizer authorizer verifying the hop originated from {@code SYSTEM}
   * @param credentialIssuer issuer minting short-lived user credentials for permitted
   *     impersonation hops
   * @param contextRunner runner scoping {@code VerifiedCallerContext} and
   *     {@code SecurityRequestContext} to the impersonated external user
   */
  DatasetImpersonationEnforcer(InternalCallAuthorizer internalCallAuthorizer,
      ImpersonationCredentialIssuer credentialIssuer,
      InternalSystemContextRunner contextRunner) {
    this.internalCallAuthorizer = Objects.requireNonNull(internalCallAuthorizer,
        "internalCallAuthorizer");
    this.credentialIssuer = Objects.requireNonNull(credentialIssuer, "credentialIssuer");
    this.contextRunner = Objects.requireNonNull(contextRunner, "contextRunner");
  }

  /**
   * Rejects requests carrying {@link Constants.Security.Headers#IMPERSONATION_USER} on bulk or
   * listing endpoints where cross-user impersonation is disallowed.
   *
   * @param request inbound HTTP request
   * @throws UnauthorizedException if the impersonation header is present
   */
  void rejectImpersonation(HttpRequest request) throws UnauthorizedException {
    if (request.headers().contains(Constants.Security.Headers.IMPERSONATION_USER)) {
      throw new UnauthorizedException(
          "Impersonation header is not permitted on bulk or listing dataset endpoints");
    }
  }

  /**
   * Executes {@code action}, binding the impersonated principal into both
   * {@code SecurityRequestContext} and {@code VerifiedCallerContext} when {@code request} carries
   * {@link Constants.Security.Headers#IMPERSONATION_USER}.
   *
   * @param request inbound HTTP request
   * @param action downstream service operation to execute
   * @param <T> result type
   * @return result of {@code action}
   * @throws Exception if impersonation is unauthorized, credential issuance fails, or
   *     {@code action} throws
   */
  <T> T executeWithImpersonation(HttpRequest request, CheckedCallable<T> action) throws Exception {
    if (!request.headers().contains(Constants.Security.Headers.IMPERSONATION_USER)) {
      return action.call();
    }
    internalCallAuthorizer.requireTier(CallerTrustTier.SYSTEM);
    List<String> values = request.headers().getAll(Constants.Security.Headers.IMPERSONATION_USER);
    if (values.size() != 1) {
      throw new UnauthorizedException("Forbidden");
    }
    String rawUser = values.get(0);
    String impersonatedUser = rawUser == null ? "" : rawUser.trim();
    if (impersonatedUser.isEmpty()) {
      throw new UnauthorizedException("Forbidden");
    }

    Credential credential = credentialIssuer.issueImpersonationCredential(impersonatedUser);
    return contextRunner.runAsExternalUser(impersonatedUser, credential, action::call);
  }

  /**
   * Executes a void {@code action} under the impersonated principal context when {@code request}
   * carries {@link Constants.Security.Headers#IMPERSONATION_USER}.
   *
   * @param request inbound HTTP request
   * @param action downstream service operation to execute
   * @throws Exception if impersonation is unauthorized, credential issuance fails, or
   *     {@code action} throws
   */
  void runWithImpersonation(HttpRequest request, CheckedRunnable action) throws Exception {
    executeWithImpersonation(request, () -> {
      action.run();
      return null;
    });
  }
}
