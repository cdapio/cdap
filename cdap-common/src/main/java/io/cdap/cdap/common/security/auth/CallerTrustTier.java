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

/**
 * Cryptographically verified trust tier of an inbound HTTP caller or authorization subject.
 */
public enum CallerTrustTier {
  /**
   * Internal CDAP master/system service authenticated with a signed {@code INTERNAL} token
   * (never the legacy {@code "runtime"} username).
   */
  SYSTEM,

  /**
   * Authenticated end user carrying either a direct Layer-1 credential or a verified worker-wrapped
   * Layer-2 credential.
   */
  EXTERNAL_USER,

  /**
   * Run-bound program runtime authenticated with a signed {@code RUNTIME} token carrying a
   * {@link io.cdap.cdap.proto.id.ProgramRunId} claim.
   */
  RUNTIME,

  /**
   * TaskWorker container authenticated with a sidecar-minted {@code TASK_WORKER} role token.
   */
  TASK_WORKER,

  /**
   * PreviewRunner container authenticated with a sidecar-minted {@code PREVIEW_RUNNER} role token.
   */
  PREVIEW_RUNNER,

  /**
   * Short-lived, read-only task delegation minted by AppFabric for credential-less background tasks
   * running on a TaskWorker.
   */
  TASK_DELEGATION,

  /**
   * Explicitly unauthenticated caller admitted on an {@code ALLOW_ANONYMOUS} endpoint. Presence of
   * this tier on a request thread causes system authentication contexts to fail closed rather than
   * minting a {@link #SYSTEM} credential.
   */
  ANONYMOUS
}
