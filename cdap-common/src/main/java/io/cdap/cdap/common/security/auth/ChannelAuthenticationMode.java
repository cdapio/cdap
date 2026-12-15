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
 * Mandatory per-server authentication mode selected when constructing an HTTP server via
 * {@link io.cdap.cdap.common.http.CommonNettyHttpServiceFactory}.
 */
public enum ChannelAuthenticationMode {
  /**
   * Internal CDAP master/system service performing full cryptographic verification (HMAC
   * signatures, user-bound AEAD, worker envelope unwrapping, and resolved-handler endpoint policy
   * enforcement).
   */
  STRICT,

  /**
   * Internal service router ({@code InternalRouterService}) verifying caller credentials and
   * forwarding verified headers intact to allowlisted downstream services without stripping worker
   * envelope wrapping.
   */
  PROXY_PASSTHROUGH,

  /**
   * Untrusted task worker dispatch surface ({@code TaskWorkerService}) accepting wrapped task
   * requests and ready for asymmetric dispatch signing.
   */
  UNTRUSTED_WORKER_DISPATCH,

  /**
   * Isolated runtime server (Dataproc local TMS or Spark runtime servers) authenticating callers in
   * constant time against a run-bound or per-submission secret.
   */
  PER_RUN_TOKEN,

  /**
   * Local loopback-only server ({@code ArtifactLocalizerService} sidecar or in-process preview
   * dataset servers) enforcing a loopback bind address at startup.
   */
  LOOPBACK_LOCAL,

  /**
   * Non-system user program HTTP service ({@code ServiceHttpServer} / {@code SparkHttpServiceServer}
   * in user namespaces) that never receives control-plane credentials.
   */
  USER_PROGRAM_SERVICE
}
