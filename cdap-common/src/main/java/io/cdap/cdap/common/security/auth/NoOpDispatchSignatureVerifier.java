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

import com.google.inject.Inject;

/**
 * Default {@link DispatchSignatureVerifier} used prior to asymmetric worker dispatch keypair
 * distribution (b/573683695), when worker dispatch ports are gated by port-level NetworkPolicy.
 */
public final class NoOpDispatchSignatureVerifier implements DispatchSignatureVerifier {

  /**
   * Creates a no-op {@link DispatchSignatureVerifier}.
   */
  @Inject
  NoOpDispatchSignatureVerifier() {
  }

  @Override
  public void verifyDispatchSignature(AuthenticationRequest request) {
    // NetworkPolicy gates worker dispatch until asymmetric keypair mounting lands in b/573683695.
  }
}
