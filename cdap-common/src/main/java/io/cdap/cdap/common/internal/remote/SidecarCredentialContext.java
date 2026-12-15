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

import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.utils.GcpMetadataTaskContextUtil;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The worker's namespaced credential, held by the metadata sidecar.
 */
final class SidecarCredentialContext implements NamespaceCredentialContext {

  private static final Logger LOG = LoggerFactory.getLogger(SidecarCredentialContext.class);

  private final CConfiguration cConf;
  // Set when the credential can't be cleared, so the worker takes no more work and restarts.
  private final AtomicBoolean mustRestart;
  // True while the current lease was started or refreshed under an authenticated user credential.
  private volatile boolean hasUserCredential;

  SidecarCredentialContext(CConfiguration cConf, AtomicBoolean mustRestart) {
    this.cConf = cConf;
    this.mustRestart = mustRestart;
  }

  /**
   * Clears the sidecar's context before setting it. A previous lease may not have cleared it
   * (for example, the worker crashed mid-lease while the sidecar kept running), and setting the
   * context alone does not reset all of the sidecar's per-namespace state.
   */
  @Override
  public void initialize(NamespaceId namespace) throws IOException {
    initialize(namespace, null);
  }

  @Override
  public void initialize(NamespaceId namespace, @Nullable String taskId) throws IOException {
    hasUserCredential = false;
    GcpMetadataTaskContextUtil.clearGcpMetadataTaskContext(cConf);
    GcpMetadataTaskContextUtil.setGcpMetadataTaskContext(namespace, cConf, taskId);
    hasUserCredential = SecurityRequestContext.getUserCredential() != null;
  }

  /**
   * Updates the sidecar with the joining task's user context. The sidecar verifies a different
   * user's access before overwriting the active context, so a rejected refresh leaves running
   * tasks untouched. Synchronized so concurrent joins update the sidecar one at a time.
   */
  @Override
  public synchronized void refresh(NamespaceId namespace) throws IOException {
    refresh(namespace, null);
  }

  @Override
  public synchronized void refresh(NamespaceId namespace, @Nullable String taskId)
      throws IOException {
    if (SecurityRequestContext.getUserCredential() == null) {
      if (hasUserCredential) {
        throw new IllegalStateException(String.format(
            "Request without a user credential cannot join namespace '%s' while leased under"
                + " an authenticated user context", namespace.getNamespace()));
      }
      return;
    }
    GcpMetadataTaskContextUtil.setGcpMetadataTaskContext(namespace, cConf, taskId);
    hasUserCredential = true;
  }

  @Override
  public void clear() {
    hasUserCredential = false;
    try {
      GcpMetadataTaskContextUtil.clearGcpMetadataTaskContext(cConf);
    } catch (IOException e) {
      // Nothing upstream handles this, so restart the idle worker rather than keep the
      // credential.
      LOG.error("Failed to clear namespace credential after lease ended; restarting task worker.",
          e);
      mustRestart.set(true);
    }
  }
}
