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

import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.common.conf.Constants;
import java.util.Collections;
import javax.annotation.Nullable;

/**
 * Shared helper for emitting HTTP authentication and authorization rejection metrics.
 */
public final class AuthMetricsUtil {

  private AuthMetricsUtil() {
  }

  /**
   * Emits a rejection counter metric tagged with {@code reason} when a metrics service is present.
   *
   * @param metricsCollectionService optional metrics collection service
   * @param reason machine-readable rejection reason tag
   */
  public static void recordRejection(@Nullable MetricsCollectionService metricsCollectionService,
      String reason) {
    if (metricsCollectionService != null) {
      metricsCollectionService.getContext(Collections.singletonMap(
              Constants.Metrics.Authorization.AUTH_REJECT_REASON_TAG, reason))
          .increment(Constants.Metrics.Authorization.AUTH_REJECTED, 1L);
    }
  }
}
