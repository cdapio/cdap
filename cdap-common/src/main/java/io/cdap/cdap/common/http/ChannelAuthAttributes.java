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

package io.cdap.cdap.common.http;

import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.security.spi.authorization.AuditLogContext;
import io.cdap.cdap.security.spi.authorization.AuditLogRequest;
import io.netty.util.AttributeKey;
import java.util.Queue;

/**
 * Typed Netty {@link AttributeKey} constants shared across the 3-stage HTTP security and audit
 * channel handlers.
 */
final class ChannelAuthAttributes {

  static final AttributeKey<VerifiedCaller> VERIFIED_CALLER =
      AttributeKey.valueOf("CDAP_VERIFIED_CALLER");
  static final AttributeKey<Boolean> REQUEST_REJECTED =
      AttributeKey.valueOf("CDAP_REQUEST_REJECTED");
  static final AttributeKey<Boolean> GUARD_PASSED =
      AttributeKey.valueOf("CDAP_GUARD_PASSED");
  static final AttributeKey<Boolean> RESPONSE_STARTED =
      AttributeKey.valueOf("CDAP_RESPONSE_STARTED");
  static final AttributeKey<AuditLogRequest.Builder> AUDIT_LOG_REQ_BUILDER =
      AttributeKey.valueOf("CDAP_AUDIT_LOG_REQ_BUILDER");
  static final AttributeKey<String> AUDIT_LOG_USER_IP =
      AttributeKey.valueOf("CDAP_AUDIT_LOG_USER_IP");
  static final AttributeKey<Queue<AuditLogContext>> AUDIT_LOG_CONTEXT_QUEUE =
      AttributeKey.valueOf("CDAP_AUDIT_LOG_CONTEXT_QUEUE");

  private ChannelAuthAttributes() {
  }
}
