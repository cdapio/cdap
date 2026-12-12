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

package io.cdap.cdap.internal.app.runtime.monitor;

import com.google.common.annotations.VisibleForTesting;
import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.cdap.cdap.config.Config;
import io.cdap.cdap.config.ConfigNotFoundException;
import io.cdap.cdap.config.ConfigStore;
import io.cdap.cdap.proto.id.NamespaceId;
import io.netty.buffer.ByteBuf;
import java.nio.charset.StandardCharsets;
import java.util.Collections;

/**
 * Persists and validates extra runtime callback allowlist rules in {@link ConfigStore}.
 */
@Singleton
public final class RuntimeCallbackAllowlistStore {

  @VisibleForTesting
  public static final int MAX_EXTRA_RULES_BODY_BYTES = 64 * 1024;

  private static final String CONFIG_TYPE = "runtime.allowlist";
  private static final String CONFIG_NAME = "extra";
  private static final String RULES_PROPERTY = "rules";
  private static final String EMPTY_RULES_JSON = "[]";

  private final ConfigStore configStore;

  @Inject
  public RuntimeCallbackAllowlistStore(ConfigStore configStore) {
    this.configStore = configStore;
  }

  /**
   * Returns the stored extra runtime callback allowlist rules as a JSON array string, or
   * {@code "[]"} if none are configured.
   */
  public String getRulesJson() {
    try {
      Config config = configStore.get(
          NamespaceId.SYSTEM.getNamespace(), CONFIG_TYPE, CONFIG_NAME);
      String rules = config.getProperties().get(RULES_PROPERTY);
      return rules == null || rules.trim().isEmpty() ? EMPTY_RULES_JSON : rules;
    } catch (ConfigNotFoundException e) {
      return EMPTY_RULES_JSON;
    }
  }

  /**
   * Validates the size, JSON syntax, and safety constraints of the request body and replaces the
   * stored extra runtime callback allowlist rules.
   *
   * @param body HTTP request body containing a JSON array of extra allowlist rules
   * @throws IllegalArgumentException if the body exceeds {@value #MAX_EXTRA_RULES_BODY_BYTES}
   *     bytes or fails allowlist validation
   */
  public void replaceRules(ByteBuf body) {
    int bodyBytes = body.readableBytes();
    if (bodyBytes > MAX_EXTRA_RULES_BODY_BYTES) {
      throw new IllegalArgumentException(String.format(
          "Runtime callback allowlist request body exceeds maximum size of %d bytes (got %d)",
          MAX_EXTRA_RULES_BODY_BYTES, bodyBytes));
    }
    String normalizedJson = RuntimeCallbackAllowlist.validateAndNormalizeRulesJson(
        body.toString(StandardCharsets.UTF_8));
    configStore.createOrUpdate(NamespaceId.SYSTEM.getNamespace(), CONFIG_TYPE,
        new Config(CONFIG_NAME, Collections.singletonMap(RULES_PROPERTY, normalizedJson)));
  }
}
