/*
 * Copyright © 2022 Cask Data, Inc.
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

package io.cdap.cdap.spi.events;

import java.util.Collections;
import java.util.Map;

/**
 * Interface for an {@link EventWriter} context
 */
public interface EventWriterContext {

  /**
   * Returns a map of string key value properties
   *
   * @return {@link Map<String, String>}
   */
  Map<String, String> getProperties();

  /**
   * Returns HTTP authentication headers to attach to remote token-endpoint requests.
   * Implementations may mint short-lived credentials lazily on each call.
   *
   * @return map of HTTP header names to values for remote token-endpoint authentication
   */
  default Map<String, String> getTokenEndpointAuthHeaders() {
    return Collections.emptyMap();
  }
}
