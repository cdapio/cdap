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

package io.cdap.cdap.common.metadata;

import java.io.IOException;
import javax.annotation.Nullable;

/**
 * An {@link IOException} from metadata storage carrying the backend HTTP status code so internal
 * callers (such as metadata rebuild) can classify retryable vs. permanent failures without
 * reflecting backend status codes to external HTTP clients.
 */
public class MetadataStorageException extends IOException {

  private final int statusCode;

  public MetadataStorageException(String message, @Nullable Throwable cause, int statusCode) {
    super(message, cause);
    this.statusCode = statusCode;
  }

  public int getStatusCode() {
    return statusCode;
  }
}
