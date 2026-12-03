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

package io.cdap.cdap.internal.app.worker;

import com.google.common.base.Preconditions;
import com.google.gson.Gson;
import com.google.gson.TypeAdapter;
import com.google.gson.TypeAdapterFactory;
import com.google.gson.reflect.TypeToken;
import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonWriter;
import java.io.IOException;

/**
 * Gson {@link TypeAdapterFactory} for {@link AppConfigUpdateRequest} that validates required
 * fields upon deserialization.
 */
public final class AppConfigUpdateRequestTypeAdapterFactory implements TypeAdapterFactory {

  @Override
  public <T> TypeAdapter<T> create(Gson gson, TypeToken<T> type) {
    if (!AppConfigUpdateRequest.class.isAssignableFrom(type.getRawType())) {
      return null;
    }
    TypeAdapter<T> delegate = gson.getDelegateAdapter(this, type);
    return new TypeAdapter<T>() {
      @Override
      public void write(JsonWriter out, T value) throws IOException {
        delegate.write(out, value);
      }

      @Override
      public T read(JsonReader in) throws IOException {
        T value = delegate.read(in);
        if (value != null) {
          AppConfigUpdateRequest request = (AppConfigUpdateRequest) value;
          Preconditions.checkArgument(request.getAppId() != null,
              "Invalid AppConfigUpdateRequest: appId must not be null.");
          Preconditions.checkArgument(request.getArtifactId() != null,
              "Invalid AppConfigUpdateRequest: artifactId must not be null.");
          Preconditions.checkArgument(request.getApplicationClass() != null,
              "Invalid AppConfigUpdateRequest: applicationClass must not be null.");
          Preconditions.checkArgument(request.getAppSpec() != null,
              "Invalid AppConfigUpdateRequest: appSpec must not be null.");
          Preconditions.checkArgument(request.getUpdateActions() != null,
              "Invalid AppConfigUpdateRequest: updateActions must not be null.");
          Preconditions.checkArgument(request.getAllowedArtifactScopes() != null,
              "Invalid AppConfigUpdateRequest: allowedArtifactScopes must not be null.");
        }
        return value;
      }
    };
  }
}
