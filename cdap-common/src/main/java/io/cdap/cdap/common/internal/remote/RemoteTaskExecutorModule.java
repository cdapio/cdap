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

import com.google.inject.AbstractModule;

/**
 * Explicit Guice module binding {@link RemoteTaskExecutorFactory} to
 * {@link DefaultRemoteTaskExecutorFactory}.
 */
public final class RemoteTaskExecutorModule extends AbstractModule {

  @Override
  protected void configure() {
    bind(RemoteTaskExecutorFactory.class).to(DefaultRemoteTaskExecutorFactory.class);
  }

  @Override
  public boolean equals(Object o) {
    return o instanceof RemoteTaskExecutorModule;
  }

  @Override
  public int hashCode() {
    return RemoteTaskExecutorModule.class.hashCode();
  }
}
