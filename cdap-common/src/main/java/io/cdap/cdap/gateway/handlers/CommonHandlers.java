/*
 * Copyright © 2015-2019 Cask Data, Inc.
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

package io.cdap.cdap.gateway.handlers;

import com.google.inject.Inject;
import com.google.inject.Provider;
import com.google.inject.multibindings.Multibinder;
import io.cdap.cdap.common.healthcheck.VMInformationHandler;
import io.cdap.cdap.security.spi.authorization.ContextAccessEnforcer;
import io.cdap.http.HttpHandler;
import java.util.Objects;

/**
 * Adds bindings for common handlers.
 */
public class CommonHandlers {

  /**
   * Adds common handlers ({@link PingHandler}, {@link StackHandler}, and
   * {@link VMInformationHandler}) without binding a specific hosting service identity on
   * {@link StackHandler}.
   *
   * @param handlerBinder multibinder for the service's HTTP handlers
   */
  public static void add(Multibinder<HttpHandler> handlerBinder) {
    handlerBinder.addBinding().to(PingHandler.class);
    handlerBinder.addBinding().to(StackHandler.class);
    handlerBinder.addBinding().to(VMInformationHandler.class);
  }

  /**
   * Adds common handlers binding {@link StackHandler} to {@code serviceName} so thread-dump
   * authorization is enforced against the hosting service's identity rather than the untrusted
   * {@code {service-name}} path parameter.
   *
   * @param handlerBinder multibinder for the service's HTTP handlers
   * @param serviceName hosting CDAP system service name
   */
  public static void add(Multibinder<HttpHandler> handlerBinder, String serviceName) {
    Objects.requireNonNull(serviceName, "serviceName");
    handlerBinder.addBinding().to(PingHandler.class);
    handlerBinder.addBinding().toProvider(new StackHandlerProvider(serviceName));
    handlerBinder.addBinding().to(VMInformationHandler.class);
  }

  private static final class StackHandlerProvider implements Provider<HttpHandler> {

    private final String serviceName;
    @Inject
    private ContextAccessEnforcer contextAccessEnforcer;

    private StackHandlerProvider(String serviceName) {
      this.serviceName = serviceName;
    }

    @Override
    public HttpHandler get() {
      return new StackHandler(contextAccessEnforcer, serviceName);
    }
  }
}
