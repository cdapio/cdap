/*
 * Copyright © 2019-2026 Cask Data, Inc.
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

package io.cdap.cdap.logging.guice;

import com.google.inject.AbstractModule;
import com.google.inject.Inject;
import com.google.inject.Provider;
import com.google.inject.Scopes;
import com.google.inject.TypeLiteral;
import com.google.inject.name.Named;
import com.google.inject.name.Names;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.internal.remote.InternalAuthenticator;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.logging.LoggingContext;
import io.cdap.cdap.logging.appender.CompositeLogAppender;
import io.cdap.cdap.logging.appender.ExtensionLogAppender;
import io.cdap.cdap.logging.appender.LogAppender;
import io.cdap.cdap.logging.appender.remote.RemoteLogAppender;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.function.Predicate;

/**
 * A Guice module to provide bindings for {@link LogAppender} implementations. Depending on the
 * configuration, it either provides a {@link RemoteLogAppender} or a {@link CompositeLogAppender}
 * that combines {@link RemoteLogAppender} and {@link ExtensionLogAppender}.
 */
public class RemoteLogAppenderModule extends AbstractModule {

  private final Predicate<LoggingContext> loggingContextFilter;

  /**
   * Creates a {@link RemoteLogAppenderModule} forwarding all logging contexts.
   */
  public RemoteLogAppenderModule() {
    this(context -> true);
  }

  /**
   * Creates a {@link RemoteLogAppenderModule} forwarding only events whose {@link LoggingContext}
   * satisfies {@code loggingContextFilter}.
   *
   * @param loggingContextFilter predicate selecting logging contexts to forward
   */
  public RemoteLogAppenderModule(Predicate<LoggingContext> loggingContextFilter) {
    this.loggingContextFilter = Objects.requireNonNull(loggingContextFilter,
        "loggingContextFilter");
  }

  @Override
  protected void configure() {
    bind(new TypeLiteral<Predicate<LoggingContext>>() { })
        .annotatedWith(Names.named(RemoteLogAppender.LOGGING_CONTEXT_FILTER))
        .toInstance(loggingContextFilter);
    bind(RemoteLogAppender.class).toProvider(RemoteLogAppenderProvider.class).in(Scopes.SINGLETON);
    bind(ExtensionLogAppender.class).in(Scopes.SINGLETON);
    bind(LogAppender.class).toProvider(CompositeLogAppenderProvider.class).in(Scopes.SINGLETON);
  }

  /**
   * Explicitly provides {@link RemoteLogAppender} with the module's configured
   * {@link LoggingContext} filter and service-internal authenticator.
   */
  private static final class RemoteLogAppenderProvider implements Provider<RemoteLogAppender> {

    private final CConfiguration cConf;
    private final RemoteClientFactory remoteClientFactory;
    private final InternalAuthenticator serviceInternalAuthenticator;
    private final Predicate<LoggingContext> loggingContextFilter;

    @Inject
    RemoteLogAppenderProvider(CConfiguration cConf,
        RemoteClientFactory remoteClientFactory,
        @Named(Constants.Security.Authentication.SERVICE_INTERNAL_AUTHENTICATOR)
        InternalAuthenticator serviceInternalAuthenticator,
        @Named(RemoteLogAppender.LOGGING_CONTEXT_FILTER)
        Predicate<LoggingContext> loggingContextFilter) {
      this.cConf = cConf;
      this.remoteClientFactory = remoteClientFactory;
      this.serviceInternalAuthenticator = serviceInternalAuthenticator;
      this.loggingContextFilter = loggingContextFilter;
    }

    @Override
    public RemoteLogAppender get() {
      return new RemoteLogAppender(cConf, remoteClientFactory, serviceInternalAuthenticator,
          loggingContextFilter);
    }
  }

  /**
   * Provides {@link CompositeLogAppender} when the log publisher extension is enabled; otherwise
   * returns {@link RemoteLogAppender} alone without eagerly instantiating
   * {@link ExtensionLogAppender}.
   */
  private static final class CompositeLogAppenderProvider implements Provider<LogAppender> {

    private final RemoteLogAppender remoteLogAppender;
    private final Provider<ExtensionLogAppender> extensionLogAppenderProvider;
    private final CConfiguration cConf;

    @Inject
    CompositeLogAppenderProvider(RemoteLogAppender remoteLogAppender,
        Provider<ExtensionLogAppender> extensionLogAppenderProvider, CConfiguration cConf) {
      this.remoteLogAppender = remoteLogAppender;
      this.extensionLogAppenderProvider = extensionLogAppenderProvider;
      this.cConf = cConf;
    }

    @Override
    public LogAppender get() {
      if (!cConf.getBoolean(Constants.Logging.LOG_PUBLISHER_ENABLED)) {
        return remoteLogAppender;
      }

      List<LogAppender> appenders = Arrays.asList(
          remoteLogAppender, extensionLogAppenderProvider.get());
      return new CompositeLogAppender(appenders);
    }
  }
}
