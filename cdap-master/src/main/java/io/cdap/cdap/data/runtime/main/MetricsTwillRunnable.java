/*
 * Copyright © 2017-2023 Cask Data, Inc.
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

package io.cdap.cdap.data.runtime.main;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.Service;
import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Scopes;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.DFSLocationModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.guice.KafkaClientModule;
import io.cdap.cdap.common.guice.NoOpAuditLogModule;
import io.cdap.cdap.common.guice.RemoteAuthenticatorModules;
import io.cdap.cdap.common.guice.ZkClientModule;
import io.cdap.cdap.common.guice.ZkDiscoveryModule;
import io.cdap.cdap.common.logging.LoggingContextAccessor;
import io.cdap.cdap.common.logging.ServiceLoggingContext;
import io.cdap.cdap.common.namespace.guice.NamespaceQueryAdminModule;
import io.cdap.cdap.common.twill.AbstractMasterTwillRunnable;
import io.cdap.cdap.data.runtime.DataFabricModules;
import io.cdap.cdap.data.runtime.DataSetsModules;
import io.cdap.cdap.data.runtime.SystemDatasetRuntimeModule;
import io.cdap.cdap.data2.audit.AuditModule;
import io.cdap.cdap.logging.appender.LogAppenderInitializer;
import io.cdap.cdap.logging.guice.KafkaLogAppenderModule;
import io.cdap.cdap.logging.guice.LogQueryRuntimeModule;
import io.cdap.cdap.logging.guice.LogReaderRuntimeModules;
import io.cdap.cdap.logging.service.LogQueryService;
import io.cdap.cdap.messaging.guice.client.DefaultMessagingClientModule;
import io.cdap.cdap.metrics.guice.MetricsClientRuntimeModule;
import io.cdap.cdap.metrics.guice.MetricsHandlerModule;
import io.cdap.cdap.metrics.guice.MetricsStoreModule;
import io.cdap.cdap.metrics.query.MetricsQueryService;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.context.AuthenticationContextModules;
import io.cdap.cdap.security.auth.verifier.SecurityStartupValidator;
import io.cdap.cdap.security.authorization.AuthorizationEnforcementModule;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.guice.HttpServerSecurityModule;
import io.cdap.cdap.security.impersonation.DefaultOwnerAdmin;
import io.cdap.cdap.security.impersonation.OwnerAdmin;
import io.cdap.cdap.security.impersonation.RemoteUGIProvider;
import io.cdap.cdap.security.impersonation.SecurityUtil;
import io.cdap.cdap.security.impersonation.UGIProvider;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.twill.api.TwillContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * TwillRunnable to run Metrics Service through twill.
 */
public class MetricsTwillRunnable extends AbstractMasterTwillRunnable {

  private static final Logger LOG = LoggerFactory.getLogger(MetricsTwillRunnable.class);

  private Injector injector;

  public MetricsTwillRunnable(String name, String cConfName, String hConfName) {
    super(name, cConfName, hConfName);
  }

  @Override
  protected Injector doInit(TwillContext context) {
    // Set the hostname of the machine so that cConf can be used to start internal services
    getCConfiguration().set(Constants.Metrics.ADDRESS, context.getHost().getCanonicalHostName());
    LOG.info("{} Setting host name to {}", name, context.getHost().getCanonicalHostName());

    String txClientId = String.format("cdap.service.%s.%d", Constants.Service.METRICS,
        context.getInstanceId());
    injector = createGuiceInjector(getCConfiguration(), getConfiguration(), txClientId);
    injector.getInstance(LogAppenderInitializer.class).initialize();

    LoggingContextAccessor.setLoggingContext(
        new ServiceLoggingContext(NamespaceId.SYSTEM.getNamespace(),
            Constants.Logging.COMPONENT_NAME,
            Constants.Service.METRICS));
    return injector;
  }

  @Override
  public void addServices(List<? super Service> services) {
    injector.getInstance(SecurityStartupValidator.class)
        .validateMasterServiceStartup(true, false);
    if (SecurityUtil.isInternalAuthEnabled(getCConfiguration())) {
      services.add(injector.getInstance(TokenManager.class));
    }
    services.add(injector.getInstance(LogQueryService.class));
    services.add(injector.getInstance(MetricsQueryService.class));
  }

  @VisibleForTesting
  static Injector createGuiceInjector(CConfiguration cConf, Configuration hConf,
      String txClientId) {
    return Guice.createInjector(
        new ConfigModule(cConf, hConf),
        RemoteAuthenticatorModules.getDefaultModule(),
        new IOModule(),
        new ZkClientModule(),
        new ZkDiscoveryModule(),
        new KafkaClientModule(),
        new DefaultMessagingClientModule(),
        new DataFabricModules(txClientId).getDistributedModules(),
        new DataSetsModules().getDistributedModules(),
        // For the injection of DatasetDefinition of MetricsTable directly
        new SystemDatasetRuntimeModule().getDistributedModules(),
        new DFSLocationModule(),
        new NamespaceQueryAdminModule(),
        new KafkaLogAppenderModule(),
        new LogReaderRuntimeModules().getDistributedModules(),
        new MetricsHandlerModule(),
        // Log query is running in the same process as the metrics query
        new LogQueryRuntimeModule().getDistributedModules(),
        new MetricsClientRuntimeModule().getDistributedModules(),
        new MetricsStoreModule(),
        new AuditModule(),
        new AuthorizationEnforcementModule().getDistributedModules(),
        CoreSecurityRuntimeModule.getDistributedModule(cConf),
        new AuthenticationContextModules().getMasterModule(),
        new NoOpAuditLogModule(),
        new UserCredentialAeadEncryptionModule(),
        new HttpServerSecurityModule(HttpServerSecurityModule.Profile.STRICT),
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(OwnerAdmin.class).to(DefaultOwnerAdmin.class);
            bind(UGIProvider.class).to(RemoteUGIProvider.class).in(Scopes.SINGLETON);
          }
        }
    );
  }
}
