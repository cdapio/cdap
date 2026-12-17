/*
 * Copyright © 2020 Cask Data, Inc.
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

import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.name.Names;
import io.cdap.cdap.api.auditlogging.AuditLogWriter;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.http.CommonNettyHttpServiceFactory;
import io.cdap.cdap.common.internal.remote.InternalAuthenticator;
import io.cdap.cdap.common.logging.ComponentLoggingContext;
import io.cdap.cdap.common.logging.ServiceLoggingContext;
import io.cdap.cdap.common.security.auth.InternalCallAuthorizer;
import io.cdap.cdap.common.service.RetryStrategies;
import io.cdap.cdap.features.Feature;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactManagerFactory;
import io.cdap.cdap.internal.app.runtime.distributed.MockMasterEnvironment;
import io.cdap.cdap.master.environment.MasterEnvironments;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.security.auth.MessagingAuditLogWriter;
import io.cdap.cdap.security.auth.TokenManager;
import org.apache.hadoop.conf.Configuration;
import org.junit.Assert;
import org.junit.Test;

/**
 * Unit test for {@link TaskWorkerTwillRunnable}.
 */
public class TaskWorkerTwillRunnableTest {

  @Test
  public void testInjector() {
    MasterEnvironments.setMasterEnvironment(new MockMasterEnvironment());
    try {
      Injector injector = TaskWorkerTwillRunnable.createInjector(CConfiguration.create(),
          new Configuration());
      injector.getInstance(ArtifactManagerFactory.class)
          .create(NamespaceId.SYSTEM, RetryStrategies.noRetry());
    } finally {
      MasterEnvironments.setMasterEnvironment(null);
    }
  }

  /**
   * Verifies that the production {@link TaskWorkerTwillRunnable#createInjector} factory under
   * {@code security.enabled=true} and {@code security.internal.auth.enabled=true} remains strictly
   * secret-less (no {@link TokenManager} or {@code SYSTEM} authenticator bindings) and does not
   * bind {@link MessagingAuditLogWriter}.
   */
  @Test
  public void testSecuredInjectorHasNoTokenManagerOrSystemAuthenticator() {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.setBoolean("feature." + Feature.DATAPLANE_AUDIT_LOGGING.getFeatureFlagString(), true);
    MasterEnvironments.setMasterEnvironment(new MockMasterEnvironment());
    try {
      Injector injector = TaskWorkerTwillRunnable.createInjector(cConf, new Configuration());
      Assert.assertNotNull(injector.getInstance(CommonNettyHttpServiceFactory.class));
      Assert.assertNotNull(injector.getInstance(InternalCallAuthorizer.class));
      Assert.assertNull("TaskWorker injector must not bind TokenManager",
          injector.getExistingBinding(Key.get(TokenManager.class)));
      Assert.assertFalse("TaskWorker injector must not expose TokenManager",
          injector.getAllBindings().containsKey(Key.get(TokenManager.class)));
      Key<InternalAuthenticator> systemAuthKey = Key.get(InternalAuthenticator.class,
          Names.named(Constants.Security.Authentication.SYSTEM_INTERNAL_AUTHENTICATOR));
      Assert.assertNull("TaskWorker injector must not bind system InternalAuthenticator",
          injector.getExistingBinding(systemAuthKey));
      Assert.assertFalse("TaskWorker injector must not bind MessagingAuditLogWriter",
          injector.getInstance(AuditLogWriter.class) instanceof MessagingAuditLogWriter);
    } finally {
      MasterEnvironments.setMasterEnvironment(null);
    }
  }

  @Test
  public void testIsAllowedServiceLoggingContext() {
    Assert.assertTrue(TaskWorkerTwillRunnable.isAllowedServiceLoggingContext(
        new ServiceLoggingContext(NamespaceId.SYSTEM.getNamespace(),
            Constants.Logging.COMPONENT_NAME, TaskWorkerTwillApplication.NAME)));
    Assert.assertFalse(TaskWorkerTwillRunnable.isAllowedServiceLoggingContext(
        new ServiceLoggingContext("userns",
            Constants.Logging.COMPONENT_NAME, TaskWorkerTwillApplication.NAME)));
    Assert.assertFalse(TaskWorkerTwillRunnable.isAllowedServiceLoggingContext(
        new ServiceLoggingContext(NamespaceId.SYSTEM.getNamespace(),
            Constants.Logging.COMPONENT_NAME, Constants.Service.APP_FABRIC_HTTP)));
    Assert.assertFalse(TaskWorkerTwillRunnable.isAllowedServiceLoggingContext(
        new ComponentLoggingContext(NamespaceId.SYSTEM.getNamespace(),
            Constants.Logging.COMPONENT_NAME) {
        }));
    Assert.assertFalse(TaskWorkerTwillRunnable.isAllowedServiceLoggingContext(null));
  }
}

