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

package io.cdap.cdap.internal.app.preview;

import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.name.Names;
import io.cdap.cdap.api.auditlogging.AuditLogWriter;
import io.cdap.cdap.app.preview.DefaultPreviewRunnerManager;
import io.cdap.cdap.app.preview.PreviewRunner;
import io.cdap.cdap.app.preview.PreviewRunnerManager;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.http.CommonNettyHttpServiceFactory;
import io.cdap.cdap.common.internal.remote.InternalAuthenticator;
import io.cdap.cdap.common.security.auth.ChannelAuthenticationMode;
import io.cdap.cdap.common.security.auth.InternalCallAuthorizer;
import io.cdap.cdap.features.Feature;
import io.cdap.cdap.internal.app.runtime.distributed.MockMasterEnvironment;
import io.cdap.cdap.internal.app.runtime.k8s.PreviewRequestPollerInfo;
import io.cdap.cdap.master.environment.MasterEnvironments;
import io.cdap.cdap.security.auth.MessagingAuditLogWriter;
import io.cdap.cdap.security.auth.TokenManager;
import org.apache.hadoop.conf.Configuration;
import org.junit.Assert;
import org.junit.Test;

/**
 * Unit test for {@link PreviewRunnerTwillRunnable}.
 */
public class PreviewRunnerTwillRunnableTest {

  @Test
  public void testNoSQLInjector() {
    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.Dataset.DATA_STORAGE_IMPLEMENTATION, Constants.Dataset.DATA_STORAGE_NOSQL);
    Injector injector = PreviewRunnerTwillRunnable.createInjector(cConf, new Configuration(),
                                                                  new PreviewRequestPollerInfo(0, "testuid", null));
    DefaultPreviewRunnerManager defaultPreviewRunnerManager = (DefaultPreviewRunnerManager) injector
      .getInstance(PreviewRunnerManager.class);
    Injector previewInjector = defaultPreviewRunnerManager.createPreviewInjector();
    previewInjector.getInstance(PreviewRunner.class);
  }

  @Test
  public void testPostgresQLInjector() {
    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.Dataset.DATA_STORAGE_IMPLEMENTATION, Constants.Dataset.DATA_STORAGE_SQL);
    Injector injector = PreviewRunnerTwillRunnable.createInjector(cConf, new Configuration(),
                                                                  new PreviewRequestPollerInfo(0, "testuid", null));
    DefaultPreviewRunnerManager defaultPreviewRunnerManager = (DefaultPreviewRunnerManager) injector
      .getInstance(PreviewRunnerManager.class);
    Injector previewInjector = defaultPreviewRunnerManager.createPreviewInjector();
    previewInjector.getInstance(PreviewRunner.class);
  }

  /**
   * Verifies that the production {@link PreviewRunnerTwillRunnable#createInjector} factory under
   * {@code security.enabled=true} and {@code security.internal.auth.enabled=true} remains strictly
   * secret-less (no {@link TokenManager} or {@code SYSTEM} authenticator bindings), does not bind
   * {@link MessagingAuditLogWriter}, and keeps loopback-local dataset authentication modes.
   */
  @Test
  public void testSecuredInjectorHasNoTokenManagerOrSystemAuthenticator() {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.KERBEROS_ENABLED, false);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.setBoolean("feature." + Feature.DATAPLANE_AUDIT_LOGGING.getFeatureFlagString(), true);
    MasterEnvironments.setMasterEnvironment(new MockMasterEnvironment());
    try {
      Injector injector = PreviewRunnerTwillRunnable.createInjector(
          cConf, new Configuration(), new PreviewRequestPollerInfo(0, "testuid", null));
      Assert.assertNotNull(injector.getInstance(InternalCallAuthorizer.class));
      Assert.assertNull("PreviewRunner pod injector must not bind TokenManager",
          injector.getExistingBinding(Key.get(TokenManager.class)));
      Assert.assertFalse("PreviewRunner pod injector must not expose TokenManager",
          injector.getAllBindings().containsKey(Key.get(TokenManager.class)));
      Key<InternalAuthenticator> systemAuthKey = Key.get(InternalAuthenticator.class,
          Names.named(Constants.Security.Authentication.SYSTEM_INTERNAL_AUTHENTICATOR));
      Assert.assertNull("PreviewRunner pod injector must not bind system InternalAuthenticator",
          injector.getExistingBinding(systemAuthKey));
      Assert.assertFalse("PreviewRunner pod injector must not bind MessagingAuditLogWriter",
          injector.getInstance(AuditLogWriter.class) instanceof MessagingAuditLogWriter);
      Assert.assertEquals(ChannelAuthenticationMode.LOOPBACK_LOCAL,
          injector.getInstance(Key.get(ChannelAuthenticationMode.class,
              Names.named(Constants.Service.DATASET_MANAGER))));
      Assert.assertEquals(ChannelAuthenticationMode.LOOPBACK_LOCAL,
          injector.getInstance(Key.get(ChannelAuthenticationMode.class,
              Names.named(Constants.Service.DATASET_EXECUTOR))));

      DefaultPreviewRunnerManager runnerManager =
          (DefaultPreviewRunnerManager) injector.getInstance(PreviewRunnerManager.class);
      Injector previewInjector = runnerManager.createPreviewInjector();
      Assert.assertNotNull(previewInjector.getInstance(CommonNettyHttpServiceFactory.class));
      Assert.assertNotNull(previewInjector.getInstance(PreviewRunner.class));
      Assert.assertNull("Preview runner child injector must not bind system InternalAuthenticator",
          previewInjector.getExistingBinding(systemAuthKey));
      Assert.assertFalse("Preview runner child injector must not bind MessagingAuditLogWriter",
          previewInjector.getInstance(AuditLogWriter.class) instanceof MessagingAuditLogWriter);
      Assert.assertEquals(ChannelAuthenticationMode.LOOPBACK_LOCAL,
          previewInjector.getInstance(Key.get(ChannelAuthenticationMode.class,
              Names.named(Constants.Service.DATASET_MANAGER))));
      Assert.assertEquals(ChannelAuthenticationMode.LOOPBACK_LOCAL,
          previewInjector.getInstance(Key.get(ChannelAuthenticationMode.class,
              Names.named(Constants.Service.DATASET_EXECUTOR))));
    } finally {
      MasterEnvironments.setMasterEnvironment(null);
    }
  }
}
