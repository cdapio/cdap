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

package io.cdap.cdap.internal.app.worker.sidecar;

import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Configuration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.encryption.TestAesGcmCipherCryptor;
import io.cdap.cdap.internal.app.runtime.distributed.MockMasterEnvironment;
import io.cdap.cdap.master.environment.MasterEnvironments;
import io.cdap.cdap.master.spi.twill.ExtendedTwillContext;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.tools.AuthenticationTool;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import org.apache.twill.api.RunId;
import org.apache.twill.api.TwillContext;
import org.junit.After;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Mockito;

/**
 * Tests for the Artifact Localizer Twill runnable.
 */
public class ArtifactLocalizerTwillRunnableTest {

  @Rule
  public TemporaryFolder temporaryFolder = new TemporaryFolder();

  @After
  public void tearDown() {
    MasterEnvironments.setMasterEnvironment(null);
  }

  @Test
  public void testDoInitialize() throws Exception {
    ArtifactLocalizerTwillRunnable artifactLocalizerTwillRunnable =
        createRunnable(CConfiguration.create());
    artifactLocalizerTwillRunnable.doInitialize();
  }

  @Test
  public void testDoInitializeWithInternalAuth() throws Exception {
    File keyFile = new File(temporaryFolder.newFolder(), "keyfile");
    CConfiguration cConf = createSecuredSidecarConfig(keyFile);
    new AuthenticationTool().generateKeyFile(cConf, keyFile.toPath());

    ArtifactLocalizerTwillRunnable artifactLocalizerTwillRunnable = createRunnable(cConf);
    artifactLocalizerTwillRunnable.doInitialize();
    try {
      Assert.assertTrue(keyFile.exists());
    } finally {
      artifactLocalizerTwillRunnable.destroy();
    }
  }

  @Test
  public void testDoInitializeWithInternalAuthMissingKeyFileFails() throws Exception {
    File missingKeyFile = new File(temporaryFolder.newFolder(), "missing-keyfile");
    CConfiguration cConf = createSecuredSidecarConfig(missingKeyFile);

    ArtifactLocalizerTwillRunnable artifactLocalizerTwillRunnable = createRunnable(cConf);
    try {
      artifactLocalizerTwillRunnable.doInitialize();
      Assert.fail("Expected doInitialize to fail when key file is missing");
    } catch (RuntimeException expected) {
      Assert.assertFalse(missingKeyFile.exists());
      Assert.assertFalse("Expected keyfile load failure rather than startup config validation",
          expected instanceof IllegalStateException);
    }
  }

  @Test
  public void testDoInitializeWithInternalAuthMissingWorkerRoleFails() throws Exception {
    File keyFile = new File(temporaryFolder.newFolder(), "keyfile");
    CConfiguration cConf = createSecuredSidecarConfig(keyFile);
    cConf.unset(Constants.Security.Authentication.SIDECAR_WORKER_ROLE);
    new AuthenticationTool().generateKeyFile(cConf, keyFile.toPath());

    ArtifactLocalizerTwillRunnable artifactLocalizerTwillRunnable = createRunnable(cConf);
    try {
      artifactLocalizerTwillRunnable.doInitialize();
      Assert.fail("Expected doInitialize to fail when sidecar worker role is unset");
    } catch (IllegalStateException expected) {
      Assert.assertTrue(expected.getMessage()
          .contains(Constants.Security.Authentication.SIDECAR_WORKER_ROLE));
    }
  }

  @Test
  public void testDoInitializeWithInternalAuthWithoutSecurityEnabledFails() throws Exception {
    File keyFile = new File(temporaryFolder.newFolder(), "keyfile");
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, false);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.set(Constants.Security.Authentication.SIDECAR_WORKER_ROLE,
        UserIdentity.IdentifierType.TASK_WORKER.name());
    cConf.setInt(Constants.ArtifactLocalizer.PORT, 0);
    cConf.setBoolean(Constants.Security.SSL.INTERNAL_ENABLED, false);
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, temporaryFolder.newFolder().getAbsolutePath());
    cConf.set(Constants.Security.CFG_FILE_BASED_KEYFILE_PATH, keyFile.getAbsolutePath());
    new AuthenticationTool().generateKeyFile(cConf, keyFile.toPath());

    ArtifactLocalizerTwillRunnable artifactLocalizerTwillRunnable = createRunnable(cConf);
    try {
      artifactLocalizerTwillRunnable.doInitialize();
      Assert.fail("Expected doInitialize to fail when internal auth is enabled without security");
    } catch (IllegalStateException expected) {
      Assert.assertTrue(expected.getMessage().contains(Constants.Security.INTERNAL_AUTH_ENABLED));
    }
  }

  @Test
  public void testResolvePodIdIncludesK8sUidWhenAvailable() {
    ExtendedTwillContext extendedContext = Mockito.mock(ExtendedTwillContext.class);
    Mockito.when(extendedContext.getUID()).thenReturn("pod-uid-123");
    RunId runId = Mockito.mock(RunId.class);
    Mockito.when(runId.getId()).thenReturn("run-abc");
    Mockito.when(extendedContext.getRunId()).thenReturn(runId);
    Mockito.when(extendedContext.getInstanceId()).thenReturn(0);

    Assert.assertEquals("cdap-preview-runner-0/pod-uid-123",
        ArtifactLocalizerTwillRunnable.resolvePodId("cdap-preview-runner-0", extendedContext));
    Assert.assertEquals("run-abc-0/pod-uid-123",
        ArtifactLocalizerTwillRunnable.resolvePodId(null, extendedContext));

    TwillContext plainContext = Mockito.mock(TwillContext.class);
    Assert.assertEquals("cdap-preview-runner-0",
        ArtifactLocalizerTwillRunnable.resolvePodId("cdap-preview-runner-0", plainContext));
  }

  /**
   * Builds a valid secured distributed sidecar configuration satisfying startup validation
   * invariants so tests exercise real keyfile and sidecar initialization.
   */
  private CConfiguration createSecuredSidecarConfig(File keyFile) throws IOException {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.set(Constants.Security.Encryption.USER_CREDENTIAL_ENCRYPTION_CIPHER_NAME,
        TestAesGcmCipherCryptor.NAME);
    cConf.setBoolean(Constants.Twill.Security.WORKER_MOUNT_SECRET, false);
    cConf.setBoolean(Constants.AppFabric.USER_PROGRAM_LAUNCH_DISABLED, true);
    cConf.setBoolean(Constants.TaskWorker.POOL_ENABLE, true);
    cConf.setInt(Constants.Preview.CONTAINER_COUNT, 1);
    cConf.set(Constants.Security.Authentication.SIDECAR_WORKER_ROLE,
        UserIdentity.IdentifierType.TASK_WORKER.name());
    cConf.setInt(Constants.ArtifactLocalizer.PORT, 0);
    cConf.setBoolean(Constants.Security.SSL.INTERNAL_ENABLED, false);
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, temporaryFolder.newFolder().getAbsolutePath());
    cConf.set(Constants.Security.CFG_FILE_BASED_KEYFILE_PATH, keyFile.getAbsolutePath());
    return cConf;
  }

  private ArtifactLocalizerTwillRunnable createRunnable(CConfiguration cConf) throws Exception {
    File temporaryCConfFile = temporaryFolder.newFile("cConf.xml");
    File temporaryHConfFile = temporaryFolder.newFile("hConf.xml");
    try (FileOutputStream fileOutputStream =
        new FileOutputStream(temporaryCConfFile.getAbsolutePath())) {
      cConf.writeXml(fileOutputStream);
    }
    try (FileOutputStream fileOutputStream =
        new FileOutputStream(temporaryHConfFile.getAbsolutePath())) {
      new Configuration().writeXml(fileOutputStream);
    }
    MasterEnvironments.setMasterEnvironment(new MockMasterEnvironment());
    return new ArtifactLocalizerTwillRunnable(
        temporaryCConfFile.getAbsolutePath(), temporaryHConfFile.getAbsolutePath());
  }
}
