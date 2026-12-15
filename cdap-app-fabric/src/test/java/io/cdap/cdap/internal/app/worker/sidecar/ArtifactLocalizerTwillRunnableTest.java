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
import io.cdap.cdap.internal.app.runtime.distributed.MockMasterEnvironment;
import io.cdap.cdap.master.environment.MasterEnvironments;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.tools.AuthenticationTool;
import java.io.File;
import java.io.FileOutputStream;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Tests for the Artifact Localizer Twill runnable.
 */
public class ArtifactLocalizerTwillRunnableTest {

  @Rule
  public TemporaryFolder temporaryFolder = new TemporaryFolder();

  @Test
  public void testDoInitialize() throws Exception {
    ArtifactLocalizerTwillRunnable artifactLocalizerTwillRunnable =
        createRunnable(CConfiguration.create());
    artifactLocalizerTwillRunnable.doInitialize();
  }

  @Test
  public void testDoInitializeWithInternalAuth() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    File keyFile = new File(temporaryFolder.newFolder(), "keyfile");
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.set(Constants.Security.Authentication.SIDECAR_WORKER_ROLE,
        UserIdentity.IdentifierType.TASK_WORKER.name());
    cConf.setInt(Constants.ArtifactLocalizer.PORT, 0);
    cConf.setBoolean(Constants.Security.SSL.INTERNAL_ENABLED, false);
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, temporaryFolder.newFolder().getAbsolutePath());
    cConf.set(Constants.Security.CFG_FILE_BASED_KEYFILE_PATH, keyFile.getAbsolutePath());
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
    CConfiguration cConf = CConfiguration.create();
    File missingKeyFile = new File(temporaryFolder.newFolder(), "missing-keyfile");
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.set(Constants.Security.Authentication.SIDECAR_WORKER_ROLE,
        UserIdentity.IdentifierType.TASK_WORKER.name());
    cConf.setInt(Constants.ArtifactLocalizer.PORT, 0);
    cConf.setBoolean(Constants.Security.SSL.INTERNAL_ENABLED, false);
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, temporaryFolder.newFolder().getAbsolutePath());
    cConf.set(Constants.Security.CFG_FILE_BASED_KEYFILE_PATH, missingKeyFile.getAbsolutePath());

    ArtifactLocalizerTwillRunnable artifactLocalizerTwillRunnable = createRunnable(cConf);
    try {
      artifactLocalizerTwillRunnable.doInitialize();
      Assert.fail("Expected doInitialize to fail when key file is missing");
    } catch (RuntimeException expected) {
      Assert.assertFalse(missingKeyFile.exists());
    }
  }

  @Test
  public void testDoInitializeWithInternalAuthMissingWorkerRoleFails() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    File keyFile = new File(temporaryFolder.newFolder(), "keyfile");
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.setInt(Constants.ArtifactLocalizer.PORT, 0);
    cConf.setBoolean(Constants.Security.SSL.INTERNAL_ENABLED, false);
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, temporaryFolder.newFolder().getAbsolutePath());
    cConf.set(Constants.Security.CFG_FILE_BASED_KEYFILE_PATH, keyFile.getAbsolutePath());
    new AuthenticationTool().generateKeyFile(cConf, keyFile.toPath());

    ArtifactLocalizerTwillRunnable artifactLocalizerTwillRunnable = createRunnable(cConf);
    try {
      artifactLocalizerTwillRunnable.doInitialize();
      Assert.fail("Expected doInitialize to fail when sidecar worker role is unset");
    } catch (IllegalStateException expected) {
      // expected
    }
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
