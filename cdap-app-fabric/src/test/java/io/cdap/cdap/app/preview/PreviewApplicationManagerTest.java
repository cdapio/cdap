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

package io.cdap.cdap.app.preview;

import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.TypeLiteral;
import io.cdap.cdap.AllProgramsApp;
import io.cdap.cdap.AppWithCustomDatasetModule;
import io.cdap.cdap.AppsWithCustomDatasetType;
import io.cdap.cdap.api.artifact.ApplicationClass;
import io.cdap.cdap.api.artifact.ArtifactId;
import io.cdap.cdap.api.artifact.ArtifactScope;
import io.cdap.cdap.api.artifact.ArtifactVersion;
import io.cdap.cdap.common.InvalidArtifactException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.namespace.NamespaceAdmin;
import io.cdap.cdap.common.test.AppJarHelper;
import io.cdap.cdap.internal.AppFabricTestHelper;
import io.cdap.cdap.internal.app.deploy.pipeline.AppDeploymentInfo;
import io.cdap.cdap.internal.app.deploy.pipeline.ApplicationWithPrograms;
import io.cdap.cdap.internal.app.runtime.artifact.Artifacts;
import io.cdap.cdap.proto.NamespaceMeta;
import io.cdap.cdap.proto.artifact.ChangeDetail;
import io.cdap.cdap.proto.id.NamespaceId;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutionException;
import org.apache.twill.filesystem.LocalLocationFactory;
import org.apache.twill.filesystem.Location;
import org.apache.twill.filesystem.LocationFactory;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Tests for {@link PreviewApplicationManager}.
 */
public class PreviewApplicationManagerTest {

  @ClassRule
  public static final TemporaryFolder TMP_FOLDER = new TemporaryFolder();

  private static LocationFactory locationFactory;
  private PreviewApplicationManager<AppDeploymentInfo, ApplicationWithPrograms> previewAppManager;

  @BeforeClass
  public static void beforeClass() throws Exception {
    locationFactory = new LocalLocationFactory(TMP_FOLDER.newFolder());
  }

  @Before
  public void setup() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, TMP_FOLDER.newFolder().getAbsolutePath());

    Injector injector = AppFabricTestHelper.getInjector(cConf);
    NamespaceAdmin namespaceAdmin = injector.getInstance(NamespaceAdmin.class);
    namespaceAdmin.create(NamespaceMeta.DEFAULT);
    previewAppManager = injector.getInstance(
        Key.get(new TypeLiteral<PreviewApplicationManager<AppDeploymentInfo, ApplicationWithPrograms>>() { }));
  }

  @After
  public void cleanup() {
    AppFabricTestHelper.shutdown();
  }

  @Test
  public void testDeployCustomDatasetNotSupported() throws Exception {
    List<Class<?>> appClasses = Arrays.asList(
        AppWithCustomDatasetModule.class,
        AppsWithCustomDatasetType.AppWithDatasetType.class,
        AppsWithCustomDatasetType.AppWithDatasetOfCustomClass.class);
    for (Class<?> appClass : appClasses) {
      AppDeploymentInfo info = createDeploymentInfo(appClass);
      try {
        previewAppManager.deploy(info).get();
        Assert.fail("Expected preview deployment of " + appClass.getName() + " to fail");
      } catch (ExecutionException e) {
        if (!(e.getCause() instanceof InvalidArtifactException)) {
          throw e;
        }
        Assert.assertTrue(e.getCause().getMessage(),
                          e.getCause().getMessage().contains("Custom dataset module is not supported"));
      }
    }
  }

  @Test
  public void testDeploySystemDatasetSupported() throws Exception {
    AppDeploymentInfo info = createDeploymentInfo(AllProgramsApp.class);
    ApplicationWithPrograms result = previewAppManager.deploy(info).get();
    Assert.assertNotNull(result);
  }

  private AppDeploymentInfo createDeploymentInfo(Class<?> appClass) throws Exception {
    Location deployedJar = AppJarHelper.createDeploymentJar(locationFactory, appClass);
    ArtifactId artifactId = new ArtifactId(appClass.getSimpleName(),
                                           new ArtifactVersion("1.0.0-SNAPSHOT"),
                                           ArtifactScope.USER);
    ApplicationClass applicationClass = new ApplicationClass(appClass.getName(), "", null);
    return AppDeploymentInfo.builder()
        .setArtifactId(Artifacts.toProtoArtifactId(NamespaceId.DEFAULT, artifactId))
        .setArtifactLocation(deployedJar)
        .setNamespaceId(NamespaceId.DEFAULT)
        .setApplicationClass(applicationClass)
        .setAppName(appClass.getSimpleName())
        .setChangeDetail(new ChangeDetail(null, null, null, System.currentTimeMillis()))
        .build();
  }
}
