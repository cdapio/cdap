/*
 * Copyright © 2021-2022 Cask Data, Inc.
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

package io.cdap.cdap.app.runtime.spark.distributed.k8s;

import com.google.common.annotations.VisibleForTesting;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Inject;
import com.google.inject.Injector;
import com.google.inject.Module;
import io.cdap.cdap.api.app.ApplicationSpecification;
import io.cdap.cdap.api.artifact.ArtifactId;
import io.cdap.cdap.api.artifact.ArtifactScope;
import io.cdap.cdap.api.plugin.Plugin;
import io.cdap.cdap.app.runtime.Arguments;
import io.cdap.cdap.app.runtime.ProgramOptions;
import io.cdap.cdap.app.runtime.spark.SparkRuntimeContextProvider;
import io.cdap.cdap.app.runtime.spark.distributed.SparkContainerLauncher;
import io.cdap.cdap.app.runtime.spark.service.ArtifactFetcherService;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.guice.NoOpAuditLogModule;
import io.cdap.cdap.common.guice.RemoteAuthenticatorModules;
import io.cdap.cdap.common.guice.SupplierProviderBridge;
import io.cdap.cdap.common.http.CommonNettyHttpServiceFactory;
import io.cdap.cdap.common.internal.remote.InternalAuthenticator;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.lang.jar.BundleJarUtil;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.internal.app.ApplicationSpecificationAdapter;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactManagerFactory;
import io.cdap.cdap.internal.app.runtime.codec.ArgumentsCodec;
import io.cdap.cdap.internal.app.runtime.codec.ProgramOptionsCodec;
import io.cdap.cdap.internal.app.worker.sidecar.ArtifactLocalizer;
import io.cdap.cdap.logging.guice.RemoteLogAppenderModule;
import io.cdap.cdap.master.environment.MasterEnvironments;
import io.cdap.cdap.master.spi.environment.MasterEnvironment;
import io.cdap.cdap.master.spi.environment.MasterEnvironmentContext;
import io.cdap.cdap.messaging.guice.client.DefaultMessagingClientModule;
import io.cdap.cdap.metrics.guice.MetricsClientRuntimeModule;
import io.cdap.cdap.proto.id.ProgramId;
import io.cdap.cdap.security.auth.context.AuthenticationContextModules;
import io.cdap.cdap.security.guice.CoreSecurityModule;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.guice.HttpServerSecurityModule;
import io.cdap.cdap.security.spi.authenticator.RemoteAuthenticator;
import org.apache.commons.io.FileUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.twill.discovery.DiscoveryService;
import org.apache.twill.discovery.DiscoveryServiceClient;
import org.apache.twill.filesystem.LocalLocationFactory;
import org.apache.twill.filesystem.Location;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.zip.GZIPInputStream;
import javax.annotation.Nullable;

/**
 * Spark container launcher for launching spark drivers, and also allowing spark executors to fetch artifacts from it.
 */
public class SparkContainerDriverLauncher {
  private static final Logger LOG = LoggerFactory.getLogger(SparkContainerDriverLauncher.class);
  private static final Gson GSON = ApplicationSpecificationAdapter.addTypeAdapters(new GsonBuilder())
    .registerTypeAdapter(Arguments.class, new ArgumentsCodec())
    .registerTypeAdapter(ProgramOptions.class, new ProgramOptionsCodec())
    .create();
  private static final String PROGRAM_JAR_NAME = "program.jar";
  private static final String PROGRAM_JAR_EXPANDED_NAME = "program.jar.expanded.zip";
  private static final String CDAP_APP_SPEC_KEY = "cdap.spark.app.spec";
  private static final String PROGRAM_ID_KEY = "cdap.spark.program.id";
  private static final String DEFAULT_DELEGATE_CLASS = "org.apache.spark.deploy.SparkSubmit";
  private static final String DELEGATE_CLASS_FLAG = "--delegate-class";
  private static final String ARTIFACT_FETCHER_URI_FLAG = "--artifact-fetcher-uri";
  private static final String ARTIFACT_FETCHER_ENDPOINT = Constants.Gateway.INTERNAL_API_VERSION_3 + "/artifacts/fetch";

  private static final String WORKING_DIRECTORY = "/opt/spark/work-dir/";
  private static final String SPARK_LOCAL_DIR = System.getenv("SPARK_LOCAL_DIRS") + "/";
  private static final String CONFIGMAP_FILES_BASE_PATH = "/etc/cdap/localizefiles/";
  private static final String CCONF_PATH = WORKING_DIRECTORY + "cConf.xml";
  private static final String HCONF_PATH = WORKING_DIRECTORY + "hConf.xml";

  private static ArtifactFetcherService artifactFetcherService;

  public static void main(String[] args) throws Exception {
    String delegateClass = DEFAULT_DELEGATE_CLASS;
    String artifactFetcherUri = null;
//    TODO (CDAP-18515) Fix increments inside for-loop once CDAP-18515 is closed.
    List<String> delegateArgs = new ArrayList<>();
    for (int i = 0; i < args.length; i++) {
      if (args[i].equals(DELEGATE_CLASS_FLAG)) {
        delegateClass = args[i + 1];
        i++;
        continue;
      } else if (args[i].equals(ARTIFACT_FETCHER_URI_FLAG)) {
        artifactFetcherUri = args[i + 1];
        i++;
        continue;
      }
      delegateArgs.add(args[i]);
    }

    // Copy all the files from config map
    for (File file : new File(CONFIGMAP_FILES_BASE_PATH).listFiles()) {
      if (file.isFile()) {
        String fileName = file.getName();
        boolean shouldDecompress = fileName.endsWith(".zip");
        if (shouldDecompress) {
          fileName = fileName.substring(0, fileName.lastIndexOf('.'));
        }
        copy(file, new File(new File(WORKING_DIRECTORY), fileName), shouldDecompress);
      }
    }

    // TODO: CDAP-18525: remove below line once this jira is fixed
    FileUtils.copyDirectory(new File(WORKING_DIRECTORY), new File(SPARK_LOCAL_DIR));

    CConfiguration cConf = CConfiguration.create(new File(CCONF_PATH));
    String envSparkToken = System.getenv("CDAP_SPARK_RUNTIME_TOKEN");
    if (envSparkToken != null && !envSparkToken.isEmpty()
        && cConf.get(Constants.Security.Authentication.SPARK_RUNTIME_TOKEN) == null) {
      cConf.set(Constants.Security.Authentication.SPARK_RUNTIME_TOKEN, envSparkToken);
    }
    String sparkToken = cConf.get(Constants.Security.Authentication.SPARK_RUNTIME_TOKEN);
    Configuration hConf = new Configuration();
    hConf.addResource(new org.apache.hadoop.fs.Path("file:" + new File(HCONF_PATH).getAbsolutePath()));

    Injector injector = createInjector(cConf, hConf);

    if (artifactFetcherUri == null) {
      LOG.warn("Localizing artifacts from appfabric");
      localizeArtifactsFromAppfabric(hConf, injector);
    } else {
      try {
        LOG.info(String.format("Localizing artifacts from %s", artifactFetcherUri));
        localizeArtifactsBundle(artifactFetcherUri, sparkToken);
      } catch (Exception e) {
        LOG.warn(String.format("Localizing artifacts from appfabric due to %s", e.getMessage()));
        localizeArtifactsFromAppfabric(hConf, injector);
      }
    }

    artifactFetcherService =
      new ArtifactFetcherService(cConf, createBundle(new File(WORKING_DIRECTORY).getAbsoluteFile().toPath()),
                                 injector.getInstance(CommonNettyHttpServiceFactory.class));
    Services.startAndWait(artifactFetcherService);

    SparkContainerLauncher.launch(delegateClass, delegateArgs.toArray(new String[delegateArgs.size()]), false, "k8s");
  }


  /**
   * Retrieves injector to retrieve services.
   */
  private static Injector createInjector(CConfiguration cConf, Configuration hConf) throws Exception {
      MasterEnvironment masterEnv = MasterEnvironments.create(cConf, "k8s");
      if (masterEnv == null) {
        throw new RuntimeException("Unable to initialize k8s masterEnv from cConf.");
      }
      MasterEnvironmentContext context = MasterEnvironments.createContext(cConf, hConf, masterEnv.getName());
      masterEnv.initialize(context);
      MasterEnvironments.setMasterEnvironment(masterEnv);

      Injector injector = createInjector(cConf, hConf, masterEnv);
      return injector;
  }

  /**
   * Localizes artifacts bundle from the provided uri, and unjar the bundle into
   * {@link SparkContainerDriverLauncher#WORKING_DIRECTORY}.
   *
   * @param artifactFetcherUri uri for fetching artifacts bundle from.
   * @throws Exception
   */
  private static void localizeArtifactsBundle(String artifactFetcherUri,
      @Nullable String sparkToken) throws Exception {
    URL fetchArtifactURL =
      new URL(String.format("%s%s", artifactFetcherUri, ARTIFACT_FETCHER_ENDPOINT));
    HttpURLConnection connection = (HttpURLConnection) fetchArtifactURL.openConnection();
    if (sparkToken != null && !sparkToken.isEmpty()) {
      connection.setRequestProperty(Constants.Security.Headers.RUNTIME_TOKEN, sparkToken);
    }
    connection.connect();

    Path bundleJarFile = new File(WORKING_DIRECTORY).toPath().resolve("bundle.jar");
    try (InputStream in = connection.getInputStream()) {
      Files.copy(in, bundleJarFile, StandardCopyOption.REPLACE_EXISTING);
    } finally {
      connection.disconnect();
    }

    BundleJarUtil.unJar(bundleJarFile.toFile(), new File(WORKING_DIRECTORY).getAbsoluteFile());
    Files.delete(bundleJarFile);
  }

  private static void localizeArtifactsFromAppfabric(Configuration hConf, Injector injector) throws Exception {
    ArtifactLocalizerClient fetchArtifacts = injector.getInstance(ArtifactLocalizerClient.class);;
    ApplicationSpecification spec =
      GSON.fromJson(hConf.getRaw(CDAP_APP_SPEC_KEY), ApplicationSpecification.class);
    ProgramId programId = GSON.fromJson(hConf.getRaw(PROGRAM_ID_KEY), ProgramId.class);

    //Create plugin location for storing plugin jars
    Path pluginsLocation = new File(WORKING_DIRECTORY).getAbsoluteFile().toPath()
      .resolve(SparkRuntimeContextProvider.ARTIFACTS_DIRECTORY_NAME)
      .toAbsolutePath();
    Files.createDirectories(pluginsLocation);

    // Fetching plugin artifacts from app-fabric
    Set<String> localizedPlugins = new HashSet<>();
    for (Plugin plugin : spec.getPlugins().values()) {
      String pluginName = String.format("%s-%s-%s.jar",
                                        plugin.getArtifactId().getScope().toString(),
                                        plugin.getArtifactId().getName(),
                                        plugin.getArtifactId().getVersion().toString());
      if (localizedPlugins.contains(pluginName)) {
        // skip localizing existing artifacts
        continue;
      }
      File tempLocation = fetchArtifacts.localizeArtifact(plugin.getArtifactId(), programId.getNamespace());
      BundleJarUtil.unJar(tempLocation, pluginsLocation.resolve(pluginName).toFile());
      localizedPlugins.add(pluginName);
    }

    // Fetching program.jar from app-fabric and expand it
    Path programJarLocation = new File(WORKING_DIRECTORY).getAbsoluteFile().toPath();
    File tempLocation = fetchArtifacts.localizeArtifact(spec.getArtifactId(), programId.getNamespace());
    BundleJarUtil.unJar(tempLocation, programJarLocation.resolve(PROGRAM_JAR_EXPANDED_NAME).toFile());
    Files.copy(tempLocation.toPath(), programJarLocation.resolve(PROGRAM_JAR_NAME));
  }

  @VisibleForTesting
  static Injector createInjector(CConfiguration cConf, Configuration hConf, MasterEnvironment masterEnv) {
    List<Module> modules = new ArrayList<>();

    CoreSecurityModule coreSecurityModule = CoreSecurityRuntimeModule.getDistributedModule(cConf);

    modules.add(new ConfigModule(cConf, hConf));
    modules.add(RemoteAuthenticatorModules.getDefaultModule());
    modules.add(new IOModule());
    modules.add(new AuthenticationContextModules().getMasterWorkerModule());
    modules.add(coreSecurityModule);
    modules.add(new DefaultMessagingClientModule());
    modules.add(new MetricsClientRuntimeModule().getDistributedModules());
    //Need for guice binding, but No Audit Log action required.
    modules.add(new NoOpAuditLogModule());
    modules.add(new UserCredentialAeadEncryptionModule());
    modules.add(new HttpServerSecurityModule(HttpServerSecurityModule.Profile.WORKER));

    modules.add(new AbstractModule() {
      @Override
      protected void configure() {
        bind(DiscoveryService.class)
          .toProvider(new SupplierProviderBridge<>(masterEnv.getDiscoveryServiceSupplier()));
        bind(DiscoveryServiceClient.class)
          .toProvider(new SupplierProviderBridge<>(masterEnv.getDiscoveryServiceClientSupplier()));
      }
    });
    modules.add(new RemoteLogAppenderModule());

    return Guice.createInjector(modules);
  }

  /**
   * Bundles the Spark driver working directory into a jar while explicitly excluding the localized
   * {@code cdap.runtime.token} secret file so executors never download the driver's runtime token.
   */
  private static Location createBundle(Path workingDirectory) throws IOException {
    String bundleName = String.format("%s-%s.jar", "bundle", System.currentTimeMillis());
    File stagingDir = com.google.common.io.Files.createTempDir();
    try {
      FileUtils.copyDirectory(workingDirectory.toFile(), stagingDir,
          file -> !Constants.Security.Authentication.RUNTIME_TOKEN_FILE.equals(file.getName()));
      File bundleFile = com.google.common.io.Files.createTempDir().toPath().resolve(bundleName)
          .toFile();
      BundleJarUtil.createJar(stagingDir, bundleFile);
      return new LocalLocationFactory().create(bundleFile.getPath());
    } finally {
      FileUtils.deleteQuietly(stagingDir);
    }
  }

  private static class ArtifactLocalizerClient {

    private final ArtifactLocalizer artifactLocalizer;

    @Inject
    ArtifactLocalizerClient(DiscoveryServiceClient discoveryServiceClient,
                            InternalAuthenticator internalAuthenticator,
                            CConfiguration cConf, ArtifactManagerFactory artifactManagerFactory,
                            @Nullable RemoteAuthenticator remoteAuthenticator) {

      RemoteClientFactory remoteClientFactory =
        new RemoteClientFactory(discoveryServiceClient, internalAuthenticator, remoteAuthenticator, cConf);
      this.artifactLocalizer = new ArtifactLocalizer(cConf, remoteClientFactory, artifactManagerFactory);
    }

    File localizeArtifact(ArtifactId artifactId, String programNamespace) throws Exception {
      String namespace = artifactId.getScope().name().equalsIgnoreCase(ArtifactScope.USER.toString())
        ? programNamespace : artifactId.getScope().name();
      io.cdap.cdap.proto.id.ArtifactId aId =
        new io.cdap.cdap.proto.id.ArtifactId(namespace,
                                             artifactId.getName(),
                                             artifactId.getVersion().getVersion());
      return artifactLocalizer.fetchArtifact(aId);
    }
  }

  private static void copy(File src, File dst, boolean shouldDecompress) throws IOException {
    byte[] buffer = new byte[1024 * 500]; // use 500kb buffer
    FileInputStream srcStream = new FileInputStream(src);
    try (InputStream is = shouldDecompress ? new GZIPInputStream(srcStream) : srcStream;
         FileOutputStream fos = new FileOutputStream(dst)) {
      int length;
      while ((length = is.read(buffer)) > 0) {
        fos.write(buffer, 0, length);
      }
    }
  }
}
