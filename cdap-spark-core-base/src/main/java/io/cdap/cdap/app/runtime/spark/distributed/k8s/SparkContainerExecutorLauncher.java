/*
 * Copyright © 2021 Cask Data, Inc.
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

import io.cdap.cdap.app.runtime.spark.SparkRuntimeUtils;
import io.cdap.cdap.app.runtime.spark.distributed.SparkContainerLauncher;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.lang.jar.BundleJarUtil;

import java.io.File;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;

/**
 * Spark container launcher for launching spark executors.
 */
public class SparkContainerExecutorLauncher {
  private static final String DRIVER_URL_FLAG = "--driver-url";
  private static final String DELEGATE_CLASS_FLAG = "--delegate-class";
  private static final String ARTIFACT_FETCHER_PORT_FLAG = "--artifact-fetcher-port";
  private static final String ARTIFACT_FETCHER_ENDPOINT = Constants.Gateway.INTERNAL_API_VERSION_3 + "/artifacts/fetch";
  private static final String WORKING_DIRECTORY = "/opt/spark/work-dir/";

  public static void main(String[] args) throws Exception {
    int artifactFetcherPort = -1;

    String delegateClass = "org.apache.spark.deploy.SparkSubmit";
    List<String> delegateArgs = new ArrayList<>();
    String driverHost = null;
    for (int i = 0; i < args.length; i++) {
      if (args[i].equals(DRIVER_URL_FLAG)) {
        driverHost = new URI(args[i + 1]).getHost();
      } else if (args[i].equals(ARTIFACT_FETCHER_PORT_FLAG)) {
        artifactFetcherPort = Integer.parseInt(args[i + 1]);
        i++;
        continue;
      } else if (args[i].equals(DELEGATE_CLASS_FLAG)) {
        delegateClass = args[i + 1];
        i++;
        continue;
      }
      delegateArgs.add(args[i]);
    }

    if (driverHost == null || driverHost.length() == 0) {
      throw new IllegalArgumentException("Spark driver url is not set.");
    }
    if (artifactFetcherPort == -1) {
      throw new IllegalArgumentException("Spark driver artifact fetcher port is not set.");
    }

    URL fetchArtifactURL =
      new URL(String.format("http://%s:%s%s", driverHost, artifactFetcherPort, ARTIFACT_FETCHER_ENDPOINT));
    HttpURLConnection connection = (HttpURLConnection) fetchArtifactURL.openConnection();
    String sparkToken = SparkRuntimeUtils.resolveSparkRuntimeTokenFromEnv();
    if (sparkToken != null) {
      connection.setRequestProperty(Constants.Security.Headers.RUNTIME_TOKEN, sparkToken);
    }
    connection.connect();

    Path bundleJarFile = new File(WORKING_DIRECTORY).toPath().resolve("bundle.jar");
    try (InputStream in = connection.getInputStream()) {
      Files.copy(in, bundleJarFile, StandardCopyOption.REPLACE_EXISTING);
    } finally {
      connection.disconnect();
    }

    BundleJarUtil.unJar(bundleJarFile.toFile(), new File(WORKING_DIRECTORY));

    SparkContainerLauncher.launch(delegateClass, delegateArgs.toArray(new String[delegateArgs.size()]), false, "k8s");
  }
}
