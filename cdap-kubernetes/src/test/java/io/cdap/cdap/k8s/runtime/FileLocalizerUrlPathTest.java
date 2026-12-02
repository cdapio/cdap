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

package io.cdap.cdap.k8s.runtime;

import io.cdap.cdap.master.spi.environment.MasterEnvironmentRunnableContext;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.apache.twill.api.TwillSpecification;
import org.apache.twill.internal.Constants;
import org.apache.twill.internal.TwillRuntimeSpecification;
import org.apache.twill.internal.json.TwillRuntimeSpecificationAdapter;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Mockito;

/**
 * Verifies {@link FileLocalizer} emits single-slash {@code v3Internal/location/...} download paths
 * without introducing {@code //} sequences rejected by HTTP request-target hygiene.
 */
public class FileLocalizerUrlPathTest {

  @Rule
  public final TemporaryFolder tempFolder = new TemporaryFolder();

  /**
   * Exercises {@link FileLocalizer#run(String[])} against a stubbed
   * {@link MasterEnvironmentRunnableContext} and asserts that every emitted location fetch path
   * uses a single slash after {@code v3Internal/location}.
   */
  @Test
  public void testFileLocalizerUsesSingleSlashLocationPath() throws Exception {
    List<String> requestedPaths = new ArrayList<>();
    byte[] runtimeConfigZip = createRuntimeConfigZip();
    byte[] artifactBytes = "jar-payload".getBytes(StandardCharsets.UTF_8);

    MasterEnvironmentRunnableContext context = Mockito.mock(MasterEnvironmentRunnableContext.class);
    Mockito.when(context.openHttpURLConnection(Mockito.anyString())).thenAnswer(invocation -> {
      String path = invocation.getArgument(0);
      requestedPaths.add(path);
      byte[] body = path.endsWith("runtime.config.jar") ? runtimeConfigZip : artifactBytes;
      return new StubHttpURLConnection(body);
    });

    String previousUserDir = System.getProperty("user.dir");
    System.setProperty("user.dir", tempFolder.newFolder().getAbsolutePath());
    try {
      FileLocalizer localizer = new FileLocalizer(context, null);
      localizer.run(new String[]{
          "gs://bucket/var/cdap/runtime.config.jar",
          "worker"
      });
    } finally {
      System.setProperty("user.dir", previousUserDir);
    }

    Assert.assertEquals(1, requestedPaths.size());
    Assert.assertEquals("v3Internal/location/var/cdap/runtime.config.jar", requestedPaths.get(0));
    Assert.assertFalse("Download URL path must never contain double slashes",
        requestedPaths.get(0).contains("//"));
  }

  private byte[] createRuntimeConfigZip() throws IOException {
    TwillSpecification twillSpec = TwillSpecification.Builder.with()
        .setName("test-app")
        .withRunnable()
        .add("worker", new DummyRunnable())
        .noLocalFiles()
        .anyOrder()
        .build();
    TwillRuntimeSpecification runtimeSpec = new TwillRuntimeSpecification(
        twillSpec, "/tmp", java.net.URI.create("file:///tmp"), "",
        org.apache.twill.internal.RunIds.generate(), "test-app", "",
        java.util.Collections.emptyMap(), java.util.Collections.emptyMap(),
        java.util.Collections.emptyMap(), java.util.Collections.emptyMap());
    String json = TwillRuntimeSpecificationAdapter.create().toJson(runtimeSpec);

    ByteArrayOutputStream bos = new ByteArrayOutputStream();
    try (ZipOutputStream zos = new ZipOutputStream(bos)) {
      zos.putNextEntry(new ZipEntry(Constants.Files.TWILL_SPEC));
      zos.write(json.getBytes(StandardCharsets.UTF_8));
      zos.closeEntry();
    }
    return bos.toByteArray();
  }

  private static final class DummyRunnable extends org.apache.twill.api.AbstractTwillRunnable {
    @Override
    public void run() {
      // no-op
    }
  }

  private static final class StubHttpURLConnection extends HttpURLConnection {
    private final byte[] payload;

    private StubHttpURLConnection(byte[] payload) throws IOException {
      super(new URL("http://localhost/"));
      this.payload = payload;
    }

    @Override
    public InputStream getInputStream() {
      return new ByteArrayInputStream(payload);
    }

    @Override
    public void disconnect() {
      // no-op
    }

    @Override
    public boolean usingProxy() {
      return false;
    }

    @Override
    public void connect() {
      // no-op
    }
  }
}
