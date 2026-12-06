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
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.apache.twill.api.AbstractTwillRunnable;
import org.apache.twill.api.TwillSpecification;
import org.apache.twill.internal.Constants;
import org.apache.twill.internal.RunIds;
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

    Path runDir = tempFolder.newFolder().toPath();
    String previousUserDir = System.getProperty("user.dir");
    System.setProperty("user.dir", runDir.toAbsolutePath().toString());
    try {
      FileLocalizer localizer = new FileLocalizer(context, null);
      localizer.run(new String[]{
          "gs://bucket/var/cdap/runtime.config.jar",
          "worker"
      });
    } finally {
      System.setProperty("user.dir", previousUserDir);
    }

    Assert.assertEquals(2, requestedPaths.size());
    Assert.assertEquals("v3Internal/location/var/cdap/runtime.config.jar", requestedPaths.get(0));
    Assert.assertEquals("v3Internal/location/var/cdap/app.jar", requestedPaths.get(1));
    for (String requestedPath : requestedPaths) {
      Assert.assertFalse("Download URL path must never contain double slashes: " + requestedPath,
          requestedPath.contains("//"));
    }
    Assert.assertArrayEquals(artifactBytes, Files.readAllBytes(runDir.resolve("app.jar")));
  }

  /**
   * Verifies {@link FileLocalizer#run(String[])} fails fast with {@link IllegalArgumentException}
   * when given a URI whose path is missing or empty after stripping leading slashes.
   */
  @Test
  public void testFileLocalizerRejectsMissingOrEmptyUriPath() throws Exception {
    MasterEnvironmentRunnableContext context = Mockito.mock(MasterEnvironmentRunnableContext.class);
    FileLocalizer localizer = new FileLocalizer(context, null);
    String[] invalidUris = {
        "gs://bucket",
        "gs://bucket///",
        "mailto:test@example.com"
    };
    for (String invalidUri : invalidUris) {
      try {
        localizer.run(new String[]{invalidUri, "worker"});
        Assert.fail("Expected IllegalArgumentException for URI: " + invalidUri);
      } catch (IllegalArgumentException expected) {
        // expected
      }
    }
    Mockito.verifyNoInteractions(context);
  }

  private byte[] createRuntimeConfigZip() throws IOException {
    TwillSpecification twillSpec = TwillSpecification.Builder.with()
        .setName("test-app")
        .withRunnable()
        .add("worker", new DummyRunnable())
        .withLocalFiles()
        .add("app.jar", URI.create("gs://bucket///var/cdap/app.jar"))
        .apply()
        .anyOrder()
        .build();
    TwillRuntimeSpecification runtimeSpec = new TwillRuntimeSpecification(
        twillSpec, "/tmp", URI.create("file:///tmp"), "",
        RunIds.generate(), "test-app", "",
        Collections.emptyMap(), Collections.emptyMap(),
        Collections.emptyMap(), Collections.emptyMap());
    String json = TwillRuntimeSpecificationAdapter.create().toJson(runtimeSpec);

    ByteArrayOutputStream bos = new ByteArrayOutputStream();
    try (ZipOutputStream zos = new ZipOutputStream(bos)) {
      zos.putNextEntry(new ZipEntry(Constants.Files.TWILL_SPEC));
      zos.write(json.getBytes(StandardCharsets.UTF_8));
      zos.closeEntry();
    }
    return bos.toByteArray();
  }

  private static final class DummyRunnable extends AbstractTwillRunnable {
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
