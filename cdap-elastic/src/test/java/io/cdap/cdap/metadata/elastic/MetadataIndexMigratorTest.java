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

package io.cdap.cdap.metadata.elastic;

import com.google.common.base.Strings;
import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.cdap.cdap.metadata.elastic.MetadataIndexMigrator.Manifest;
import io.cdap.cdap.metadata.elastic.MetadataIndexMigrator.Status;
import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.opensearch.client.opensearch.OpenSearchClient;
import org.opensearch.client.transport.httpclient5.ApacheHttpClient5Transport;

/**
 * Unit tests for {@link MetadataIndexMigrator} using an in-process {@link FakeCluster}.
 */
public class MetadataIndexMigratorTest {

  private static final String INDEX = "cdap.metadata";
  private static final long WAIT_MILLIS = 300;
  private static final long RETRY_DELAY_MILLIS = 5;
  private static final int TEST_SOCKET_TIMEOUT_MS = 10_000;

  @Rule
  public final TemporaryFolder tmpFolder = new TemporaryFolder();

  private FakeCluster cluster;
  private ApacheHttpClient5Transport transport;
  private OpenSearchClient client;
  private Path dir;

  @Before
  public void setUp() throws IOException {
    cluster = new FakeCluster();
    transport = MetadataIndexMigrator.createTransport(
        "localhost:" + cluster.getPort(), TEST_SOCKET_TIMEOUT_MS);
    client = new OpenSearchClient(transport);
    dir = tmpFolder.newFolder().toPath().resolve("migration");
  }

  @After
  public void tearDown() throws IOException {
    transport.close();
    cluster.stop();
    if (cluster.assertionError != null) {
      throw cluster.assertionError;
    }
  }

  private MetadataIndexMigrator migrator() {
    return new MetadataIndexMigrator(client, INDEX, dir, WAIT_MILLIS, RETRY_DELAY_MILLIS);
  }

  private Manifest readManifest() throws IOException {
    return new Gson().fromJson(
        new String(Files.readAllBytes(dir.resolve(MetadataIndexMigrator.MANIFEST_FILE)),
            StandardCharsets.UTF_8), Manifest.class);
  }

  private JsonObject readImportSummary() throws IOException {
    return JsonParser.parseString(new String(
        Files.readAllBytes(dir.resolve(MetadataIndexMigrator.IMPORT_COMPLETE_FILE)),
        StandardCharsets.UTF_8)).getAsJsonObject();
  }

  private List<String> readDocsLines() throws IOException {
    List<String> lines = new ArrayList<>();
    try (BufferedReader reader = new BufferedReader(new InputStreamReader(
        new GZIPInputStream(Files.newInputStream(dir.resolve(MetadataIndexMigrator.DOCS_FILE))),
        StandardCharsets.UTF_8))) {
      String line;
      while ((line = reader.readLine()) != null) {
        lines.add(line);
      }
    }
    return lines;
  }

  private static byte[] gzip(String content) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (GZIPOutputStream gzip = new GZIPOutputStream(out)) {
      gzip.write(content.getBytes(StandardCharsets.UTF_8));
    }
    return out.toByteArray();
  }

  private void assertIncompleteExportThrows() {
    MetadataIndexMigrator m = migrator();
    try {
      m.exportIndex();
      Assert.fail("Expected incomplete export to throw IOException");
    } catch (IOException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().contains("Incomplete export"));
    }
  }

  @Test
  public void testExportWritesAllDocumentsOnce() throws IOException {
    // more documents than one scroll page
    cluster.addDocs(450);

    migrator().exportIndex();

    Manifest manifest = readManifest();
    Assert.assertEquals(Status.OK, manifest.getStatus());
    Assert.assertEquals(INDEX, manifest.getIndex());
    Assert.assertNull(manifest.getReason());
    Assert.assertEquals(450, manifest.getDocCount());
    byte[] raw = Files.readAllBytes(dir.resolve(MetadataIndexMigrator.DOCS_FILE));
    Assert.assertEquals("Exported file must be gzip-compressed", (byte) 0x1f, raw[0]);
    Assert.assertEquals("Exported file must be gzip-compressed", (byte) 0x8b, raw[1]);
    List<String> lines = readDocsLines();
    Assert.assertEquals(450, lines.size());
    JsonObject first = JsonParser.parseString(lines.get(0)).getAsJsonObject();
    Assert.assertEquals("doc-0", first.get("_id").getAsString());
    Assert.assertEquals(cluster.docs.get("doc-0"), first.get("_source"));
    Assert.assertTrue("The export must stop writes to the old index", cluster.writesBlocked);
    Assert.assertTrue("The export must release the scroll", cluster.scrollCleared);

    // an export that completed does not read the cluster again
    int requests = cluster.requests.get();
    migrator().exportIndex();
    Assert.assertEquals(requests, cluster.requests.get());
  }

  @Test
  public void testExportBlocksWritesBeforeRefresh() throws IOException {
    cluster.addDocs(3);

    migrator().exportIndex();

    int settingsIdx = cluster.requestLog.indexOf("PUT /" + INDEX + "/_settings");
    int refreshIdx = cluster.requestLog.indexOf("POST /" + INDEX + "/_refresh");
    Assert.assertTrue("Expected _settings request: " + cluster.requestLog, settingsIdx >= 0);
    Assert.assertTrue("Expected _refresh request: " + cluster.requestLog, refreshIdx >= 0);
    Assert.assertTrue("Expected write block before refresh: " + cluster.requestLog,
        settingsIdx < refreshIdx);
  }

  @Test
  public void testExportFailsWhenWriteBlockFails() throws IOException {
    cluster.addDocs(3);
    cluster.failWriteBlock = true;

    assertIncompleteExportThrows();

    Manifest manifest = readManifest();
    Assert.assertEquals(Status.UNAVAILABLE, manifest.getStatus());
    Assert.assertEquals(0, manifest.getDocCount());
    Assert.assertEquals(0, cluster.searchCalls.get());
    Assert.assertTrue(cluster.writeBlockUpdates.isEmpty());
  }

  @Test
  public void testExportRunsAgainIfDocumentsFileIsDamaged() throws IOException {
    cluster.addDocs(3);
    migrator().exportIndex();
    Files.write(dir.resolve(MetadataIndexMigrator.DOCS_FILE), new byte[]{'x'});

    migrator().exportIndex();

    Assert.assertEquals(3, readDocsLines().size());
    Assert.assertEquals(Status.OK, readManifest().getStatus());
  }

  @Test
  public void testExportOfMissingIndexIsEmpty() throws IOException {
    cluster.indexExists = false;

    migrator().exportIndex();

    Manifest manifest = readManifest();
    Assert.assertEquals(Status.EMPTY, manifest.getStatus());
    Assert.assertEquals(0, manifest.getDocCount());
    Assert.assertFalse(Files.exists(dir.resolve(MetadataIndexMigrator.DOCS_FILE)));

    // Re-running export with matching exportId short-circuits even if ES is now gone.
    int requests = cluster.requests.get();
    migrator().exportIndex();
    Assert.assertEquals(requests, cluster.requests.get());
  }

  @Test
  public void testExportReusesManifestWithSameExportId() throws IOException {
    cluster.addDocs(3);
    MetadataIndexMigrator lro1 =
        new MetadataIndexMigrator(client, INDEX, dir, WAIT_MILLIS, RETRY_DELAY_MILLIS, "lro-1");
    lro1.exportIndex();

    Manifest manifest = readManifest();
    Assert.assertEquals(Status.OK, manifest.getStatus());
    Assert.assertEquals("lro-1", manifest.getExportId());

    int requests = cluster.requests.get();
    lro1.exportIndex();
    Assert.assertEquals("Same exportId must reuse existing OK manifest",
        requests, cluster.requests.get());
  }

  @Test
  public void testExportReexportsWhenExportIdDiffers() throws IOException {
    cluster.addDocs(3);
    new MetadataIndexMigrator(client, INDEX, dir, WAIT_MILLIS, RETRY_DELAY_MILLIS, "lro-1")
        .exportIndex();
    Assert.assertEquals("lro-1", readManifest().getExportId());
    Assert.assertEquals(3, readManifest().getDocCount());

    // Simulate a new document added before LRO 2 starts.
    cluster.addDocs(5);
    new MetadataIndexMigrator(client, INDEX, dir, WAIT_MILLIS, RETRY_DELAY_MILLIS, "lro-2")
        .exportIndex();

    Manifest updated = readManifest();
    Assert.assertEquals(Status.OK, updated.getStatus());
    Assert.assertEquals("lro-2", updated.getExportId());
    Assert.assertEquals(5, updated.getDocCount());
  }

  @Test
  public void testExportTruncatedWhenTotalExceedsExported() throws IOException {
    cluster.addDocs(3);
    cluster.totalHitsOverride = 10L;

    assertIncompleteExportThrows();

    Manifest manifest = readManifest();
    Assert.assertEquals(Status.PARTIAL, manifest.getStatus());
    Assert.assertEquals(3, manifest.getDocCount());
    Assert.assertNotNull(manifest.getReason());
    Assert.assertTrue(manifest.getReason(), manifest.getReason().contains("Read 3 of 10"));
    Assert.assertFalse(cluster.writesBlocked);
  }

  @Test
  public void testExportGivesUpOnUnavailableCluster() throws IOException {
    cluster.addDocs(3);
    cluster.failRequests = Integer.MAX_VALUE;

    assertIncompleteExportThrows();

    Manifest manifest = readManifest();
    Assert.assertEquals(Status.UNAVAILABLE, manifest.getStatus());
    Assert.assertEquals(0, manifest.getDocCount());
    Assert.assertTrue("No write block update can succeed while the cluster is unavailable",
        cluster.writeBlockUpdates.isEmpty());
  }

  @Test
  public void testFailedExportUnblocksWritesLeftByEarlierAttempt() throws IOException {
    cluster.addDocs(3);
    // An earlier export process blocked writes and was killed before it could unblock them.
    cluster.writesBlocked = true;
    // This attempt fails before it blocks writes itself.
    cluster.healthTimedOutResponses = Integer.MAX_VALUE;

    assertIncompleteExportThrows();

    Assert.assertEquals(Status.UNAVAILABLE, readManifest().getStatus());
    Assert.assertEquals(Arrays.asList(false), cluster.writeBlockUpdates);
    Assert.assertFalse(cluster.writesBlocked);
  }

  @Test
  public void testExportUnblocksWritesWhenDirectoryCannotBeCreated() throws IOException {
    cluster.addDocs(3);
    cluster.writesBlocked = true;
    // A file in place of the directory makes the export fail before it reads the index.
    Files.createFile(dir);

    try {
      migrator().exportIndex();
      Assert.fail("Expected the export to fail");
    } catch (FileAlreadyExistsException e) {
      // expected
    }

    Assert.assertEquals(Arrays.asList(false), cluster.writeBlockUpdates);
    Assert.assertFalse(cluster.writesBlocked);
  }

  @Test
  public void testExportRetriesAfterUnavailableManifest() throws IOException {
    cluster.addDocs(3);
    cluster.failRequests = Integer.MAX_VALUE;

    assertIncompleteExportThrows();
    Assert.assertEquals(Status.UNAVAILABLE, readManifest().getStatus());

    // Once the cluster recovers, a retry must re-export instead of reusing UNAVAILABLE.
    cluster.failRequests = 0;
    migrator().exportIndex();

    Manifest manifest = readManifest();
    Assert.assertEquals(Status.OK, manifest.getStatus());
    Assert.assertEquals(3, manifest.getDocCount());
  }

  @Test
  public void testExportGivesUpOnUnreachableCluster() throws IOException {
    cluster.stop();

    assertIncompleteExportThrows();

    Assert.assertEquals(Status.UNAVAILABLE, readManifest().getStatus());
  }

  @Test
  public void testExportWaitsForCluster() throws IOException {
    cluster.addDocs(3);
    // more failures than one request() tolerates, so exportWhenUsable() retries
    cluster.failRequests = 6;

    migrator().exportIndex();

    Manifest manifest = readManifest();
    Assert.assertEquals(Status.OK, manifest.getStatus());
    Assert.assertEquals(3, manifest.getDocCount());
  }

  @Test
  public void testExportWaitsForIndexShardsReady() throws IOException {
    cluster.addDocs(3);
    cluster.healthTimedOutResponses = 2;

    migrator().exportIndex();

    Manifest manifest = readManifest();
    Assert.assertEquals(Status.OK, manifest.getStatus());
    Assert.assertEquals(3, manifest.getDocCount());
    Assert.assertEquals(1, cluster.searchCalls.get());
  }

  @Test
  public void testExportPartialWhenSearchResponseMissesScrollId() throws IOException {
    cluster.addDocs(3);
    cluster.omitScrollId = true;

    assertIncompleteExportThrows();

    Manifest manifest = readManifest();
    Assert.assertEquals(Status.PARTIAL, manifest.getStatus());
    Assert.assertEquals(3, manifest.getDocCount());
    Assert.assertFalse("Incomplete export must unblock writes", cluster.writesBlocked);
  }

  @Test
  public void testExportWithFailedShardsIsPartial() throws IOException {
    cluster.addDocs(7);
    cluster.failedShards = 2;

    assertIncompleteExportThrows();

    Manifest manifest = readManifest();
    Assert.assertEquals(Status.PARTIAL, manifest.getStatus());
    Assert.assertEquals(7, manifest.getDocCount());
    Assert.assertEquals(7, readDocsLines().size());
    Assert.assertEquals(Arrays.asList(true, false), cluster.writeBlockUpdates);
  }

  @Test
  public void testExportWithUnassignedPrimaryShardIsPartial() throws IOException {
    cluster.addDocs(450);
    cluster.unassignedShards = 1;

    assertIncompleteExportThrows();

    Manifest manifest = readManifest();
    Assert.assertEquals(Status.PARTIAL, manifest.getStatus());
    Assert.assertEquals(450, manifest.getDocCount());
    Assert.assertEquals(1, cluster.searchCalls.get());
    Map<String, JsonObject> exported = new LinkedHashMap<>(cluster.docs);

    cluster.reset();
    migrator().importIndex();
    Assert.assertEquals(exported, cluster.docs);
    Assert.assertEquals("PARTIAL", readImportSummary().get("export_status").getAsString());
  }

  @Test
  public void testExportWithFailedShardsOnLaterPageRunsOneScan() throws IOException {
    cluster.addDocs(450);
    cluster.failedShards = 1;
    cluster.failedShardsFromPage = 2;

    assertIncompleteExportThrows();

    Manifest manifest = readManifest();
    Assert.assertEquals(Status.PARTIAL, manifest.getStatus());
    Assert.assertEquals(450, manifest.getDocCount());
    Assert.assertEquals(1, cluster.searchCalls.get());
  }

  @Test
  public void testExportFirstSearchFailsOnceRescansOnce() throws IOException {
    cluster.addDocs(3);
    cluster.failSearchCount = 1;

    migrator().exportIndex();

    Manifest manifest = readManifest();
    Assert.assertEquals(Status.OK, manifest.getStatus());
    Assert.assertEquals(3, manifest.getDocCount());
    // Single-attempt initial _search: 1 failed scan + 1 successful scan = 2 search calls total
    Assert.assertEquals(2, cluster.searchCalls.get());
  }

  @Test
  public void testExportRescansWhenScrollFailsOnce() throws IOException {
    cluster.addDocs(450);
    cluster.failScrollOnPage = 2;
    cluster.failScrollScans = 1;

    migrator().exportIndex();

    Manifest manifest = readManifest();
    Assert.assertEquals(Status.OK, manifest.getStatus());
    Assert.assertEquals(450, manifest.getDocCount());
    Assert.assertEquals(2, cluster.searchCalls.get());
    Assert.assertEquals(450, readDocsLines().size());
  }

  @Test
  public void testExportKeepsFirstPagesWhenScrollFailsEveryScan() throws Exception {
    cluster.addDocs(450);
    cluster.failScrollOnPage = 3;
    cluster.failScrollScans = Integer.MAX_VALUE;

    assertIncompleteExportThrows();

    Manifest manifest = readManifest();
    Assert.assertEquals(Status.PARTIAL, manifest.getStatus());
    Assert.assertEquals(400, manifest.getDocCount());
    Path docsFile = dir.resolve(MetadataIndexMigrator.DOCS_FILE);
    Assert.assertEquals(400, readDocsLines().size());
    Assert.assertEquals(sha256Hex(Files.readAllBytes(docsFile)), manifest.getSha256());

    cluster.reset();
    migrator().importIndex();
    Assert.assertEquals(400, cluster.docs.size());
    Assert.assertEquals("PARTIAL", readImportSummary().get("export_status").getAsString());
  }

  @Test
  public void testExportKeepsBestPartialScan() throws IOException {
    cluster.addDocs(450);
    // Scan 1 fails on page 2 (200 docs); scan 2 fails on page 3 (400 docs); scan 3 fails on page 2
    cluster.failScrollPageByScan.put(1, 2);
    cluster.failScrollPageByScan.put(2, 3);
    cluster.failScrollPageByScan.put(3, 2);

    assertIncompleteExportThrows();

    Manifest manifest = readManifest();
    Assert.assertEquals(Status.PARTIAL, manifest.getStatus());
    Assert.assertEquals(400, manifest.getDocCount());
    Assert.assertEquals(400, readDocsLines().size());
  }

  @Test
  public void testExportUnavailableWhenFirstSearchFailsEveryScan() throws IOException {
    cluster.addDocs(10);
    cluster.failSearch = true;

    assertIncompleteExportThrows();

    Manifest manifest = readManifest();
    Assert.assertEquals(Status.UNAVAILABLE, manifest.getStatus());
    Assert.assertEquals(0, manifest.getDocCount());
    Assert.assertFalse(Files.exists(dir.resolve(MetadataIndexMigrator.DOCS_FILE)));
    Assert.assertEquals(3, cluster.searchCalls.get());
    Assert.assertEquals(Arrays.asList(true, false), cluster.writeBlockUpdates);
  }

  @Test
  public void testExportUnblocksWritesWhenLocalWriteFailsBeforeManifest() throws IOException {
    cluster.addDocs(3);
    // Make docs.ndjson.tmp a directory so opening it fails after index.blocks.write=true is sent.
    Files.createDirectories(dir.resolve(MetadataIndexMigrator.DOCS_FILE + ".tmp"));

    MetadataIndexMigrator m = migrator();
    try {
      m.exportIndex();
      Assert.fail("Expected export to fail when documents file is not writable");
    } catch (IOException e) {
      Assert.assertNotNull(e.getMessage());
    }

    Assert.assertFalse(Files.exists(dir.resolve(MetadataIndexMigrator.MANIFEST_FILE)));
    Assert.assertEquals(Arrays.asList(true, false), cluster.writeBlockUpdates);
    Assert.assertFalse(cluster.writesBlocked);
  }

  @Test
  public void testExportUnblocksWritesWhenThreadInterrupted() throws Exception {
    cluster.addDocs(3);
    cluster.failSearch = true;
    Thread testThread = Thread.currentThread();
    // Interrupt the test thread while it is in sleep() between scan attempts after write block.
    Thread interrupter = new Thread(() -> {
      long deadline = System.currentTimeMillis() + 5000;
      while (cluster.searchCalls.get() == 0 && System.currentTimeMillis() < deadline) {
        try {
          Thread.sleep(5);
        } catch (InterruptedException e) {
          return;
        }
      }
      try {
        Thread.sleep(50);
      } catch (InterruptedException e) {
        return;
      }
      testThread.interrupt();
    });
    interrupter.setDaemon(true);
    interrupter.start();

    MetadataIndexMigrator slowRetryMigrator =
        new MetadataIndexMigrator(client, INDEX, dir, WAIT_MILLIS, 2000);
    try {
      slowRetryMigrator.exportIndex();
      Assert.fail("Expected export to fail when interrupted");
    } catch (IllegalStateException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().contains("Interrupted"));
      Assert.assertTrue("Interrupt flag must be preserved", Thread.interrupted());
    } finally {
      interrupter.interrupt();
      interrupter.join(2000);
      Thread.interrupted();
    }

    Assert.assertEquals(Arrays.asList(true, false), cluster.writeBlockUpdates);
    Assert.assertFalse(cluster.writesBlocked);
  }

  @Test
  public void testExportAfterImportDoesNothing() throws IOException {
    cluster.addDocs(3);
    Files.createDirectories(dir);
    Files.write(dir.resolve(MetadataIndexMigrator.IMPORT_COMPLETE_FILE), new byte[0]);

    migrator().exportIndex();

    Assert.assertEquals(0, cluster.requests.get());
    Assert.assertFalse(Files.exists(dir.resolve(MetadataIndexMigrator.MANIFEST_FILE)));
  }

  @Test
  public void testExecuteDoesNotRetry403AndPreservesBody() throws IOException {
    cluster.addDocs(3);
    migrator().exportIndex();
    cluster.reset();
    cluster.failBulkStatus = 403;
    cluster.failBulkBody =
        "{\"error\":{\"type\":\"cluster_block_exception\",\"reason\":\"index read-only\"}}";

    MetadataIndexMigrator m = migrator();
    try {
      m.importIndex();
      Assert.fail("Expected import to fail on 403 bulk response");
    } catch (IOException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().contains("cluster_block_exception"));
      Assert.assertTrue(e.getMessage(), e.getMessage().contains("index read-only"));
    }

    // 403 must not be retried 5x
    long bulkCalls = cluster.requestLog.stream()
        .filter(r -> r.equals("POST /_bulk")).count();
    Assert.assertEquals(1, bulkCalls);
  }

  @Test
  public void testImportLoadsAllDocuments() throws IOException {
    cluster.addDocs(450);
    migrator().exportIndex();
    Map<String, JsonObject> exported = new LinkedHashMap<>(cluster.docs);
    cluster.reset();

    migrator().importIndex();

    Assert.assertEquals(exported, cluster.docs);
    // the number of shards and replicas are the defaults of the cluster
    Assert.assertEquals(
        JsonParser.parseString(
            ElasticsearchMetadataStorage.createSettings(null, null, null).toJsonString()),
        cluster.createRequest.getAsJsonObject("settings"));
    Assert.assertEquals(
        JsonParser.parseString(ElasticsearchMetadataStorage.createMappings().toJsonString()),
        cluster.createRequest.getAsJsonObject("mappings"));
    Assert.assertEquals("true", cluster.meta.get(Config.MAPPING_REBUILD_REQUIRED).getAsString());
    // the other entries of the index meta stay
    Assert.assertTrue(cluster.meta.has(Config.MAPPING_CDAP_VERSION));
    JsonObject summary = readImportSummary();
    Assert.assertEquals("OK", summary.get("export_status").getAsString());
    Assert.assertEquals(450, summary.get("indexed").getAsLong());
    Assert.assertEquals(0, summary.get("rejected").getAsLong());
    Assert.assertFalse("The import must delete the exported documents",
        Files.exists(dir.resolve(MetadataIndexMigrator.DOCS_FILE)));

    // an import that completed does not use the cluster again
    int requests = cluster.requests.get();
    migrator().importIndex();
    Assert.assertEquals(requests, cluster.requests.get());
  }

  @Test
  public void testImportDisablesRefreshWhileLoading() throws IOException {
    cluster.addDocs(1500);
    migrator().exportIndex();
    cluster.reset();

    migrator().importIndex();

    Assert.assertEquals(Arrays.asList("-1", null), cluster.refreshIntervalUpdates);
    Assert.assertEquals(JsonParser.parseString("{\"index.refresh_interval\":\"-1\","
            + "\"index.translog.durability\":\"async\","
            + "\"index.translog.flush_threshold_size\":\"2gb\"}"),
        cluster.bulkLoadUpdates.get(0));
    Assert.assertEquals(JsonParser.parseString("{\"index.refresh_interval\":null,"
            + "\"index.translog.durability\":null,\"index.translog.flush_threshold_size\":null}"),
        cluster.bulkLoadUpdates.get(1));
    int disabled = cluster.requestLog.indexOf("refresh_interval=-1");
    int firstBulk = cluster.requestLog.indexOf("POST /_bulk");
    int lastBulk = cluster.requestLog.lastIndexOf("POST /_bulk");
    int reset = cluster.requestLog.indexOf("refresh_interval=null");
    int flush = cluster.requestLog.indexOf("POST /" + INDEX + "/_flush");
    int refresh = cluster.requestLog.lastIndexOf("POST /" + INDEX + "/_refresh");
    Assert.assertTrue(cluster.requestLog.toString(),
        disabled < firstBulk && lastBulk < reset && reset < flush && flush < refresh);
    // 1500 small documents fit in 2 batches of at most 1000
    Assert.assertEquals(2, cluster.bulkBatches.size());
    Assert.assertEquals(1500, cluster.docs.size());
  }

  @Test
  public void testImportOfEmptyExportKeepsRefreshInterval() throws IOException {
    migrator().exportIndex();
    cluster.reset();

    migrator().importIndex();

    Assert.assertTrue(cluster.refreshIntervalUpdates.isEmpty());
  }

  @Test
  public void testImportRetryResetsRefreshIntervalAfterFailure() throws IOException {
    cluster.addDocs(5);
    migrator().exportIndex();
    cluster.reset();
    cluster.failBulk = true;
    try {
      migrator().importIndex();
      Assert.fail("Expected import to fail");
    } catch (IOException expected) {
      // the failed import leaves refreshes disabled on an index that nothing reads yet
    }
    Assert.assertEquals(Collections.singletonList("-1"), cluster.refreshIntervalUpdates);

    cluster.failBulk = false;
    migrator().importIndex();

    Assert.assertEquals(Arrays.asList("-1", "-1", null), cluster.refreshIntervalUpdates);
    Assert.assertEquals(5, cluster.docs.size());
  }

  @Test
  public void testImportDeletesLeftoverDocsFileWhenAlreadyComplete() throws IOException {
    Files.createDirectories(dir);
    Files.write(dir.resolve(MetadataIndexMigrator.IMPORT_COMPLETE_FILE),
        "{}".getBytes(StandardCharsets.UTF_8));
    Path docsFile = dir.resolve(MetadataIndexMigrator.DOCS_FILE);
    Files.write(docsFile, "leftover\n".getBytes(StandardCharsets.UTF_8));

    migrator().importIndex();

    Assert.assertFalse("Leftover docs.ndjson must be deleted on early return",
        Files.exists(docsFile));
    Assert.assertEquals(0, cluster.requests.get());
  }

  @Test
  public void testImportOfEmptyExportCreatesIndex() throws IOException {
    cluster.indexExists = false;
    migrator().exportIndex();

    migrator().importIndex();

    Assert.assertNotNull(cluster.createRequest);
    Assert.assertTrue(cluster.docs.isEmpty());
    Assert.assertEquals("EMPTY", readImportSummary().get("export_status").getAsString());
  }

  @Test
  public void testImportOfPartialExportLoadsReadableDocuments() throws IOException {
    cluster.addDocs(7);
    cluster.failedShards = 1;
    assertIncompleteExportThrows();
    cluster.reset();

    migrator().importIndex();

    Assert.assertEquals(7, cluster.docs.size());
    Assert.assertEquals("PARTIAL", readImportSummary().get("export_status").getAsString());
  }

  @Test
  public void testImportOfUnavailableExportCreatesIndex() throws IOException {
    cluster.failRequests = Integer.MAX_VALUE;
    assertIncompleteExportThrows();
    cluster.reset();

    migrator().importIndex();

    Assert.assertNotNull(cluster.createRequest);
    Assert.assertTrue(cluster.docs.isEmpty());
    Assert.assertEquals("true", cluster.meta.get(Config.MAPPING_REBUILD_REQUIRED).getAsString());
    Assert.assertEquals("UNAVAILABLE", readImportSummary().get("export_status").getAsString());
  }

  @Test
  public void testImportToleratesAlreadyExistsOnCreate() throws IOException {
    cluster.addDocs(3);
    migrator().exportIndex();
    cluster.reset();
    JsonObject existingMeta = new JsonObject();
    existingMeta.addProperty("existing_key", "kept");
    cluster.meta = existingMeta;
    cluster.createAlreadyExists = true;

    migrator().importIndex();

    Assert.assertEquals(3, cluster.docs.size());
    Assert.assertEquals("kept", cluster.meta.get("existing_key").getAsString());
    Assert.assertEquals("true", cluster.meta.get(Config.MAPPING_REBUILD_REQUIRED).getAsString());
  }

  @Test
  public void testImportFailsOnNonAlreadyExistsCreate400() throws IOException {
    cluster.indexExists = false;
    migrator().exportIndex();
    cluster.reset();
    cluster.createBadRequest = true;

    MetadataIndexMigrator m = migrator();
    try {
      m.importIndex();
      Assert.fail("Expected import to fail on non-already_exists 400");
    } catch (IOException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().contains("Unable to create index"));
    }
    long putCalls = cluster.requestLog.stream()
        .filter(r -> r.equals("PUT /" + INDEX)).count();
    Assert.assertEquals("Non-retryable 400 on create must fail fast", 1, putCalls);
  }

  @Test
  public void testImportContinuesAfterRejectedDocument() throws IOException {
    cluster.addDocs(5);
    migrator().exportIndex();
    cluster.reset();
    cluster.rejectedIds.add("doc-2");

    migrator().importIndex();

    Assert.assertEquals(4, cluster.docs.size());
    Assert.assertFalse(cluster.docs.containsKey("doc-2"));
    List<String> rejected =
        Files.readAllLines(dir.resolve(MetadataIndexMigrator.REJECTED_DOCS_FILE));
    Assert.assertEquals(1, rejected.size());
    Assert.assertEquals("doc-2", JsonParser.parseString(rejected.get(0)).getAsJsonObject()
        .getAsJsonObject("doc").get("_id").getAsString());
    Assert.assertEquals(1, readImportSummary().get("rejected").getAsLong());
  }

  @Test
  public void testImportFailsOnNonRetryableBulkItemError() throws IOException {
    cluster.addDocs(3);
    migrator().exportIndex();
    cluster.reset();
    cluster.forbiddenIds.add("doc-1");

    MetadataIndexMigrator m = migrator();
    try {
      m.importIndex();
      Assert.fail("Expected import to fail on 403 bulk item");
    } catch (IOException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().contains("Unable to index document"));
    }
  }

  @Test
  public void testImportContinuesAfterMalformedDocumentLine() throws Exception {
    Files.createDirectories(dir);
    String content = "{\"_id\":\"doc-0\",\"_source\":{\"name\":\"a\"}}\n"
        + "{corrupted json\n"
        + "{\"_id\":\"doc-missing-source\",\"_source\":null}\n"
        + "{\"_id\":\"doc-1\",\"_source\":{\"name\":\"b\"}}\n";
    byte[] bytes = gzip(content);
    Files.write(dir.resolve(MetadataIndexMigrator.DOCS_FILE), bytes);
    Manifest manifest = new Manifest(Status.OK, INDEX, 4, sha256Hex(bytes), null);
    Files.write(dir.resolve(MetadataIndexMigrator.MANIFEST_FILE),
        manifest.toString().getBytes(StandardCharsets.UTF_8));
    cluster.reset();

    migrator().importIndex();

    Assert.assertEquals(2, cluster.docs.size());
    Assert.assertTrue(cluster.docs.containsKey("doc-0"));
    Assert.assertTrue(cluster.docs.containsKey("doc-1"));
    List<String> rejected =
        Files.readAllLines(dir.resolve(MetadataIndexMigrator.REJECTED_DOCS_FILE));
    Assert.assertEquals(2, rejected.size());
    Assert.assertEquals("{corrupted json", JsonParser.parseString(rejected.get(0))
        .getAsJsonObject().get("raw_line").getAsString());
    Assert.assertEquals("{\"_id\":\"doc-missing-source\",\"_source\":null}",
        JsonParser.parseString(rejected.get(1)).getAsJsonObject().get("raw_line").getAsString());
    JsonObject summary = readImportSummary();
    Assert.assertEquals(2, summary.get("indexed").getAsLong());
    Assert.assertEquals(2, summary.get("rejected").getAsLong());
  }

  @Test
  public void testImportFailsOnCountMismatch() throws IOException {
    cluster.addDocs(5);
    migrator().exportIndex();
    cluster.reset();
    cluster.countOverride = 4L;

    MetadataIndexMigrator m = migrator();
    try {
      m.importIndex();
      Assert.fail("Expected import to fail when indexed count is lower than expected");
    } catch (IOException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().contains("expected 5 exported"));
    }
    Assert.assertFalse(Files.exists(dir.resolve(MetadataIndexMigrator.IMPORT_COMPLETE_FILE)));
    Assert.assertTrue(Files.exists(dir.resolve(MetadataIndexMigrator.DOCS_FILE)));
  }

  @Test
  public void testImportFailsWhenThrottlingExhaustsRetries() throws IOException {
    cluster.addDocs(3);
    migrator().exportIndex();
    cluster.reset();
    cluster.alwaysThrottledIds.add("doc-1");

    MetadataIndexMigrator m = migrator();
    try {
      m.importIndex();
      Assert.fail("Expected import to fail when throttled document exhausts retries");
    } catch (IOException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().contains("not indexed after"));
    }
    Assert.assertFalse(Files.exists(dir.resolve(MetadataIndexMigrator.IMPORT_COMPLETE_FILE)));
    Assert.assertTrue(Files.exists(dir.resolve(MetadataIndexMigrator.DOCS_FILE)));
  }

  @Test
  public void testImportSendsThrottledDocumentsAgain() throws IOException {
    cluster.addDocs(5);
    migrator().exportIndex();
    cluster.reset();
    cluster.throttledOnce.add("doc-1");
    cluster.throttledOnce.add("doc-4");

    migrator().importIndex();

    Assert.assertEquals(5, cluster.docs.size());
  }

  @Test
  public void testImportMixedRejectedAndThrottledInSameBatch() throws IOException {
    cluster.addDocs(5);
    migrator().exportIndex();
    cluster.reset();
    cluster.rejectedIds.add("doc-1");
    cluster.throttledOnce.add("doc-2");
    cluster.throttledOnce.add("doc-4");

    migrator().importIndex();

    Assert.assertEquals(4, cluster.docs.size());
    Assert.assertFalse(cluster.docs.containsKey("doc-1"));
    Assert.assertTrue(cluster.docs.containsKey("doc-2"));
    Assert.assertTrue(cluster.docs.containsKey("doc-4"));
    List<String> rejected =
        Files.readAllLines(dir.resolve(MetadataIndexMigrator.REJECTED_DOCS_FILE));
    Assert.assertEquals(1, rejected.size());
    JsonObject summary = readImportSummary();
    Assert.assertEquals(4, summary.get("indexed").getAsLong());
    Assert.assertEquals(1, summary.get("rejected").getAsLong());
  }

  @Test
  public void testImportFlushesPartialBatchBeforeOversizedDocument() throws IOException {
    cluster.addDocs(1);
    JsonObject largeSource = new JsonObject();
    largeSource.addProperty("payload", Strings.repeat("x", 5 * 1024 * 1024));
    cluster.docs.put("doc-large", largeSource);
    JsonObject trailingSource = new JsonObject();
    trailingSource.addProperty("name", "trailing");
    cluster.docs.put("doc-trailing", trailingSource);

    migrator().exportIndex();
    Map<String, JsonObject> exported = new LinkedHashMap<>(cluster.docs);
    cluster.reset();

    migrator().importIndex();

    Assert.assertEquals(exported, cluster.docs);
    // Batches are sent concurrently, so they can arrive in any order.
    Assert.assertEquals(new HashSet<>(Arrays.asList(
        Collections.singletonList("doc-0"),
        Collections.singletonList("doc-large"),
        Collections.singletonList("doc-trailing"))), new HashSet<>(cluster.bulkBatches));
  }

  @Test
  public void testImportRunsAgainAfterFailure() throws IOException {
    cluster.addDocs(5);
    migrator().exportIndex();
    cluster.reset();
    cluster.failBulk = true;

    MetadataIndexMigrator m = migrator();
    try {
      m.importIndex();
      Assert.fail("Expected the import to fail");
    } catch (IOException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().contains("HTTP 400"));
    }
    Assert.assertTrue("Failed bulk must not have inserted documents", cluster.docs.isEmpty());
    Assert.assertFalse(Files.exists(dir.resolve(MetadataIndexMigrator.IMPORT_COMPLETE_FILE)));
    Assert.assertTrue(Files.exists(dir.resolve(MetadataIndexMigrator.DOCS_FILE)));

    cluster.failBulk = false;
    migrator().importIndex();
    Assert.assertEquals(5, cluster.docs.size());
  }

  @Test
  public void testImportFailsOnDamagedDocumentsFile() throws IOException {
    cluster.addDocs(5);
    migrator().exportIndex();
    Files.write(dir.resolve(MetadataIndexMigrator.DOCS_FILE), new byte[]{'x'});

    MetadataIndexMigrator m = migrator();
    try {
      m.importIndex();
      Assert.fail("Expected import to fail on damaged docs file");
    } catch (IOException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().contains("do not match"));
    }
  }

  @Test
  public void testImportFailsWithoutExport() {
    MetadataIndexMigrator m = migrator();
    try {
      m.importIndex();
      Assert.fail("Expected import to fail without manifest");
    } catch (IOException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().contains("No " + MetadataIndexMigrator.MANIFEST_FILE));
    }
  }

  @Test
  public void testImportFailsIfClusterIsNotReady() throws IOException {
    cluster.indexExists = false;
    migrator().exportIndex();
    cluster.failRequests = Integer.MAX_VALUE;

    MetadataIndexMigrator m = migrator();
    try {
      m.importIndex();
      Assert.fail("Expected import to fail when cluster is not ready");
    } catch (IOException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().contains("not ready for the import"));
    }
  }

  @Test
  public void testWaitForClusterRecoversFromMalformedAndTimedOutHealth() throws IOException {
    cluster.indexExists = false;
    migrator().exportIndex();
    cluster.reset();
    cluster.healthMalformedResponses = 1;
    cluster.healthTimedOutResponses = 1;

    migrator().importIndex();

    Assert.assertNotNull(cluster.createRequest);
  }

  @Test
  public void testMarkRebuildRequiredRetriesAndFails() throws IOException {
    cluster.indexExists = false;
    migrator().exportIndex();
    cluster.reset();
    cluster.failMappingPutCount = 2;

    migrator().importIndex();
    Assert.assertEquals("true", cluster.meta.get(Config.MAPPING_REBUILD_REQUIRED).getAsString());

    // Exhausting retries on PUT _mapping fails import. Clear the record first: setting a value that
    // the index has already does not update the mapping.
    Files.deleteIfExists(dir.resolve(MetadataIndexMigrator.IMPORT_COMPLETE_FILE));
    cluster.meta.remove(Config.MAPPING_REBUILD_REQUIRED);
    cluster.failMappingPutCount = Integer.MAX_VALUE;
    MetadataIndexMigrator m = migrator();
    try {
      m.importIndex();
      Assert.fail("Expected import to fail when markRebuildRequired exhausts retries");
    } catch (IOException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().contains("503"));
    }
  }

  @Test
  public void testGetIndexMetaAndSetRebuildRequiredErrorPaths() {
    cluster.failMappingGet = true;
    try {
      ElasticsearchMetadataStorage.getIndexMeta(client, INDEX);
      Assert.fail("Expected getIndexMeta to fail");
    } catch (IOException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().contains("Unable to obtain mappings"));
    }

    cluster.failMappingGet = false;
    cluster.unacknowledgedMappingPut = true;
    try {
      ElasticsearchMetadataStorage.setRebuildRequired(client, INDEX, true);
      Assert.fail("Expected setRebuildRequired to fail when not acknowledged");
    } catch (IOException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().contains("not acknowledged"));
    }
  }

  @Test
  public void testSetRebuildRequiredSkipsUnchangedValue() throws IOException {
    String mappingPut = "PUT /" + INDEX + "/_mapping";
    ElasticsearchMetadataStorage.setRebuildRequired(client, INDEX, false);
    cluster.meta.addProperty(Config.MAPPING_REBUILD_REQUIRED, "true");
    ElasticsearchMetadataStorage.setRebuildRequired(client, INDEX, true);
    Assert.assertFalse(cluster.requestLog.toString(), cluster.requestLog.contains(mappingPut));
  }

  @Test
  public void testSetRebuildRequiredReplacesFalseValue() throws IOException {
    // A "false" value means that no rebuild is required, so it must be replaced
    cluster.meta.addProperty(Config.MAPPING_REBUILD_REQUIRED, "false");
    ElasticsearchMetadataStorage.setRebuildRequired(client, INDEX, true);
    Assert.assertTrue(cluster.requestLog.toString(),
        cluster.requestLog.contains("PUT /" + INDEX + "/_mapping"));
    Assert.assertEquals("true", cluster.meta.get(Config.MAPPING_REBUILD_REQUIRED).getAsString());
  }

  @Test
  public void testReadManifestRejectsNegativeDocCount() throws IOException {
    Files.createDirectories(dir);
    Manifest negative = new Manifest(Status.OK, INDEX, -1, null, null);
    Files.write(dir.resolve(MetadataIndexMigrator.MANIFEST_FILE),
        negative.toString().getBytes(StandardCharsets.UTF_8));

    MetadataIndexMigrator m = migrator();
    try {
      m.importIndex();
      Assert.fail("Expected negative docCount manifest to be rejected");
    } catch (IOException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().contains("No " + MetadataIndexMigrator.MANIFEST_FILE));
    }
  }

  @Test
  public void testCommandLine() throws IOException {
    cluster.addDocs(3);
    String urlWithTrailingSlash = "http://localhost:" + cluster.getPort() + "/";

    MetadataIndexMigrator.run(new String[]{
        "export", "--url", urlWithTrailingSlash, "--dir", dir.toString(), "--wait-seconds", "1"});
    Assert.assertEquals(Status.OK, readManifest().getStatus());

    cluster.reset();
    MetadataIndexMigrator.run(new String[]{
        "import", "--url", urlWithTrailingSlash, "--dir", dir.toString(), "--index", INDEX});
    Assert.assertEquals(3, cluster.docs.size());

    // Uppercase scheme should be normalized (not rejected)
    try (ApacheHttpClient5Transport httpsTransport =
        MetadataIndexMigrator.createTransport("HTTPS://localhost", TEST_SOCKET_TIMEOUT_MS)) {
      Assert.assertNotNull(httpsTransport);
    }

    for (String[] invalid : new String[][]{
        {}, {"export"}, {"copy", "--url", urlWithTrailingSlash, "--dir", dir.toString()},
        {"export", "--url", urlWithTrailingSlash},
        {"export", "--url", urlWithTrailingSlash, "--dir"},
        {"export", "--url", "", "--dir", dir.toString()},
        {"export", "--url", urlWithTrailingSlash, "--dir", ""},
        {"export", "--url", urlWithTrailingSlash, "--dir", dir.toString(), "--index", ""},
        {"export", "--url", urlWithTrailingSlash, "--dir", dir.toString(), "--export-id", ""},
        {"import", "--url", urlWithTrailingSlash, "--dir", dir.toString(), "--export-id", "lro-1"},
        {"export", "--url", urlWithTrailingSlash, "--dir", dir.toString(),
            "--index", "a", "--index", "b"},
        {"export", "--url", urlWithTrailingSlash, "--dir", dir.toString(), "--wait-seconds", "-1"},
        {"export", "--url", "http://user:pass@localhost:9200", "--dir", dir.toString()},
        {"export", "--url", "http://localhost:9200/extra", "--dir", dir.toString()},
        {"export", "--url", "ftp://localhost:9200", "--dir", dir.toString()},
        {"export", "--url", urlWithTrailingSlash, "--dir", dir.toString(), "--unknown", "x"}}) {
      try {
        MetadataIndexMigrator.run(invalid);
        Assert.fail("Expected arguments to be invalid: " + String.join(" ", invalid));
      } catch (IllegalArgumentException e) {
        // expected
      }
    }
  }

  private static String sha256Hex(byte[] bytes) throws Exception {
    byte[] digest = MessageDigest.getInstance("SHA-256").digest(bytes);
    StringBuilder hex = new StringBuilder(digest.length * 2);
    for (byte b : digest) {
      hex.append(String.format("%02x", b));
    }
    return hex.toString();
  }

  /**
   * A fake of the few REST calls that the migration tool sends, with switches to make them fail.
   */
  private static final class FakeCluster {

    private static final int PAGE_SIZE = 200;

    private final HttpServer server;
    final AtomicInteger requests = new AtomicInteger();
    final AtomicInteger searchCalls = new AtomicInteger();
    final Map<String, JsonObject> docs = Collections.synchronizedMap(new LinkedHashMap<>());
    final List<String> rejectedIds = Collections.synchronizedList(new ArrayList<>());
    final List<String> throttledOnce = Collections.synchronizedList(new ArrayList<>());
    final List<String> alwaysThrottledIds = Collections.synchronizedList(new ArrayList<>());
    final List<String> forbiddenIds = Collections.synchronizedList(new ArrayList<>());
    final List<Boolean> writeBlockUpdates = Collections.synchronizedList(new ArrayList<>());
    final List<String> refreshIntervalUpdates = Collections.synchronizedList(new ArrayList<>());
    final List<JsonObject> bulkLoadUpdates = Collections.synchronizedList(new ArrayList<>());
    final List<List<String>> bulkBatches = Collections.synchronizedList(new ArrayList<>());
    final List<String> requestLog = Collections.synchronizedList(new ArrayList<>());
    final Map<Integer, Integer> failScrollPageByScan =
        Collections.synchronizedMap(new LinkedHashMap<>());

    volatile boolean indexExists = true;
    volatile boolean createAlreadyExists;
    volatile boolean createBadRequest;
    volatile boolean omitScrollId;
    volatile Long countOverride;
    volatile Long totalHitsOverride;
    volatile AssertionError assertionError;
    volatile int failRequests;
    volatile int healthMalformedResponses;
    volatile int healthTimedOutResponses;
    volatile boolean failWriteBlock;
    volatile int failBulkStatus;
    volatile String failBulkBody;
    volatile int failedShards;
    volatile int failedShardsFromPage = 1;
    volatile int unassignedShards;
    volatile boolean failSearch;
    volatile int failSearchCount;
    volatile int failScrollOnPage;
    volatile int failScrollScans;
    volatile boolean failBulk;
    volatile boolean failMappingGet;
    volatile int failMappingPutCount;
    volatile boolean unacknowledgedMappingPut;
    volatile boolean writesBlocked;
    volatile boolean scrollCleared;
    volatile JsonObject createRequest;
    volatile JsonObject meta = new JsonObject();
    private volatile int scrollOffset;

    FakeCluster() throws IOException {
      server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
      server.createContext("/", this::handle);
      server.start();
    }

    int getPort() {
      return server.getAddress().getPort();
    }

    void stop() {
      server.stop(0);
    }

    void addDocs(int count) {
      for (int i = 0; i < count; i++) {
        JsonObject source = new JsonObject();
        source.addProperty("name", "entity " + i);
        source.addProperty("created", 1700000000000L + i);
        docs.put("doc-" + i, source);
      }
    }

    /**
     * Turns this fake into a new cluster without an index.
     */
    void reset() {
      docs.clear();
      rejectedIds.clear();
      throttledOnce.clear();
      alwaysThrottledIds.clear();
      forbiddenIds.clear();
      bulkBatches.clear();
      writeBlockUpdates.clear();
      refreshIntervalUpdates.clear();
      bulkLoadUpdates.clear();
      requestLog.clear();
      failScrollPageByScan.clear();
      indexExists = false;
      createAlreadyExists = false;
      createBadRequest = false;
      omitScrollId = false;
      countOverride = null;
      totalHitsOverride = null;
      failRequests = 0;
      healthMalformedResponses = 0;
      healthTimedOutResponses = 0;
      failWriteBlock = false;
      failBulkStatus = 0;
      failBulkBody = null;
      failedShards = 0;
      failedShardsFromPage = 1;
      unassignedShards = 0;
      failSearch = false;
      failSearchCount = 0;
      failScrollOnPage = 0;
      failScrollScans = 0;
      failBulk = false;
      failMappingGet = false;
      failMappingPutCount = 0;
      unacknowledgedMappingPut = false;
      writesBlocked = false;
      scrollCleared = false;
      scrollOffset = 0;
      createRequest = null;
      meta = new JsonObject();
    }

    private void handle(HttpExchange exchange) throws IOException {
      requests.incrementAndGet();
      String method = exchange.getRequestMethod();
      String path = exchange.getRequestURI().getPath();
      requestLog.add(method + " " + path);
      String body = readBody(exchange);
      try {
        if (failRequests > 0) {
          failRequests--;
          respond(exchange, 503, "{\"error\":\"not ready\"}");
          return;
        }
        route(exchange, method, path, body);
      } catch (AssertionError e) {
        assertionError = e;
        respond(exchange, 400, "{\"error\":\"" + e + "\"}");
      } catch (RuntimeException e) {
        respond(exchange, 500, "{\"error\":\"" + e + "\"}");
      }
    }

    private void route(HttpExchange exchange, String method, String path, String body)
        throws IOException {
      String index = "/" + INDEX;
      if (path.equals("/_cluster/health") || path.equals("/_cluster/health" + index)) {
        if (healthMalformedResponses > 0) {
          healthMalformedResponses--;
          respond(exchange, 200, "{}");
        } else if (healthTimedOutResponses > 0) {
          healthTimedOutResponses--;
          respond(exchange, 200,
              "{\"cluster_name\":\"test\",\"status\":\"red\",\"timed_out\":true,"
                  + "\"number_of_nodes\":1,\"number_of_data_nodes\":1,"
                  + "\"active_primary_shards\":0,\"active_shards\":0,\"relocating_shards\":0,"
                  + "\"initializing_shards\":1,\"unassigned_shards\":0,"
                  + "\"delayed_unassigned_shards\":0,\"number_of_pending_tasks\":0,"
                  + "\"number_of_in_flight_fetch\":0,\"task_max_waiting_in_queue_millis\":0,"
                  + "\"active_shards_percent_as_number\":0.0}");
        } else {
          respond(exchange, 200,
              "{\"cluster_name\":\"test\",\"status\":\"green\",\"timed_out\":false,"
                  + "\"number_of_nodes\":1,\"number_of_data_nodes\":1,"
                  + "\"active_primary_shards\":1,\"active_shards\":1,\"relocating_shards\":0,"
                  + "\"initializing_shards\":0,\"unassigned_shards\":0,"
                  + "\"delayed_unassigned_shards\":0,\"number_of_pending_tasks\":0,"
                  + "\"number_of_in_flight_fetch\":0,\"task_max_waiting_in_queue_millis\":0,"
                  + "\"active_shards_percent_as_number\":100.0}");
        }
      } else if (path.equals(index) && method.equals("HEAD")) {
        respond(exchange, indexExists ? 200 : 404, "");
      } else if (path.equals(index) && method.equals("PUT")) {
        if (createAlreadyExists) {
          respond(exchange, 400,
              "{\"error\":{\"type\":\"resource_already_exists_exception\","
                  + "\"reason\":\"index already exists\"},\"status\":400}");
        } else if (createBadRequest) {
          respond(exchange, 400,
              "{\"error\":{\"type\":\"illegal_argument_exception\","
                  + "\"reason\":\"invalid settings\"},\"status\":400}");
        } else {
          createRequest = JsonParser.parseString(body).getAsJsonObject();
          meta = createRequest.getAsJsonObject("mappings").getAsJsonObject("_meta");
          indexExists = true;
          respond(exchange, 200,
              "{\"acknowledged\":true,\"shards_acknowledged\":true,\"index\":\"" + INDEX + "\"}");
        }
      } else if (!indexExists && !createAlreadyExists && path.startsWith(index + "/")) {
        respond(exchange, 404, "{\"error\":\"index_not_found_exception\"}");
      } else if (path.equals(index + "/_refresh") || path.equals(index + "/_flush")) {
        respond(exchange, 200, "{}");
      } else if (path.equals(index + "/_settings") && method.equals("PUT")) {
        if (failWriteBlock) {
          respond(exchange, 503, "{\"error\":\"settings failed\"}");
          return;
        }
        JsonObject update = JsonParser.parseString(body).getAsJsonObject();
        if (update.has("index.refresh_interval")) {
          JsonElement interval = update.get("index.refresh_interval");
          String value = interval.isJsonNull() ? null : interval.getAsString();
          refreshIntervalUpdates.add(value);
          bulkLoadUpdates.add(update);
          requestLog.add("refresh_interval=" + value);
          respond(exchange, 200, "{\"acknowledged\":true}");
          return;
        }
        boolean blocked = update.get("index.blocks.write").getAsBoolean();
        writesBlocked = blocked;
        writeBlockUpdates.add(blocked);
        respond(exchange, 200, "{\"acknowledged\":true}");
      } else if (path.equals(index + "/_count")) {
        long count = countOverride != null ? countOverride : docs.size();
        respond(exchange, 200, "{\"count\":" + count + "}");
      } else if (path.equals(index + "/_mapping") && method.equals("GET")) {
        if (failMappingGet) {
          respond(exchange, 404,
              "{\"error\":{\"type\":\"index_not_found_exception\",\"reason\":\"no such index\"},"
                  + "\"status\":404}");
          return;
        }
        JsonObject mappings = new JsonObject();
        mappings.add("_meta", meta);
        JsonObject indexJson = new JsonObject();
        indexJson.add("mappings", mappings);
        JsonObject response = new JsonObject();
        response.add(INDEX, indexJson);
        respond(exchange, 200, response.toString());
      } else if (path.equals(index + "/_mapping") && method.equals("PUT")) {
        if (failMappingPutCount > 0) {
          failMappingPutCount--;
          respond(exchange, 503,
              "{\"error\":{\"type\":\"unavailable\",\"reason\":\"busy\"},\"status\":503}");
          return;
        }
        if (unacknowledgedMappingPut) {
          respond(exchange, 200, "{\"acknowledged\":false}");
          return;
        }
        meta = JsonParser.parseString(body).getAsJsonObject().getAsJsonObject("_meta");
        respond(exchange, 200, "{\"acknowledged\":true}");
      } else if (path.equals(index + "/_search")) {
        Assert.assertEquals("scroll=5m", exchange.getRequestURI().getQuery());
        JsonObject searchBody = JsonParser.parseString(body).getAsJsonObject();
        Assert.assertTrue("Expected track_total_hits=true",
            searchBody.get("track_total_hits").getAsBoolean());
        searchCalls.incrementAndGet();
        if (failSearch || failSearchCount > 0) {
          if (failSearchCount > 0) {
            failSearchCount--;
          }
          respond(exchange, 503, "{\"error\":\"search unavailable\"}");
          return;
        }
        scrollOffset = 0;
        respond(exchange, 200, nextPage());
      } else if (path.equals("/_search/scroll") && method.equals("POST")) {
        int currentPage = scrollOffset / PAGE_SIZE + 1;
        Integer failPageForScan = failScrollPageByScan.get(searchCalls.get());
        if ((failPageForScan != null && currentPage == failPageForScan)
            || (currentPage == failScrollOnPage && searchCalls.get() <= failScrollScans)) {
          respond(exchange, 503, "{\"error\":\"scroll failed\"}");
          return;
        }
        respond(exchange, 200, nextPage());
      } else if (path.equals("/_search/scroll") && method.equals("DELETE")) {
        scrollCleared = true;
        respond(exchange, 200, "{}");
      } else if (path.equals("/_bulk")) {
        if (failBulkStatus > 0) {
          respond(exchange, failBulkStatus,
              failBulkBody != null ? failBulkBody : "{\"error\":\"bulk error\"}");
        } else if (failBulk) {
          respond(exchange, 400, "{\"error\":{\"type\":\"rejected\",\"reason\":\"bulk failed\"}}");
        } else {
          respond(exchange, 200, bulk(body));
        }
      } else {
        respond(exchange, 400, "{\"error\":\"unexpected request " + method + " " + path + "\"}");
      }
    }

    /**
     * Returns the next page of a scroll, in the format of Elasticsearch 6.
     */
    private String nextPage() {
      int currentPage = scrollOffset / PAGE_SIZE + 1;
      List<Map.Entry<String, JsonObject>> all = new ArrayList<>(docs.entrySet());
      JsonArray hits = new JsonArray();
      int end = Math.min(all.size(), scrollOffset + PAGE_SIZE);
      for (int i = scrollOffset; i < end; i++) {
        JsonObject hit = new JsonObject();
        hit.addProperty("_index", INDEX);
        hit.addProperty("_type", "meta");
        hit.addProperty("_id", all.get(i).getKey());
        hit.add("_source", all.get(i).getValue());
        hits.add(hit);
      }
      scrollOffset = end;
      int pageFailedShards = currentPage >= failedShardsFromPage ? failedShards : 0;
      JsonObject shards = new JsonObject();
      shards.addProperty("total", 5);
      shards.addProperty("successful", 5 - pageFailedShards - unassignedShards);
      shards.addProperty("skipped", 0);
      shards.addProperty("failed", pageFailedShards);
      JsonObject hitsJson = new JsonObject();
      hitsJson.addProperty("total", totalHitsOverride != null ? totalHitsOverride : all.size());
      hitsJson.add("hits", hits);
      JsonObject page = new JsonObject();
      if (!omitScrollId) {
        page.addProperty("_scroll_id", "scroll-1");
      }
      page.add("_shards", shards);
      page.add("hits", hitsJson);
      return page.toString();
    }

    private String bulk(String body) {
      String[] lines = body.split("\n");
      JsonArray items = new JsonArray();
      List<String> batchIds = new ArrayList<>();
      boolean errors = false;
      for (int i = 0; i < lines.length; i += 2) {
        JsonObject action = JsonParser.parseString(lines[i]).getAsJsonObject()
            .getAsJsonObject("index");
        Assert.assertEquals(INDEX, action.get("_index").getAsString());
        Assert.assertFalse("OpenSearch has no document types", action.has("_type"));
        String id = action.get("_id").getAsString();
        batchIds.add(id);
        int status = 201;
        if (rejectedIds.contains(id)) {
          status = 400;
        } else if (forbiddenIds.contains(id)) {
          status = 403;
        } else if (alwaysThrottledIds.contains(id) || throttledOnce.remove(id)) {
          status = 429;
        } else {
          docs.put(id, JsonParser.parseString(lines[i + 1]).getAsJsonObject());
        }
        errors |= status != 201;
        JsonObject result = new JsonObject();
        result.addProperty("_id", id);
        result.addProperty("status", status);
        if (status != 201) {
          result.addProperty("error", "status " + status);
        }
        JsonObject item = new JsonObject();
        item.add("index", result);
        items.add(item);
      }
      bulkBatches.add(batchIds);
      JsonObject response = new JsonObject();
      response.addProperty("errors", errors);
      response.add("items", items);
      return response.toString();
    }

    private static String readBody(HttpExchange exchange) throws IOException {
      ByteArrayOutputStream bytes = new ByteArrayOutputStream();
      byte[] buffer = new byte[8192];
      try (InputStream in = exchange.getRequestBody()) {
        int read;
        while ((read = in.read(buffer)) > 0) {
          bytes.write(buffer, 0, read);
        }
      }
      return new String(bytes.toByteArray(), StandardCharsets.UTF_8);
    }

    private static void respond(HttpExchange exchange, int status, String body)
        throws IOException {
      byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
      exchange.getResponseHeaders().add("Content-Type", "application/json");
      boolean noBody = "HEAD".equals(exchange.getRequestMethod());
      exchange.sendResponseHeaders(status, noBody || bytes.length == 0 ? -1 : bytes.length);
      if (!noBody && bytes.length > 0) {
        exchange.getResponseBody().write(bytes);
      }
      exchange.close();
    }
  }
}
