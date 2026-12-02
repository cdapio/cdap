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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.google.gson.JsonParser;
import com.google.gson.JsonPrimitive;
import com.google.gson.JsonSyntaxException;
import java.io.BufferedOutputStream;
import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.UncheckedIOException;
import java.io.Writer;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.Deflater;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;
import javax.annotation.Nullable;
import org.apache.hc.core5.http.HttpHost;
import org.apache.hc.core5.util.Timeout;
import org.opensearch.client.opensearch.OpenSearchClient;
import org.opensearch.client.opensearch._types.OpenSearchException;
import org.opensearch.client.opensearch.generic.Body;
import org.opensearch.client.opensearch.generic.Requests;
import org.opensearch.client.opensearch.generic.Response;
import org.opensearch.client.transport.httpclient5.ApacheHttpClient5Transport;
import org.opensearch.client.transport.httpclient5.ApacheHttpClient5TransportBuilder;
import org.opensearch.client.transport.httpclient5.ResponseException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Moves the metadata index from an Elasticsearch 6.8 cluster to an OpenSearch cluster.
 *
 * <p>OpenSearch 3 cannot open the index files that Elasticsearch 6.8 wrote, and the two clusters
 * never run at the same time. Therefore the migration has two steps that share a directory:
 * <ol>
 *   <li>{@code export} reads all documents of the index from the old cluster and writes them to a
 *       file in the directory;</li>
 *   <li>{@code import} creates the index in the new cluster and loads the documents from that
 *       file.</li>
 * </ol>
 *
 * <p>Both steps can run again after a failure. A step that completed before does nothing.
 *
 * <p>User tags and properties exist only in the old index. If the old cluster cannot return all
 * documents, the export records a {@link Status#PARTIAL} or {@link Status#UNAVAILABLE} manifest,
 * unblocks writes on the old index if it blocked them, and fails so that the caller keeps the old
 * cluster in use instead of deleting it.
 *
 * <p>The export stops writes to the old index before refreshing and scanning it, so that the
 * exported documents are complete. From then on, the old version of CDAP cannot store metadata.
 * The import records in the new index ({@link Config#MAPPING_REBUILD_REQUIRED}) that system
 * metadata can be missing, so the metadata service can write the system metadata again from the
 * application, artifact and dataset stores.
 */
public final class MetadataIndexMigrator {

  private static final Logger LOG = LoggerFactory.getLogger(MetadataIndexMigrator.class);
  private static final Gson GSON = new GsonBuilder().setPrettyPrinting().create();

  @VisibleForTesting
  static final String MANIFEST_FILE = "manifest.json";
  @VisibleForTesting
  static final String DOCS_FILE = "docs.ndjson.gz";
  @VisibleForTesting
  static final String REJECTED_DOCS_FILE = "rejected_docs.ndjson";
  @VisibleForTesting
  static final String IMPORT_COMPLETE_FILE = "IMPORT_COMPLETE";

  private static final String APPLICATION_JSON = "application/json";
  private static final String APPLICATION_NDJSON = "application/x-ndjson";
  private static final String ENDPOINT_SEARCH = "_search";
  private static final String PARAM_SCROLL = "scroll";
  private static final String FIELD_ID = "_id";
  private static final String FIELD_SOURCE = "_source";
  private static final String FIELD_ERROR = "error";
  private static final String SCROLL_KEEP_ALIVE = "5m";
  private static final int SCROLL_PAGE_SIZE = 500;
  private static final int BULK_MAX_DOCS = 1000;
  private static final int BULK_CONCURRENCY = 2;
  private static final int BULK_MAX_CHARS = 5 * 1024 * 1024;
  private static final int IO_BUFFER_BYTES = 64 * 1024;
  private static final int REQUEST_ATTEMPTS = 5;
  private static final int EXPORT_ATTEMPTS = 3;
  private static final int HTTP_BAD_REQUEST = 400;
  private static final int HTTP_NOT_FOUND = 404;
  private static final int SOCKET_TIMEOUT_MS = 120_000;
  private static final long HEALTH_POLL_MAX_SECONDS = 30;
  private static final long DEFAULT_WAIT_SECONDS = 300;
  private static final long DEFAULT_RETRY_DELAY_MS = 2000;

  /**
   * The result of an export.
   */
  enum Status {
    /** All documents of the index were exported. */
    OK,
    /** The old cluster has no metadata index. */
    EMPTY,
    /** Only a part of the documents could be read, for example because a shard is corrupt. */
    PARTIAL,
    /** No documents could be read from the old cluster. */
    UNAVAILABLE
  }

  /**
   * Describes the exported documents. The export writes this file last, so its presence means
   * that the export completed.
   */
  static final class Manifest {

    private final Status status;
    private final String index;
    private final long docCount;
    @Nullable
    private final String sha256;
    @Nullable
    private final String reason;
    @Nullable
    private final String exportId;

    Manifest(Status status, String index, long docCount, @Nullable String sha256,
        @Nullable String reason) {
      this(status, index, docCount, sha256, reason, null);
    }

    Manifest(Status status, String index, long docCount, @Nullable String sha256,
        @Nullable String reason, @Nullable String exportId) {
      this.status = status;
      this.index = index;
      this.docCount = docCount;
      this.sha256 = sha256;
      this.reason = reason;
      this.exportId = exportId;
    }

    Status getStatus() {
      return status;
    }

    String getIndex() {
      return index;
    }

    long getDocCount() {
      return docCount;
    }

    @Nullable
    String getSha256() {
      return sha256;
    }

    @Nullable
    String getReason() {
      return reason;
    }

    @Nullable
    String getExportId() {
      return exportId;
    }

    @Override
    public String toString() {
      return GSON.toJson(this);
    }
  }

  private final OpenSearchClient client;
  private final String indexName;
  private final Path dir;
  private final long waitMillis;
  private final long retryDelayMillis;
  @Nullable
  private final String exportId;
  private boolean writeBlockApplied;

  /**
   * Creates a migrator.
   *
   * @param client the client for the cluster: the old cluster for an export, the new cluster for
   *     an import
   * @param indexName the name of the metadata index
   * @param dir the directory that holds the exported documents
   * @param waitMillis how long to wait for the cluster to become usable
   * @param retryDelayMillis how long to wait before a request is sent again
   */
  MetadataIndexMigrator(OpenSearchClient client, String indexName, Path dir, long waitMillis,
      long retryDelayMillis) {
    this(client, indexName, dir, waitMillis, retryDelayMillis, null);
  }

  MetadataIndexMigrator(OpenSearchClient client, String indexName, Path dir, long waitMillis,
      long retryDelayMillis, @Nullable String exportId) {
    this.client = client;
    this.indexName = indexName;
    this.dir = dir;
    this.waitMillis = waitMillis;
    this.retryDelayMillis = retryDelayMillis;
    this.exportId = exportId;
  }

  /**
   * Runs the migration tool.
   *
   * @param args {@code export|import --url <url> --dir <dir> [--index <name>]
   *     [--wait-seconds <seconds>]}
   */
  public static void main(String[] args) {
    try {
      run(args);
    } catch (Throwable t) {
      LOG.error("Metadata index migration failed", t);
      System.exit(1);
    }
  }

  @VisibleForTesting
  static void run(String[] args) throws IOException {
    if (args.length < 1 || args.length % 2 != 1) {
      throw new IllegalArgumentException(usage());
    }
    String command = args[0];
    if (!"export".equals(command) && !"import".equals(command)) {
      throw new IllegalArgumentException(usage());
    }
    Map<String, String> options = new HashMap<>();
    for (int i = 1; i < args.length; i += 2) {
      if (options.put(args[i], args[i + 1]) != null) {
        throw new IllegalArgumentException("Duplicate option: " + args[i]);
      }
    }
    String url = options.remove("--url");
    String directory = options.remove("--dir");
    String index = options.containsKey("--index") ? options.remove("--index")
        : Config.DEFAULT_INDEX_NAME;
    String exportId = options.remove("--export-id");
    long waitSeconds = options.containsKey("--wait-seconds")
        ? Long.parseLong(options.remove("--wait-seconds")) : DEFAULT_WAIT_SECONDS;
    if (isNullOrEmpty(url) || isNullOrEmpty(directory) || isNullOrEmpty(index)
        || (exportId != null && (exportId.isEmpty() || !"export".equals(command)))
        || waitSeconds < 0 || !options.isEmpty()) {
      throw new IllegalArgumentException(usage());
    }
    long waitMillis = Math.multiplyExact(waitSeconds, 1000L);

    try (ApacheHttpClient5Transport transport = createTransport(url, SOCKET_TIMEOUT_MS)) {
      OpenSearchClient client = new OpenSearchClient(transport);
      MetadataIndexMigrator migrator = new MetadataIndexMigrator(
          client, index, Paths.get(directory), waitMillis, DEFAULT_RETRY_DELAY_MS, exportId);
      if ("export".equals(command)) {
        migrator.exportIndex();
      } else {
        migrator.importIndex();
      }
    }
  }

  private static boolean isNullOrEmpty(@Nullable String value) {
    return value == null || value.isEmpty();
  }

  @VisibleForTesting
  static ApacheHttpClient5Transport createTransport(String url, int socketTimeoutMs) {
    HttpHost host = parseHost(url);
    Timeout timeout = Timeout.ofMilliseconds(socketTimeoutMs);
    return ApacheHttpClient5TransportBuilder.builder(host)
        .setMapper(ElasticsearchMetadataStorage.MAPPER)
        .setConnectionConfigCallback(c -> c.setSocketTimeout(timeout))
        .setRequestConfigCallback(r -> r.setResponseTimeout(timeout))
        .build();
  }

  private static HttpHost parseHost(String url) {
    String normalized = url.contains("://") ? url : "http://" + url;
    URI uri = URI.create(normalized);
    String rawScheme = uri.getScheme();
    String host = uri.getHost();
    if (rawScheme == null || host == null) {
      throw new IllegalArgumentException("Invalid cluster URL: missing scheme or host");
    }
    String scheme = rawScheme.toLowerCase(Locale.ROOT);
    if (!"http".equals(scheme) && !"https".equals(scheme)) {
      throw new IllegalArgumentException("Unsupported scheme in cluster URL: " + scheme);
    }
    String path = uri.getRawPath();
    if (uri.getRawUserInfo() != null || uri.getRawQuery() != null || uri.getRawFragment() != null
        || (path != null && !path.isEmpty() && !"/".equals(path))) {
      throw new IllegalArgumentException(
          "Cluster URL must not contain userinfo, path, query, or fragment");
    }
    int port = uri.getPort();
    if (port == -1) {
      port = "https".equals(scheme) ? 9243 : 9200;
    }
    return new HttpHost(scheme, host, port);
  }

  private static String usage() {
    return "Usage: " + MetadataIndexMigrator.class.getName()
        + " export|import --url <url> --dir <dir> [--index <name>] [--wait-seconds <seconds>]"
        + " [--export-id <id>]";
  }

  /**
   * Writes all documents of the index to the directory.
   *
   * <p>Succeeds only when all documents are exported ({@link Status#OK}) or the index does not
   * exist ({@link Status#EMPTY}). If the cluster or index is not usable, writes the diagnostic
   * manifest, unblocks writes if applied, and throws {@link IOException} so the old cluster is
   * kept in use.
   *
   * @throws IOException if the export is incomplete or the directory cannot be written
   */
  void exportIndex() throws IOException {
    Files.createDirectories(dir);
    if (Files.exists(dir.resolve(IMPORT_COMPLETE_FILE))) {
      LOG.info("The import completed before. Nothing to export.");
      return;
    }
    Manifest existing = readManifest();
    if (existing != null
        && (existing.getStatus() == Status.OK || existing.getStatus() == Status.EMPTY)
        && Objects.equals(existing.getExportId(), exportId)
        && isExportIntact(existing)) {
      LOG.info("The export completed before: {}", existing);
      return;
    }

    writeBlockApplied = false;
    Manifest manifest;
    try {
      manifest = exportWhenUsable();
      writeAtomically(dir.resolve(MANIFEST_FILE), manifest.toString());
    } catch (IOException | RuntimeException e) {
      // Without a manifest the migration does not continue, and the old cluster stays in use.
      unblockWritesIfApplied();
      throw e;
    }
    LOG.info("Export finished: {}", manifest);
    if (manifest.getStatus() == Status.UNAVAILABLE || manifest.getStatus() == Status.PARTIAL) {
      unblockWritesIfApplied();
      throw new IOException("Incomplete export of index " + indexName + ": " + manifest);
    }
  }

  /**
   * Loads the exported documents into the index of the new cluster.
   *
   * @throws IOException if the import did not complete. The caller can run it again.
   */
  void importIndex() throws IOException {
    Path completeFile = dir.resolve(IMPORT_COMPLETE_FILE);
    if (Files.exists(completeFile)) {
      deleteDocsFileQuietly();
      LOG.info("The import completed before. Nothing to import.");
      return;
    }
    Manifest manifest = readManifest();
    if (manifest == null) {
      throw new IOException("No " + MANIFEST_FILE + " in " + dir + ". Run the export first.");
    }
    if (manifest.getDocCount() > 0 && !isExportIntact(manifest)) {
      throw new IOException("The exported documents in " + dir + " do not match " + manifest);
    }

    waitForCluster();
    createIndexIfAbsent();
    long rejected = 0;
    if (manifest.getDocCount() > 0) {
      // A failed import leaves the bulk load settings on an index that nothing reads yet, and
      // the retry resets them.
      setBulkLoadSettings(true);
      rejected = loadDocuments();
      setBulkLoadSettings(false);
      // Write the asynchronously logged documents to disk before the import counts as complete.
      request("POST", Arrays.asList(indexName, "_flush")).ensureSuccess();
    }

    request("POST", Arrays.asList(indexName, "_refresh")).ensureSuccess();
    JsonObject countResponse = request("GET", Arrays.asList(indexName, "_count"))
        .ensureSuccess().getJson();
    JsonElement countElement = countResponse.get("count");
    if (countElement == null || !countElement.isJsonPrimitive()) {
      throw new IOException("Missing count in _count response: " + countResponse);
    }
    long indexed = countElement.getAsLong();
    if (indexed < manifest.getDocCount() - rejected) {
      throw new IOException(String.format(
          "Index %s has %d documents after the import, expected %d exported minus %d rejected",
          indexName, indexed, manifest.getDocCount(), rejected));
    }

    // CDAP was in use while the index moved, and its writes of system metadata failed without
    // notice in that time. Also, the export can be incomplete. In both cases the metadata
    // service must write the system metadata again.
    markRebuildRequired();
    JsonObject summary = new JsonObject();
    summary.addProperty("export_status", manifest.getStatus().name());
    summary.addProperty("indexed", indexed);
    summary.addProperty("rejected", rejected);
    writeAtomically(completeFile, GSON.toJson(summary));
    deleteDocsFileQuietly();
    LOG.info("Import finished: {}", summary);
  }

  /**
   * Exports the index when the old cluster can tell whether it has the index and its primary
   * shards are active. Waits for that until the wait time is over. The time of the export itself
   * does not count.
   */
  private Manifest exportWhenUsable() throws IOException {
    long deadline = System.currentTimeMillis() + waitMillis;
    while (true) {
      String problem = null;
      HttpResponse exists = null;
      try {
        exists = execute("HEAD", Collections.singletonList(indexName),
            Collections.emptyMap(), null, APPLICATION_JSON);
      } catch (IOException | RuntimeException e) {
        problem = e.toString();
      }
      if (exists != null) {
        if (exists.getStatus() == HTTP_NOT_FOUND) {
          return new Manifest(Status.EMPTY, indexName, 0, null, null, exportId);
        }
        if (exists.isSuccess()) {
          return exportAfterHealthCheck(deadline);
        }
        problem = exists.toString();
      }
      if (System.currentTimeMillis() >= deadline) {
        LOG.warn("Giving up on the export of index {}: {}", indexName, problem);
        return new Manifest(Status.UNAVAILABLE, indexName, 0, null, problem, exportId);
      }
      LOG.warn("Index {} is not usable yet, trying again: {}", indexName, problem);
      sleep(retryDelayMillis);
    }
  }

  private Manifest exportAfterHealthCheck(long deadline) throws IOException {
    String healthProblem = waitForYellow(
        Arrays.asList("_cluster", "health", indexName), deadline);
    if (healthProblem != null) {
      LOG.warn("Giving up on the export of index {}: {}", indexName, healthProblem);
      return new Manifest(Status.UNAVAILABLE, indexName, 0, null, healthProblem, exportId);
    }
    return exportDocuments();
  }

  /**
   * Writes the documents of the index to the documents file.
   *
   * <p>If the cluster stops to answer during the scan, this method scans again. If no scan
   * completes, it keeps the scan that returned the most documents.
   *
   * @throws IOException if the file cannot be written
   */
  private Manifest exportDocuments() throws IOException {
    // Stop writes before refreshing so no live write can land between the refresh and the block.
    if (!setWriteBlock(true)) {
      return new Manifest(Status.UNAVAILABLE, indexName, 0, null,
          "Unable to set write block on index " + indexName, exportId);
    }
    try {
      logIfFailed("POST " + indexName + "/_refresh",
          execute("POST", Arrays.asList(indexName, "_refresh"), Collections.emptyMap(),
              null, APPLICATION_JSON));
    } catch (IOException | RuntimeException e) {
      LOG.warn("Unable to refresh index {}: {}", indexName, e.getMessage());
    }

    Path docsFile = dir.resolve(DOCS_FILE);
    Path tmpFile = dir.resolve(DOCS_FILE + ".tmp");
    Files.deleteIfExists(docsFile);
    Scan best = null;
    for (int attempt = 1; attempt <= EXPORT_ATTEMPTS; attempt++) {
      Scan scan = scanToFile(tmpFile);
      if (best == null || scan.incompleteReason == null || scan.exported > best.exported) {
        Files.move(tmpFile, docsFile, StandardCopyOption.REPLACE_EXISTING,
            StandardCopyOption.ATOMIC_MOVE);
        best = scan;
      }
      // Scan again only if a request failed. Failed shards do not get better with a new scan.
      if (!scan.requestFailed) {
        break;
      }
      LOG.warn("Scan {} of index {} stopped after {} documents: {}", attempt, indexName,
          scan.exported, scan.incompleteReason);
      if (attempt < EXPORT_ATTEMPTS) {
        sleep(retryDelayMillis);
      }
    }
    Files.deleteIfExists(tmpFile);

    if (best.incompleteReason == null) {
      return new Manifest(Status.OK, indexName, best.exported, best.sha256, null, exportId);
    }
    if (best.exported == 0) {
      Files.deleteIfExists(docsFile);
      return new Manifest(Status.UNAVAILABLE, indexName, 0, null, best.incompleteReason, exportId);
    }
    return new Manifest(Status.PARTIAL, indexName, best.exported, best.sha256,
        best.incompleteReason, exportId);
  }

  /**
   * Scrolls over all documents of the index and writes one line for each document. Stops at the
   * first request that the cluster does not answer.
   *
   * @throws IOException if the file cannot be written
   */
  private Scan scanToFile(Path file) throws IOException {
    JsonObject search = new JsonObject();
    search.addProperty("size", SCROLL_PAGE_SIZE);
    search.addProperty("track_total_hits", true);
    JsonArray sort = new JsonArray();
    sort.add(new JsonPrimitive("_doc"));
    search.add("sort", sort);

    MessageDigest digest = newSha256();
    long exported = 0;
    long total = -1;
    String incompleteReason = null;
    boolean requestFailed = false;
    String scrollId = null;
    // Fetches the next page while the current page is written to the file.
    ExecutorService prefetcher = Executors.newSingleThreadExecutor();
    try (Writer writer = newDocsWriter(file, digest)) {
      try {
        // Single attempt: exportDocuments() runs a fresh scan if this fails.
        JsonObject page = executeJson("POST", Arrays.asList(indexName, ENDPOINT_SEARCH),
            ImmutableMap.of(PARAM_SCROLL, SCROLL_KEEP_ALIVE), search);
        total = getTotalHits(page);
        while (true) {
          scrollId = extractScrollId(page, scrollId);
          String shardProblem = checkShards(page);
          if (shardProblem != null) {
            incompleteReason = shardProblem;
          }
          JsonArray hits = page.getAsJsonObject("hits").getAsJsonArray("hits");
          if (hits.size() == 0) {
            break;
          }
          Future<JsonObject> nextPage = null;
          if (scrollId != null) {
            JsonObject next = new JsonObject();
            next.addProperty(PARAM_SCROLL, SCROLL_KEEP_ALIVE);
            next.addProperty("scroll_id", scrollId);
            // Do not retry _search/scroll in place: retrying after a timeout can skip a page if
            // the cluster already advanced the scroll cursor. Let exportDocuments() run a fresh
            // scan.
            nextPage = prefetcher.submit(() -> executeJson("POST",
                Arrays.asList(ENDPOINT_SEARCH, PARAM_SCROLL), Collections.emptyMap(), next));
          }
          exported += writeHits(hits, writer);
          if (nextPage == null) {
            throw new ClusterException("Search response did not include _scroll_id");
          }
          page = await(nextPage);
        }
      } catch (ClusterException | RuntimeException e) {
        // Keep the documents that the scan wrote before the failure; flush/close IOExceptions
        // from the outer try-with-resources still propagate cleanly.
        LOG.warn("Scan of index {} failed after {} documents", indexName, exported, e);
        requestFailed = true;
        incompleteReason = e.getMessage() == null ? e.toString() : e.getMessage();
      }
    } finally {
      prefetcher.shutdownNow();
      clearScroll(scrollId);
    }
    if (incompleteReason == null && exported != total) {
      incompleteReason = String.format("Read %d of %d documents", exported, total);
    }
    return new Scan(exported, toHex(digest.digest()), incompleteReason, requestFailed);
  }

  @Nullable
  private static String extractScrollId(JsonObject page, @Nullable String current) {
    JsonElement scrollElement = page.get("_scroll_id");
    if (scrollElement != null && scrollElement.isJsonPrimitive()) {
      return scrollElement.getAsString();
    }
    return current;
  }

  @Nullable
  private static String checkShards(JsonObject page) {
    // A shard that has no copy to search counts neither as successful nor as failed.
    JsonObject shards = page.getAsJsonObject("_shards");
    if (shards.get("successful").getAsInt() < shards.get("total").getAsInt()) {
      return "Not all shards answered: " + shards;
    }
    return null;
  }

  private static long writeHits(JsonArray hits, Writer writer) throws IOException {
    long count = 0;
    for (JsonElement hit : hits) {
      JsonObject line = new JsonObject();
      line.add(FIELD_ID, hit.getAsJsonObject().get(FIELD_ID));
      line.add(FIELD_SOURCE, hit.getAsJsonObject().get(FIELD_SOURCE));
      writer.write(line.toString());
      writer.write('\n');
      count++;
    }
    return count;
  }

  /**
   * Stops or allows writes to the index.
   *
   * @return whether the cluster accepted the setting update
   */
  private boolean setWriteBlock(boolean blocked) {
    JsonObject settings = new JsonObject();
    settings.addProperty("index.blocks.write", blocked);
    if (blocked) {
      // Mark before sending so a response timeout after the cluster applied the block still
      // triggers an idempotent unblock on cleanup.
      writeBlockApplied = true;
    }
    try {
      HttpResponse response = request("PUT", Arrays.asList(indexName, "_settings"), settings);
      if (response.isSuccess()) {
        writeBlockApplied = blocked;
        return true;
      }
      if (blocked) {
        writeBlockApplied = false;
      }
      LOG.warn("Unable to set the write block of index {} to {}: {}", indexName, blocked, response);
      return false;
    } catch (ClusterException | RuntimeException e) {
      LOG.warn("Unable to set the write block of index {} to {}: {}", indexName, blocked,
          e.getMessage());
      return false;
    }
  }

  private void unblockWritesIfApplied() {
    if (!writeBlockApplied) {
      return;
    }
    boolean interrupted = Thread.interrupted();
    try {
      setWriteBlock(false);
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private void clearScroll(@Nullable String scrollId) {
    if (scrollId == null) {
      return;
    }
    JsonObject clear = new JsonObject();
    clear.addProperty("scroll_id", scrollId);
    try {
      execute("DELETE", Arrays.asList(ENDPOINT_SEARCH, PARAM_SCROLL), Collections.emptyMap(),
          clear.toString(), APPLICATION_JSON);
    } catch (IOException | RuntimeException e) {
      LOG.debug("Unable to clear the scroll. It expires by itself.", e);
    }
  }

  /**
   * Returns the total number of hits. Elasticsearch 6 returns a number, later versions and
   * OpenSearch return an object.
   */
  private static long getTotalHits(JsonObject searchResponse) {
    JsonElement total = searchResponse.getAsJsonObject("hits").get("total");
    return total.isJsonObject() ? total.getAsJsonObject().get("value").getAsLong()
        : total.getAsLong();
  }

  private void waitForCluster() throws IOException {
    String problem = waitForYellow(
        Arrays.asList("_cluster", "health"), System.currentTimeMillis() + waitMillis);
    if (problem != null) {
      throw new IOException("The cluster is not ready for the import: " + problem);
    }
  }

  /**
   * Polls a cluster or index health endpoint until its status is at least yellow or the deadline
   * expires.
   *
   * @return null if ready, or a description of the last problem on timeout
   */
  @Nullable
  private String waitForYellow(List<String> healthPath, long deadline) {
    while (true) {
      long startMs = System.currentTimeMillis();
      long remainingMs = Math.max(1000L, deadline - startMs);
      long pollSeconds = Math.min(HEALTH_POLL_MAX_SECONDS, (remainingMs + 999L) / 1000L);
      String problem;
      try {
        HttpResponse health = execute("GET", healthPath,
            ImmutableMap.of("wait_for_status", "yellow", "timeout", pollSeconds + "s"),
            null, APPLICATION_JSON);
        if (health.isSuccess()) {
          JsonElement timedOut = health.getJson().get("timed_out");
          if (timedOut != null && timedOut.isJsonPrimitive() && !timedOut.getAsBoolean()) {
            return null;
          }
        }
        problem = health.toString();
      } catch (IOException | RuntimeException e) {
        problem = e.toString();
      }
      long now = System.currentTimeMillis();
      if (now >= deadline) {
        return problem;
      }
      LOG.warn("Health {} is not ready yet, trying again: {}", healthPath, problem);
      if (now - startMs < retryDelayMillis) {
        sleep(retryDelayMillis);
      }
    }
  }

  /**
   * Creates the index in the same way as {@link ElasticsearchMetadataStorage#createIndex()} does
   * without configuration: the number of shards and replicas are the defaults of the cluster.
   */
  private void createIndexIfAbsent() throws IOException {
    IOException lastError = null;
    for (int attempt = 1; attempt <= REQUEST_ATTEMPTS; attempt++) {
      if (attempt > 1) {
        sleep(retryDelayMillis);
      }
      try {
        ElasticsearchMetadataStorage.createIndexIfAbsent(client, indexName);
        return;
      } catch (IOException e) {
        if (e.getCause() instanceof OpenSearchException
            && !isRetryable(((OpenSearchException) e.getCause()).status())) {
          throw e;
        }
        lastError = e;
        LOG.warn("Creating index {} failed in attempt {}: {}", indexName, attempt, e.toString());
      }
    }
    throw lastError;
  }

  /**
   * Sends the exported documents to the index.
   *
   * @return the number of documents that the cluster rejected
   */
  private long loadDocuments() throws IOException {
    Files.deleteIfExists(dir.resolve(REJECTED_DOCS_FILE));
    AtomicLong rejected = new AtomicLong();
    AtomicLong imported = new AtomicLong();
    // With more than one _bulk request in flight, the cluster keeps indexing on one thread while
    // another thread writes its indexing buffer to disk.
    ExecutorService senders = Executors.newFixedThreadPool(BULK_CONCURRENCY);
    Deque<Future<Void>> inFlight = new ArrayDeque<>();
    List<JsonObject> batch = new ArrayList<>();
    int batchChars = 0;
    try (BufferedReader reader = newDocsReader(dir.resolve(DOCS_FILE))) {
      String line;
      while ((line = reader.readLine()) != null) {
        JsonObject doc;
        try {
          JsonElement parsed = JsonParser.parseString(line);
          if (!parsed.isJsonObject()) {
            throw new JsonParseException("Expected JSON object");
          }
          doc = parsed.getAsJsonObject();
          if (!isValidExportedDoc(doc)) {
            throw new JsonParseException("Expected string _id and object _source");
          }
        } catch (JsonParseException e) {
          rejected.incrementAndGet();
          rejectRawLine(line, e.getMessage());
          continue;
        }
        if (!batch.isEmpty()
            && (batch.size() >= BULK_MAX_DOCS || batchChars + line.length() > BULK_MAX_CHARS)) {
          submitBatch(senders, inFlight, batch, rejected, imported);
          batch = new ArrayList<>();
          batchChars = 0;
        }
        batch.add(doc);
        batchChars += line.length();
      }
      if (!batch.isEmpty()) {
        submitBatch(senders, inFlight, batch, rejected, imported);
      }
      while (!inFlight.isEmpty()) {
        await(inFlight.poll());
      }
    } finally {
      senders.shutdownNow();
    }
    return rejected.get();
  }

  /**
   * Sends a batch on another thread, after waiting for the oldest batch if the maximum number of
   * batches is in flight.
   */
  private void submitBatch(ExecutorService senders, Deque<Future<Void>> inFlight,
      List<JsonObject> batch, AtomicLong rejected, AtomicLong imported) throws IOException {
    if (inFlight.size() >= BULK_CONCURRENCY) {
      await(inFlight.poll());
    }
    inFlight.add(senders.submit(() -> {
      long batchRejected = sendBatch(batch);
      rejected.addAndGet(batchRejected);
      LOG.info("Imported {} documents", imported.addAndGet(batch.size() - batchRejected));
      return null;
    }));
  }

  /**
   * Waits for a task and rethrows its failure.
   */
  private static <T> T await(Future<T> future) throws IOException {
    try {
      return future.get();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Interrupted during the metadata index migration", e);
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      if (cause instanceof IOException) {
        throw (IOException) cause;
      }
      if (cause instanceof RuntimeException) {
        throw (RuntimeException) cause;
      }
      throw new IllegalStateException(cause);
    }
  }

  /**
   * Indexes one batch of documents. Sends the documents again that failed for a reason that can
   * go away. Writes the documents that the cluster rejected as invalid to a file and continues,
   * because one invalid document must not stop the migration.
   *
   * @return the number of rejected documents
   */
  private long sendBatch(List<JsonObject> batch) throws IOException {
    long rejected = 0;
    List<JsonObject> pending = batch;
    for (int attempt = 1; !pending.isEmpty(); attempt++) {
      JsonObject response = successJson(request("POST", Collections.singletonList("_bulk"),
          Collections.emptyMap(), buildBulkBody(pending), APPLICATION_NDJSON));
      JsonElement errors = response.get("errors");
      if (errors != null && errors.isJsonPrimitive() && !errors.getAsBoolean()) {
        return rejected;
      }

      List<JsonObject> failed = new ArrayList<>();
      rejected += processBulkItems(response, pending, failed);
      if (failed.isEmpty()) {
        return rejected;
      }
      if (attempt >= REQUEST_ATTEMPTS) {
        throw new IOException(String.format("%d documents were not indexed after %d attempts",
            failed.size(), attempt));
      }
      pending = failed;
      sleep(retryDelayMillis);
    }
    return rejected;
  }

  private String buildBulkBody(List<JsonObject> pending) {
    StringBuilder body = new StringBuilder();
    for (JsonObject doc : pending) {
      JsonObject target = new JsonObject();
      target.addProperty("_index", indexName);
      target.add(FIELD_ID, doc.get(FIELD_ID));
      JsonObject action = new JsonObject();
      action.add("index", target);
      body.append(action).append('\n').append(doc.get(FIELD_SOURCE)).append('\n');
    }
    return body.toString();
  }

  private long processBulkItems(JsonObject response, List<JsonObject> pending,
      List<JsonObject> retryable) throws IOException {
    JsonArray items = response.getAsJsonArray("items");
    if (items == null || items.size() != pending.size()) {
      throw new IOException("Unexpected _bulk response: " + response);
    }
    long rejected = 0;
    for (int i = 0; i < pending.size(); i++) {
      JsonObject result = items.get(i).getAsJsonObject().getAsJsonObject("index");
      int status = result.get("status").getAsInt();
      if (status == HTTP_BAD_REQUEST) {
        rejected++;
        reject(pending.get(i), result.get(FIELD_ERROR));
      } else if (isRetryable(status)) {
        retryable.add(pending.get(i));
      } else if (status < 200 || status >= 300) {
        throw new IOException("Unable to index document " + pending.get(i).get(FIELD_ID) + ": "
            + result);
      }
    }
    return rejected;
  }

  private static boolean isValidExportedDoc(JsonObject doc) {
    JsonElement id = doc.get(FIELD_ID);
    JsonElement source = doc.get(FIELD_SOURCE);
    return id != null && id.isJsonPrimitive() && id.getAsJsonPrimitive().isString()
        && !id.getAsString().isEmpty()
        && source != null && source.isJsonObject();
  }

  /**
   * Turns off refreshes and translog syncs and flushes for the bulk load, or resets them to the
   * defaults.
   */
  private void setBulkLoadSettings(boolean loading) throws IOException {
    JsonObject settings = new JsonObject();
    settings.add("index.refresh_interval", loading ? new JsonPrimitive("-1") : JsonNull.INSTANCE);
    settings.add("index.translog.durability",
        loading ? new JsonPrimitive("async") : JsonNull.INSTANCE);
    settings.add("index.translog.flush_threshold_size",
        loading ? new JsonPrimitive("2gb") : JsonNull.INSTANCE);
    request("PUT", Arrays.asList(indexName, "_settings"), settings).ensureSuccess();
  }

  private void markRebuildRequired() throws IOException {
    IOException lastError = null;
    for (int attempt = 1; attempt <= REQUEST_ATTEMPTS; attempt++) {
      if (attempt > 1) {
        sleep(retryDelayMillis);
      }
      try {
        ElasticsearchMetadataStorage.setRebuildRequired(client, indexName, true);
        return;
      } catch (IOException e) {
        lastError = e;
        LOG.warn("Setting rebuild_required on index {} failed in attempt {}: {}",
            indexName, attempt, e.toString());
      }
    }
    throw lastError;
  }

  private void deleteDocsFileQuietly() {
    try {
      Files.deleteIfExists(dir.resolve(DOCS_FILE));
    } catch (IOException e) {
      LOG.warn("Unable to delete exported documents file {}", dir.resolve(DOCS_FILE), e);
    }
  }

  private void reject(JsonObject doc, JsonElement error) throws IOException {
    LOG.error("The cluster rejected document {}: {}", doc.get(FIELD_ID), error);
    JsonObject line = new JsonObject();
    line.add("doc", doc);
    line.add(FIELD_ERROR, error);
    appendRejected(line);
  }

  private void rejectRawLine(String rawLine, String error) throws IOException {
    LOG.error("Skipping malformed document line: {}", error);
    JsonObject line = new JsonObject();
    line.addProperty("raw_line", rawLine);
    line.addProperty(FIELD_ERROR, error);
    appendRejected(line);
  }

  private synchronized void appendRejected(JsonObject line) throws IOException {
    Files.write(dir.resolve(REJECTED_DOCS_FILE),
        (line + "\n").getBytes(StandardCharsets.UTF_8),
        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
  }

  private JsonObject executeJson(String method, List<String> path, Map<String, String> parameters,
      JsonObject body) throws ClusterException {
    try {
      return successJson(execute(method, path, parameters, body.toString(), APPLICATION_JSON));
    } catch (IOException e) {
      throw new ClusterException(e.toString(), e);
    }
  }

  private HttpResponse request(String method, List<String> path) throws ClusterException {
    return request(method, path, Collections.emptyMap(), null, APPLICATION_JSON);
  }

  private HttpResponse request(String method, List<String> path, JsonObject body)
      throws ClusterException {
    return request(method, path, Collections.emptyMap(), body.toString(), APPLICATION_JSON);
  }

  /**
   * Sends a request. Sends it again if the cluster did not answer or answered with a status that
   * can go away. All requests sent through this method can be repeated.
   *
   * @return the response, which can have a status that is not 2xx
   * @throws ClusterException if the cluster did not give a final answer
   */
  private HttpResponse request(String method, List<String> path, Map<String, String> parameters,
      @Nullable String body, String contentType) throws ClusterException {
    String problem = null;
    Throwable lastCause = null;
    for (int attempt = 1; attempt <= REQUEST_ATTEMPTS; attempt++) {
      if (attempt > 1) {
        sleep(retryDelayMillis);
      }
      try {
        HttpResponse response = execute(method, path, parameters, body, contentType);
        if (!isRetryable(response.getStatus())) {
          return response;
        }
        problem = response.toString();
        lastCause = null;
      } catch (IOException e) {
        problem = e.toString();
        lastCause = e;
      }
      LOG.warn("Request {} {} failed in attempt {}: {}", method, path, attempt, problem);
    }
    throw lastCause == null ? new ClusterException(problem)
        : new ClusterException(problem, lastCause);
  }

  private HttpResponse execute(String method, List<String> path, Map<String, String> parameters,
      @Nullable String body, String contentType) throws IOException {
    Requests.JsonBodyBuilder builder = Requests.builder()
        .method(method)
        .endpoint(buildEndpoint(path))
        .query(parameters);
    if (body != null) {
      builder.body(Body.from(body.getBytes(StandardCharsets.UTF_8), contentType));
    }
    try (Response response = client.generic().execute(builder.build())) {
      String responseBody = response.getBody().map(Body::bodyAsString).orElse("");
      return new HttpResponse(response.getStatus(), responseBody);
    } catch (UncheckedIOException e) {
      throw e.getCause();
    } catch (IOException e) {
      ResponseException responseError = findResponseException(e);
      if (responseError == null) {
        throw e;
      }
      String errorMessage = responseError.getMessage();
      return new HttpResponse(responseError.status(), errorMessage == null ? "" : errorMessage);
    }
  }

  @Nullable
  private static ResponseException findResponseException(Throwable throwable) {
    for (Throwable current = throwable; current != null; current = current.getCause()) {
      if (current instanceof ResponseException) {
        return (ResponseException) current;
      }
    }
    return null;
  }

  private static String buildEndpoint(List<String> path) {
    StringBuilder endpoint = new StringBuilder();
    for (String segment : path) {
      endpoint.append('/');
      endpoint.append(URLEncoder.encode(segment, StandardCharsets.UTF_8).replace("+", "%20"));
    }
    return endpoint.toString();
  }

  private static JsonObject successJson(HttpResponse response) throws ClusterException {
    try {
      return response.ensureSuccess().getJson();
    } catch (IOException e) {
      throw new ClusterException(e.getMessage(), e);
    }
  }

  private static boolean isRetryable(int status) {
    return status == 408 || status == 429 || status >= 500;
  }

  private static void logIfFailed(String action, HttpResponse response) {
    if (!response.isSuccess()) {
      LOG.warn("Continuing after {} failed: {}", action, response);
    }
  }

  @Nullable
  private Manifest readManifest() throws IOException {
    Path file = dir.resolve(MANIFEST_FILE);
    if (!Files.exists(file)) {
      return null;
    }
    try {
      Manifest manifest = GSON.fromJson(
          new String(Files.readAllBytes(file), StandardCharsets.UTF_8), Manifest.class);
      if (manifest == null || manifest.getStatus() == null || manifest.getDocCount() < 0) {
        return null;
      }
      return manifest;
    } catch (JsonSyntaxException e) {
      LOG.warn("Ignoring invalid manifest {}", file, e);
      return null;
    }
  }

  /**
   * Returns whether the file of exported documents is the one that the manifest describes.
   */
  private boolean isExportIntact(Manifest manifest) throws IOException {
    if (manifest.getDocCount() == 0) {
      return true;
    }
    Path docs = dir.resolve(DOCS_FILE);
    if (!Files.exists(docs)) {
      return false;
    }
    MessageDigest digest = newSha256();
    byte[] buffer = new byte[IO_BUFFER_BYTES];
    try (InputStream in = Files.newInputStream(docs)) {
      int read;
      while ((read = in.read(buffer)) > 0) {
        digest.update(buffer, 0, read);
      }
    }
    return toHex(digest.digest()).equals(manifest.getSha256());
  }

  /**
   * Writes a file in such a way that it is either complete or absent.
   */
  private static void writeAtomically(Path file, String content) throws IOException {
    Path tmpFile = file.resolveSibling(file.getFileName() + ".tmp");
    try (OutputStream out = Files.newOutputStream(tmpFile)) {
      out.write(content.getBytes(StandardCharsets.UTF_8));
    }
    Files.move(tmpFile, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
  }

  private static MessageDigest newSha256() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException e) {
      // Every Java platform has SHA-256.
      throw new IllegalStateException(e);
    }
  }

  private static String toHex(byte[] bytes) {
    StringBuilder hex = new StringBuilder(bytes.length * 2);
    for (byte b : bytes) {
      hex.append(String.format("%02x", b));
    }
    return hex.toString();
  }

  private static void sleep(long millis) {
    try {
      Thread.sleep(millis);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Interrupted during the metadata index migration", e);
    }
  }

  /**
   * An HTTP response whose body has been read so the underlying transport response can be closed.
   */
  private static final class HttpResponse {

    private final int status;
    private final String body;

    private HttpResponse(int status, String body) {
      this.status = status;
      this.body = body;
    }

    int getStatus() {
      return status;
    }

    boolean isSuccess() {
      return status >= 200 && status < 300;
    }

    HttpResponse ensureSuccess() throws IOException {
      if (!isSuccess()) {
        throw new IOException("Request failed with " + this);
      }
      return this;
    }

    JsonObject getJson() throws IOException {
      try {
        JsonElement parsed = JsonParser.parseString(body);
        if (!parsed.isJsonObject()) {
          throw new IOException("Expected JSON object in response: " + this);
        }
        return parsed.getAsJsonObject();
      } catch (JsonParseException e) {
        throw new IOException("Invalid JSON in response: " + this, e);
      }
    }

    @Override
    public String toString() {
      return "HTTP " + status + ": " + body;
    }
  }

  /**
   * The result of one scan over the index.
   */
  private static final class Scan {

    private final long exported;
    private final String sha256;
    /** Why the scan did not return all documents, or null if it did. */
    @Nullable
    private final String incompleteReason;
    /** Whether the scan stopped because the cluster did not answer a request. */
    private final boolean requestFailed;

    Scan(long exported, String sha256, @Nullable String incompleteReason, boolean requestFailed) {
      this.exported = exported;
      this.sha256 = sha256;
      this.incompleteReason = incompleteReason;
      this.requestFailed = requestFailed;
    }
  }

  private static Writer newDocsWriter(Path file, MessageDigest digest) throws IOException {
    OutputStream raw = Files.newOutputStream(file);
    try {
      OutputStream buffered = new BufferedOutputStream(raw, IO_BUFFER_BYTES);
      OutputStream gzip = new FastGzipOutputStream(
          new DigestOutputStream(buffered, digest), IO_BUFFER_BYTES);
      return new BufferedWriter(new OutputStreamWriter(gzip, StandardCharsets.UTF_8));
    } catch (IOException | RuntimeException e) {
      raw.close();
      throw e;
    }
  }

  private static BufferedReader newDocsReader(Path file) throws IOException {
    InputStream raw = Files.newInputStream(file);
    try {
      return new BufferedReader(new InputStreamReader(
          new GZIPInputStream(raw, IO_BUFFER_BYTES), StandardCharsets.UTF_8));
    } catch (IOException | RuntimeException e) {
      raw.close();
      throw e;
    }
  }

  private static final class FastGzipOutputStream extends GZIPOutputStream {

    FastGzipOutputStream(OutputStream out, int bufferSize) throws IOException {
      super(out, bufferSize);
      def.setLevel(Deflater.BEST_SPEED);
    }
  }

  /**
   * The cluster did not give a usable answer. The export handles this state, hence it has its
   * own type, different from a failure to write the export files.
   */
  private static final class ClusterException extends IOException {

    ClusterException(String message) {
      super(message);
    }

    ClusterException(String message, Throwable cause) {
      super(message, cause);
    }
  }
}
