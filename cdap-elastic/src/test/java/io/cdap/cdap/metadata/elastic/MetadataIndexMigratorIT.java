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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.gson.Gson;
import io.cdap.cdap.api.metadata.MetadataEntity;
import io.cdap.cdap.api.metadata.MetadataScope;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.metadata.elastic.MetadataIndexMigrator.Manifest;
import io.cdap.cdap.metadata.elastic.MetadataIndexMigrator.Status;
import io.cdap.cdap.spi.metadata.Metadata;
import io.cdap.cdap.spi.metadata.MetadataMutation;
import io.cdap.cdap.spi.metadata.MutationOptions;
import io.cdap.cdap.spi.metadata.Read;
import io.cdap.cdap.spi.metadata.ScopedName;
import jakarta.json.JsonString;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Random;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.opensearch.client.json.JsonData;
import org.opensearch.client.opensearch.OpenSearchClient;
import org.opensearch.client.transport.httpclient5.ApacheHttpClient5Transport;

/**
 * Integration test for {@link MetadataIndexMigrator} against a live OpenSearch node.
 */
public class MetadataIndexMigratorIT {

  private static final int TEST_SOCKET_TIMEOUT_MS = 10_000;

  @Rule
  public final TemporaryFolder tmpFolder = new TemporaryFolder();

  @Test
  public void testMigrateRealIndex() throws IOException {
    String port = System.getProperty("elastic.http.port", "9200");
    int suffix = new Random().nextInt(Integer.MAX_VALUE);
    String sourceIndex = "source" + suffix;
    String targetIndex = "target" + suffix;
    Path dir = tmpFolder.newFolder().toPath().resolve("migration");
    MetadataEntity entity = MetadataEntity.ofDataset("ns", "ds");
    Metadata metadata = new Metadata(ImmutableSet.of(
        new ScopedName(MetadataScope.USER, "tag one")),
        ImmutableMap.of(new ScopedName(MetadataScope.SYSTEM, "key"),
            "value with \"quotes\" and \n newline"));

    try (ElasticsearchMetadataStorage source = createStorage(port, sourceIndex);
        ElasticsearchMetadataStorage target = createStorage(port, targetIndex);
        ApacheHttpClient5Transport realTransport =
            MetadataIndexMigrator.createTransport("localhost:" + port, TEST_SOCKET_TIMEOUT_MS)) {
      OpenSearchClient realClient = new OpenSearchClient(realTransport);
      try {
        source.createIndex();
        source.apply(new MetadataMutation.Update(entity, metadata),
            MutationOptions.DEFAULT);

        new MetadataIndexMigrator(realClient, sourceIndex, dir, 10000, 100).exportIndex();
        Manifest manifest = new Gson().fromJson(
            new String(Files.readAllBytes(dir.resolve(MetadataIndexMigrator.MANIFEST_FILE)),
                StandardCharsets.UTF_8), Manifest.class);
        Assert.assertEquals(Status.OK, manifest.getStatus());
        Assert.assertEquals(1, manifest.getDocCount());
        new MetadataIndexMigrator(realClient, targetIndex, dir, 10000, 100).importIndex();

        Assert.assertEquals(metadata, target.read(new Read(entity)));
        Assert.assertEquals(source.getVersionInfo().getMappingsChecksum(),
            target.getVersionInfo().getMappingsChecksum());
        Assert.assertNull(ElasticsearchMetadataStorage.getIndexMeta(realClient, sourceIndex)
            .get(Config.MAPPING_REBUILD_REQUIRED));
        JsonData rebuildFlag = ElasticsearchMetadataStorage.getIndexMeta(realClient, targetIndex)
            .get(Config.MAPPING_REBUILD_REQUIRED);
        Assert.assertNotNull(rebuildFlag);
        Assert.assertEquals("true", ((JsonString) rebuildFlag.toJson()).getString());
        ElasticsearchMetadataStorage.setRebuildRequired(realClient, targetIndex, false);
        Assert.assertNull(ElasticsearchMetadataStorage.getIndexMeta(realClient, targetIndex)
            .get(Config.MAPPING_REBUILD_REQUIRED));
        // the version info is in the same object as the rebuild marker and must stay
        Assert.assertEquals(VersionInfo.METADATA_VERSION,
            target.getVersionInfo().getMetadataVersion());
        Assert.assertEquals(metadata, target.read(new Read(entity)));
      } finally {
        source.dropIndex();
        target.dropIndex();
      }
    }
  }

  private static ElasticsearchMetadataStorage createStorage(String port, String indexName) {
    CConfiguration cConf = CConfiguration.create();
    cConf.set(Config.CONF_ELASTIC_HOSTS, "localhost:" + port);
    cConf.set(Config.CONF_ELASTIC_INDEX_NAME, indexName);
    return new ElasticsearchMetadataStorage(cConf, SConfiguration.create());
  }
}
