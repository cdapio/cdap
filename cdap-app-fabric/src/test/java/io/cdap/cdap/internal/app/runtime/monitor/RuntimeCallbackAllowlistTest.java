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

package io.cdap.cdap.internal.app.runtime.monitor;

import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableSet;
import com.google.gson.Gson;
import io.cdap.cdap.api.dataset.lib.FileSet;
import io.cdap.cdap.api.dataset.lib.FileSetProperties;
import io.cdap.cdap.api.dataset.lib.KeyValueTable;
import io.cdap.cdap.api.dataset.lib.PartitionedFileSet;
import io.cdap.cdap.api.dataset.lib.TimePartitionedFileSet;
import io.cdap.cdap.api.dataset.table.Table;
import io.cdap.cdap.common.app.RunIds;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.discovery.URIScheme;
import io.cdap.cdap.data2.dataset2.lib.external.ExternalDataset;
import io.cdap.cdap.proto.DatasetInstanceConfiguration;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;
import javax.ws.rs.DELETE;
import javax.ws.rs.GET;
import javax.ws.rs.PUT;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import org.apache.twill.discovery.Discoverable;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.slf4j.Logger;

/**
 * Unit tests for {@link RuntimeCallbackAllowlist}.
 */
public class RuntimeCallbackAllowlistTest {

  private static final Gson GSON = new Gson();
  private static final String DEFAULT_CHECKPOINT_DATASET = "defaultCheckpointDataset";
  private static final String STUDIO_SERVICE = "svc.system.pipeline.studio";
  private static final String DATAPREP_SERVICE = "svc.system.dataprep.service";
  private static final String DELTA_ASSESSOR_SERVICE = "svc.system.delta.assessor";
  private static final String DATAPREP_CONFIG_PATH =
      "/v3/namespaces/system/apps/dataprep/services/service/methods/config";

  private ProgramRunId tokenRunId;
  private RuntimeCallbackAllowlist allowlist;

  @Before
  public void setUp() {
    tokenRunId = new NamespaceId("runns").app("myApp", "1.0").workflow("DataPipelineWorkflow")
        .run(RunIds.generate());
    allowlist = new RuntimeCallbackAllowlist(CConfiguration.create());
  }

  private RuntimeCallbackAllowlist.MatchResult match(String service, String method,
      String servicePath) {
    return match(service, method, servicePath, null);
  }

  private RuntimeCallbackAllowlist.MatchResult match(String service, String method,
      String servicePath, @Nullable RuntimeScopes scopes) {
    return allowlist.match(servicePath, service, method, tokenRunId, scopes);
  }

  private RuntimeCallbackAllowlist.MatchResult matchForRun(String service, String method,
      String servicePath, ProgramRunId runId) {
    return allowlist.match(servicePath, service, method, runId, null);
  }

  @Test
  public void testAllowlistEndpointsAlwaysDeniedForRuntimeToken() {
    List<String> paths = Arrays.asList(
        Constants.Gateway.API_VERSION_3 + "/runtime/allowlist/extra",
        Constants.Gateway.INTERNAL_API_VERSION_3 + "/runtime/allowlist/extra");
    List<String> methods = Arrays.asList("GET", "PUT", "POST", "DELETE");

    for (String path : paths) {
      for (String method : methods) {
        RuntimeCallbackAllowlist.MatchResult result =
            match(Constants.Service.APP_FABRIC_HTTP, method, path);
        Assert.assertFalse("Expected denied for " + method + " " + path, result.isAllowed());
        Assert.assertFalse("Expected loaded denial (not unavailable) for " + method + " " + path,
            result.isAllowlistUnavailable());
        Assert.assertEquals("Unexpected failure for " + method + " " + path,
            RuntimeValidationFailure.API_NOT_ALLOWED, result.getFailure());
      }
    }
  }

  @Test
  public void testAllBundledRulesMatch() {
    // 1. secure.store.service GET secret value
    RuntimeCallbackAllowlist.MatchResult m1 = match(Constants.Service.SECURE_STORE_SERVICE, "GET",
        "/v3/namespaces/runns/securekeys/my-secret");
    Assert.assertTrue(m1.isAllowed());
    Assert.assertFalse(m1.requiresBodyCheck());
    Assert.assertEquals("/v3/namespaces/{namespace}/securekeys/{name}", m1.getLogPath());
    Assert.assertEquals("my-secret", m1.getCapture("name"));

    // 2. secure.store.service GET secret metadata
    RuntimeCallbackAllowlist.MatchResult m2 = match(Constants.Service.SECURE_STORE_SERVICE, "GET",
        "/v3/namespaces/runns/securekeys/my-secret/metadata");
    Assert.assertTrue(m2.isAllowed());
    Assert.assertFalse(m2.requiresBodyCheck());
    Assert.assertEquals("/v3/namespaces/{namespace}/securekeys/{name}/metadata", m2.getLogPath());

    // 3. appfabric GET artifact download (RUN and system)
    RuntimeCallbackAllowlist.MatchResult m3Run = match(Constants.Service.APP_FABRIC_HTTP, "GET",
        "/v3Internal/namespaces/runns/artifacts/my-art/versions/1.0.0/download?scope=user");
    Assert.assertTrue(m3Run.isAllowed());
    RuntimeCallbackAllowlist.MatchResult m3Sys = match(Constants.Service.APP_FABRIC_HTTP, "GET",
        "/v3Internal/namespaces/system/artifacts/core-plugins/versions/2.0/download?scope=system");
    Assert.assertTrue(m3Sys.isAllowed());

    // 4. appfabric GET plugin metadata
    RuntimeCallbackAllowlist.MatchResult m4 = match(Constants.Service.APP_FABRIC_HTTP, "GET",
        "/v3/namespaces/runns/artifacts/cdap-data-pipeline/versions/6.11.0/extensions/batchsource"
            + "/plugins/File?scope=system");
    Assert.assertTrue(m4.isAllowed());

    // 5. appfabric GET / PUT / DELETE app state
    for (String method : Arrays.asList("GET", "PUT", "DELETE")) {
      RuntimeCallbackAllowlist.MatchResult m5 = match(Constants.Service.APP_FABRIC_HTTP, method,
          "/v3Internal/namespaces/runns/apps/myApp/states/checkpoint");
      Assert.assertTrue("Expected " + method + " app state allowed", m5.isAllowed());
      Assert.assertFalse(m5.requiresBodyCheck());
    }

    // 6. appfabric GET namespace
    RuntimeCallbackAllowlist.MatchResult m6 = match(Constants.Service.APP_FABRIC_HTTP, "GET",
        "/v3/namespaces/runns");
    Assert.assertTrue(m6.isAllowed());

    // 7. studio GET connection
    RuntimeCallbackAllowlist.MatchResult m7 = match(STUDIO_SERVICE, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/runns"
            + "/connections/my+conn");
    Assert.assertTrue(m7.isAllowed());
    Assert.assertEquals("my+conn", m7.getCapture("connection"));

    // 8. studio GET oauth credential (requires non-null RuntimeScopes; null scopes are denied)
    String oauthPath = "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth"
        + "/provider/github/credential/cred1";
    RuntimeCallbackAllowlist.MatchResult m8NullScopes = match(STUDIO_SERVICE, "GET", oauthPath);
    Assert.assertFalse("OAuth rule must fail closed when runtimeScopes is null",
        m8NullScopes.isAllowed());
    Assert.assertEquals(RuntimeValidationFailure.OAUTH, m8NullScopes.getFailure());

    RuntimeCallbackAllowlist.MatchResult m8 = allowlist.match(oauthPath, STUDIO_SERVICE, "GET",
        tokenRunId, RuntimeScopes.wildcardAll());
    Assert.assertTrue(m8.isAllowed());
    Assert.assertTrue(m8.isOAuthRule());
    Assert.assertEquals("github", m8.getOAuthProvider());
    Assert.assertEquals("cred1", m8.getOAuthCredential());
    Assert.assertEquals("github", m8.getCapture("provider"));
    Assert.assertEquals("cred1", m8.getCapture("credential"));

    // 9. log.saver POST partition publish (bundled rule on forbidden-for-extra service)
    RuntimeCallbackAllowlist.MatchResult m9 = allowlist.match("/v1/logs/partitions/0/publish",
        Constants.Service.LOGSAVER, "POST", tokenRunId, RuntimeScopes.wildcardAll());
    Assert.assertTrue(m9.isAllowed());
    RuntimeCallbackAllowlist.MatchResult m9Denied = allowlist.match("/v1/logs/other",
        Constants.Service.LOGSAVER, "GET", tokenRunId, RuntimeScopes.wildcardAll());
    Assert.assertFalse(m9Denied.isAllowed());
    Assert.assertEquals(RuntimeValidationFailure.API_NOT_ALLOWED, m9Denied.getFailure());

    // 9. dataprep GET directive config
    RuntimeCallbackAllowlist.MatchResult dataprep =
        match(DATAPREP_SERVICE, "GET", DATAPREP_CONFIG_PATH);
    Assert.assertTrue(dataprep.isAllowed());
    Assert.assertFalse(dataprep.requiresBodyCheck());
    Assert.assertEquals(DATAPREP_CONFIG_PATH, dataprep.getLogPath());

    // 10. dataset.service GET dataset
    RuntimeCallbackAllowlist.MatchResult m10 = match(Constants.Service.DATASET_MANAGER, "GET",
        "/v3/namespaces/runns/data/datasets/orders");
    Assert.assertTrue(m10.isAllowed());
    Assert.assertFalse(m10.requiresBodyCheck());

    // 11. dataset.service PUT dataset (requires body check)
    RuntimeCallbackAllowlist.MatchResult m11 = match(Constants.Service.DATASET_MANAGER, "PUT",
        "/v3/namespaces/runns/data/datasets/orders");
    Assert.assertTrue(m11.isAllowed());
    Assert.assertTrue(m11.requiresBodyCheck());

    // 12. dataset.service DELETE workflow-local dataset
    RuntimeCallbackAllowlist.MatchResult m12 = match(Constants.Service.DATASET_MANAGER, "DELETE",
        "/v3/namespaces/runns/data/datasets/conn-1." + tokenRunId.getRun());
    Assert.assertTrue(m12.isAllowed());
    Assert.assertFalse(m12.requiresBodyCheck());
  }

  @Test
  public void testReplicationAssessorRules() {
    ProgramRunId workerRunId = new NamespaceId("runns").app("myReplicator", "1.0")
        .worker("DeltaWorker").run(RunIds.generate());
    String base = "/v3/namespaces/system/apps/delta/services/assessor/methods/v1/contexts/";
    String ownInstancePrefix = base + "runns/apps/myReplicator/generations/1/instances/0";
    String offsetPath = ownInstancePrefix + "/offset";

    // Allowed: GET and PUT to offset for matching WORKER run namespace and app
    for (String method : Arrays.asList("GET", "PUT")) {
      RuntimeCallbackAllowlist.MatchResult res = matchForRun(
          DELTA_ASSESSOR_SERVICE, method, offsetPath, workerRunId);
      Assert.assertTrue("Expected " + method + " offset allowed", res.isAllowed());
      Assert.assertFalse(res.requiresBodyCheck());
      Assert.assertEquals("runns", res.getCapture("namespace"));
      Assert.assertEquals("myReplicator", res.getCapture("app"));
      Assert.assertEquals("1", res.getCapture("generation"));
      Assert.assertEquals("0", res.getCapture("instance"));
    }

    // Allowed: GET and PUT to states/{key} for representative Replication state keys
    for (String key : Arrays.asList("pipeline", "state-history", "state-bigquery-ds-tbl")) {
      String statePath = ownInstancePrefix + "/states/" + key;
      for (String method : Arrays.asList("GET", "PUT")) {
        RuntimeCallbackAllowlist.MatchResult res = matchForRun(
            DELTA_ASSESSOR_SERVICE, method, statePath, workerRunId);
        Assert.assertTrue("Expected " + method + " state '" + key + "' allowed", res.isAllowed());
        Assert.assertFalse(res.requiresBodyCheck());
        Assert.assertEquals(key, res.getCapture("key"));
      }
    }

    // Denied: wrong namespace (otherns and system) on both paths
    for (String wrongNs : Arrays.asList("otherns", NamespaceId.SYSTEM.getNamespace())) {
      String wrongNsPrefix = base + wrongNs + "/apps/myReplicator/generations/1/instances/0";
      for (String method : Arrays.asList("GET", "PUT")) {
        Assert.assertFalse(matchForRun(
            DELTA_ASSESSOR_SERVICE, method, wrongNsPrefix + "/offset", workerRunId).isAllowed());
        Assert.assertFalse(matchForRun(
            DELTA_ASSESSOR_SERVICE, method, wrongNsPrefix + "/states/pipeline", workerRunId)
            .isAllowed());
      }
    }

    // Denied: wrong application on both paths
    String wrongAppPrefix = base + "runns/apps/otherReplicator/generations/1/instances/0";
    for (String method : Arrays.asList("GET", "PUT")) {
      Assert.assertFalse(matchForRun(
          DELTA_ASSESSOR_SERVICE, method, wrongAppPrefix + "/offset", workerRunId).isAllowed());
      Assert.assertFalse(matchForRun(
          DELTA_ASSESSOR_SERVICE, method, wrongAppPrefix + "/states/pipeline", workerRunId)
          .isAllowed());
    }

    // Denied: DELETE and POST on both paths
    for (String method : Arrays.asList("DELETE", "POST")) {
      Assert.assertFalse(matchForRun(
          DELTA_ASSESSOR_SERVICE, method, offsetPath, workerRunId).isAllowed());
      Assert.assertFalse(matchForRun(
          DELTA_ASSESSOR_SERVICE, method, ownInstancePrefix + "/states/pipeline", workerRunId)
          .isAllowed());
    }

    // Denied: maxgeneration, other assessor endpoints, and multi-segment state keys
    for (String method : Arrays.asList("GET", "PUT", "POST", "DELETE")) {
      Assert.assertFalse(matchForRun(
          DELTA_ASSESSOR_SERVICE, method, base + "runns/apps/myReplicator/maxgeneration",
          workerRunId).isAllowed());
      Assert.assertFalse(matchForRun(
          DELTA_ASSESSOR_SERVICE, method, base + "runns/drafts", workerRunId).isAllowed());
      Assert.assertFalse(matchForRun(
          DELTA_ASSESSOR_SERVICE, method, base + "runns/drafts/draft1/assess", workerRunId)
          .isAllowed());
      Assert.assertFalse(matchForRun(
          DELTA_ASSESSOR_SERVICE, method, ownInstancePrefix + "/states/a/b", workerRunId)
          .isAllowed());
    }
  }

  @Test
  public void testNeighborsDenied() {
    // Wrong method on every allowlisted path
    for (String method : Arrays.asList("PUT", "POST", "DELETE")) {
      Assert.assertFalse(match(Constants.Service.SECURE_STORE_SERVICE, method,
          "/v3/namespaces/runns/securekeys/my-secret").isAllowed());
      Assert.assertFalse(match(Constants.Service.SECURE_STORE_SERVICE, method,
          "/v3/namespaces/runns/securekeys/my-secret/metadata").isAllowed());
      Assert.assertFalse(match(Constants.Service.APP_FABRIC_HTTP, method,
          "/v3Internal/namespaces/runns/artifacts/my-art/versions/1.0/download").isAllowed());
      Assert.assertFalse(match(Constants.Service.APP_FABRIC_HTTP, method,
          "/v3/namespaces/runns/artifacts/pipe/versions/1.0/extensions/t/plugins/p").isAllowed());
      Assert.assertFalse(match(Constants.Service.APP_FABRIC_HTTP, method,
          "/v3/namespaces/runns").isAllowed());
      Assert.assertFalse(match(STUDIO_SERVICE, method,
          "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/runns"
              + "/connections/myconn").isAllowed());
      Assert.assertFalse(match(STUDIO_SERVICE, method,
          "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/p"
              + "/credential/c").isAllowed());
      Assert.assertFalse(match(DATAPREP_SERVICE, method, DATAPREP_CONFIG_PATH).isAllowed());
    }
    Assert.assertFalse(match(Constants.Service.APP_FABRIC_HTTP, "POST",
        "/v3Internal/namespaces/runns/apps/myApp/states/checkpoint").isAllowed());
    Assert.assertFalse(match(Constants.Service.DATASET_MANAGER, "POST",
        "/v3/namespaces/runns/data/datasets/orders").isAllowed());

    // Wrong namespace (both otherns and system where only RUN is allowed) across all bundled rules
    RuntimeCallbackAllowlist.MatchResult wrongNsSecret = match(
        Constants.Service.SECURE_STORE_SERVICE, "GET",
        "/v3/namespaces/otherns/securekeys/secret1");
    Assert.assertFalse(wrongNsSecret.isAllowed());
    Assert.assertEquals("/v3/namespaces/{namespace}/securekeys/{name}", wrongNsSecret.getLogPath());

    for (String wrongNs : Arrays.asList("otherns", NamespaceId.SYSTEM.getNamespace())) {
      Assert.assertFalse(match(Constants.Service.SECURE_STORE_SERVICE, "GET",
          "/v3/namespaces/" + wrongNs + "/securekeys/secret1").isAllowed());
      Assert.assertFalse(match(Constants.Service.SECURE_STORE_SERVICE, "GET",
          "/v3/namespaces/" + wrongNs + "/securekeys/secret1/metadata").isAllowed());
      Assert.assertFalse(match(Constants.Service.APP_FABRIC_HTTP, "GET",
          "/v3/namespaces/" + wrongNs + "/artifacts/a/versions/1.0/extensions/t/plugins/p")
          .isAllowed());
      for (String method : Arrays.asList("GET", "PUT", "DELETE")) {
        Assert.assertFalse(match(Constants.Service.APP_FABRIC_HTTP, method,
            "/v3Internal/namespaces/" + wrongNs + "/apps/myApp/states/k").isAllowed());
      }
      Assert.assertFalse(match(Constants.Service.APP_FABRIC_HTTP, "GET",
          "/v3/namespaces/" + wrongNs).isAllowed());
      Assert.assertFalse(match(STUDIO_SERVICE, "GET",
          "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/" + wrongNs
              + "/connections/c").isAllowed());
      Assert.assertFalse(match(Constants.Service.DATASET_MANAGER, "GET",
          "/v3/namespaces/" + wrongNs + "/data/datasets/ds").isAllowed());
      Assert.assertFalse(match(Constants.Service.DATASET_MANAGER, "PUT",
          "/v3/namespaces/" + wrongNs + "/data/datasets/ds").isAllowed());
      Assert.assertFalse(match(Constants.Service.DATASET_MANAGER, "DELETE",
          "/v3/namespaces/" + wrongNs + "/data/datasets/conn-1." + tokenRunId.getRun())
          .isAllowed());
    }
    // Artifact download allows system, but denies otherns
    Assert.assertFalse(match(Constants.Service.APP_FABRIC_HTTP, "GET",
        "/v3Internal/namespaces/otherns/artifacts/a/versions/1.0/download").isAllowed());

    // Wrong application for app state
    RuntimeCallbackAllowlist.MatchResult wrongApp = match(Constants.Service.APP_FABRIC_HTTP, "GET",
        "/v3Internal/namespaces/runns/apps/otherApp/states/k");
    Assert.assertFalse(wrongApp.isAllowed());
    Assert.assertEquals("/v3Internal/namespaces/{namespace}/apps/{app}/states/{key}",
        wrongApp.getLogPath());
    Assert.assertFalse(match(Constants.Service.APP_FABRIC_HTTP, "PUT",
        "/v3Internal/namespaces/runns/apps/otherApp/states/k").isAllowed());
    Assert.assertFalse(match(Constants.Service.APP_FABRIC_HTTP, "DELETE",
        "/v3Internal/namespaces/runns/apps/otherApp/states/k").isAllowed());

    // List endpoints and write endpoints
    Assert.assertFalse(match(Constants.Service.SECURE_STORE_SERVICE, "GET",
        "/v3/namespaces/runns/securekeys").isAllowed());
    Assert.assertFalse(match(Constants.Service.SECURE_STORE_SERVICE, "GET",
        "/v3/namespaces/runns/securekeys/").isAllowed());
    Assert.assertFalse(match(Constants.Service.APP_FABRIC_HTTP, "DELETE",
        "/v3Internal/namespaces/runns/apps/myApp/states").isAllowed());
    Assert.assertFalse(match(Constants.Service.APP_FABRIC_HTTP, "DELETE",
        "/v3Internal/namespaces/runns/apps/myApp/states/").isAllowed());
    Assert.assertFalse(match(Constants.Service.APP_FABRIC_HTTP, "GET",
        "/v3/namespaces").isAllowed());
    Assert.assertFalse(match(Constants.Service.APP_FABRIC_HTTP, "GET",
        "/v3/namespaces/runns/apps").isAllowed());
    Assert.assertFalse(match(Constants.Service.APP_FABRIC_HTTP, "GET",
        "/v3/namespaces/runns/artifacts").isAllowed());
    Assert.assertFalse(match(Constants.Service.APP_FABRIC_HTTP, "POST",
        "/v3/namespaces/runns/artifacts/my-art").isAllowed());
    Assert.assertFalse(match(Constants.Service.APP_FABRIC_HTTP, "POST",
        "/v3/namespaces/runns/apps/myApp/workflows/wf/start").isAllowed());
    Assert.assertFalse(match(Constants.Service.DATASET_MANAGER, "PUT",
        "/v3/namespaces/runns/data/datasets/ds/properties").isAllowed());
    Assert.assertFalse(match(Constants.Service.DATASET_MANAGER, "POST",
        "/v3/namespaces/runns/data/datasets/ds/admin/create").isAllowed());
    Assert.assertFalse(match(Constants.Service.DATASET_MANAGER, "GET",
        "/v3/namespaces/runns/data/datasets").isAllowed());
    Assert.assertFalse(match(STUDIO_SERVICE, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/runns"
            + "/connections").isAllowed());
    Assert.assertFalse(match(STUDIO_SERVICE, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/p")
        .isAllowed());
    for (String path : Arrays.asList(
        DATAPREP_CONFIG_PATH + "/extra",
        "/v3/namespaces/system/apps/dataprep/services/service/methods/info",
        "/v3/namespaces/system/apps/dataprep/services/service/methods/contexts/runns/workspaces",
        "/v3/namespaces/runns/apps/dataprep/services/service/methods/config",
        "/v3/namespaces/system/apps/other/services/service/methods/config")) {
      Assert.assertFalse(path, match(DATAPREP_SERVICE, "GET", path).isAllowed());
    }
    Assert.assertFalse(match(STUDIO_SERVICE, "GET", DATAPREP_CONFIG_PATH).isAllowed());

    // Unlisted service: fallback logPath is decoded and has query string removed
    RuntimeCallbackAllowlist.MatchResult unlisted = match("metadata.service", "GET",
        "/v3/namespaces/runns/my%20meta?key=val");
    Assert.assertFalse(unlisted.isAllowed());
    Assert.assertEquals("/v3/namespaces/runns/my meta", unlisted.getLogPath());

    // Dataset DELETE for foreign dataset, empty prefix before run id, or another run id
    RuntimeCallbackAllowlist.MatchResult foreignDelete = match(
        Constants.Service.DATASET_MANAGER, "DELETE",
        "/v3/namespaces/runns/data/datasets/other-dataset");
    Assert.assertFalse(foreignDelete.isAllowed());
    Assert.assertEquals("/v3/namespaces/{namespace}/data/datasets/{name}",
        foreignDelete.getLogPath());
    Assert.assertFalse(match(Constants.Service.DATASET_MANAGER, "DELETE",
        "/v3/namespaces/runns/data/datasets/." + tokenRunId.getRun()).isAllowed());
    Assert.assertFalse(match(Constants.Service.DATASET_MANAGER, "DELETE",
        "/v3/namespaces/runns/data/datasets/.." + tokenRunId.getRun()).isAllowed());
    Assert.assertFalse(match(Constants.Service.DATASET_MANAGER, "DELETE",
        "/v3/namespaces/runns/data/datasets/.a.b." + tokenRunId.getRun()).isAllowed());
    Assert.assertFalse(match(Constants.Service.DATASET_MANAGER, "DELETE",
        "/v3/namespaces/runns/data/datasets/conn-1." + RunIds.generate().getId()).isAllowed());
  }

  @Test
  public void testPathRuleAcceptedAndRejectedExamples() {
    String svc = Constants.Service.SECURE_STORE_SERVICE;

    // Accepted service paths (query parameters, single trailing slash, percent-encoded segments)
    Assert.assertTrue(match(svc, "GET",
        "/v3/namespaces/runns/securekeys/my-key?foo=bar").isAllowed());
    Assert.assertTrue(match(svc, "GET",
        "/v3/namespaces/runns/securekeys/my-key/").isAllowed());
    Assert.assertTrue(match(svc, "GET",
        "/v3/namespaces/runns/securekeys/my-key/?foo=bar").isAllowed());
    RuntimeCallbackAllowlist.MatchResult encoded = match(svc, "GET",
        "/v3/namespaces/runns/securekeys/my%20key+1%2B2");
    Assert.assertTrue(encoded.isAllowed());
    Assert.assertEquals("my key+1+2", encoded.getCapture("name"));

    // Rejected service paths
    // 1. %2e%2e (encoded dot-dot) and literal .. / . / %2e
    Assert.assertFalse(match(svc, "GET", "/v3/namespaces/runns/securekeys/%2e%2e").isAllowed());
    Assert.assertFalse(match(svc, "GET", "/v3/namespaces/runns/securekeys/..").isAllowed());
    Assert.assertFalse(match(svc, "GET", "/v3/namespaces/runns/securekeys/.").isAllowed());
    Assert.assertFalse(match(svc, "GET", "/v3/namespaces/runns/securekeys/%2e").isAllowed());
    Assert.assertFalse(match(svc, "GET",
        "/v3/namespaces/runns/securekeys/foo/%2e%2e/bar").isAllowed());

    // 2. %2F / %2f (encoded slash inside segment, after leading '/', and without leading '/')
    Assert.assertFalse(match(svc, "GET",
        "/v3/namespaces/runns/securekeys/a%2Fb").isAllowed());
    Assert.assertFalse(match(svc, "GET",
        "/%2fv3/namespaces/runns/securekeys/my-key").isAllowed());
    Assert.assertFalse(allowlist.match(
        "%2fv3/namespaces/runns/securekeys/my-key", svc, "GET", tokenRunId, null).isAllowed());
    Assert.assertFalse(allowlist.match("", svc, "GET", tokenRunId, null).isAllowed());
    Assert.assertFalse(allowlist.match(
        "extra/v3/namespaces/runns/securekeys/my-key", svc, "GET", tokenRunId, null).isAllowed());

    // 3. // and /// (leading, internal, or capture-slot empty segments)
    Assert.assertFalse(match(svc, "GET",
        "//v3/namespaces/runns/securekeys/my-key").isAllowed());
    Assert.assertFalse(match(svc, "GET",
        "///v3/namespaces/runns/securekeys/my-key").isAllowed());
    Assert.assertFalse(match(svc, "GET",
        "/v3/namespaces//runns/securekeys/my-key").isAllowed());
    Assert.assertFalse(match(svc, "GET",
        "/v3/namespaces/runns/securekeys//metadata").isAllowed());
    Assert.assertFalse(match(Constants.Service.APP_FABRIC_HTTP, "GET",
        "/v3Internal/namespaces/runns/apps/myApp/states//").isAllowed());
    Assert.assertFalse(match(STUDIO_SERVICE, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider//credential/c")
        .isAllowed());

    // 4. backslash (raw and encoded %5c / %5C)
    Assert.assertFalse(match(svc, "GET",
        "/v3/namespaces/runns/securekeys/a\\b").isAllowed());
    Assert.assertFalse(match(svc, "GET",
        "/v3/namespaces/runns/securekeys/a%5cb").isAllowed());
    Assert.assertFalse(match(svc, "GET",
        "/v3/namespaces/runns/securekeys/a%5Cb").isAllowed());

    // 5. raw space
    Assert.assertFalse(match(svc, "GET",
        "/v3/namespaces/runns/securekeys/my key").isAllowed());

    // 6. bad percent-escape (must return denied, not throw)
    RuntimeCallbackAllowlist.MatchResult badEscape = match(svc, "GET",
        "/v3/namespaces/runns/securekeys/bad%ZZ?secret=1");
    Assert.assertFalse(badEscape.isAllowed());
    Assert.assertEquals("/v3/namespaces/runns/securekeys/bad%ZZ", badEscape.getLogPath());
    Assert.assertFalse(match(svc, "GET",
        "/v3/namespaces/runns/securekeys/bad%2").isAllowed());

    // 7. two trailing slashes
    Assert.assertFalse(match(svc, "GET",
        "/v3/namespaces/runns/securekeys/my-key//").isAllowed());

    // 8. trailing slash on parent collection (.../states/ and .../securekeys/)
    Assert.assertFalse(match(svc, "GET",
        "/v3/namespaces/runns/securekeys/").isAllowed());
    Assert.assertFalse(match(Constants.Service.APP_FABRIC_HTTP, "DELETE",
        "/v3Internal/namespaces/runns/apps/myApp/states/").isAllowed());

    // 9. fragment
    Assert.assertFalse(match(svc, "GET",
        "/v3/namespaces/runns/securekeys/my-key#frag").isAllowed());
    Assert.assertFalse(match(svc, "GET",
        "/v3/namespaces/runns/securekeys/my-key#").isAllowed());

    // 10. control characters (C0 and DEL)
    Assert.assertFalse(match(svc, "GET",
        "/v3/namespaces/runns/securekeys/my%00key").isAllowed());
    Assert.assertFalse(match(svc, "GET",
        "/v3/namespaces/runns/securekeys/my%7fkey").isAllowed());
    RuntimeCallbackAllowlist.MatchResult ctrlLog = match(svc, "GET",
        "/v3/namespaces/runns/securekeys/my%0akey");
    Assert.assertFalse(ctrlLog.isAllowed());
    Assert.assertFalse(ctrlLog.getLogPath().contains("\n"));
  }

  @Test
  public void testNettyHttpServiceRoutingParityForAcceptedExamples() throws Exception {
    NettyHttpService service = NettyHttpService.builder("allowlist-parity")
        .setHost(InetAddress.getLocalHost().getCanonicalHostName())
        .setHttpHandlers(new ParityHandler())
        .build();
    service.start();
    try {
      Discoverable discoverable = URIScheme.createDiscoverable("allowlist-parity", service);

      List<ParityCase> cases = Arrays.asList(
          new ParityCase(Constants.Service.SECURE_STORE_SERVICE, "GET",
              "/v3/namespaces/runns/securekeys/my-secret",
              "/v3/namespaces/{namespace}/securekeys/{name}",
              mapOf("namespace", "runns", "name", "my-secret")),
          new ParityCase(Constants.Service.SECURE_STORE_SERVICE, "GET",
              "/v3/namespaces/runns/securekeys/my-secret/",
              "/v3/namespaces/{namespace}/securekeys/{name}",
              mapOf("namespace", "runns", "name", "my-secret")),
          new ParityCase(Constants.Service.SECURE_STORE_SERVICE, "GET",
              "/v3/namespaces/runns/securekeys/my-secret/?foo=bar",
              "/v3/namespaces/{namespace}/securekeys/{name}",
              mapOf("namespace", "runns", "name", "my-secret")),
          new ParityCase(Constants.Service.SECURE_STORE_SERVICE, "GET",
              "/v3/namespaces/runns/securekeys/my%20secret+1%2B2?ignore=1",
              "/v3/namespaces/{namespace}/securekeys/{name}",
              mapOf("namespace", "runns", "name", "my secret+1+2")),
          new ParityCase(Constants.Service.SECURE_STORE_SERVICE, "GET",
              "/v3/namespaces/runns/securekeys/my%252Fsecret",
              "/v3/namespaces/{namespace}/securekeys/{name}",
              mapOf("namespace", "runns", "name", "my%2Fsecret")),
          new ParityCase(Constants.Service.SECURE_STORE_SERVICE, "GET",
              "/v3/namespaces/runns/securekeys/a;b=1",
              "/v3/namespaces/{namespace}/securekeys/{name}",
              mapOf("namespace", "runns", "name", "a;b=1")),
          new ParityCase(Constants.Service.SECURE_STORE_SERVICE, "GET",
              "/v3/namespaces/runns/securekeys/file%2etxt",
              "/v3/namespaces/{namespace}/securekeys/{name}",
              mapOf("namespace", "runns", "name", "file.txt")),
          new ParityCase(Constants.Service.SECURE_STORE_SERVICE, "GET",
              "/v3/namespaces/runns/securekeys/a..b",
              "/v3/namespaces/{namespace}/securekeys/{name}",
              mapOf("namespace", "runns", "name", "a..b")),
          new ParityCase(Constants.Service.SECURE_STORE_SERVICE, "GET",
              "/v3/namespaces/runns/securekeys/caf%C3%A9",
              "/v3/namespaces/{namespace}/securekeys/{name}",
              mapOf("namespace", "runns", "name", "café")),
          new ParityCase(Constants.Service.SECURE_STORE_SERVICE, "GET",
              "/v3/namespaces/runns/securekeys/my-secret/metadata/",
              "/v3/namespaces/{namespace}/securekeys/{name}/metadata",
              mapOf("namespace", "runns", "name", "my-secret")),
          new ParityCase(Constants.Service.APP_FABRIC_HTTP, "GET",
              "/v3Internal/namespaces/system/artifacts/core-plugins/versions/1.2.3/download?scope=system",
              "/v3Internal/namespaces/{namespace}/artifacts/{artifact}/versions/{version}/download",
              mapOf("namespace", "system", "artifact", "core-plugins", "version", "1.2.3")),
          new ParityCase(Constants.Service.APP_FABRIC_HTTP, "GET",
              "/v3/namespaces/runns/artifacts/pipe/versions/6.11/extensions/batchsource/plugins/File?scope=user",
              "/v3/namespaces/{namespace}/artifacts/{artifact}/versions/{version}/extensions/{type}/plugins/{plugin}",
              mapOf("namespace", "runns", "artifact", "pipe", "version", "6.11",
                  "type", "batchsource", "plugin", "File")),
          new ParityCase(Constants.Service.APP_FABRIC_HTTP, "GET",
              "/v3Internal/namespaces/runns/apps/myApp/states/state%20key",
              "/v3Internal/namespaces/{namespace}/apps/{app}/states/{key}",
              mapOf("namespace", "runns", "app", "myApp", "key", "state key")),
          new ParityCase(Constants.Service.APP_FABRIC_HTTP, "PUT",
              "/v3Internal/namespaces/runns/apps/myApp/states/state-key/",
              "/v3Internal/namespaces/{namespace}/apps/{app}/states/{key}",
              mapOf("namespace", "runns", "app", "myApp", "key", "state-key")),
          new ParityCase(Constants.Service.APP_FABRIC_HTTP, "DELETE",
              "/v3Internal/namespaces/runns/apps/myApp/states/state-key",
              "/v3Internal/namespaces/{namespace}/apps/{app}/states/{key}",
              mapOf("namespace", "runns", "app", "myApp", "key", "state-key")),
          new ParityCase(Constants.Service.APP_FABRIC_HTTP, "GET",
              "/v3/namespaces/runns/",
              "/v3/namespaces/{namespace}",
              mapOf("namespace", "runns")),
          new ParityCase(STUDIO_SERVICE, "GET",
              "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/runns"
                  + "/connections/my+conn%20name",
              "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/{namespace}"
                  + "/connections/{connection}",
              mapOf("namespace", "runns", "connection", "my+conn name")),
          new ParityCase(STUDIO_SERVICE, "GET",
              "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/prov-1"
                  + "/credential/cred%201/",
              "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/{provider}"
                  + "/credential/{credential}",
              mapOf("provider", "prov-1", "credential", "cred 1")),
          new ParityCase(DATAPREP_SERVICE, "GET",
              DATAPREP_CONFIG_PATH,
              DATAPREP_CONFIG_PATH,
              Collections.emptyMap()),
          new ParityCase(Constants.Service.DATASET_MANAGER, "GET",
              "/v3/namespaces/runns/data/datasets/ds%201",
              "/v3/namespaces/{namespace}/data/datasets/{name}",
              mapOf("namespace", "runns", "name", "ds 1")),
          new ParityCase(Constants.Service.DATASET_MANAGER, "PUT",
              "/v3/namespaces/runns/data/datasets/conn-1." + tokenRunId.getRun(),
              "/v3/namespaces/{namespace}/data/datasets/{name}",
              mapOf("namespace", "runns", "name", "conn-1." + tokenRunId.getRun())),
          new ParityCase(Constants.Service.DATASET_MANAGER, "DELETE",
              "/v3/namespaces/runns/data/datasets/conn-1." + tokenRunId.getRun() + "/",
              "/v3/namespaces/{namespace}/data/datasets/{name}",
              mapOf("namespace", "runns", "name", "conn-1." + tokenRunId.getRun()))
      );

      for (ParityCase tc : cases) {
        RuntimeCallbackAllowlist.MatchResult allowlistResult = allowlist.match(
            tc.servicePath, tc.service, tc.method, tokenRunId, RuntimeScopes.wildcardAll());
        Assert.assertTrue("Allowlist should accept " + tc.servicePath,
            allowlistResult.isAllowed());
        Assert.assertEquals(tc.expectedTemplate, allowlistResult.getLogPath());
        for (Map.Entry<String, String> entry : tc.expectedCaptures.entrySet()) {
          Assert.assertEquals("Allowlist capture mismatch for " + tc.servicePath,
              entry.getValue(), allowlistResult.getCapture(entry.getKey()));
        }

        // Construct downstream URL the same way AbstractServiceRoutingHandler.openConnection does.
        URL url = URIScheme.createURI(discoverable, "%s", tc.servicePath).toURL();
        HttpURLConnection conn = (HttpURLConnection) url.openConnection();
        try {
          conn.setRequestMethod(tc.method);
          if ("PUT".equals(tc.method)) {
            conn.setDoOutput(true);
            conn.getOutputStream().close();
          }
          Assert.assertEquals("NettyHttpService status for " + tc.servicePath,
              200, conn.getResponseCode());
          StringBuilder body = new StringBuilder();
          try (BufferedReader reader = new BufferedReader(
              new InputStreamReader(conn.getInputStream(), StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
              body.append(line);
            }
          }
          ParityResponse resp = GSON.fromJson(body.toString(), ParityResponse.class);
          Assert.assertEquals("Wire URI altered for " + tc.servicePath, tc.servicePath, resp.uri);
          Assert.assertEquals("Template mismatch for " + tc.servicePath,
              tc.expectedTemplate, resp.template);
          Assert.assertEquals("NettyHttpService capture mismatch for " + tc.servicePath,
              tc.expectedCaptures, resp.captures);
        } finally {
          conn.disconnect();
        }
      }
    } finally {
      service.stop();
    }
  }

  @Test
  public void testMaxExtraRulesEnforcedOnWriteOnlyNotReload() {
    String atLimit = buildSyntheticExtraRulesJson(RuntimeCallbackAllowlist.MAX_EXTRA_RULES);
    String overLimit = buildSyntheticExtraRulesJson(RuntimeCallbackAllowlist.MAX_EXTRA_RULES + 1);

    // Write-path validator accepts MAX_EXTRA_RULES and rejects MAX_EXTRA_RULES + 1
    Assert.assertEquals(atLimit, RuntimeCallbackAllowlist.validateAndNormalizeRulesJson(atLimit));
    IllegalArgumentException thrown = Assert.assertThrows(
        IllegalArgumentException.class,
        () -> RuntimeCallbackAllowlist.validateAndNormalizeRulesJson(overLimit));
    Assert.assertNotNull(thrown.getMessage());
    Assert.assertTrue("Expected max rules message, got: " + thrown.getMessage(),
        thrown.getMessage().contains("exceeds maximum of "
            + RuntimeCallbackAllowlist.MAX_EXTRA_RULES));

    // Reload path still loads > MAX_EXTRA_RULES stored rules without rejecting them
    Logger logger = Mockito.mock(Logger.class);
    RuntimeCallbackAllowlist allowlistOverLimit = new RuntimeCallbackAllowlist(
        CConfiguration.create(), () -> overLimit, Ticker.systemTicker(), logger);
    Assert.assertTrue(allowlistOverLimit.match(
        "/v3/r/" + RuntimeCallbackAllowlist.MAX_EXTRA_RULES,
        "custom.service", "GET", tokenRunId, null).isAllowed());
    Mockito.verify(logger, Mockito.never()).error(
        Mockito.anyString(), Mockito.any(), Mockito.any(Throwable.class));
  }

  private static String buildSyntheticExtraRulesJson(int count) {
    StringBuilder sb = new StringBuilder("[");
    for (int i = 0; i < count; i++) {
      if (i > 0) {
        sb.append(',');
      }
      sb.append("{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
          + "\"pathTemplate\":\"/v3/r/").append(i).append("\"}");
    }
    return sb.append(']').toString();
  }

  @Test
  public void testExtraRulesAndInvalidConfig() {
    // Empty array does not log a WARN or ERROR (trigger load with non-bundled path)
    Logger emptyArrayLogger = Mockito.mock(Logger.class);
    RuntimeCallbackAllowlist emptyArrayExtra = new RuntimeCallbackAllowlist(
        CConfiguration.create(), () -> "[]", Ticker.systemTicker(), emptyArrayLogger);
    RuntimeCallbackAllowlist.MatchResult emptyNonBundled =
        emptyArrayExtra.match("/v3/ping", "svc", "GET", tokenRunId, null);
    Assert.assertFalse(emptyNonBundled.isAllowed());
    Assert.assertFalse(emptyNonBundled.isAllowlistUnavailable());
    Assert.assertEquals(RuntimeValidationFailure.API_NOT_ALLOWED, emptyNonBundled.getFailure());
    Assert.assertTrue(emptyArrayExtra.match("/v3/namespaces/runns/securekeys/k",
        Constants.Service.SECURE_STORE_SERVICE, "GET", tokenRunId, null).isAllowed());
    Mockito.verifyNoInteractions(emptyArrayLogger);

    // Null and empty string responses are logged as ERROR and fail closed to bundled rules
    assertInvalidExtraRulesIgnored(null, "must be a JSON array");
    assertInvalidExtraRulesIgnored("", "must be a JSON array");

    // Direct null check on validateAndNormalizeRulesJson
    IllegalArgumentException thrown = Assert.assertThrows(
        IllegalArgumentException.class,
        () -> RuntimeCallbackAllowlist.validateAndNormalizeRulesJson(null));
    Assert.assertNotNull(thrown.getMessage());
    Assert.assertTrue("Expected message containing 'must be a JSON array', got: "
        + thrown.getMessage(), thrown.getMessage().contains("must be a JSON array"));

    // Extra rule adds a path and logs a WARN
    String extraRulesJson = "[{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/namespaces/{namespace}/items/{item}\","
        + "\"namespaceRule\":\"RUN\"}]";
    Logger warnLogger = Mockito.mock(Logger.class);
    RuntimeCallbackAllowlist withExtra = new RuntimeCallbackAllowlist(
        CConfiguration.create(), () -> extraRulesJson, Ticker.systemTicker(), warnLogger);

    Assert.assertTrue(withExtra.match("/v3/namespaces/runns/items/x",
        "custom.service", "GET", tokenRunId, null).isAllowed());
    Mockito.verify(warnLogger).warn(Mockito.anyString(), Mockito.eq(1),
        Mockito.eq(RuntimeCallbackAllowlist.EXTRA_RULES_SOURCE));
    Assert.assertFalse(withExtra.match("/v3/namespaces/other/items/x",
        "custom.service", "GET", tokenRunId, null).isAllowed());

    // Extra dataset PUT rule with bodyRule=NONE cannot weaken bundled DATASET_PUT
    RuntimeCallbackAllowlist rejectedPutOverride = assertInvalidExtraRulesIgnored(
        "[{\"service\":\"dataset.service\",\"methods\":[\"PUT\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/data/datasets/special-table\","
            + "\"namespaceRule\":\"RUN\"}]",
        "overlaps restricted bundled rule");
    RuntimeCallbackAllowlist.MatchResult specialPut = rejectedPutOverride.match(
        "/v3/namespaces/runns/data/datasets/special-table",
        Constants.Service.DATASET_MANAGER, "PUT", tokenRunId, null);
    Assert.assertTrue(specialPut.isAllowed());
    Assert.assertTrue(specialPut.requiresBodyCheck());
    RuntimeCallbackAllowlist.MatchResult normalPut = withExtra.match(
        "/v3/namespaces/runns/data/datasets/other-table",
        Constants.Service.DATASET_MANAGER, "PUT", tokenRunId, null);
    Assert.assertTrue(normalPut.isAllowed());
    Assert.assertTrue(normalPut.requiresBodyCheck());

    // Bundled rules remain intact
    Assert.assertTrue(withExtra.match("/v3/namespaces/runns/securekeys/k",
        Constants.Service.SECURE_STORE_SERVICE, "GET", tokenRunId, null).isAllowed());

    // Malformed, non-array, or non-object rule JSON is logged and ignored
    assertInvalidExtraRulesIgnored("[not-json", "Invalid JSON in runtime callback allowlist");
    assertInvalidExtraRulesIgnored("{}", "must be a JSON array");
    assertInvalidExtraRulesIgnored("[123]", "must be a JSON object");
    assertInvalidExtraRulesIgnored("[null]", "must be a JSON object");

    // One valid rule plus one invalid rule ignores all extra rules (all-or-nothing)
    RuntimeCallbackAllowlist mixedInvalid = assertInvalidExtraRulesIgnored(
        "[{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/items/{item}\","
            + "\"namespaceRule\":\"RUN\"},"
            + "{\"service\":\"svc\",\"methods\":[\"PATCH\"],\"pathTemplate\":\"/v3/ping\"}]",
        "Unsupported method 'PATCH'");
    Assert.assertFalse(mixedInvalid.match("/v3/namespaces/runns/items/x",
        "custom.service", "GET", tokenRunId, null).isAllowed());

    // Missing, non-string, or empty service / pathTemplate is logged and ignored
    assertInvalidExtraRulesIgnored("[{\"methods\":[\"GET\"],\"pathTemplate\":\"/v3/ping\"}]",
        "Missing or non-string field 'service'");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":123,\"methods\":[\"GET\"],\"pathTemplate\":\"/v3/ping\"}]",
        "Missing or non-string field 'service'");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"\",\"methods\":[\"GET\"],\"pathTemplate\":\"/v3/ping\"}]",
        "Empty field 'service'");
    assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"GET\"]}]",
        "Missing or non-string field 'pathTemplate'");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"svc\",\"methods\":[\"GET\"],\"pathTemplate\":123}]",
        "Missing or non-string field 'pathTemplate'");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"svc\",\"methods\":[\"GET\"],\"pathTemplate\":\"\"}]",
        "Empty field 'pathTemplate'");

    // Unknown enum value is logged and ignored
    assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/namespaces/{namespace}/x\",\"namespaceRule\":\"ALL\"}]",
        "Unknown namespaceRule value 'ALL'");
    assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/apps/{app}/x\",\"applicationRule\":\"ANY\"}]",
        "Unknown applicationRule value 'ANY'");
    assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"PUT\"],"
        + "\"pathTemplate\":\"/v3/data/{name}\",\"bodyRule\":\"UNKNOWN_BODY\"}]",
        "Unknown bodyRule value 'UNKNOWN_BODY'");
    assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/secrets/{name}\",\"scopeKind\":\"UNKNOWN_SCOPE\"}]",
        "Unknown scopeKind value 'UNKNOWN_SCOPE'");
    assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/secrets/{name}\",\"scopeKind\":null}]",
        "Non-string enum field 'scopeKind'");
    assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/secrets/{name}\",\"scopeKind\":123}]",
        "Non-string enum field 'scopeKind'");
    // Combining bodyRule and scopeKind on one rule is logged and ignored
    assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"PUT\"],"
        + "\"pathTemplate\":\"/v3/data/{name}\",\"bodyRule\":\"DATASET_PUT\","
        + "\"scopeKind\":\"SECRET\"}]",
        "cannot combine bodyRule=DATASET_PUT with scopeKind=SECRET");

    // Unknown JSON field is logged and ignored
    assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/ping\",\"unexpectedField\":\"val\"}]",
        "Unknown field 'unexpectedField'");

    // Missing required capture placeholder is logged and ignored
    assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/ping\",\"namespaceRule\":\"RUN\"}]",
        "requires {namespace} in pathTemplate");
    assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/ping\",\"applicationRule\":\"RUN\"}]",
        "requires {app} in pathTemplate");
    assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"PUT\"],"
        + "\"pathTemplate\":\"/v3/data/fixed\",\"bodyRule\":\"DATASET_PUT\"}]",
        "requires {name} in pathTemplate");
    assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"DELETE\"],"
        + "\"pathTemplate\":\"/v3/data/fixed\",\"bodyRule\":\"DATASET_DELETE\"}]",
        "requires {name} in pathTemplate");
    assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/secrets/fixed\",\"scopeKind\":\"SECRET\"}]",
        "requires [name] in pathTemplate for scopeKind=SECRET");
    assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/conns/fixed\",\"scopeKind\":\"CONNECTION\"}]",
        "requires [connection] in pathTemplate for scopeKind=CONNECTION");
    assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/oauth/{provider}/fixed\",\"scopeKind\":\"OAUTH\"}]",
        "requires [provider, credential] in pathTemplate for scopeKind=OAUTH");
    assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/oauth/fixed/{credential}\",\"scopeKind\":\"OAUTH\"}]",
        "requires [provider, credential] in pathTemplate for scopeKind=OAUTH");

    // Omitting or setting null for namespaceRule / applicationRule when captured is ignored
    assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/namespaces/{namespace}/x\"}]",
        "captures {namespace} and must explicitly specify namespaceRule");
    assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/namespaces/{namespace}/x\",\"namespaceRule\":null}]",
        "Non-string enum field 'namespaceRule'");
    assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/apps/{app}/x\"}]",
        "captures {app} and must explicitly specify applicationRule");
    assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/apps/{app}/x\",\"applicationRule\":null}]",
        "Non-string enum field 'applicationRule'");

    // Missing, non-array, empty, or non-string methods are logged and ignored
    assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"pathTemplate\":\"/v3/ping\"}]",
        "Missing or non-array field 'methods'");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"svc\",\"methods\":\"GET\",\"pathTemplate\":\"/v3/ping\"}]",
        "Missing or non-array field 'methods'");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"svc\",\"methods\":[],\"pathTemplate\":\"/v3/ping\"}]",
        "Empty 'methods' array");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"svc\",\"methods\":[123],\"pathTemplate\":\"/v3/ping\"}]",
        "Non-string method");

    // Incompatible bodyRule / HTTP method combinations and unsupported HTTP methods are ignored
    assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/data/{name}\",\"bodyRule\":\"DATASET_PUT\"}]",
        "bodyRule=DATASET_PUT cannot be paired with method 'GET'");
    assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"PUT\",\"DELETE\"],"
        + "\"pathTemplate\":\"/v3/data/{name}\",\"bodyRule\":\"DATASET_PUT\"}]",
        "bodyRule=DATASET_PUT cannot be paired with method 'DELETE'");
    assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"PUT\"],"
        + "\"pathTemplate\":\"/v3/data/{name}\",\"bodyRule\":\"DATASET_DELETE\"}]",
        "bodyRule=DATASET_DELETE can only be paired with DELETE");
    assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"PATCH\"],"
        + "\"pathTemplate\":\"/v3/ping\"}]",
        "Unsupported method 'PATCH'");

    // Duplicate capture and malformed pathTemplate forms are logged and ignored
    assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/namespaces/{namespace}/copy/{namespace}\","
        + "\"namespaceRule\":\"RUN\"}]",
        "Duplicate capture '{namespace}'");
    for (String badTemplate : Arrays.asList("/", "/v3/ping/", "v3/ping")) {
      assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"GET\"],"
          + "\"pathTemplate\":\"" + badTemplate + "\"}]",
          "Invalid pathTemplate");
    }
    for (String badSegmentTemplate : Arrays.asList("/v3//ping", "/v3/./ping", "/v3/../ping")) {
      assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"GET\"],"
          + "\"pathTemplate\":\"" + badSegmentTemplate + "\"}]",
          "Invalid segment");
    }
    for (String badCaptureTemplate : Arrays.asList("/v3/{}", "/v3/{a{b}}", "/v3/{a}b}")) {
      assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"GET\"],"
          + "\"pathTemplate\":\"" + badCaptureTemplate + "\"}]",
          "Invalid capture");
    }
    for (String badBraceTemplate : Arrays.asList("/v3/pre{x}", "/v3/x}post")) {
      assertInvalidExtraRulesIgnored("[{\"service\":\"svc\",\"methods\":[\"GET\"],"
          + "\"pathTemplate\":\"" + badBraceTemplate + "\"}]",
          "Malformed brace in segment");
    }
  }

  @Test
  public void testExtraRulesSafetyFloorRejectsPrivilegedServicesAndPaths() {
    // Privileged internal services cannot be opened via extra.rules (including padded/mixed case).
    for (String forbiddenService : Arrays.asList(
        Constants.Service.SYSTEM_WORKER,
        Constants.Service.TASK_WORKER,
        Constants.Service.TASK_WORKER_MANAGER,
        Constants.Service.MESSAGING_SERVICE,
        Constants.Service.INTERNAL_ROUTER,
        Constants.Service.RUNTIME,
        Constants.Service.GATEWAY,
        Constants.Service.AUTHENTICATION,
        Constants.Service.EXTERNAL_AUTHENTICATION,
        Constants.Service.PREVIEW_HTTP,
        Constants.Service.SUPPORT_BUNDLE_SERVICE,
        Constants.Service.ARTIFACT_LOCALIZER,
        Constants.Service.TRANSACTION,
        Constants.Service.DATASET_EXECUTOR,
        Constants.Service.LOGSAVER,
        " SYSTEM.WORKER ",
        "Task.Worker")) {
      RuntimeCallbackAllowlist loaded = assertInvalidExtraRulesIgnored(
          "[{\"service\":\"" + forbiddenService + "\","
              + "\"methods\":[\"GET\",\"POST\"],\"pathTemplate\":\"/v3Internal/system/run\"}]",
          "targets forbidden service");
      Assert.assertFalse(loaded.match("/v3Internal/system/run",
          forbiddenService.trim().toLowerCase(), "POST", tokenRunId, null).isAllowed());
    }

    // Leading capture segment is rejected to prevent wildcard prefix bypasses.
    assertInvalidExtraRulesIgnored("[{\"service\":\"appfabric\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/{prefix}/namespaces/{namespace}/apps\",\"namespaceRule\":\"RUN\"}]",
        "cannot start with a capture segment");

    // Protected appfabric prefixes (exact 2-segment, longer, and wildcard captures) are rejected.
    for (String forbiddenPath : Arrays.asList(
        "/v3Internal/location/{path}",
        "/v3Internal/{segment}/anything",
        "/v1/execute",
        "/v1/execute/enforce",
        "/v1/execute/grant",
        "/v1/{segment}/grant",
        "/v3Internal/previews/requests/pull")) {
      assertInvalidExtraRulesIgnored("[{\"service\":\"appfabric\",\"methods\":[\"GET\",\"POST\"],"
          + "\"pathTemplate\":\"" + forbiddenPath + "\"}]",
          "targets forbidden appfabric path");
    }
    // Direct appfabric protected-path message ends at the path without an alias suffix,
    // whereas secure.store.service appends the alias service suffix.
    IllegalArgumentException directProtectedErr = Assert.assertThrows(
        IllegalArgumentException.class,
        () -> RuntimeCallbackAllowlist.validateAndNormalizeRulesJson(
            "[{\"service\":\"appfabric\",\"methods\":[\"POST\"],"
                + "\"pathTemplate\":\"/v1/execute/grant\"}]"));
    Assert.assertTrue(directProtectedErr.getMessage(),
        directProtectedErr.getMessage().endsWith(
            "targets forbidden appfabric path '/v1/execute/grant'"));
    Assert.assertFalse(directProtectedErr.getMessage(),
        directProtectedErr.getMessage().contains("via alias service"));
    IllegalArgumentException aliasProtectedErr = Assert.assertThrows(
        IllegalArgumentException.class,
        () -> RuntimeCallbackAllowlist.validateAndNormalizeRulesJson(
            "[{\"service\":\"secure.store.service\",\"methods\":[\"POST\"],"
                + "\"pathTemplate\":\"/v1/execute/grant\"}]"));
    Assert.assertTrue(aliasProtectedErr.getMessage(),
        aliasProtectedErr.getMessage().endsWith(
            "targets forbidden appfabric path '/v1/execute/grant' via alias service "
                + "'secure.store.service'"));
    // 1-segment appfabric path and protected prefix on a non-App-Fabric service are still accepted.
    Assert.assertNotNull(RuntimeCallbackAllowlist.validateAndNormalizeRulesJson(
        "[{\"service\":\"appfabric\",\"methods\":[\"GET\"],\"pathTemplate\":\"/v1\"}]"));
    Assert.assertNotNull(RuntimeCallbackAllowlist.validateAndNormalizeRulesJson(
        "[{\"service\":\"custom.service\",\"methods\":[\"POST\"],"
            + "\"pathTemplate\":\"/v1/execute/grant\"}]"));

    // Legitimate non-forbidden appfabric path in extra.rules is still accepted.
    String validRules = "[{\"service\":\"appfabric\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/namespaces/{namespace}/apps/{app}/custom\","
        + "\"namespaceRule\":\"RUN\",\"applicationRule\":\"RUN\"}]";
    RuntimeCallbackAllowlist validAllowlist = new RuntimeCallbackAllowlist(
        CConfiguration.create(), () -> validRules, Ticker.systemTicker(),
        Mockito.mock(Logger.class));
    Assert.assertTrue(validAllowlist.match("/v3/namespaces/runns/apps/myApp/custom",
        Constants.Service.APP_FABRIC_HTTP, "GET", tokenRunId, null).isAllowed());
    Assert.assertFalse(validAllowlist.match("/v3/namespaces/otherns/apps/myApp/custom",
        Constants.Service.APP_FABRIC_HTTP, "GET", tokenRunId, null).isAllowed());
  }

  @Test
  public void testExtraRulesCannotSkipRunScopingOrWeakenBundledGuards() {
    // 1. Secret rule dropping both namespaceRule and scopeKind is rejected
    String unrestrictedSecretRule = "[{\"service\":\"secure.store.service\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/namespaces/{namespace}/securekeys/{name}\","
        + "\"namespaceRule\":\"NONE\",\"scopeKind\":\"NONE\"}]";
    RuntimeCallbackAllowlist coldRejected = assertInvalidExtraRulesIgnored(
        unrestrictedSecretRule, "captures {namespace} and cannot use namespaceRule=NONE");
    RuntimeScopes strictScopes = new RuntimeScopes(
        Collections.emptySet(), Collections.emptySet(),
        Collections.singleton("allowed-secret"), false);
    RuntimeCallbackAllowlist.MatchResult coldSecret = coldRejected.match(
        "/v3/namespaces/runns/securekeys/other-secret",
        Constants.Service.SECURE_STORE_SERVICE, "GET", tokenRunId, strictScopes);
    Assert.assertFalse(coldSecret.isAllowed());
    Assert.assertFalse(coldSecret.isAllowlistUnavailable());
    Assert.assertEquals(RuntimeValidationFailure.SECRET, coldSecret.getFailure());

    // After a valid initial load ([]), a rejected reload keeps bundled enforcement active
    RuntimeCallbackAllowlist postLoadRejected = loadEmptyThenRejectReload(unrestrictedSecretRule);
    RuntimeCallbackAllowlist.MatchResult postLoadSecret = postLoadRejected.match(
        "/v3/namespaces/runns/securekeys/other-secret",
        Constants.Service.SECURE_STORE_SERVICE, "GET", tokenRunId, strictScopes);
    Assert.assertFalse(postLoadSecret.isAllowed());
    Assert.assertFalse(postLoadSecret.isAllowlistUnavailable());
    Assert.assertEquals(RuntimeValidationFailure.SECRET, postLoadSecret.getFailure());

    // 2. {namespace} with namespaceRule=NONE rejected; with RUN accepted
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/items\","
            + "\"namespaceRule\":\"NONE\"}]",
        "captures {namespace} and cannot use namespaceRule=NONE");
    String validNsRule = "[{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/namespaces/{namespace}/items\","
        + "\"namespaceRule\":\"RUN\"}]";
    RuntimeCallbackAllowlist withValidNs = new RuntimeCallbackAllowlist(
        CConfiguration.create(), () -> validNsRule, Ticker.systemTicker(),
        Mockito.mock(Logger.class));
    Assert.assertTrue(withValidNs.match("/v3/namespaces/runns/items",
        "custom.service", "GET", tokenRunId, null).isAllowed());

    // 3. {app} with applicationRule=NONE rejected; with RUN accepted
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/apps/{app}/custom\","
            + "\"namespaceRule\":\"RUN\",\"applicationRule\":\"NONE\"}]",
        "captures {app} and cannot use applicationRule=NONE");
    String validAppRule = "[{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/namespaces/{namespace}/apps/{app}/custom\","
        + "\"namespaceRule\":\"RUN\",\"applicationRule\":\"RUN\"}]";
    RuntimeCallbackAllowlist withValidApp = new RuntimeCallbackAllowlist(
        CConfiguration.create(), () -> validAppRule, Ticker.systemTicker(),
        Mockito.mock(Logger.class));
    Assert.assertTrue(withValidApp.match("/v3/namespaces/runns/apps/myApp/custom",
        "custom.service", "GET", tokenRunId, null).isAllowed());

    // 4. Overlap with every guarded bundled rule (literal last segment and capture variants)
    //    4a. Secret (literal and capture)
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"secure.store.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/securekeys/shared-key\","
            + "\"namespaceRule\":\"RUN\",\"scopeKind\":\"NONE\"}]",
        "overlaps restricted bundled rule");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"secure.store.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/securekeys/{key}\","
            + "\"namespaceRule\":\"RUN\",\"scopeKind\":\"NONE\"}]",
        "overlaps restricted bundled rule");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"secure.store.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/{resource}/{name}\","
            + "\"namespaceRule\":\"RUN\",\"scopeKind\":\"NONE\"}]",
        "overlaps restricted bundled rule");
    //    4b. Secret metadata (literal and capture)
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"secure.store.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/securekeys/shared-key/metadata\","
            + "\"namespaceRule\":\"RUN\",\"scopeKind\":\"NONE\"}]",
        "overlaps restricted bundled rule");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"secure.store.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/securekeys/{key}/metadata\","
            + "\"namespaceRule\":\"RUN\",\"scopeKind\":\"NONE\"}]",
        "overlaps restricted bundled rule");
    //    4c. Connection (literal and capture)
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"" + STUDIO_SERVICE + "\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/system/apps/pipeline/services/studio/methods/"
            + "v1/contexts/{namespace}/connections/shared-conn\","
            + "\"namespaceRule\":\"RUN\",\"scopeKind\":\"NONE\"}]",
        "overlaps restricted bundled rule");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"" + STUDIO_SERVICE + "\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/system/apps/pipeline/services/studio/methods/"
            + "v1/contexts/{namespace}/connections/{conn}\","
            + "\"namespaceRule\":\"RUN\",\"scopeKind\":\"NONE\"}]",
        "overlaps restricted bundled rule");
    //    4d. OAuth (literal and capture)
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"" + STUDIO_SERVICE + "\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/system/apps/pipeline/services/studio/methods/"
            + "v1/oauth/provider/github/credential/shared-cred\","
            + "\"scopeKind\":\"NONE\"}]",
        "overlaps restricted bundled rule");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"" + STUDIO_SERVICE + "\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/system/apps/pipeline/services/studio/methods/"
            + "v1/oauth/provider/{provider}/credential/{cred}\","
            + "\"scopeKind\":\"NONE\"}]",
        "overlaps restricted bundled rule");
    //    4e. Dataset PUT (literal and capture, including multi-method overlap)
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"dataset.service\",\"methods\":[\"PUT\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/data/datasets/special-table\","
            + "\"namespaceRule\":\"RUN\",\"bodyRule\":\"NONE\"}]",
        "overlaps restricted bundled rule");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"dataset.service\",\"methods\":[\"POST\",\"PUT\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/data/datasets/{ds}\","
            + "\"namespaceRule\":\"RUN\",\"bodyRule\":\"NONE\"}]",
        "overlaps restricted bundled rule");
    //    4f. Dataset DELETE (literal and capture)
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"dataset.service\",\"methods\":[\"DELETE\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/data/datasets/special-table\","
            + "\"namespaceRule\":\"RUN\",\"bodyRule\":\"NONE\"}]",
        "overlaps restricted bundled rule");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"dataset.service\",\"methods\":[\"DELETE\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/data/datasets/{ds}\","
            + "\"namespaceRule\":\"RUN\",\"bodyRule\":\"NONE\"}]",
        "overlaps restricted bundled rule");

    // 5. Overlapping rules (including matching scopeKind/bodyRule or disjoint HTTP methods)
    //    are rejected; non-overlapping paths on the same service remain accepted
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"secure.store.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/securekeys/{name}\","
            + "\"namespaceRule\":\"RUN\",\"scopeKind\":\"SECRET\"}]",
        "overlaps restricted bundled rule");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"dataset.service\",\"methods\":[\"PUT\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/data/datasets/{name}\","
            + "\"namespaceRule\":\"RUN\",\"bodyRule\":\"DATASET_PUT\"}]",
        "overlaps restricted bundled rule");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"dataset.service\",\"methods\":[\"POST\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/data/datasets/{name}\","
            + "\"namespaceRule\":\"RUN\"}]",
        "overlaps restricted bundled rule");

    String acceptedRules = "["
        + "{\"service\":\"secure.store.service\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/namespaces/{namespace}/securekeys\","
        + "\"namespaceRule\":\"RUN\"},"
        + "{\"service\":\"secure.store.service\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/namespaces/{namespace}/other/{name}\","
        + "\"namespaceRule\":\"RUN\"}"
        + "]";
    Logger acceptedLogger = Mockito.mock(Logger.class);
    RuntimeCallbackAllowlist accepted = new RuntimeCallbackAllowlist(
        CConfiguration.create(), () -> acceptedRules, Ticker.systemTicker(), acceptedLogger);
    Assert.assertTrue(accepted.match("/v3/namespaces/runns/securekeys",
        Constants.Service.SECURE_STORE_SERVICE, "GET", tokenRunId, strictScopes).isAllowed());
    Assert.assertTrue(accepted.match("/v3/namespaces/runns/other/k",
        Constants.Service.SECURE_STORE_SERVICE, "GET", tokenRunId, strictScopes).isAllowed());
    Mockito.verify(acceptedLogger, Mockito.never()).error(
        Mockito.anyString(), Mockito.any(), Mockito.any(Throwable.class));
  }

  @Test
  public void testExtraRulesCloseAliasVersionedAndStructuralBypassGaps() {
    // 1. Bypass shapes rejected (asserting exact first-matching check per validation order)
    //    Alias service (appfabric -> securekeys)
    String aliasSecretRule = "[{\"service\":\"appfabric\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/namespaces/{namespace}/securekeys/{name}\","
        + "\"namespaceRule\":\"RUN\"}]";
    assertInvalidExtraRulesIgnored(aliasSecretRule,
        "overlaps restricted bundled rule '/v3/namespaces/{namespace}/securekeys/{name}'");

    //    Versioned user-service path on studio connection
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"" + STUDIO_SERVICE + "\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/system/apps/pipeline/versions/{version}/"
            + "services/studio/methods/v1/contexts/{namespace}/connections/{connection}\","
            + "\"namespaceRule\":\"RUN\"}]",
        "overlaps restricted bundled rule");

    //    Protected App-Fabric path via alias service secure.store.service
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"secure.store.service\",\"methods\":[\"POST\"],"
            + "\"pathTemplate\":\"/v1/execute/grant\"}]",
        "targets forbidden appfabric path '/v1/execute/grant' via alias service");

    //    Same guard with renamed namespace capture -> caught first by structural capture naming
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"secure.store.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{ns}/securekeys/{name}\","
            + "\"scopeKind\":\"SECRET\"}]",
        "captures '{ns}' after 'namespaces' and must name it '{namespace}'");

    //    Same guard with widened namespace scoping -> caught by restricted bundled-rule overlap
    String widenedSecretRule = "[{\"service\":\"secure.store.service\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/namespaces/{namespace}/securekeys/{name}\","
        + "\"namespaceRule\":\"RUN_OR_SYSTEM\",\"scopeKind\":\"SECRET\"}]";
    assertInvalidExtraRulesIgnored(widenedSecretRule, "overlaps restricted bundled rule");

    //    Renamed captures on namespace- and app-scoped bundled states rule -> structural check
    String renamedStatesRule = "[{\"service\":\"appfabric\","
        + "\"methods\":[\"GET\",\"PUT\",\"DELETE\"],"
        + "\"pathTemplate\":\"/v3Internal/namespaces/{namespace-id}/apps/{app-id}/"
        + "states/{key}\"}]";
    assertInvalidExtraRulesIgnored(renamedStatesRule,
        "captures '{namespace-id}' after 'namespaces' and must name it '{namespace}'");

    //    Capture in keyword position -> caught by restricted bundled-rule overlap
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"appfabric\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/{a}/{nsid}\"}]",
        "overlaps restricted bundled rule '/v3/namespaces/{namespace}'");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"" + DELTA_ASSESSOR_SERVICE + "\","
            + "\"methods\":[\"GET\",\"PUT\"],"
            + "\"pathTemplate\":\"/v3/namespaces/system/apps/delta/services/assessor/methods/"
            + "v1/{c}/{nsid}/{a}/{appid}/generations/{generation}/instances/{instance}/offset\"}]",
        "overlaps restricted bundled rule");

    // 2. Alias checks in both directions
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"appfabric\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/securekeys/{name}/metadata\","
            + "\"namespaceRule\":\"RUN\"}]",
        "overlaps restricted bundled rule '/v3/namespaces/{namespace}/securekeys/{name}/metadata'");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"secure.store.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3Internal/location/anything\"}]",
        "targets forbidden appfabric path '/v3Internal/location/anything' via alias service");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"secure.store.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3Internal/previews/p1\"}]",
        "targets forbidden appfabric path '/v3Internal/previews/p1' via alias service");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"secure.store.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3Internal/namespaces/{namespace}/apps/{app}/states/{key}\","
            + "\"namespaceRule\":\"RUN\",\"applicationRule\":\"RUN\"}]",
        "overlaps restricted bundled rule '/v3Internal/namespaces/{namespace}/apps/{app}/"
            + "states/{key}'");

    // 3. Versioned user-service paths (literal version, capture version, capture in versions pos)
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"" + STUDIO_SERVICE + "\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/system/apps/pipeline/versions/1.0/"
            + "services/studio/methods/v1/contexts/{namespace}/connections/{connection}\","
            + "\"namespaceRule\":\"RUN\"}]",
        "overlaps restricted bundled rule");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"" + STUDIO_SERVICE + "\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/system/apps/pipeline/{ver}/{version}/"
            + "services/studio/methods/v1/contexts/{namespace}/connections/{connection}\","
            + "\"namespaceRule\":\"RUN\"}]",
        "overlaps restricted bundled rule");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"" + STUDIO_SERVICE + "\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/system/apps/pipeline/versions/1.0/"
            + "services/studio/methods/v1/oauth/provider/{provider}/credential/{credential}\"}]",
        "overlaps restricted bundled rule");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"" + STUDIO_SERVICE + "\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/system/apps/pipeline/{ver}/{version}/"
            + "services/studio/methods/v1/oauth/provider/{provider}/credential/{credential}\"}]",
        "overlaps restricted bundled rule");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"" + DELTA_ASSESSOR_SERVICE + "\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/system/apps/delta/versions/1.0/"
            + "services/assessor/methods/v1/contexts/{namespace}/apps/{app}/"
            + "generations/{generation}/instances/{instance}/offset\","
            + "\"namespaceRule\":\"RUN\",\"applicationRule\":\"RUN\"}]",
        "overlaps restricted bundled rule");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"" + DELTA_ASSESSOR_SERVICE + "\",\"methods\":[\"PUT\"],"
            + "\"pathTemplate\":\"/v3/namespaces/system/apps/delta/{ver}/{version}/"
            + "services/assessor/methods/v1/contexts/{namespace}/apps/{app}/"
            + "generations/{generation}/instances/{instance}/offset\","
            + "\"namespaceRule\":\"RUN\",\"applicationRule\":\"RUN\"}]",
        "overlaps restricted bundled rule");

    // 4. Overlap rejected for all 7 namespace/app-only restricted bundled rules (the 6 guarded
    //    rules are already covered above and in testExtraRulesCannotSkipRunScopingOrWeaken...)
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"appfabric\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3Internal/namespaces/{namespace}/artifacts/{artifact}/"
            + "versions/{version}/download\",\"namespaceRule\":\"RUN_OR_SYSTEM\"}]",
        "overlaps restricted bundled rule");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"appfabric\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/artifacts/{artifact}/"
            + "versions/{version}/extensions/{type}/plugins/{plugin}\","
            + "\"namespaceRule\":\"RUN_OR_SYSTEM\"}]",
        "overlaps restricted bundled rule");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"appfabric\",\"methods\":[\"PUT\"],"
            + "\"pathTemplate\":\"/v3Internal/namespaces/{namespace}/apps/{app}/states/{key}\","
            + "\"namespaceRule\":\"RUN\",\"applicationRule\":\"RUN\"}]",
        "overlaps restricted bundled rule");
    //    Dropping app scoping on bundled states rule by renaming {app} -> structural check
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"appfabric\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3Internal/namespaces/{namespace}/apps/{app-id}/"
            + "states/{key}\",\"namespaceRule\":\"RUN\"}]",
        "captures '{app-id}' after 'apps' and must name it '{app}'");
    //    Widening namespaceRule=RUN_OR_SYSTEM on /v3/namespaces/{namespace} -> overlap check
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"appfabric\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}\","
            + "\"namespaceRule\":\"RUN_OR_SYSTEM\"}]",
        "overlaps restricted bundled rule '/v3/namespaces/{namespace}'");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"" + DELTA_ASSESSOR_SERVICE + "\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/system/apps/delta/services/assessor/methods/"
            + "v1/contexts/{namespace}/apps/{app}/generations/{generation}/instances/{instance}/"
            + "offset\",\"namespaceRule\":\"RUN\",\"applicationRule\":\"RUN\"}]",
        "overlaps restricted bundled rule");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"" + DELTA_ASSESSOR_SERVICE + "\",\"methods\":[\"PUT\"],"
            + "\"pathTemplate\":\"/v3/namespaces/system/apps/delta/services/assessor/methods/"
            + "v1/contexts/{namespace}/apps/{app}/generations/{generation}/instances/{instance}/"
            + "states/{key}\",\"namespaceRule\":\"RUN\",\"applicationRule\":\"RUN\"}]",
        "overlaps restricted bundled rule");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"dataset.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/data/datasets/{name}\","
            + "\"namespaceRule\":\"RUN_OR_SYSTEM\"}]",
        "overlaps restricted bundled rule");

    // 5. Structural capture naming on new non-overlapping paths (including index-0 keyword)
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{ns}/items\"}]",
        "captures '{ns}' after 'namespaces' and must name it '{namespace}'");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/namespaces/{ns}/items\"}]",
        "captures '{ns}' after 'namespaces' and must name it '{namespace}'");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"" + STUDIO_SERVICE + "\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/system/apps/pipeline/services/studio/methods/"
            + "v1/contexts/{x}/custom\"}]",
        "captures '{x}' after 'contexts' and must name it '{namespace}'");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/apps/{app-id}/custom\","
            + "\"namespaceRule\":\"RUN\"}]",
        "captures '{app-id}' after 'apps' and must name it '{app}'");

    // 6. Disjoint HTTP method on a restricted bundled path is now rejected; new non-overlapping
    //    paths on appfabric, secure.store.service, and svc.*, same-length appfabric template with
    //    conflicting literal, and overlap with the sole unrestricted bundled rule remain accepted
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"appfabric\",\"methods\":[\"POST\"],"
            + "\"pathTemplate\":\"/v3Internal/namespaces/{namespace}/apps/{app}/states/{key}\","
            + "\"namespaceRule\":\"RUN\",\"applicationRule\":\"RUN\"}]",
        "overlaps restricted bundled rule "
            + "'/v3Internal/namespaces/{namespace}/apps/{app}/states/{key}'");
    String acceptedNeighbours = "["
        + "{\"service\":\"appfabric\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/namespaces/{namespace}/apps/{app}/custom/{item}\","
        + "\"namespaceRule\":\"RUN\",\"applicationRule\":\"RUN\"},"
        + "{\"service\":\"appfabric\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/custom/{item}\"},"
        + "{\"service\":\"secure.store.service\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/namespaces/{namespace}/custom-keys/{item}\","
        + "\"namespaceRule\":\"RUN\"},"
        + "{\"service\":\"" + STUDIO_SERVICE + "\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/namespaces/system/apps/pipeline/services/studio/methods/"
        + "v1/contexts/{namespace}/custom/{id}\",\"namespaceRule\":\"RUN\"},"
        + "{\"service\":\"" + DATAPREP_SERVICE + "\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"" + DATAPREP_CONFIG_PATH + "\"}"
        + "]";
    Logger acceptedLogger = Mockito.mock(Logger.class);
    RuntimeCallbackAllowlist accepted = new RuntimeCallbackAllowlist(
        CConfiguration.create(), () -> acceptedNeighbours, Ticker.systemTicker(), acceptedLogger);
    Assert.assertTrue(accepted.match("/v3/namespaces/runns/apps/myApp/custom/foo",
        Constants.Service.APP_FABRIC_HTTP, "GET", tokenRunId, null).isAllowed());
    Assert.assertTrue(accepted.match("/v3/custom/foo",
        Constants.Service.APP_FABRIC_HTTP, "GET", tokenRunId, null).isAllowed());
    Assert.assertTrue(accepted.match("/v3/namespaces/runns/custom-keys/foo",
        Constants.Service.SECURE_STORE_SERVICE, "GET", tokenRunId, null).isAllowed());
    Assert.assertTrue(accepted.match(
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/runns/custom/1",
        STUDIO_SERVICE, "GET", tokenRunId, null).isAllowed());
    Mockito.verify(acceptedLogger, Mockito.never()).error(
        Mockito.anyString(), Mockito.any(), Mockito.any(Throwable.class));

    // 7. After rejected reloads, bundled rules still enforce cross-ns secret, undeclared secret,
    //    and cross-app states denials
    RuntimeScopes strictScopes = new RuntimeScopes(
        Collections.emptySet(), Collections.emptySet(), ImmutableSet.of("allowed-secret"), false);
    RuntimeCallbackAllowlist afterAliasReject = loadEmptyThenRejectReload(aliasSecretRule);
    RuntimeCallbackAllowlist.MatchResult crossNsSecret = afterAliasReject.match(
        "/v3/namespaces/other/securekeys/allowed-secret",
        Constants.Service.SECURE_STORE_SERVICE, "GET", tokenRunId, strictScopes);
    Assert.assertFalse(crossNsSecret.isAllowed());
    Assert.assertFalse(crossNsSecret.isAllowlistUnavailable());
    Assert.assertEquals(RuntimeValidationFailure.API_NOT_ALLOWED, crossNsSecret.getFailure());

    RuntimeCallbackAllowlist afterWidenedReject = loadEmptyThenRejectReload(widenedSecretRule);
    RuntimeCallbackAllowlist.MatchResult undeclaredSecret = afterWidenedReject.match(
        "/v3/namespaces/runns/securekeys/other-secret",
        Constants.Service.SECURE_STORE_SERVICE, "GET", tokenRunId, strictScopes);
    Assert.assertFalse(undeclaredSecret.isAllowed());
    Assert.assertFalse(undeclaredSecret.isAllowlistUnavailable());
    Assert.assertEquals(RuntimeValidationFailure.SECRET, undeclaredSecret.getFailure());

    RuntimeCallbackAllowlist afterRenamedReject = loadEmptyThenRejectReload(renamedStatesRule);
    RuntimeCallbackAllowlist.MatchResult crossAppStates = afterRenamedReject.match(
        "/v3Internal/namespaces/runns/apps/otherApp/states/k1",
        Constants.Service.APP_FABRIC_HTTP, "GET", tokenRunId, null);
    Assert.assertFalse(crossAppStates.isAllowed());
    Assert.assertFalse(crossAppStates.isAllowlistUnavailable());
    Assert.assertEquals(RuntimeValidationFailure.API_NOT_ALLOWED, crossAppStates.getFailure());
  }

  @Test
  public void testExtraRulesBlockAllMethodsLiteralNamespacesAndUnscopedApp() {
    // 1. High-risk bypass payloads, asserting first-matching check per validation order
    String literalNsSecretRule = "[{\"service\":\"secure.store.service\","
        + "\"methods\":[\"PUT\",\"DELETE\"],"
        + "\"pathTemplate\":\"/v3/namespaces/prod/securekeys/{name}\"}]";
    assertInvalidExtraRulesIgnored(literalNsSecretRule,
        "uses literal 'prod' after 'namespaces' and must use '{namespace}' or 'system'");

    String disjointMethodSecretRule = "[{\"service\":\"secure.store.service\","
        + "\"methods\":[\"PUT\",\"DELETE\"],"
        + "\"pathTemplate\":\"/v3/namespaces/{namespace}/securekeys/{name}\","
        + "\"namespaceRule\":\"RUN\"}]";
    assertInvalidExtraRulesIgnored(disjointMethodSecretRule,
        "overlaps restricted bundled rule '/v3/namespaces/{namespace}/securekeys/{name}'");

    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/prod/items/{item}\"}]",
        "uses literal 'prod' after 'namespaces' and must use '{namespace}' or 'system'");

    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/apps/{app}/custom\","
            + "\"namespaceRule\":\"RUN_OR_SYSTEM\",\"applicationRule\":\"RUN\"}]",
        "uses applicationRule=RUN and must also use namespaceRule=RUN");

    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/system/apps/{app}/custom\","
            + "\"applicationRule\":\"RUN\"}]",
        "uses applicationRule=RUN and must also use namespaceRule=RUN");

    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"appfabric\",\"methods\":[\"PUT\"],"
            + "\"pathTemplate\":\"/v3/{a}/prod\"}]",
        "overlaps restricted bundled rule '/v3/namespaces/{namespace}'");

    // 2. Scope- or body-guarded bundled rules reject non-bundled methods
    for (String method : new String[] {"PUT", "DELETE", "POST"}) {
      assertInvalidExtraRulesIgnored(
          "[{\"service\":\"secure.store.service\",\"methods\":[\"" + method + "\"],"
              + "\"pathTemplate\":\"/v3/namespaces/{namespace}/securekeys/{name}\","
              + "\"namespaceRule\":\"RUN\"}]",
          "overlaps restricted bundled rule '/v3/namespaces/{namespace}/securekeys/{name}'");
    }
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"secure.store.service\",\"methods\":[\"PUT\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/securekeys/{name}/metadata\","
            + "\"namespaceRule\":\"RUN\"}]",
        "overlaps restricted bundled rule "
            + "'/v3/namespaces/{namespace}/securekeys/{name}/metadata'");
    for (String method : new String[] {"PUT", "DELETE"}) {
      assertInvalidExtraRulesIgnored(
          "[{\"service\":\"" + STUDIO_SERVICE + "\",\"methods\":[\"" + method + "\"],"
              + "\"pathTemplate\":\"/v3/namespaces/system/apps/pipeline/services/studio/methods/"
              + "v1/contexts/{namespace}/connections/{connection}\",\"namespaceRule\":\"RUN\"}]",
          "overlaps restricted bundled rule '/v3/namespaces/system/apps/pipeline/services/studio/"
              + "methods/v1/contexts/{namespace}/connections/{connection}'");
    }
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"" + STUDIO_SERVICE + "\",\"methods\":[\"PUT\"],"
            + "\"pathTemplate\":\"/v3/namespaces/system/apps/pipeline/services/studio/methods/"
            + "v1/oauth/provider/{provider}/credential/{credential}\"}]",
        "overlaps restricted bundled rule '/v3/namespaces/system/apps/pipeline/services/studio/"
            + "methods/v1/oauth/provider/{provider}/credential/{credential}'");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"dataset.service\",\"methods\":[\"POST\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/data/datasets/{name}\","
            + "\"namespaceRule\":\"RUN\"}]",
        "overlaps restricted bundled rule '/v3/namespaces/{namespace}/data/datasets/{name}'");

    // Variants: appfabric alias, versioned studio path, literal system on secret path
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"appfabric\",\"methods\":[\"PUT\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/securekeys/{name}\","
            + "\"namespaceRule\":\"RUN\"}]",
        "overlaps restricted bundled rule '/v3/namespaces/{namespace}/securekeys/{name}'");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"" + STUDIO_SERVICE + "\",\"methods\":[\"PUT\"],"
            + "\"pathTemplate\":\"/v3/namespaces/system/apps/pipeline/versions/{v}/services/"
            + "studio/methods/v1/contexts/{namespace}/connections/{connection}\","
            + "\"namespaceRule\":\"RUN\"}]",
        "overlaps restricted bundled rule '/v3/namespaces/system/apps/pipeline/services/studio/"
            + "methods/v1/contexts/{namespace}/connections/{connection}'");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"secure.store.service\",\"methods\":[\"PUT\"],"
            + "\"pathTemplate\":\"/v3/namespaces/system/securekeys/{name}\"}]",
        "overlaps restricted bundled rule '/v3/namespaces/{namespace}/securekeys/{name}'");

    // 3. Remaining namespace-/app-only restricted bundled rules reject non-bundled methods
    //    (dataset.service GET shares the datasets/{name} path already checked above)
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"appfabric\",\"methods\":[\"PUT\"],"
            + "\"pathTemplate\":\"/v3Internal/namespaces/{namespace}/artifacts/{artifact}/"
            + "versions/{version}/download\",\"namespaceRule\":\"RUN_OR_SYSTEM\"}]",
        "overlaps restricted bundled rule '/v3Internal/namespaces/{namespace}/artifacts/"
            + "{artifact}/versions/{version}/download'");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"appfabric\",\"methods\":[\"POST\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/artifacts/{artifact}/versions/"
            + "{version}/extensions/{type}/plugins/{plugin}\",\"namespaceRule\":\"RUN\"}]",
        "overlaps restricted bundled rule '/v3/namespaces/{namespace}/artifacts/{artifact}/"
            + "versions/{version}/extensions/{type}/plugins/{plugin}'");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"appfabric\",\"methods\":[\"POST\"],"
            + "\"pathTemplate\":\"/v3Internal/namespaces/{namespace}/apps/{app}/states/{key}\","
            + "\"namespaceRule\":\"RUN\",\"applicationRule\":\"RUN\"}]",
        "overlaps restricted bundled rule "
            + "'/v3Internal/namespaces/{namespace}/apps/{app}/states/{key}'");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"appfabric\",\"methods\":[\"PUT\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}\",\"namespaceRule\":\"RUN\"}]",
        "overlaps restricted bundled rule '/v3/namespaces/{namespace}'");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"" + DELTA_ASSESSOR_SERVICE + "\",\"methods\":[\"DELETE\"],"
            + "\"pathTemplate\":\"/v3/namespaces/system/apps/delta/services/assessor/methods/v1/"
            + "contexts/{namespace}/apps/{app}/generations/{generation}/instances/{instance}/"
            + "offset\",\"namespaceRule\":\"RUN\",\"applicationRule\":\"RUN\"}]",
        "overlaps restricted bundled rule '/v3/namespaces/system/apps/delta/services/assessor/"
            + "methods/v1/contexts/{namespace}/apps/{app}/generations/{generation}/instances/"
            + "{instance}/offset'");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"" + DELTA_ASSESSOR_SERVICE + "\",\"methods\":[\"DELETE\"],"
            + "\"pathTemplate\":\"/v3/namespaces/system/apps/delta/services/assessor/methods/v1/"
            + "contexts/{namespace}/apps/{app}/generations/{generation}/instances/{instance}/"
            + "states/{key}\",\"namespaceRule\":\"RUN\",\"applicationRule\":\"RUN\"}]",
        "overlaps restricted bundled rule '/v3/namespaces/system/apps/delta/services/assessor/"
            + "methods/v1/contexts/{namespace}/apps/{app}/generations/{generation}/instances/"
            + "{instance}/states/{key}'");

    // 4. Literal non-system namespace after namespaces/contexts (restricted, new, index 0) + order
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"" + STUDIO_SERVICE + "\",\"methods\":[\"PUT\"],"
            + "\"pathTemplate\":\"/v3/namespaces/system/apps/pipeline/services/studio/methods/"
            + "v1/contexts/prod/connections/{connection}\"}]",
        "uses literal 'prod' after 'contexts' and must use '{namespace}' or 'system'");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v1/contexts/prod/items/{item}\"}]",
        "uses literal 'prod' after 'contexts' and must use '{namespace}' or 'system'");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/namespaces/prod/items\"}]",
        "uses literal 'prod' after 'namespaces' and must use '{namespace}' or 'system'");
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/contexts/prod/items\"}]",
        "uses literal 'prod' after 'contexts' and must use '{namespace}' or 'system'");
    // Capture-name check precedes literal-namespace check
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/prod/apps/{app-id}\"}]",
        "captures '{app-id}' after 'apps' and must name it '{app}'");

    // 5. applicationRule=RUN requires apps/{app} directly after namespaces/contexts/{namespace}
    String appPlacementMsg = "uses applicationRule=RUN and must place 'apps/{app}' directly "
        + "after 'namespaces/{namespace}' or 'contexts/{namespace}'";
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"svc.system.custom.svc\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/system/apps/{app}/services/svc/methods/v1/"
            + "contexts/{namespace}/data\",\"namespaceRule\":\"RUN\","
            + "\"applicationRule\":\"RUN\"}]",
        appPlacementMsg);
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/system/apps/{app}/items/{namespace}\","
            + "\"namespaceRule\":\"RUN\",\"applicationRule\":\"RUN\"}]",
        appPlacementMsg);
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/namespaces/system/apps/{app}/"
            + "custom\",\"namespaceRule\":\"RUN\",\"applicationRule\":\"RUN\"}]",
        appPlacementMsg);
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/contexts/system/apps/{app}/"
            + "custom\",\"namespaceRule\":\"RUN\",\"applicationRule\":\"RUN\"}]",
        appPlacementMsg);
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"appfabric\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/{kw}/{targetNs}/apps/{app}/"
            + "custom\",\"namespaceRule\":\"RUN\",\"applicationRule\":\"RUN\"}]",
        appPlacementMsg);
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"appfabric\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/{kw}/system/apps/{app}/custom\","
            + "\"namespaceRule\":\"RUN\",\"applicationRule\":\"RUN\"}]",
        appPlacementMsg);
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/items/{namespace}/apps/{app}/custom\","
            + "\"namespaceRule\":\"RUN\",\"applicationRule\":\"RUN\"}]",
        appPlacementMsg);
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/v3/namespaces/{namespace}/other/{app}\","
            + "\"namespaceRule\":\"RUN\",\"applicationRule\":\"RUN\"}]",
        appPlacementMsg);
    assertInvalidExtraRulesIgnored(
        "[{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
            + "\"pathTemplate\":\"/apps/{app}/namespaces/{namespace}\","
            + "\"namespaceRule\":\"RUN\",\"applicationRule\":\"RUN\"}]",
        appPlacementMsg);

    // 6. Still accepted: RUN+RUN under namespaces/{namespace} and contexts/{namespace} (including
    //    index-0 keyword and system-app service path), literal system on new path, non-overlapping
    //    secure.store.service path, secret list path, and unrestricted dataprep rule
    String acceptedRules = "["
        + "{\"service\":\"appfabric\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/namespaces/{namespace}/apps/{app}/custom/{item}\","
        + "\"namespaceRule\":\"RUN\",\"applicationRule\":\"RUN\"},"
        + "{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/namespaces/{namespace}/apps/{app}/custom\","
        + "\"namespaceRule\":\"RUN\",\"applicationRule\":\"RUN\"},"
        + "{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v1/contexts/{namespace}/apps/{app}/custom/{item}\","
        + "\"namespaceRule\":\"RUN\",\"applicationRule\":\"RUN\"},"
        + "{\"service\":\"" + DELTA_ASSESSOR_SERVICE + "\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/namespaces/system/apps/delta/services/assessor/methods/v1/"
        + "contexts/{namespace}/apps/{app}/custom\","
        + "\"namespaceRule\":\"RUN\",\"applicationRule\":\"RUN\"},"
        + "{\"service\":\"custom.service\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/namespaces/system/items/{item}\"},"
        + "{\"service\":\"secure.store.service\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/namespaces/{namespace}/custom-keys/{item}\","
        + "\"namespaceRule\":\"RUN\"},"
        + "{\"service\":\"secure.store.service\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/namespaces/{namespace}/securekeys\","
        + "\"namespaceRule\":\"RUN\"},"
        + "{\"service\":\"" + DATAPREP_SERVICE + "\",\"methods\":[\"POST\"],"
        + "\"pathTemplate\":\"" + DATAPREP_CONFIG_PATH + "\"}"
        + "]";
    Logger acceptedLogger = Mockito.mock(Logger.class);
    RuntimeCallbackAllowlist accepted = new RuntimeCallbackAllowlist(
        CConfiguration.create(), () -> acceptedRules, Ticker.systemTicker(), acceptedLogger);
    Assert.assertTrue(accepted.match("/v3/namespaces/runns/apps/myApp/custom/item1",
        Constants.Service.APP_FABRIC_HTTP, "GET", tokenRunId, null).isAllowed());
    Assert.assertTrue(accepted.match("/namespaces/runns/apps/myApp/custom",
        "custom.service", "GET", tokenRunId, null).isAllowed());
    Assert.assertTrue(accepted.match("/v1/contexts/runns/apps/myApp/custom/item1",
        "custom.service", "GET", tokenRunId, null).isAllowed());
    Assert.assertTrue(accepted.match(
        "/v3/namespaces/system/apps/delta/services/assessor/methods/v1/contexts/runns/apps/"
            + "myApp/custom",
        DELTA_ASSESSOR_SERVICE, "GET", tokenRunId, null).isAllowed());
    Assert.assertTrue(accepted.match("/v3/namespaces/system/items/item1",
        "custom.service", "GET", tokenRunId, null).isAllowed());
    Assert.assertTrue(accepted.match("/v3/namespaces/runns/custom-keys/item1",
        Constants.Service.SECURE_STORE_SERVICE, "GET", tokenRunId, null).isAllowed());
    Assert.assertTrue(accepted.match("/v3/namespaces/runns/securekeys",
        Constants.Service.SECURE_STORE_SERVICE, "GET", tokenRunId, null).isAllowed());
    Assert.assertTrue(accepted.match(DATAPREP_CONFIG_PATH,
        DATAPREP_SERVICE, "POST", tokenRunId, null).isAllowed());
    Mockito.verify(acceptedLogger, Mockito.never()).error(
        Mockito.anyString(), Mockito.any(), Mockito.any(Throwable.class));

    // 7. After rejected reloads of literal-ns and disjoint-method rules, secret PUTs remain denied
    RuntimeCallbackAllowlist afterLiteralNsReject =
        loadEmptyThenRejectReload(literalNsSecretRule);
    RuntimeCallbackAllowlist.MatchResult crossNsSecretPut = afterLiteralNsReject.match(
        "/v3/namespaces/prod/securekeys/db-password",
        Constants.Service.SECURE_STORE_SERVICE, "PUT", tokenRunId, null);
    Assert.assertFalse(crossNsSecretPut.isAllowed());
    Assert.assertFalse(crossNsSecretPut.isAllowlistUnavailable());
    Assert.assertEquals(RuntimeValidationFailure.API_NOT_ALLOWED, crossNsSecretPut.getFailure());

    RuntimeCallbackAllowlist afterDisjointMethodReject =
        loadEmptyThenRejectReload(disjointMethodSecretRule);
    RuntimeCallbackAllowlist.MatchResult ownNsSecretPut = afterDisjointMethodReject.match(
        "/v3/namespaces/runns/securekeys/db-password",
        Constants.Service.SECURE_STORE_SERVICE, "PUT", tokenRunId, null);
    Assert.assertFalse(ownNsSecretPut.isAllowed());
    Assert.assertFalse(ownNsSecretPut.isAllowlistUnavailable());
    Assert.assertEquals(RuntimeValidationFailure.API_NOT_ALLOWED, ownNsSecretPut.getFailure());
  }

  private RuntimeCallbackAllowlist loadEmptyThenRejectReload(String rejectedExtraRulesJson) {
    long[] nowNanos = {0L};
    Ticker ticker = new Ticker() {
      @Override
      public long read() {
        return nowNanos[0];
      }
    };
    AtomicReference<String> response = new AtomicReference<>("[]");
    Logger logger = Mockito.mock(Logger.class);
    RuntimeCallbackAllowlist loaded = new RuntimeCallbackAllowlist(
        CConfiguration.create(), response::get, ticker, logger);
    // Initial load succeeds with [] (non-bundled path triggers extra-rules load)
    RuntimeCallbackAllowlist.MatchResult initial =
        loaded.match("/v3/ping", "svc", "GET", tokenRunId, null);
    Assert.assertFalse(initial.isAllowed());
    Assert.assertFalse(initial.isAllowlistUnavailable());
    Assert.assertEquals(RuntimeValidationFailure.API_NOT_ALLOWED, initial.getFailure());
    // Trigger synchronous reload past HARD_MAX_AGE_MS with rejected payload
    response.set(rejectedExtraRulesJson);
    nowNanos[0] = TimeUnit.MILLISECONDS.toNanos(RuntimeCallbackAllowlist.HARD_MAX_AGE_MS);
    RuntimeCallbackAllowlist.MatchResult reloaded =
        loaded.match("/v3/ping", "svc", "GET", tokenRunId, null);
    Assert.assertFalse(reloaded.isAllowed());
    Assert.assertFalse(reloaded.isAllowlistUnavailable());
    Assert.assertEquals(RuntimeValidationFailure.API_NOT_ALLOWED, reloaded.getFailure());
    Mockito.verify(logger, Mockito.times(1)).error(
        Mockito.anyString(),
        Mockito.eq(RuntimeCallbackAllowlist.EXTRA_RULES_SOURCE),
        Mockito.any(IllegalArgumentException.class));
    return loaded;
  }

  private RuntimeCallbackAllowlist assertInvalidExtraRulesIgnored(String extraRulesJson,
      String expectedMessageSubstring) {
    Logger errorLogger = Mockito.mock(Logger.class);
    Ticker fixedTicker = new Ticker() {
      @Override
      public long read() {
        return 0L;
      }
    };
    RuntimeCallbackAllowlist loaded = new RuntimeCallbackAllowlist(
        CConfiguration.create(), () -> extraRulesJson, fixedTicker, errorLogger);

    // Non-bundled path reports allowlistUnavailable on cold-start parse failure while bundled
    // rules remain active
    RuntimeCallbackAllowlist.MatchResult nonBundled =
        loaded.match("/v3/ping", "svc", "GET", tokenRunId, null);
    Assert.assertFalse(nonBundled.isAllowed());
    Assert.assertTrue(nonBundled.isAllowlistUnavailable());
    Assert.assertNull(nonBundled.getFailure());
    Assert.assertTrue(loaded.match("/v3/namespaces/runns/securekeys/k",
        Constants.Service.SECURE_STORE_SERVICE, "GET", tokenRunId, null).isAllowed());

    ArgumentCaptor<Throwable> thrownCaptor = ArgumentCaptor.forClass(Throwable.class);
    Mockito.verify(errorLogger, Mockito.times(1)).error(
        Mockito.anyString(),
        Mockito.eq(RuntimeCallbackAllowlist.EXTRA_RULES_SOURCE),
        thrownCaptor.capture());
    Mockito.verifyNoMoreInteractions(errorLogger);

    Throwable cause = thrownCaptor.getValue();
    Assert.assertNotNull("Expected exception message for: " + extraRulesJson, cause.getMessage());
    Assert.assertTrue("Expected message containing '" + expectedMessageSubstring
            + "', got: " + cause.getMessage(),
        cause.getMessage().contains(expectedMessageSubstring));
    return loaded;
  }

  @Test
  public void testScopeChecksOnAllowlist() {
    RuntimeScopes strictScopes = new RuntimeScopes(
        ImmutableSet.of("my_conn", "_"),
        ImmutableSet.of("github/cred1"),
        ImmutableSet.of("db-pass", "region-*-key"),
        false);

    // 1. Secret value & metadata: exact & pattern pass with null admission; others fail with SECRET
    RuntimeCallbackAllowlist.MatchResult exactSecret = match(
        Constants.Service.SECURE_STORE_SERVICE, "GET",
        "/v3/namespaces/runns/securekeys/db-pass", strictScopes);
    Assert.assertTrue(exactSecret.isAllowed());
    Assert.assertNull(exactSecret.getAdmission());

    RuntimeCallbackAllowlist.MatchResult patternSecretMeta = match(
        Constants.Service.SECURE_STORE_SERVICE, "GET",
        "/v3/namespaces/runns/securekeys/region-us-key/metadata", strictScopes);
    Assert.assertTrue(patternSecretMeta.isAllowed());
    Assert.assertNull(patternSecretMeta.getAdmission());

    RuntimeCallbackAllowlist.MatchResult deniedSecret = match(
        Constants.Service.SECURE_STORE_SERVICE, "GET",
        "/v3/namespaces/runns/securekeys/other-secret", strictScopes);
    Assert.assertFalse(deniedSecret.isAllowed());
    Assert.assertEquals(RuntimeValidationFailure.SECRET, deniedSecret.getFailure());
    Assert.assertEquals("/v3/namespaces/{namespace}/securekeys/{name}", deniedSecret.getLogPath());

    RuntimeCallbackAllowlist.MatchResult deniedSecretMeta = match(
        Constants.Service.SECURE_STORE_SERVICE, "GET",
        "/v3/namespaces/runns/securekeys/other-secret/metadata", strictScopes);
    Assert.assertFalse(deniedSecretMeta.isAllowed());
    Assert.assertEquals(RuntimeValidationFailure.SECRET, deniedSecretMeta.getFailure());
    Assert.assertEquals("/v3/namespaces/{namespace}/securekeys/{name}/metadata",
        deniedSecretMeta.getLogPath());

    // Wrong namespace fails with API_NOT_ALLOWED (before scope check)
    RuntimeCallbackAllowlist.MatchResult wrongNsSecret = match(
        Constants.Service.SECURE_STORE_SERVICE, "GET",
        "/v3/namespaces/otherns/securekeys/other-secret", strictScopes);
    Assert.assertFalse(wrongNsSecret.isAllowed());
    Assert.assertEquals(RuntimeValidationFailure.API_NOT_ALLOWED, wrongNsSecret.getFailure());

    // 2. Dynamic run: any secret in run's namespace admitted with DYNAMIC_SECRET; otherns denied
    RuntimeScopes dynamicScopes = new RuntimeScopes(
        Collections.emptySet(), Collections.emptySet(), Collections.singleton("db-pass"), true);
    RuntimeCallbackAllowlist.MatchResult dynamicExplicit = match(
        Constants.Service.SECURE_STORE_SERVICE, "GET",
        "/v3/namespaces/runns/securekeys/db-pass", dynamicScopes);
    Assert.assertTrue(dynamicExplicit.isAllowed());
    Assert.assertNull(dynamicExplicit.getAdmission());

    RuntimeCallbackAllowlist.MatchResult dynamicOther = match(
        Constants.Service.SECURE_STORE_SERVICE, "GET",
        "/v3/namespaces/runns/securekeys/runtime-secret", dynamicScopes);
    Assert.assertTrue(dynamicOther.isAllowed());
    Assert.assertEquals(RuntimeScopeAdmission.DYNAMIC_SECRET, dynamicOther.getAdmission());

    RuntimeCallbackAllowlist.MatchResult dynamicWrongNs = match(
        Constants.Service.SECURE_STORE_SERVICE, "GET",
        "/v3/namespaces/otherns/securekeys/runtime-secret", dynamicScopes);
    Assert.assertFalse(dynamicWrongNs.isAllowed());
    Assert.assertEquals(RuntimeValidationFailure.API_NOT_ALLOWED, dynamicWrongNs.getFailure());

    // 3. Connections: normalized IDs, literal '*', invalid segment, and wildcard '*'
    RuntimeCallbackAllowlist.MatchResult allowedConn = match(
        STUDIO_SERVICE, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/runns"
            + "/connections/my+conn", strictScopes);
    Assert.assertTrue(allowedConn.isAllowed());
    Assert.assertNull(allowedConn.getAdmission());

    RuntimeCallbackAllowlist.MatchResult literalStarConn = match(
        STUDIO_SERVICE, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/runns"
            + "/connections/*", strictScopes);
    Assert.assertTrue(literalStarConn.isAllowed());
    Assert.assertNull(literalStarConn.getAdmission());

    RuntimeCallbackAllowlist.MatchResult deniedConn = match(
        STUDIO_SERVICE, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/runns"
            + "/connections/other-conn", strictScopes);
    Assert.assertFalse(deniedConn.isAllowed());
    Assert.assertEquals(RuntimeValidationFailure.CONNECTION, deniedConn.getFailure());
    Assert.assertEquals(
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/{namespace}"
            + "/connections/{connection}", deniedConn.getLogPath());

    RuntimeScopes wildcardConnScopes = new RuntimeScopes(
        Collections.singleton("*"), Collections.emptySet(), Collections.emptySet(), false);
    RuntimeCallbackAllowlist.MatchResult wildcardConn = match(
        STUDIO_SERVICE, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/runns"
            + "/connections/any%20conn", wildcardConnScopes);
    Assert.assertTrue(wildcardConn.isAllowed());
    Assert.assertEquals(RuntimeScopeAdmission.WILDCARD_CONNECTION, wildcardConn.getAdmission());

    // Wrong namespace on connection fails with API_NOT_ALLOWED even with wildcard '*' connection
    RuntimeCallbackAllowlist.MatchResult wrongNsConn = match(
        STUDIO_SERVICE, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/otherns"
            + "/connections/my+conn", wildcardConnScopes);
    Assert.assertFalse(wrongNsConn.isAllowed());
    Assert.assertEquals(RuntimeValidationFailure.API_NOT_ALLOWED, wrongNsConn.getFailure());

    RuntimeCallbackAllowlist.MatchResult invalidConnSegment = match(
        STUDIO_SERVICE, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/runns"
            + "/connections/$bad", wildcardConnScopes);
    Assert.assertFalse(invalidConnSegment.isAllowed());
    Assert.assertEquals(RuntimeValidationFailure.CONNECTION, invalidConnSegment.getFailure());

    // 4. OAuth: exact, denied, wrong method (allowlist precedence), and wildcard per part
    RuntimeCallbackAllowlist.MatchResult exactOauth = match(
        STUDIO_SERVICE, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/github"
            + "/credential/cred1", strictScopes);
    Assert.assertTrue(exactOauth.isAllowed());
    Assert.assertNull(exactOauth.getAdmission());

    RuntimeCallbackAllowlist.MatchResult deniedOauth = match(
        STUDIO_SERVICE, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/github"
            + "/credential/cred2", strictScopes);
    Assert.assertFalse(deniedOauth.isAllowed());
    Assert.assertEquals(RuntimeValidationFailure.OAUTH, deniedOauth.getFailure());
    Assert.assertEquals(
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/{provider}"
            + "/credential/{credential}", deniedOauth.getLogPath());

    RuntimeCallbackAllowlist.MatchResult wrongMethodOauth = match(
        STUDIO_SERVICE, "DELETE",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/github"
            + "/credential/cred1", strictScopes);
    Assert.assertFalse(wrongMethodOauth.isAllowed());
    Assert.assertEquals(RuntimeValidationFailure.API_NOT_ALLOWED, wrongMethodOauth.getFailure());

    RuntimeScopes wildcardOauthScopes = new RuntimeScopes(
        Collections.emptySet(), Collections.singleton("github/*"), Collections.emptySet(), false);
    RuntimeCallbackAllowlist.MatchResult wildcardOauth = match(
        STUDIO_SERVICE, "GET",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/github"
            + "/credential/cred2", wildcardOauthScopes);
    Assert.assertTrue(wildcardOauth.isAllowed());
    Assert.assertEquals(RuntimeScopeAdmission.WILDCARD_OAUTH, wildcardOauth.getAdmission());

    // 5. Null scopes (report-only run without scopes): skips scope check, still enforces allowlist
    RuntimeCallbackAllowlist.MatchResult nullScopesSecret = match(
        Constants.Service.SECURE_STORE_SERVICE, "GET",
        "/v3/namespaces/runns/securekeys/any-secret", null);
    Assert.assertTrue(nullScopesSecret.isAllowed());
    Assert.assertNull(nullScopesSecret.getAdmission());

    // 6. Extra rule with scopeKind=NONE cannot weaken bundled SECRET checks for a specific secret
    String extraSecretRule = "[{\"service\":\"secure.store.service\",\"methods\":[\"GET\"],"
        + "\"pathTemplate\":\"/v3/namespaces/{namespace}/securekeys/shared-key\","
        + "\"namespaceRule\":\"RUN\",\"scopeKind\":\"NONE\"}]";
    RuntimeCallbackAllowlist coldRejected = assertInvalidExtraRulesIgnored(
        extraSecretRule, "overlaps restricted bundled rule");
    RuntimeCallbackAllowlist.MatchResult coldDenied = coldRejected.match(
        "/v3/namespaces/runns/securekeys/shared-key",
        Constants.Service.SECURE_STORE_SERVICE, "GET", tokenRunId, strictScopes);
    Assert.assertFalse(coldDenied.isAllowed());
    Assert.assertFalse(coldDenied.isAllowlistUnavailable());
    Assert.assertEquals(RuntimeValidationFailure.SECRET, coldDenied.getFailure());

    RuntimeCallbackAllowlist postLoadRejected = loadEmptyThenRejectReload(extraSecretRule);
    RuntimeCallbackAllowlist.MatchResult strictStillDenied = postLoadRejected.match(
        "/v3/namespaces/runns/securekeys/shared-key",
        Constants.Service.SECURE_STORE_SERVICE, "GET", tokenRunId, strictScopes);
    Assert.assertFalse(strictStillDenied.isAllowed());
    Assert.assertFalse(strictStillDenied.isAllowlistUnavailable());
    Assert.assertEquals(RuntimeValidationFailure.SECRET, strictStillDenied.getFailure());

    RuntimeCallbackAllowlist.MatchResult sharedStillDynamic = postLoadRejected.match(
        "/v3/namespaces/runns/securekeys/shared-key",
        Constants.Service.SECURE_STORE_SERVICE, "GET", tokenRunId, dynamicScopes);
    Assert.assertTrue(sharedStillDynamic.isAllowed());
    Assert.assertEquals(RuntimeScopeAdmission.DYNAMIC_SECRET, sharedStillDynamic.getAdmission());

    RuntimeCallbackAllowlist.MatchResult otherStillDynamic = postLoadRejected.match(
        "/v3/namespaces/runns/securekeys/other-key",
        Constants.Service.SECURE_STORE_SERVICE, "GET", tokenRunId, dynamicScopes);
    Assert.assertTrue(otherStillDynamic.isAllowed());
    Assert.assertEquals(RuntimeScopeAdmission.DYNAMIC_SECRET, otherStillDynamic.getAdmission());
  }

  @Test
  public void testDatasetPutBodyRules() {
    // 1. externalDataset passes with any name and with properties ending in base.path
    RuntimeCallbackAllowlist.MatchResult foreignMatch = match(
        Constants.Service.DATASET_MANAGER, "PUT",
        "/v3/namespaces/runns/data/datasets/any-external-name");
    Assert.assertTrue(foreignMatch.isAllowed());
    Assert.assertTrue(foreignMatch.requiresBodyCheck());

    Map<String, String> extProps = new HashMap<>();
    extProps.put("base.path", "/gs/bucket/data");
    extProps.put("files.base.path", "/gs/bucket/other");
    extProps.put("data.external", "true");
    Assert.assertTrue(allowlist.checkBody(foreignMatch, tokenRunId,
        datasetPutJson(ExternalDataset.TYPE, extProps)));

    // 2. Workflow-local dataset (*.<token run id>) passes for any dataset type with safe props
    RuntimeCallbackAllowlist.MatchResult localMatch = match(
        Constants.Service.DATASET_MANAGER, "PUT",
        "/v3/namespaces/runns/data/datasets/conn-1." + tokenRunId.getRun());
    Assert.assertTrue(localMatch.requiresBodyCheck());
    Assert.assertTrue(allowlist.checkBody(localMatch, tokenRunId,
        datasetPutJson("table", Collections.singletonMap("schema", "{}"))));
    Assert.assertTrue(allowlist.checkBody(localMatch, tokenRunId,
        datasetPutJson(FileSet.TYPE, Collections.emptyMap())));
    // Workflow-local dataset allows arbitrary (including custom) dataset types
    RuntimeCallbackAllowlist.MatchResult tmpLocalMatch = match(
        Constants.Service.DATASET_MANAGER, "PUT",
        "/v3/namespaces/runns/data/datasets/tmp." + tokenRunId.getRun());
    Assert.assertTrue(allowlist.checkBody(tmpLocalMatch, tokenRunId,
        datasetPutJson("com.acme.MyDataset", Collections.emptyMap())));
    // ETL connector-style local FileSet with input/output format properties passes
    Map<String, String> connectorProps = new HashMap<>();
    connectorProps.put(FileSetProperties.INPUT_FORMAT,
        "org.apache.hadoop.mapreduce.lib.input.TextInputFormat");
    connectorProps.put(FileSetProperties.OUTPUT_FORMAT,
        "org.apache.hadoop.mapreduce.lib.output.TextOutputFormat");
    Assert.assertTrue(allowlist.checkBody(localMatch, tokenRunId,
        datasetPutJson(FileSet.class.getName(), connectorProps)));
    // Safe relative base.path passes on workflow-local dataset
    Assert.assertTrue(allowlist.checkBody(localMatch, tokenRunId,
        datasetPutJson(FileSet.TYPE,
            Collections.singletonMap(FileSetProperties.BASE_PATH, "local_out/run_1"))));
    // Omitted or null properties field passes
    Assert.assertTrue(allowlist.checkBody(localMatch, tokenRunId,
        "{\"typeName\":\"fileSet\"}".getBytes(StandardCharsets.UTF_8)));
    Assert.assertTrue(allowlist.checkBody(localMatch, tokenRunId,
        "{\"typeName\":\"fileSet\",\"properties\":null}".getBytes(StandardCharsets.UTF_8)));

    // 3. defaultCheckpointDataset passes with both FileSet type names
    RuntimeCallbackAllowlist.MatchResult checkpointMatch = match(
        Constants.Service.DATASET_MANAGER, "PUT",
        "/v3/namespaces/runns/data/datasets/" + DEFAULT_CHECKPOINT_DATASET);
    Assert.assertTrue(checkpointMatch.requiresBodyCheck());
    Assert.assertTrue(allowlist.checkBody(checkpointMatch, tokenRunId,
        datasetPutJson(FileSet.class.getName(), Collections.emptyMap())));
    Assert.assertTrue(allowlist.checkBody(checkpointMatch, tokenRunId,
        datasetPutJson(FileSet.TYPE, Collections.singletonMap("output.format", "text"))));
    // Custom type on defaultCheckpointDataset is denied
    Assert.assertFalse(allowlist.checkBody(checkpointMatch, tokenRunId,
        datasetPutJson("com.acme.MyDataset", Collections.emptyMap())));

    // 4. Allowed built-in system dataset types (short name and FQN) pass on custom names
    List<String> allowedSystemTypes = Arrays.asList(
        Table.TYPE,
        Table.class.getName(),
        KeyValueTable.TYPE,
        KeyValueTable.class.getName(),
        FileSet.TYPE,
        FileSet.class.getName(),
        PartitionedFileSet.TYPE,
        PartitionedFileSet.class.getName(),
        TimePartitionedFileSet.TYPE,
        TimePartitionedFileSet.class.getName());
    for (String systemType : allowedSystemTypes) {
      Assert.assertTrue("Expected custom-name PUT allowed for system type " + systemType,
          allowlist.checkBody(foreignMatch, tokenRunId,
              datasetPutJson(systemType, Collections.emptyMap())));
    }
    Assert.assertTrue(allowlist.checkBody(foreignMatch, tokenRunId,
        datasetPutJson(Table.TYPE, Collections.singletonMap(Table.PROPERTY_TTL, "3600"))));

    // 5. Safe relative base.path values pass on FileSet-family types
    List<String> fileSetFamilyTypes = Arrays.asList(
        FileSet.TYPE,
        FileSet.class.getName(),
        PartitionedFileSet.TYPE,
        PartitionedFileSet.class.getName(),
        TimePartitionedFileSet.TYPE,
        TimePartitionedFileSet.class.getName());
    for (String fsType : fileSetFamilyTypes) {
      for (String safeBasePath : Arrays.asList(
          "my_output", "snapshots/2026/run_1", "Out-2026/v1.0_final")) {
        Assert.assertTrue("Expected safe base.path '" + safeBasePath + "' allowed for " + fsType,
            allowlist.checkBody(foreignMatch, tokenRunId,
                datasetPutJson(fsType,
                    Collections.singletonMap(FileSetProperties.BASE_PATH, safeBasePath))));
      }
    }

    // 6. Unsafe base.path values (empty, absolute, scheme, traversal, encoded, control/space,
    //    disallowed segment characters, prefixed, and JSON null) are denied
    List<String> unsafeBasePaths = Arrays.asList(
        "", " ", "/tmp/evil", "\\x", "gs://b/p", "hdfs://nn/p", "file:///etc",
        "../other", "a/../../b", ".", "a/./b", "%2e%2e/other", "a%2fb",
        "a?b", "a#b", "a//b", "a/", "C:\\x", "a b", "a\tb", "a\u007fb",
        "a~b", "a*b", "out@host", "${x}", "a+b", "café", "a" + (char) 0x85 + "b");
    for (String badPath : unsafeBasePaths) {
      Assert.assertFalse("Expected unsafe base.path denied: " + badPath,
          allowlist.checkBody(foreignMatch, tokenRunId,
              datasetPutJson(TimePartitionedFileSet.TYPE,
                  Collections.singletonMap(FileSetProperties.BASE_PATH, badPath))));
      Assert.assertFalse("Expected unsafe base.path denied on workflow-local: " + badPath,
          allowlist.checkBody(localMatch, tokenRunId,
              datasetPutJson(FileSet.TYPE,
                  Collections.singletonMap(FileSetProperties.BASE_PATH, badPath))));
    }
    Assert.assertFalse(allowlist.checkBody(foreignMatch, tokenRunId,
        datasetPutJson(PartitionedFileSet.class.getName(),
            Collections.singletonMap("files." + FileSetProperties.BASE_PATH, "../escape"))));
    Assert.assertFalse(allowlist.checkBody(checkpointMatch, tokenRunId,
        datasetPutJson(FileSet.TYPE,
            Collections.singletonMap("files." + FileSetProperties.BASE_PATH, "/etc"))));
    Assert.assertFalse(allowlist.checkBody(foreignMatch, tokenRunId,
        "{\"typeName\":\"fileSet\",\"properties\":{\"base.path\":null}}"
            .getBytes(StandardCharsets.UTF_8)));

    // 7. Forbidden FileSet property suffixes fail on every allowed type (even with valid base.path)
    //    and on workflow-local and checkpoint targets
    List<String> forbiddenSuffixes = Arrays.asList(
        FileSetProperties.DATA_EXTERNAL,
        FileSetProperties.DATA_USE_EXISTING,
        FileSetProperties.DATA_POSSESS_EXISTING);
    for (String suffix : forbiddenSuffixes) {
      for (String key : Arrays.asList(suffix, "files." + suffix)) {
        byte[] localBody = datasetPutJson(FileSet.TYPE, Collections.singletonMap(key, "true"));
        Assert.assertFalse("Expected workflow-local PUT denied for key " + key,
            allowlist.checkBody(localMatch, tokenRunId, localBody));
        byte[] checkpointBody = datasetPutJson(FileSet.class.getName(),
            Collections.singletonMap(key, "true"));
        Assert.assertFalse("Expected checkpoint PUT denied for key " + key,
            allowlist.checkBody(checkpointMatch, tokenRunId, checkpointBody));
        for (String systemType : allowedSystemTypes) {
          Map<String, String> props = new HashMap<>();
          props.put(FileSetProperties.BASE_PATH, "my_output");
          props.put(key, "true");
          Assert.assertFalse("Expected PUT denied for type " + systemType + " and key " + key,
              allowlist.checkBody(foreignMatch, tokenRunId, datasetPutJson(systemType, props)));
        }
      }
    }

    // 8. Custom (non-system) dataset types fail on custom names and on another run's local name
    Assert.assertFalse(allowlist.checkBody(foreignMatch, tokenRunId,
        datasetPutJson("com.acme.MyDataset", Collections.emptyMap())));
    Assert.assertFalse(allowlist.checkBody(foreignMatch, tokenRunId,
        datasetPutJson("myCustomType", Collections.emptyMap())));
    RuntimeCallbackAllowlist.MatchResult otherRunLocal = match(
        Constants.Service.DATASET_MANAGER, "PUT",
        "/v3/namespaces/runns/data/datasets/conn-1." + RunIds.generate().getId());
    Assert.assertFalse(allowlist.checkBody(otherRunLocal, tokenRunId,
        datasetPutJson("com.acme.MyDataset", Collections.emptyMap())));

    // 8b. Leading-dot dataset names are denied (FileSet maps '.' to '/' when base.path is omitted)
    RuntimeCallbackAllowlist.MatchResult leadingDotMatch = match(
        Constants.Service.DATASET_MANAGER, "PUT",
        "/v3/namespaces/runns/data/datasets/.tmp.evil");
    Assert.assertFalse(allowlist.checkBody(leadingDotMatch, tokenRunId,
        datasetPutJson(FileSet.TYPE, Collections.emptyMap())));
    Assert.assertFalse(allowlist.checkBody(leadingDotMatch, tokenRunId,
        datasetPutJson(PartitionedFileSet.TYPE, Collections.emptyMap())));
    RuntimeCallbackAllowlist.MatchResult doubleLeadingDotMatch = match(
        Constants.Service.DATASET_MANAGER, "PUT",
        "/v3/namespaces/runns/data/datasets/..tmp.evil");
    Assert.assertFalse(allowlist.checkBody(doubleLeadingDotMatch, tokenRunId,
        datasetPutJson(FileSet.TYPE, Collections.emptyMap())));
    RuntimeCallbackAllowlist.MatchResult leadingDotLocalMatch = match(
        Constants.Service.DATASET_MANAGER, "PUT",
        "/v3/namespaces/runns/data/datasets/.a.b." + tokenRunId.getRun());
    Assert.assertFalse(allowlist.checkBody(leadingDotLocalMatch, tokenRunId,
        datasetPutJson(FileSet.TYPE, Collections.emptyMap())));
    Assert.assertFalse(allowlist.checkBody(leadingDotLocalMatch, tokenRunId,
        datasetPutJson(Table.TYPE, Collections.emptyMap())));
    Assert.assertFalse(allowlist.checkBody(leadingDotLocalMatch, tokenRunId,
        datasetPutJson("com.acme.MyDataset", Collections.emptyMap())));

    // 9. Null property key is denied
    Assert.assertTrue(RuntimeCallbackAllowlist.hasForbiddenFileSetProperty(
        Collections.singletonMap(null, "value")));

    // 10. Malformed, empty, null, or missing typeName body fails
    Assert.assertFalse(allowlist.checkBody(localMatch, tokenRunId, new byte[0]));
    Assert.assertFalse(allowlist.checkBody(localMatch, tokenRunId,
        "not-json".getBytes(StandardCharsets.UTF_8)));
    Assert.assertFalse(allowlist.checkBody(localMatch, tokenRunId,
        "null".getBytes(StandardCharsets.UTF_8)));
    Assert.assertFalse(allowlist.checkBody(localMatch, tokenRunId,
        "{}".getBytes(StandardCharsets.UTF_8)));
    Assert.assertFalse(allowlist.checkBody(localMatch, tokenRunId,
        "{\"typeName\":\"\"}".getBytes(StandardCharsets.UTF_8)));
  }

  @Test
  public void testDatasetPutOwnerPrincipalRespectsKerberosEnabled() {
    RuntimeCallbackAllowlist.MatchResult localMatch = match(
        Constants.Service.DATASET_MANAGER, "PUT",
        "/v3/namespaces/runns/data/datasets/conn-1." + tokenRunId.getRun());
    RuntimeCallbackAllowlist.MatchResult checkpointMatch = match(
        Constants.Service.DATASET_MANAGER, "PUT",
        "/v3/namespaces/runns/data/datasets/" + DEFAULT_CHECKPOINT_DATASET);
    RuntimeCallbackAllowlist.MatchResult externalMatch = match(
        Constants.Service.DATASET_MANAGER, "PUT",
        "/v3/namespaces/runns/data/datasets/any-external-name");

    String ownerPrincipal = "alice/host@EXAMPLE.COM";
    byte[] fileSetWithPrincipal = datasetPutJson(
        FileSet.TYPE, Collections.emptyMap(), ownerPrincipal);
    byte[] tpfsWithPrincipal = datasetPutJson(
        TimePartitionedFileSet.TYPE, Collections.emptyMap(), ownerPrincipal);
    byte[] externalWithPrincipal = datasetPutJson(
        ExternalDataset.TYPE, Collections.emptyMap(), ownerPrincipal);

    byte[] fileSetWithoutPrincipal = datasetPutJson(FileSet.TYPE, Collections.emptyMap());
    byte[] tpfsWithoutPrincipal = datasetPutJson(
        TimePartitionedFileSet.TYPE, Collections.emptyMap());
    byte[] externalWithoutPrincipal = datasetPutJson(ExternalDataset.TYPE, Collections.emptyMap());
    byte[] externalEmptyPrincipal = datasetPutJson(ExternalDataset.TYPE, Collections.emptyMap(), "");

    byte[] fileSetNullPrincipal =
        "{\"typeName\":\"fileSet\",\"properties\":{},\"principal\":null}"
            .getBytes(StandardCharsets.UTF_8);
    byte[] externalNullPrincipal =
        "{\"typeName\":\"externalDataset\",\"properties\":{},\"principal\":null}"
            .getBytes(StandardCharsets.UTF_8);

    // Kerberos disabled: both default CConfiguration and security.enabled=true with
    // kerberos.auth.enabled=false reject any non-null principal across all dataset kinds,
    // while accepting bodies without principal or with explicit "principal": null.
    CConfiguration nonKerberosSecConf = CConfiguration.create();
    nonKerberosSecConf.setBoolean(Constants.Security.ENABLED, true);
    nonKerberosSecConf.setBoolean(Constants.Security.KERBEROS_ENABLED, false);
    Map<String, RuntimeCallbackAllowlist> nonKerberosAllowlists = new LinkedHashMap<>();
    nonKerberosAllowlists.put("default CConfiguration", allowlist);
    nonKerberosAllowlists.put("security.enabled=true, kerberos.auth.enabled=false",
        new RuntimeCallbackAllowlist(nonKerberosSecConf));
    for (Map.Entry<String, RuntimeCallbackAllowlist> entry : nonKerberosAllowlists.entrySet()) {
      String confName = entry.getKey();
      RuntimeCallbackAllowlist nonKerberosAllowlist = entry.getValue();

      Assert.assertFalse(confName, nonKerberosAllowlist.checkBody(
          localMatch, tokenRunId, fileSetWithPrincipal));
      Assert.assertFalse(confName, nonKerberosAllowlist.checkBody(
          checkpointMatch, tokenRunId, fileSetWithPrincipal));
      Assert.assertFalse(confName, nonKerberosAllowlist.checkBody(
          externalMatch, tokenRunId, tpfsWithPrincipal));
      Assert.assertFalse(confName, nonKerberosAllowlist.checkBody(
          externalMatch, tokenRunId, externalWithPrincipal));

      // Empty-string principal is also non-null and must be rejected.
      Assert.assertFalse(confName, nonKerberosAllowlist.checkBody(
          externalMatch, tokenRunId, externalEmptyPrincipal));

      Assert.assertTrue(confName, nonKerberosAllowlist.checkBody(
          localMatch, tokenRunId, fileSetWithoutPrincipal));
      Assert.assertTrue(confName, nonKerberosAllowlist.checkBody(
          checkpointMatch, tokenRunId, fileSetWithoutPrincipal));
      Assert.assertTrue(confName, nonKerberosAllowlist.checkBody(
          externalMatch, tokenRunId, tpfsWithoutPrincipal));
      Assert.assertTrue(confName, nonKerberosAllowlist.checkBody(
          externalMatch, tokenRunId, externalWithoutPrincipal));

      // Explicit JSON "principal": null deserializes to null and is accepted.
      Assert.assertTrue(confName, nonKerberosAllowlist.checkBody(
          localMatch, tokenRunId, fileSetNullPrincipal));
      Assert.assertTrue(confName, nonKerberosAllowlist.checkBody(
          checkpointMatch, tokenRunId, fileSetNullPrincipal));
      Assert.assertTrue(confName, nonKerberosAllowlist.checkBody(
          externalMatch, tokenRunId, externalNullPrincipal));
    }

    // Kerberos enabled: bodies with "principal" are accepted as before.
    CConfiguration kerberosConf = CConfiguration.create();
    kerberosConf.setBoolean(Constants.Security.KERBEROS_ENABLED, true);
    RuntimeCallbackAllowlist kerberosAllowlist = new RuntimeCallbackAllowlist(kerberosConf);
    Assert.assertTrue(kerberosAllowlist.checkBody(localMatch, tokenRunId, fileSetWithPrincipal));
    Assert.assertTrue(kerberosAllowlist.checkBody(
        checkpointMatch, tokenRunId, fileSetWithPrincipal));
    Assert.assertTrue(kerberosAllowlist.checkBody(
        externalMatch, tokenRunId, tpfsWithPrincipal));
    Assert.assertTrue(kerberosAllowlist.checkBody(
        externalMatch, tokenRunId, externalWithPrincipal));
  }

  private static byte[] datasetPutJson(String typeName, Map<String, String> properties) {
    return datasetPutJson(typeName, properties, null);
  }

  private static byte[] datasetPutJson(String typeName, Map<String, String> properties,
      @Nullable String ownerPrincipal) {
    return GSON.toJson(new DatasetInstanceConfiguration(typeName, properties, null, ownerPrincipal))
        .getBytes(StandardCharsets.UTF_8);
  }

  private static Map<String, String> mapOf(String... kv) {
    Map<String, String> map = new LinkedHashMap<>();
    for (int i = 0; i < kv.length; i += 2) {
      map.put(kv[i], kv[i + 1]);
    }
    return map;
  }

  private static final class ParityCase {
    private final String service;
    private final String method;
    private final String servicePath;
    private final String expectedTemplate;
    private final Map<String, String> expectedCaptures;

    private ParityCase(String service, String method, String servicePath,
        String expectedTemplate, Map<String, String> expectedCaptures) {
      this.service = service;
      this.method = method;
      this.servicePath = servicePath;
      this.expectedTemplate = expectedTemplate;
      this.expectedCaptures = expectedCaptures;
    }
  }

  private static final class ParityResponse {
    private String uri;
    private String template;
    private Map<String, String> captures;
  }

  /**
   * Public handler registering the same path templates as {@code runtime-callback-allowlist.json}
   * to verify exact routing and capture parity with {@link NettyHttpService}.
   */
  public static final class ParityHandler extends AbstractHttpHandler {

    private static void send(HttpRequest req, HttpResponder responder, String template,
        String... kv) {
      ParityResponse resp = new ParityResponse();
      resp.uri = req.uri();
      resp.template = template;
      resp.captures = mapOf(kv);
      responder.sendJson(HttpResponseStatus.OK, GSON.toJson(resp));
    }

    @GET
    @Path("/v3/namespaces/{namespace}/securekeys/{name}")
    public void getSecret(HttpRequest req, HttpResponder responder,
        @PathParam("namespace") String namespace, @PathParam("name") String name) {
      send(req, responder, "/v3/namespaces/{namespace}/securekeys/{name}",
          "namespace", namespace, "name", name);
    }

    @GET
    @Path("/v3/namespaces/{namespace}/securekeys/{name}/metadata")
    public void getSecretMetadata(HttpRequest req, HttpResponder responder,
        @PathParam("namespace") String namespace, @PathParam("name") String name) {
      send(req, responder, "/v3/namespaces/{namespace}/securekeys/{name}/metadata",
          "namespace", namespace, "name", name);
    }

    @GET
    @Path("/v3Internal/namespaces/{namespace}/artifacts/{artifact}/versions/{version}/download")
    public void downloadArtifact(HttpRequest req, HttpResponder responder,
        @PathParam("namespace") String namespace, @PathParam("artifact") String artifact,
        @PathParam("version") String version) {
      send(req, responder,
          "/v3Internal/namespaces/{namespace}/artifacts/{artifact}/versions/{version}/download",
          "namespace", namespace, "artifact", artifact, "version", version);
    }

    @GET
    @Path("/v3/namespaces/{namespace}/artifacts/{artifact}/versions/{version}"
        + "/extensions/{type}/plugins/{plugin}")
    public void getPlugin(HttpRequest req, HttpResponder responder,
        @PathParam("namespace") String namespace, @PathParam("artifact") String artifact,
        @PathParam("version") String version, @PathParam("type") String type,
        @PathParam("plugin") String plugin) {
      send(req, responder,
          "/v3/namespaces/{namespace}/artifacts/{artifact}/versions/{version}"
              + "/extensions/{type}/plugins/{plugin}",
          "namespace", namespace, "artifact", artifact, "version", version,
          "type", type, "plugin", plugin);
    }

    @GET
    @PUT
    @DELETE
    @Path("/v3Internal/namespaces/{namespace}/apps/{app}/states/{key}")
    public void appState(HttpRequest req, HttpResponder responder,
        @PathParam("namespace") String namespace, @PathParam("app") String app,
        @PathParam("key") String key) {
      send(req, responder, "/v3Internal/namespaces/{namespace}/apps/{app}/states/{key}",
          "namespace", namespace, "app", app, "key", key);
    }

    @GET
    @Path("/v3/namespaces/{namespace}")
    public void getNamespace(HttpRequest req, HttpResponder responder,
        @PathParam("namespace") String namespace) {
      send(req, responder, "/v3/namespaces/{namespace}", "namespace", namespace);
    }

    @GET
    @Path("/v3/namespaces/system/apps/pipeline/services/studio/methods/v1"
        + "/contexts/{namespace}/connections/{connection}")
    public void getConnection(HttpRequest req, HttpResponder responder,
        @PathParam("namespace") String namespace, @PathParam("connection") String connection) {
      send(req, responder,
          "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1"
              + "/contexts/{namespace}/connections/{connection}",
          "namespace", namespace, "connection", connection);
    }

    @GET
    @Path("/v3/namespaces/system/apps/pipeline/services/studio/methods/v1"
        + "/oauth/provider/{provider}/credential/{credential}")
    public void getOauth(HttpRequest req, HttpResponder responder,
        @PathParam("provider") String provider, @PathParam("credential") String credential) {
      send(req, responder,
          "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1"
              + "/oauth/provider/{provider}/credential/{credential}",
          "provider", provider, "credential", credential);
    }

    @GET
    @Path(DATAPREP_CONFIG_PATH)
    public void getDataprepConfig(HttpRequest req, HttpResponder responder) {
      send(req, responder, DATAPREP_CONFIG_PATH);
    }

    @GET
    @PUT
    @DELETE
    @Path("/v3/namespaces/{namespace}/data/datasets/{name}")
    public void dataset(HttpRequest req, HttpResponder responder,
        @PathParam("namespace") String namespace, @PathParam("name") String name) {
      send(req, responder, "/v3/namespaces/{namespace}/data/datasets/{name}",
          "namespace", namespace, "name", name);
    }
  }
}
