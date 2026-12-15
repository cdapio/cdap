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

package io.cdap.cdap.internal.app.services;

import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.EndpointAuthRule;
import io.cdap.cdap.common.security.auth.HandlerKey;
import io.cdap.cdap.common.security.auth.ServiceEndpointAuthPolicy;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.proto.id.NamespaceId;
import org.junit.Assert;
import org.junit.Test;

/**
 * Security unit tests for {@link SystemServiceEndpointAuthPolicyFragment} covering raw-path
 * segment anchoring against {@code %2F} smuggling, strict {@code (appName, serviceName)} scoping,
 * read-only connection access, exclusion of {@code TASK_DELEGATION} from Studio connection and
 * system OAuth reads, and {@code allowSystemNamespace} behavior.
 */
public class SystemServiceEndpointAuthPolicyFragmentTest {

  private static final VerifiedCaller RUNTIME_CALLER =
      new VerifiedCaller.Builder(CallerTrustTier.RUNTIME, "runtime")
          .setBoundRunId(new NamespaceId("ns1").app("a").spark("s").run("r1")).build();
  private static final VerifiedCaller TW_EXTERNAL =
      new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
          .setBoundNamespace("ns1").setDelegatedViaWorker(WorkerScope.TASK_WORKER).build();
  private static final VerifiedCaller TW_DELEGATION =
      new VerifiedCaller.Builder(CallerTrustTier.TASK_DELEGATION, "task-delegation")
          .setBoundNamespace("ns1").setTaskId("t1").setReadOnlyDelegation(true)
          .setDelegatedViaWorker(WorkerScope.TASK_WORKER).build();

  private static HandlerKey key(String method) {
    return new HandlerKey("GeneratedSystemServiceHandler", "invoke", method);
  }

  @Test
  public void testStudioConnectionsAllowOnlyGetAndRejectPostOrEncodedSlashSmuggling() {
    ServiceEndpointAuthPolicy studioPolicy =
        new SystemServiceEndpointAuthPolicyFragment("pipeline", "studio").toPolicy();

    String connPath =
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/ns1/connections/c1";
    EndpointAuthRule getRule = studioPolicy.resolve(key("GET"), connPath);
    Assert.assertTrue(getRule.isAllowSystemNamespace());
    Assert.assertTrue(getRule.isAllowed(RUNTIME_CALLER));
    Assert.assertTrue(getRule.isAllowed(TW_EXTERNAL));
    Assert.assertFalse("Connection read must deny TASK_DELEGATION",
        getRule.isAllowed(TW_DELEGATION));

    // Connection collection listing (2-segment contexts/<ns>/connections) must deny RUNTIME and
    // TASK_DELEGATION while permitting SYSTEM, EXTERNAL_USER, and worker-wrapped EXTERNAL_USER.
    String listPath =
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/ns1/connections";
    EndpointAuthRule listRule = studioPolicy.resolve(key("GET"), listPath);
    Assert.assertTrue(listRule.isAllowSystemNamespace());
    Assert.assertFalse("Connection listing must deny RUNTIME", listRule.isAllowed(RUNTIME_CALLER));
    Assert.assertTrue(listRule.isAllowed(TW_EXTERNAL));
    Assert.assertFalse("Connection listing must deny TASK_DELEGATION",
        listRule.isAllowed(TW_DELEGATION));

    // POST on connections (including /test, /browse, /sample, /specification) must stay SYSTEM/EXTERNAL_USER only
    for (String postPath : new String[] {
        connPath,
        connPath + "/browse",
        connPath + "/sample",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/ns1/connections/test"
    }) {
      EndpointAuthRule postRule = studioPolicy.resolve(key("POST"), postPath);
      Assert.assertFalse("POST must deny RUNTIME: " + postPath, postRule.isAllowed(RUNTIME_CALLER));
      Assert.assertFalse("POST must deny w1:TW: " + postPath, postRule.isAllowed(TW_EXTERNAL));
      Assert.assertFalse("POST must deny TASK_DELEGATION: " + postPath,
          postRule.isAllowed(TW_DELEGATION));
    }

    // Extra subpaths under connections (e.g. GET .../connections/c1/browse) must be denied
    EndpointAuthRule subpathRule = studioPolicy.resolve(key("GET"), connPath + "/browse");
    Assert.assertFalse(subpathRule.isAllowed(RUNTIME_CALLER));
    Assert.assertFalse(subpathRule.isAllowed(TW_EXTERNAL));

    // %2F smuggling in raw path must not split segments
    String smuggledConn =
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/ns1%2Fconnections/c1";
    EndpointAuthRule smuggledRule = studioPolicy.resolve(key("GET"), smuggledConn);
    Assert.assertFalse(smuggledRule.isAllowed(RUNTIME_CALLER));
    Assert.assertFalse(smuggledRule.isAllowed(TW_EXTERNAL));

    // Other system apps must not receive studio connection permissions
    ServiceEndpointAuthPolicy otherAppPolicy =
        new SystemServiceEndpointAuthPolicyFragment("otherapp", "svc").toPolicy();
    EndpointAuthRule otherConnRule = otherAppPolicy.resolve(key("GET"),
        "/v3/namespaces/system/apps/otherapp/services/svc/methods/v1/contexts/ns1/connections/c1");
    Assert.assertFalse(otherConnRule.isAllowed(RUNTIME_CALLER));
    Assert.assertFalse(otherConnRule.isAllowed(TW_EXTERNAL));
  }

  @Test
  public void testStudioOAuthDeniesTaskDelegationAndEncodedSlashSmuggling() {
    ServiceEndpointAuthPolicy studioPolicy =
        new SystemServiceEndpointAuthPolicyFragment("pipeline", "studio").toPolicy();

    String oauthPath =
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/github/credential/cred1";
    EndpointAuthRule oauthRule = studioPolicy.resolve(key("GET"), oauthPath);
    Assert.assertTrue(oauthRule.isAllowSystemNamespace());
    Assert.assertTrue(oauthRule.isAllowed(RUNTIME_CALLER));
    Assert.assertTrue(oauthRule.isAllowed(TW_EXTERNAL));
    Assert.assertFalse("OAuth credential read must deny TASK_DELEGATION",
        oauthRule.isAllowed(TW_DELEGATION));

    // %2F smuggling attempting to hit /authurl must not match
    String smuggledOAuth =
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/github%2Fcredential/authurl";
    EndpointAuthRule smuggledRule = studioPolicy.resolve(key("GET"), smuggledOAuth);
    Assert.assertFalse(smuggledRule.isAllowed(RUNTIME_CALLER));
    Assert.assertFalse(smuggledRule.isAllowed(TW_EXTERNAL));
  }

  @Test
  public void testDeltaAssessorAnchoredOffsetAndStatePaths() {
    ServiceEndpointAuthPolicy deltaPolicy =
        new SystemServiceEndpointAuthPolicyFragment("delta", "assessor").toPolicy();

    String offsetPath = "/v3/namespaces/system/apps/delta/services/assessor/methods/v1/contexts"
        + "/ns1/apps/a/generations/1/instances/0/offset";
    String statePath = "/v3/namespaces/system/apps/delta/services/assessor/methods/v1/contexts"
        + "/ns1/apps/a/generations/1/instances/0/states/k1";
    for (String method : new String[]{"GET", "PUT"}) {
      EndpointAuthRule offsetRule = deltaPolicy.resolve(key(method), offsetPath);
      EndpointAuthRule stateRule = deltaPolicy.resolve(key(method), statePath);
      Assert.assertTrue(offsetRule.isAllowed(RUNTIME_CALLER));
      Assert.assertTrue(stateRule.isAllowed(RUNTIME_CALLER));
      Assert.assertTrue("Delta assessor offset callback must require bound application",
          offsetRule.isRequireBoundApplication());
      Assert.assertTrue("Delta assessor state callback must require bound application",
          stateRule.isRequireBoundApplication());
      Assert.assertFalse(offsetRule.isAllowed(TW_EXTERNAL));
    }

    // Unanchored /states/ or arbitrary /offset paths must be rejected for RUNTIME
    Assert.assertFalse(deltaPolicy.resolve(key("GET"),
        "/v3/namespaces/system/apps/delta/services/assessor/methods/v1/contexts/ns1/states/k1")
        .isAllowed(RUNTIME_CALLER));
    Assert.assertFalse(deltaPolicy.resolve(key("PUT"),
        "/v3/namespaces/system/apps/delta/services/assessor/methods/v1/contexts/ns1/offset")
        .isAllowed(RUNTIME_CALLER));
  }

  @Test
  public void testDataprepConfigRule() {
    ServiceEndpointAuthPolicy dataprepPolicy =
        new SystemServiceEndpointAuthPolicyFragment("dataprep", "service").toPolicy();
    String configPath = "/v3/namespaces/system/apps/dataprep/services/service/methods/config";
    EndpointAuthRule rule = dataprepPolicy.resolve(key("GET"), configPath);
    Assert.assertTrue(rule.isAllowSystemNamespace());
    Assert.assertTrue(rule.isAllowed(RUNTIME_CALLER));
    Assert.assertTrue(rule.isAllowed(TW_EXTERNAL));
    Assert.assertTrue(rule.isAllowed(TW_DELEGATION));
    Assert.assertFalse(dataprepPolicy.resolve(key("POST"), configPath).isAllowed(RUNTIME_CALLER));
  }
}
