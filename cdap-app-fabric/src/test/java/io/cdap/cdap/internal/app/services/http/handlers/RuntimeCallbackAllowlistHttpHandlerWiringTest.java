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

package io.cdap.cdap.internal.app.services.http.handlers;

import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.internal.app.services.http.AppFabricTestBase;
import io.cdap.common.http.HttpResponse;
import java.net.HttpURLConnection;
import org.junit.Assert;
import org.junit.Test;

/**
 * Smoke test verifying that the public and internal runtime callback allowlist HTTP handlers are
 * wired into App-Fabric.
 */
public class RuntimeCallbackAllowlistHttpHandlerWiringTest extends AppFabricTestBase {

  @Test
  public void testAllowlistEndpointsWired() throws Exception {
    String publicPath = Constants.Gateway.API_VERSION_3 + "/runtime/allowlist/extra";
    String internalPath = Constants.Gateway.INTERNAL_API_VERSION_3 + "/runtime/allowlist/extra";

    HttpResponse putResponse = doPut(publicPath, "[]");
    Assert.assertEquals(HttpURLConnection.HTTP_OK, putResponse.getResponseCode());

    HttpResponse getPublicResponse = doGet(publicPath);
    Assert.assertEquals(HttpURLConnection.HTTP_OK, getPublicResponse.getResponseCode());
    Assert.assertEquals("[]", getPublicResponse.getResponseBodyAsString());

    HttpResponse getInternalResponse = doGet(internalPath);
    Assert.assertEquals(HttpURLConnection.HTTP_OK, getInternalResponse.getResponseCode());
    Assert.assertEquals("[]", getInternalResponse.getResponseBodyAsString());
  }
}
