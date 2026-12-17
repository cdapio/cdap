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

package io.cdap.cdap.common.auditlogging;

import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.http.HttpHeaderNames;
import io.cdap.cdap.features.Feature;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.authorization.AuditLogRequest;
import io.cdap.http.internal.HandlerInfo;
import io.netty.handler.codec.http.DefaultHttpRequest;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import java.util.concurrent.TimeUnit;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Unit tests for {@link AuditLogSetterHook}.
 */
public class AuditLogSetterHookTest {

  private static final HandlerInfo HANDLER_INFO =
      new HandlerInfo("io.cdap.cdap.TestHandler", "listApps");

  @Before
  public void setUp() {
    SecurityRequestContext.reset();
  }

  @After
  public void tearDown() {
    SecurityRequestContext.reset();
  }

  private static CConfiguration auditEnabledConf() {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean("feature." + Feature.DATAPLANE_AUDIT_LOGGING.getFeatureFlagString(), true);
    return cConf;
  }

  @Test
  public void testMalformedTimestampHeaderStillSetsAuditLogBuilder() {
    AuditLogSetterHook hook = new AuditLogSetterHook(auditEnabledConf(), "appfabric");
    HttpRequest request = new DefaultHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/namespaces/default/apps");
    request.headers().set(HttpHeaderNames.CDAP_REQ_TIMESTAMP_HDR, "not-a-number");

    hook.postCall(request, HttpResponseStatus.OK, HANDLER_INFO);

    AuditLogRequest.Builder builder = SecurityRequestContext.getAuditLogRequestBuilder();
    Assert.assertNotNull("Malformed timestamp header must not suppress audit log builder", builder);
    AuditLogRequest auditLog = builder.build();
    Assert.assertEquals(200, auditLog.getOperationResponseCode());
    Assert.assertEquals("/v3/namespaces/default/apps", auditLog.getUri());
    Assert.assertEquals("TestHandler", auditLog.getHandler());
    Assert.assertEquals("listApps", auditLog.getMethod());
    Assert.assertEquals("GET", auditLog.getMethodType());
    Assert.assertEquals(auditLog.getEndTimeNanos(), auditLog.getStartTimeNanos());
  }

  @Test
  public void testMissingTimestampHeaderSetsEqualStartAndEndTime() {
    AuditLogSetterHook hook = new AuditLogSetterHook(auditEnabledConf(), "appfabric");
    HttpRequest request = new DefaultHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/namespaces/default/apps");

    hook.postCall(request, HttpResponseStatus.OK, HANDLER_INFO);

    AuditLogRequest.Builder builder = SecurityRequestContext.getAuditLogRequestBuilder();
    Assert.assertNotNull(builder);
    AuditLogRequest auditLog = builder.build();
    Assert.assertEquals(auditLog.getEndTimeNanos(), auditLog.getStartTimeNanos());
  }

  @Test
  public void testValidTimestampHeaderComputesStartTime() {
    AuditLogSetterHook hook = new AuditLogSetterHook(auditEnabledConf(), "appfabric");
    HttpRequest request = new DefaultHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/namespaces/default/apps");
    long startNanos = System.nanoTime() - TimeUnit.MILLISECONDS.toNanos(50);
    request.headers().set(HttpHeaderNames.CDAP_REQ_TIMESTAMP_HDR, startNanos);

    hook.postCall(request, HttpResponseStatus.OK, HANDLER_INFO);

    AuditLogRequest.Builder builder = SecurityRequestContext.getAuditLogRequestBuilder();
    Assert.assertNotNull(builder);
    AuditLogRequest auditLog = builder.build();
    Assert.assertTrue(auditLog.getStartTimeNanos() < auditLog.getEndTimeNanos());
  }

  @Test
  public void testDisabledFeatureFlagSkipsAuditLogBuilder() {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean("feature." + Feature.DATAPLANE_AUDIT_LOGGING.getFeatureFlagString(), false);
    AuditLogSetterHook hook = new AuditLogSetterHook(cConf, "appfabric");
    HttpRequest request = new DefaultHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/namespaces/default/apps");
    request.headers().set(HttpHeaderNames.CDAP_REQ_TIMESTAMP_HDR, "not-a-number");

    hook.postCall(request, HttpResponseStatus.OK, HANDLER_INFO);

    Assert.assertNull(SecurityRequestContext.getAuditLogRequestBuilder());
  }
}
