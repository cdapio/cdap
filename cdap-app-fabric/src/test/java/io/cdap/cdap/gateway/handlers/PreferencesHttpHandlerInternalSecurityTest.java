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

package io.cdap.cdap.gateway.handlers;

import static org.mockito.Matchers.any;
import static org.mockito.Matchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.namespace.NamespaceQueryAdmin;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.InternalCallAuthorizer;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.config.PreferencesService;
import io.cdap.cdap.internal.app.services.ApplicationLifecycleService;
import io.cdap.cdap.proto.PreferencesDetail;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.InstanceId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramId;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.http.HttpResponder;
import io.netty.handler.codec.http.DefaultHttpRequest;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Security unit tests for {@link PreferencesHttpHandlerInternal} covering {@code SYSTEM},
 * {@code EXTERNAL_USER} RBAC, {@code TASK_DELEGATION} bound-namespace and {@code system}-denial,
 * {@code RUNTIME} bound-run/workflow scoping, and instance-level reads.
 */
public class PreferencesHttpHandlerInternalSecurityTest {

  private PreferencesService preferencesService;
  private ApplicationLifecycleService appLifecycleService;
  private NamespaceQueryAdmin namespaceQueryAdmin;
  private AccessEnforcer accessEnforcer;
  private AtomicReference<VerifiedCaller> activeCaller;
  private AtomicReference<Principal> activePrincipal;
  private PreferencesHttpHandlerInternal handler;

  @Before
  public void setUp() throws Exception {
    PreferencesDetail detail = new PreferencesDetail(Collections.singletonMap("k", "v"), 1L, true);
    preferencesService = mock(PreferencesService.class);
    when(preferencesService.getPreferences()).thenReturn(detail);
    when(preferencesService.getPreferences(any(NamespaceId.class))).thenReturn(detail);
    when(preferencesService.getResolvedPreferences(any(NamespaceId.class))).thenReturn(detail);
    when(preferencesService.getPreferences(any(ApplicationId.class))).thenReturn(detail);
    when(preferencesService.getResolvedPreferences(any(ApplicationId.class))).thenReturn(detail);
    when(preferencesService.getPreferences(any(ProgramId.class))).thenReturn(detail);
    when(preferencesService.getResolvedPreferences(any(ProgramId.class))).thenReturn(detail);

    appLifecycleService = mock(ApplicationLifecycleService.class);
    namespaceQueryAdmin = mock(NamespaceQueryAdmin.class);
    when(namespaceQueryAdmin.exists(any())).thenReturn(true);
    accessEnforcer = mock(AccessEnforcer.class);
    activeCaller = new AtomicReference<>();
    activePrincipal = new AtomicReference<>();

    InternalCallAuthorizer authorizer = allowedTiers -> {
      VerifiedCaller c = activeCaller.get();
      if (c == null || !allowedTiers.contains(c.getTrustTier())) {
        throw new UnauthorizedException("Forbidden");
      }
      return c;
    };
    AuthenticationContext authCtx = activePrincipal::get;
    handler = new PreferencesHttpHandlerInternal(preferencesService, appLifecycleService,
        namespaceQueryAdmin, authorizer, accessEnforcer, authCtx);
  }

  @Test
  public void testAllCallerTiersScopingAndAccessEnforcement() throws Exception {
    DefaultHttpRequest req = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/");

    // 1. SYSTEM caller allowed on instance and any namespace/app/program
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.SYSTEM, "cdap-master").build());
    HttpResponder sysInstResp = mock(HttpResponder.class);
    handler.getInstancePreferences(req, sysInstResp);
    verify(sysInstResp).sendJson(eq(HttpResponseStatus.OK), any(String.class));
    HttpResponder sysNsResp = mock(HttpResponder.class);
    handler.getNamespacePreferences(req, sysNsResp, "system", false);
    verify(sysNsResp).sendJson(eq(HttpResponseStatus.OK), any(String.class));

    // 2. TASK_DELEGATION bound to ns1 -> ns1 allowed (invoking AccessEnforcer), ns2 and system denied
    Principal tdPrincipal = new Principal("task-delegation", Principal.PrincipalType.USER);
    activePrincipal.set(tdPrincipal);
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.TASK_DELEGATION, "task-delegation")
        .setBoundNamespace("ns1").setTaskId("t1").setReadOnlyDelegation(true).build());
    HttpResponder okResp = mock(HttpResponder.class);
    handler.getNamespacePreferences(req, okResp, "ns1", true);
    verify(okResp).sendJson(eq(HttpResponseStatus.OK), any(String.class));
    verify(accessEnforcer).enforce(new NamespaceId("ns1"), tdPrincipal, StandardPermission.GET);

    assertUnauthorized(() -> handler.getNamespacePreferences(
        req, mock(HttpResponder.class), "ns2", true));
    assertUnauthorized(() -> handler.getNamespacePreferences(
        req, mock(HttpResponder.class), "system", true));

    // Instance preferences must reject TASK_DELEGATION (consistent with DefaultAccessEnforcer)
    assertUnauthorized(() -> handler.getInstancePreferences(req, mock(HttpResponder.class)));

    // 3. RUNTIME bound to workflow in ns1.app1 -> own namespace/inner Spark allowed;
    //    instance preferences, cross-namespace, and cross-app rejected
    Principal rtPrincipal = new Principal("runtime", Principal.PrincipalType.USER);
    activePrincipal.set(rtPrincipal);
    ProgramRunId wfRun = new NamespaceId("ns1").app("app1").workflow("wf1").run("r1");
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.RUNTIME, "runtime")
        .setBoundRunId(wfRun).build());
    assertUnauthorized(() -> handler.getInstancePreferences(req, mock(HttpResponder.class)));

    HttpResponder innerResp = mock(HttpResponder.class);
    handler.getProgramPreferences(req, innerResp, "ns1", "app1",
        ProgramType.SPARK.getCategoryName(), "innerSpark", true);
    verify(innerResp).sendJson(eq(HttpResponseStatus.OK), any(String.class));

    assertUnauthorized(() -> handler.getNamespacePreferences(
        req, mock(HttpResponder.class), "ns2", true));
    assertUnauthorized(() -> handler.getProgramPreferences(
        req, mock(HttpResponder.class), "ns1", "otherApp",
        ProgramType.SPARK.getCategoryName(), "otherSpark", true));

    // Standalone Spark RUNTIME caller cannot read another program in the same app
    ProgramRunId sparkRun = new NamespaceId("ns1").app("app1").spark("sparkA").run("r2");
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.RUNTIME, "runtime")
        .setBoundRunId(sparkRun).build());
    assertUnauthorized(() -> handler.getProgramPreferences(
        req, mock(HttpResponder.class), "ns1", "app1",
        ProgramType.SPARK.getCategoryName(), "sparkB", true));

    // 4. EXTERNAL_USER delegates to AccessEnforcer RBAC (instance & namespace, allowed & denied)
    Principal alice = new Principal("alice", Principal.PrincipalType.USER);
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice").build());
    activePrincipal.set(alice);
    HttpResponder extInstResp = mock(HttpResponder.class);
    handler.getInstancePreferences(req, extInstResp);
    verify(extInstResp).sendJson(eq(HttpResponseStatus.OK), any(String.class));
    verify(accessEnforcer).enforce(InstanceId.SELF, alice, StandardPermission.GET);

    HttpResponder extOkResp = mock(HttpResponder.class);
    handler.getNamespacePreferences(req, extOkResp, "ns1", true);
    verify(extOkResp).sendJson(eq(HttpResponseStatus.OK), any(String.class));
    verify(accessEnforcer).enforce(new NamespaceId("ns1"), alice, StandardPermission.GET);

    doThrow(new UnauthorizedException("denied"))
        .when(accessEnforcer).enforce(new NamespaceId("ns2"), alice, StandardPermission.GET);
    assertUnauthorized(() -> handler.getNamespacePreferences(
        req, mock(HttpResponder.class), "ns2", true));

    // 5. Invalid namespace syntax translates to BadRequestException (400), not 500
    try {
      handler.getNamespacePreferences(req, mock(HttpResponder.class), "invalid ns!", false);
      Assert.fail("Expected BadRequestException");
    } catch (BadRequestException expected) {
      // expected
    }
  }

  private interface ThrowingAction {
    void run() throws Exception;
  }

  private static void assertUnauthorized(ThrowingAction action) throws Exception {
    try {
      action.run();
      Assert.fail("Expected UnauthorizedException");
    } catch (UnauthorizedException expected) {
      Assert.assertFalse("Expected descriptive message, got: " + expected.getMessage(),
          "Forbidden".equals(expected.getMessage()));
    }
  }
}
