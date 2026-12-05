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

import io.cdap.cdap.common.namespace.NamespaceQueryAdmin;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.InternalCallAuthorizer;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.config.PreferencesService;
import io.cdap.cdap.internal.app.services.ApplicationLifecycleService;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.proto.id.ApplicationId;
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
 * {@code EXTERNAL_USER} RBAC, {@code TASK_DELEGATION} bound-namespace, and {@code RUNTIME}
 * bound-run/workflow scoping.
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
    preferencesService = mock(PreferencesService.class);
    when(preferencesService.getResolvedProperties(any(NamespaceId.class)))
        .thenReturn(Collections.singletonMap("k", "v"));
    when(preferencesService.getResolvedProperties(any(ApplicationId.class)))
        .thenReturn(Collections.singletonMap("k", "v"));
    when(preferencesService.getResolvedProperties(any(ProgramId.class)))
        .thenReturn(Collections.singletonMap("k", "v"));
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
  public void testTaskDelegationAndRuntimeCrossNamespaceRejected() throws Exception {
    DefaultHttpRequest req = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/");

    // TASK_DELEGATION bound to ns1 -> ns1 allowed, ns2 rejected
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.TASK_DELEGATION, "task-delegation")
        .setBoundNamespace("ns1").setTaskId("t1").setReadOnlyDelegation(true).build());
    HttpResponder okResp = mock(HttpResponder.class);
    handler.getNamespacePreferences(req, okResp, "ns1", true);
    verify(okResp).sendJson(eq(HttpResponseStatus.OK), any(String.class));

    try {
      handler.getNamespacePreferences(req, mock(HttpResponder.class), "ns2", true);
      Assert.fail("Cross-namespace TASK_DELEGATION preferences read must be rejected");
    } catch (UnauthorizedException expected) {
      // expected
    }

    // RUNTIME bound to workflow in ns1.app1 -> inner Spark program in same app allowed, other app denied
    ProgramRunId wfRun = new NamespaceId("ns1").app("app1").workflow("wf1").run("r1");
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.RUNTIME, "runtime")
        .setBoundRunId(wfRun).build());
    HttpResponder innerResp = mock(HttpResponder.class);
    handler.getProgramPreferences(req, innerResp, "ns1", "app1",
        ProgramType.SPARK.getCategoryName(), "innerSpark", true);
    verify(innerResp).sendJson(eq(HttpResponseStatus.OK), any(String.class));

    try {
      handler.getProgramPreferences(req, mock(HttpResponder.class), "ns1", "otherApp",
          ProgramType.SPARK.getCategoryName(), "otherSpark", true);
      Assert.fail("Cross-app RUNTIME preferences read must be rejected");
    } catch (UnauthorizedException expected) {
      // expected
    }

    // EXTERNAL_USER delegates to AccessEnforcer RBAC
    Principal alice = new Principal("alice", Principal.PrincipalType.USER);
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice").build());
    activePrincipal.set(alice);
    doThrow(new UnauthorizedException("denied"))
        .when(accessEnforcer).enforce(new NamespaceId("ns2"), alice, StandardPermission.GET);
    try {
      handler.getNamespacePreferences(req, mock(HttpResponder.class), "ns2", true);
      Assert.fail("Unauthorized EXTERNAL_USER must be rejected");
    } catch (UnauthorizedException expected) {
      // expected
    }
  }
}
