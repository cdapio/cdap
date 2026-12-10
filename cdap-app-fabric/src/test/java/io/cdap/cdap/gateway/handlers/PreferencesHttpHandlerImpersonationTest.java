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
import static org.mockito.Matchers.anyMap;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import com.google.gson.Gson;
import io.cdap.cdap.api.app.ApplicationSpecification;
import io.cdap.cdap.api.app.ProgramType;
import io.cdap.cdap.api.workflow.WorkflowSpecification;
import io.cdap.cdap.app.store.Store;
import io.cdap.cdap.config.PreferencesService;
import io.cdap.cdap.internal.app.runtime.SystemArguments;
import io.cdap.cdap.internal.app.store.ApplicationMeta;
import io.cdap.cdap.proto.NamespaceMeta;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.KerberosPrincipalId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramId;
import io.cdap.cdap.proto.security.AccessPermission;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.security.impersonation.RuntimeImpersonationAuthorizer;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.ContextAccessEnforcer;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.cdap.store.NamespaceStore;
import io.cdap.http.HttpResponder;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Map;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Unit tests for runtime impersonation authorization in {@link PreferencesHttpHandler}.
 */
public class PreferencesHttpHandlerImpersonationTest {

  private static final Gson GSON = new Gson();
  private static final Principal CALLER = new Principal("low-priv-user", Principal.PrincipalType.USER);
  private static final String VICTIM_PRINCIPAL = "victim-sa@proj.iam.gserviceaccount.com";
  private static final KerberosPrincipalId VICTIM_ID = new KerberosPrincipalId(VICTIM_PRINCIPAL);

  private AccessEnforcer accessEnforcer;
  private ContextAccessEnforcer contextAccessEnforcer;
  private PreferencesService preferencesService;
  private HttpResponder responder;
  private PreferencesHttpHandler handler;

  @Before
  public void setUp() {
    accessEnforcer = mock(AccessEnforcer.class);
    contextAccessEnforcer = mock(ContextAccessEnforcer.class);
    AuthenticationContext authContext = mock(AuthenticationContext.class);
    preferencesService = mock(PreferencesService.class);
    responder = mock(HttpResponder.class);

    when(authContext.getPrincipal()).thenReturn(CALLER);
    doThrow(new UnauthorizedException(CALLER, AccessPermission.IMPERSONATE, VICTIM_ID))
        .when(contextAccessEnforcer)
        .enforce(VICTIM_ID, AccessPermission.IMPERSONATE);

    NamespaceId nsId = NamespaceId.DEFAULT;
    ApplicationId appId = new ApplicationId(nsId.getNamespace(), "myApp", "v1");
    WorkflowSpecification wfSpec = new WorkflowSpecification(
        "com.example.Wf", "wf", "desc", Collections.emptyMap(), Collections.emptyList(),
        Collections.emptyMap(), Collections.emptyMap());
    ApplicationSpecification appSpec = mock(ApplicationSpecification.class);
    when(appSpec.getName()).thenReturn("myApp");
    when(appSpec.getAppVersion()).thenReturn("v1");
    when(appSpec.getWorkflows()).thenReturn(ImmutableMap.of("wf", wfSpec));
    when(appSpec.getProgramsByType(ProgramType.WORKFLOW)).thenReturn(Collections.singleton("wf"));

    NamespaceStore nsStore = mock(NamespaceStore.class);
    when(nsStore.get(nsId)).thenReturn(NamespaceMeta.DEFAULT);
    Store store = mock(Store.class);
    when(store.getLatest(nsId.appReference("myApp")))
        .thenReturn(new ApplicationMeta("myApp", appSpec, null));
    when(store.getApplication(appId)).thenReturn(appSpec);

    handler = new PreferencesHttpHandler(
        accessEnforcer, authContext, preferencesService,
        new RuntimeImpersonationAuthorizer(contextAccessEnforcer), store, nsStore);
  }

  private FullHttpRequest jsonRequest(Map<String, String> props) {
    byte[] bytes = GSON.toJson(props).getBytes(StandardCharsets.UTF_8);
    return new DefaultFullHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.PUT, "/v3/preferences", Unpooled.wrappedBuffer(bytes));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testSetInstancePrefsRejectsUnauthorizedPrincipal() throws Exception {
    FullHttpRequest request =
        jsonRequest(ImmutableMap.of(SystemArguments.RUNTIME_PRINCIPAL_NAME, VICTIM_PRINCIPAL));
    try {
      handler.setInstancePrefs(request, responder);
      Assert.fail("Expected UnauthorizedException");
    } catch (UnauthorizedException expected) {
      // expected
    }
    verify(preferencesService, never()).setProperties(anyMap());
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testSetNamespacePrefsRejectsUnauthorizedScopedPrincipal() throws Exception {
    FullHttpRequest request = jsonRequest(ImmutableMap.of(
        "spark.*." + SystemArguments.RUNTIME_PRINCIPAL_NAME, VICTIM_PRINCIPAL));
    String namespace = NamespaceId.DEFAULT.getNamespace();
    try {
      handler.setNamespacePrefs(request, responder, namespace);
      Assert.fail("Expected UnauthorizedException");
    } catch (UnauthorizedException expected) {
      // expected
    }
    verify(preferencesService, never()).setProperties(any(NamespaceId.class), anyMap());
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testPutAppPrefsRejectsUnauthorizedPrincipal() throws Exception {
    FullHttpRequest request =
        jsonRequest(ImmutableMap.of(SystemArguments.RUNTIME_PRINCIPAL_NAME, VICTIM_PRINCIPAL));
    String namespace = NamespaceId.DEFAULT.getNamespace();
    try {
      handler.putAppPrefs(request, responder, namespace, "myApp");
      Assert.fail("Expected UnauthorizedException");
    } catch (UnauthorizedException expected) {
      // expected
    }
    verify(preferencesService, never()).setProperties(any(ApplicationId.class), anyMap());
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testPutProgramPrefsRejectsUnauthorizedPrincipal() throws Exception {
    FullHttpRequest request =
        jsonRequest(ImmutableMap.of(SystemArguments.RUNTIME_PRINCIPAL_NAME, VICTIM_PRINCIPAL));
    String namespace = NamespaceId.DEFAULT.getNamespace();
    try {
      handler.putProgramPrefs(request, responder, namespace, "myApp", "workflows", "wf");
      Assert.fail("Expected UnauthorizedException");
    } catch (UnauthorizedException expected) {
      // expected
    }
    verify(preferencesService, never()).setProperties(any(ProgramId.class), anyMap());
  }

  @Test
  public void testAllowsAuthorizedPrincipalAcrossAllScopes() throws Exception {
    Map<String, String> allowedProps =
        ImmutableMap.of(SystemArguments.RUNTIME_PRINCIPAL_NAME, "allowed-sa@proj.iam.gserviceaccount.com");
    String namespace = NamespaceId.DEFAULT.getNamespace();

    handler.setInstancePrefs(jsonRequest(allowedProps), responder);
    verify(preferencesService).setProperties(allowedProps);

    handler.setNamespacePrefs(jsonRequest(allowedProps), responder, namespace);
    verify(preferencesService).setProperties(NamespaceId.DEFAULT, allowedProps);

    ApplicationId versionedAppId = new ApplicationId(namespace, "myApp", "v1");
    handler.putAppPrefs(jsonRequest(allowedProps), responder, namespace, "myApp");
    verify(preferencesService).setProperties(versionedAppId, allowedProps);

    handler.putProgramPrefs(jsonRequest(allowedProps), responder, namespace, "myApp", "workflows", "wf");
    verify(preferencesService).setProperties(versionedAppId.workflow("wf"), allowedProps);
    verify(responder, times(4)).sendStatus(HttpResponseStatus.OK);
  }
}
