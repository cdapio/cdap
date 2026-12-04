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

import static org.mockito.Matchers.any;
import static org.mockito.Matchers.anyMap;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import io.cdap.cdap.api.app.ApplicationSpecification;
import io.cdap.cdap.api.app.ProgramType;
import io.cdap.cdap.api.workflow.WorkflowSpecification;
import io.cdap.cdap.app.runtime.ProgramStateWriter;
import io.cdap.cdap.app.store.Store;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.config.PreferencesService;
import io.cdap.cdap.internal.app.runtime.SystemArguments;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactRepository;
import io.cdap.cdap.internal.app.runtime.plugin.ConnectionPropertiesFetcher;
import io.cdap.cdap.internal.app.store.ApplicationMeta;
import io.cdap.cdap.internal.capability.CapabilityReader;
import io.cdap.cdap.internal.profile.ProfileService;
import io.cdap.cdap.internal.provision.ProvisionerNotifier;
import io.cdap.cdap.internal.provision.ProvisioningService;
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
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Unit tests for runtime impersonation authorization in {@link ProgramLifecycleService}.
 */
public class ProgramLifecycleServiceImpersonationTest {

  private static final Principal CALLER = new Principal("low-priv-user", Principal.PrincipalType.USER);
  private static final String VICTIM_PRINCIPAL = "victim-sa@proj.iam.gserviceaccount.com";
  private static final KerberosPrincipalId VICTIM_ID = new KerberosPrincipalId(VICTIM_PRINCIPAL);

  private Store store;
  private PropertiesResolver propertiesResolver;
  private PreferencesService preferencesService;
  private ProvisionerNotifier provisionerNotifier;
  private ProgramLifecycleService service;
  private ProgramId workflowId;

  @Before
  public void setUp() throws Exception {
    store = mock(Store.class);
    propertiesResolver = mock(PropertiesResolver.class);
    preferencesService = mock(PreferencesService.class);
    provisionerNotifier = mock(ProvisionerNotifier.class);
    AccessEnforcer accessEnforcer = mock(AccessEnforcer.class);
    ContextAccessEnforcer contextAccessEnforcer = mock(ContextAccessEnforcer.class);
    AuthenticationContext authContext = mock(AuthenticationContext.class);

    when(authContext.getPrincipal()).thenReturn(CALLER);
    doThrow(new UnauthorizedException(CALLER, AccessPermission.IMPERSONATE, VICTIM_ID))
        .when(contextAccessEnforcer)
        .enforce(VICTIM_ID, AccessPermission.IMPERSONATE);

    ApplicationId appId = new ApplicationId(NamespaceId.DEFAULT.getNamespace(), "myApp", "v1");
    workflowId = appId.workflow("wf");
    WorkflowSpecification wfSpec = new WorkflowSpecification(
        "com.example.Wf", "wf", "desc", Collections.emptyMap(), Collections.emptyList(),
        Collections.emptyMap(), Collections.emptyMap());
    ApplicationSpecification appSpec = mock(ApplicationSpecification.class);
    when(appSpec.getName()).thenReturn("myApp");
    when(appSpec.getAppVersion()).thenReturn("v1");
    when(appSpec.getWorkflows()).thenReturn(ImmutableMap.of("wf", wfSpec));
    when(appSpec.getProgramsByType(ProgramType.WORKFLOW)).thenReturn(Collections.singleton("wf"));

    when(store.getLatest(appId.getAppReference()))
        .thenReturn(new ApplicationMeta("myApp", appSpec, null));
    when(store.getApplication(appId)).thenReturn(appSpec);
    when(store.getAllAppVersionsAppIds(appId.getAppReference()))
        .thenReturn(Collections.singletonList(appId));
    when(propertiesResolver.getSystemProperties(workflowId))
        .thenAnswer(inv -> new HashMap<>());
    when(propertiesResolver.getUserProperties(workflowId))
        .thenAnswer(inv -> new HashMap<>());

    service = new ProgramLifecycleService(
        CConfiguration.create(),
        store,
        mock(ProfileService.class),
        propertiesResolver,
        preferencesService,
        accessEnforcer,
        authContext,
        provisionerNotifier,
        mock(ProvisioningService.class),
        mock(ProgramStateWriter.class),
        mock(CapabilityReader.class),
        mock(ArtifactRepository.class),
        mock(FlowControlService.class),
        mock(ConnectionPropertiesFetcher.class),
        new RuntimeImpersonationAuthorizer(contextAccessEnforcer));
  }

  @Test
  public void testRunRejectsUnauthorizedUnscopedAndScopedPrincipals() throws Exception {
    Map<String, String> unscopedArgs =
        ImmutableMap.of(SystemArguments.RUNTIME_PRINCIPAL_NAME, VICTIM_PRINCIPAL);
    try {
      service.run(workflowId, unscopedArgs, false);
      Assert.fail("Expected UnauthorizedException for unscoped principal");
    } catch (UnauthorizedException expected) {
      // expected
    }
    Map<String, String> scopedArgs =
        ImmutableMap.of("spark.*." + SystemArguments.RUNTIME_PRINCIPAL_NAME, VICTIM_PRINCIPAL);
    try {
      service.run(workflowId, scopedArgs, false);
      Assert.fail("Expected UnauthorizedException for scoped principal");
    } catch (UnauthorizedException expected) {
      // expected
    }
    verify(provisionerNotifier, never()).provisioning(any(), any(), any(), any());
  }

  @Test
  public void testPrepareStartRejectsUnauthorizedPrincipal() throws Exception {
    Map<String, String> overrides =
        ImmutableMap.of(SystemArguments.RUNTIME_PRINCIPAL_NAME, VICTIM_PRINCIPAL);
    try {
      service.prepareStart(workflowId, overrides, false, true);
      Assert.fail("Expected UnauthorizedException for prepareStart");
    } catch (UnauthorizedException expected) {
      // expected
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testSaveRuntimeArgsRejectsUnauthorizedPrincipal() throws Exception {
    Map<String, String> runtimeArgs =
        ImmutableMap.of(SystemArguments.RUNTIME_PRINCIPAL_NAME, VICTIM_PRINCIPAL);
    try {
      service.saveRuntimeArgs(workflowId, runtimeArgs);
      Assert.fail("Expected UnauthorizedException");
    } catch (UnauthorizedException expected) {
      // expected
    }
    verify(preferencesService, never()).setProperties(any(ProgramId.class), anyMap());
  }

  @Test
  public void testSaveRuntimeArgsAllowsAuthorizedPrincipal() throws Exception {
    Map<String, String> allowedArgs =
        ImmutableMap.of(SystemArguments.RUNTIME_PRINCIPAL_NAME, "allowed-sa@proj.iam.gserviceaccount.com");
    service.saveRuntimeArgs(workflowId, allowedArgs);
    verify(preferencesService).setProperties(workflowId, allowedArgs);
  }
}
