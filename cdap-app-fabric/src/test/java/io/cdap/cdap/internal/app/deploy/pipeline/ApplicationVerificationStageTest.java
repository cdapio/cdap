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

package io.cdap.cdap.internal.app.deploy.pipeline;

import static org.mockito.Matchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import io.cdap.cdap.api.app.ApplicationSpecification;
import io.cdap.cdap.api.app.ProgramType;
import io.cdap.cdap.api.workflow.WorkflowSpecification;
import io.cdap.cdap.app.store.Store;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.data2.dataset2.DatasetFramework;
import io.cdap.cdap.internal.app.runtime.SystemArguments;
import io.cdap.cdap.internal.app.runtime.schedule.trigger.TimeTrigger;
import io.cdap.cdap.internal.schedule.ScheduleCreationSpec;
import io.cdap.cdap.pipeline.Context;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.KerberosPrincipalId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.security.AccessPermission;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.security.impersonation.OwnerAdmin;
import io.cdap.cdap.security.impersonation.RuntimeImpersonationAuthorizer;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authorization.ContextAccessEnforcer;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import java.util.Collections;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Unit tests for schedule impersonation checks in {@link ApplicationVerificationStage}.
 */
public class ApplicationVerificationStageTest {

  private static final Principal CALLER = new Principal("low-priv-user", Principal.PrincipalType.USER);
  private static final String VICTIM_PRINCIPAL = "victim-sa@proj.iam.gserviceaccount.com";
  private static final KerberosPrincipalId VICTIM_ID = new KerberosPrincipalId(VICTIM_PRINCIPAL);

  private Store store;
  private DatasetFramework dsFramework;
  private OwnerAdmin ownerAdmin;
  private AuthenticationContext authContext;
  private ContextAccessEnforcer contextAccessEnforcer;
  private ApplicationVerificationStage stage;
  private Context pipelineContext;

  @Before
  public void setUp() {
    store = mock(Store.class);
    dsFramework = mock(DatasetFramework.class);
    ownerAdmin = mock(OwnerAdmin.class);
    authContext = mock(AuthenticationContext.class);
    contextAccessEnforcer = mock(ContextAccessEnforcer.class);
    pipelineContext = mock(Context.class);

    when(authContext.getPrincipal()).thenReturn(CALLER);
    when(store.getAllAppVersionsAppIds(any())).thenReturn(Collections.emptyList());
    doThrow(new UnauthorizedException(CALLER, AccessPermission.IMPERSONATE, VICTIM_ID))
        .when(contextAccessEnforcer)
        .enforce(VICTIM_ID, AccessPermission.IMPERSONATE);

    stage = new ApplicationVerificationStage(CConfiguration.create(), store, dsFramework,
        ownerAdmin, authContext, new RuntimeImpersonationAuthorizer(contextAccessEnforcer));
  }

  @Test
  public void testRejectsUnauthorizedSchedulePrincipalBeforeEmit() throws Exception {
    ApplicationDeployable deployable = createDeployableWithSchedule(
        ImmutableMap.of(SystemArguments.RUNTIME_PRINCIPAL_NAME, VICTIM_PRINCIPAL), true);
    when(pipelineContext.getUpStream()).thenReturn(deployable);

    try {
      stage.process(pipelineContext);
      Assert.fail("Expected UnauthorizedException");
    } catch (UnauthorizedException expected) {
      // expected
    }
    verify(pipelineContext, never()).setDownStream(any());
  }

  @Test
  public void testRejectsScopedSchedulePrincipalBeforeEmit() throws Exception {
    ApplicationDeployable deployable = createDeployableWithSchedule(
        ImmutableMap.of("spark.*." + SystemArguments.RUNTIME_PRINCIPAL_NAME, VICTIM_PRINCIPAL),
        true);
    when(pipelineContext.getUpStream()).thenReturn(deployable);

    try {
      stage.process(pipelineContext);
      Assert.fail("Expected UnauthorizedException for scoped schedule principal");
    } catch (UnauthorizedException expected) {
      // expected
    }
    verify(pipelineContext, never()).setDownStream(any());
  }

  @Test
  public void testSkipsScheduleImpersonationCheckWhenUpdateSchedulesDisabled() throws Exception {
    ApplicationDeployable deployable = createDeployableWithSchedule(
        ImmutableMap.of(SystemArguments.RUNTIME_PRINCIPAL_NAME, VICTIM_PRINCIPAL), false);
    when(pipelineContext.getUpStream()).thenReturn(deployable);

    stage.process(pipelineContext);
    verify(contextAccessEnforcer, never()).enforce(VICTIM_ID, AccessPermission.IMPERSONATE);
  }

  @Test
  public void testEmitsWhenSchedulePrincipalAuthorized() throws Exception {
    String allowedPrincipal = "allowed-sa@proj.iam.gserviceaccount.com";
    ApplicationDeployable deployable = createDeployableWithSchedule(
        ImmutableMap.of(SystemArguments.RUNTIME_PRINCIPAL_NAME, allowedPrincipal), true);
    when(pipelineContext.getUpStream()).thenReturn(deployable);

    stage.process(pipelineContext);
    verify(contextAccessEnforcer).enforce(new KerberosPrincipalId(allowedPrincipal),
        AccessPermission.IMPERSONATE);
    verify(pipelineContext).setDownStream(deployable);
  }

  private ApplicationDeployable createDeployableWithSchedule(
      ImmutableMap<String, String> scheduleProps, boolean canUpdateSchedules) {
    ApplicationId appId = NamespaceId.DEFAULT.app("myApp");
    WorkflowSpecification wfSpec = new WorkflowSpecification(
        "com.example.Wf", "wf", "desc", Collections.emptyMap(), Collections.emptyList(),
        Collections.emptyMap(), Collections.emptyMap());
    ScheduleCreationSpec schedSpec = new ScheduleCreationSpec(
        "malicious_sched", "desc", "wf", scheduleProps,
        new TimeTrigger("* * * * *"), Collections.emptyList(), 0L);

    ApplicationSpecification appSpec = mock(ApplicationSpecification.class);
    when(appSpec.getName()).thenReturn("myApp");
    when(appSpec.getDatasets()).thenReturn(Collections.emptyMap());
    when(appSpec.getMapReduce()).thenReturn(Collections.emptyMap());
    when(appSpec.getWorkflows()).thenReturn(ImmutableMap.of("wf", wfSpec));
    when(appSpec.getProgramsByType(ProgramType.WORKFLOW)).thenReturn(Collections.singleton("wf"));
    when(appSpec.getProgramSchedules()).thenReturn(ImmutableMap.of("malicious_sched", schedSpec));

    ApplicationDeployable deployable = mock(ApplicationDeployable.class);
    when(deployable.getApplicationId()).thenReturn(appId);
    when(deployable.getSpecification()).thenReturn(appSpec);
    when(deployable.canUpdateSchedules()).thenReturn(canUpdateSchedules);
    return deployable;
  }
}
