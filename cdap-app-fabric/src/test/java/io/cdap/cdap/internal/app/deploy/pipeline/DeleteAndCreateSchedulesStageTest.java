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
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.internal.app.runtime.SystemArguments;
import io.cdap.cdap.internal.app.runtime.schedule.ScheduleManager;
import io.cdap.cdap.internal.app.runtime.schedule.trigger.TimeTrigger;
import io.cdap.cdap.internal.schedule.ScheduleCreationSpec;
import io.cdap.cdap.pipeline.Context;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.KerberosPrincipalId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.security.AccessPermission;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.security.impersonation.RuntimeImpersonationAuthorizer;
import io.cdap.cdap.security.spi.authorization.ContextAccessEnforcer;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import java.util.Collections;
import org.junit.Assert;
import org.junit.Test;

/**
 * Unit tests for {@link DeleteAndCreateSchedulesStage}.
 */
public class DeleteAndCreateSchedulesStageTest {

  @Test
  public void testAuthorizesImpersonationBeforeMutation() throws Exception {
    ScheduleManager scheduleManager = mock(ScheduleManager.class);
    ContextAccessEnforcer contextAccessEnforcer = mock(ContextAccessEnforcer.class);
    Principal caller = new Principal("low-priv-user", Principal.PrincipalType.USER);

    String victimPrincipal = "victim-sa@proj.iam.gserviceaccount.com";
    KerberosPrincipalId victimId = new KerberosPrincipalId(victimPrincipal);
    doThrow(new UnauthorizedException(caller, AccessPermission.IMPERSONATE, victimId))
        .when(contextAccessEnforcer)
        .enforce(victimId, AccessPermission.IMPERSONATE);

    ApplicationId appId = NamespaceId.DEFAULT.app("app");
    ScheduleCreationSpec scheduleSpec = new ScheduleCreationSpec(
        "malicious_sched", "desc", "wf",
        ImmutableMap.of(SystemArguments.RUNTIME_PRINCIPAL_NAME, victimPrincipal),
        new TimeTrigger("* * * * *"), Collections.emptyList(), 0L);

    ApplicationSpecification appSpec = mock(ApplicationSpecification.class);
    when(appSpec.getProgramSchedules())
        .thenReturn(ImmutableMap.of("malicious_sched", scheduleSpec));

    ApplicationWithPrograms appWithPrograms = mock(ApplicationWithPrograms.class);
    when(appWithPrograms.canUpdateSchedules()).thenReturn(true);
    when(appWithPrograms.getApplicationId()).thenReturn(appId);
    when(appWithPrograms.getSpecification()).thenReturn(appSpec);

    DeleteAndCreateSchedulesStage stage = new DeleteAndCreateSchedulesStage(
        CConfiguration.create(), scheduleManager,
        new RuntimeImpersonationAuthorizer(contextAccessEnforcer));

    try {
      stage.process(appWithPrograms);
      Assert.fail("Expected UnauthorizedException when deploying schedule with unauthorized principal");
    } catch (UnauthorizedException expected) {
      // expected
    }

    // Must reject before deleting existing schedules or adding new ones
    verify(scheduleManager, never()).listSchedules(any(ApplicationId.class));
    verify(scheduleManager, never()).deleteSchedule(any());
    verify(scheduleManager, never()).addSchedules(any());
  }

  @Test
  public void testCreatesSchedulesWhenPrincipalAuthorized() throws Exception {
    ScheduleManager scheduleManager = mock(ScheduleManager.class);
    ContextAccessEnforcer contextAccessEnforcer = mock(ContextAccessEnforcer.class);
    String allowedPrincipal = "allowed-sa@proj.iam.gserviceaccount.com";

    ApplicationId appId = NamespaceId.DEFAULT.app("app");
    ScheduleCreationSpec scheduleSpec = new ScheduleCreationSpec(
        "allowed_sched", "desc", "wf",
        ImmutableMap.of(SystemArguments.RUNTIME_PRINCIPAL_NAME, allowedPrincipal),
        new TimeTrigger("* * * * *"), Collections.emptyList(), 0L);

    ApplicationSpecification appSpec = mock(ApplicationSpecification.class);
    when(appSpec.getProgramSchedules())
        .thenReturn(ImmutableMap.of("allowed_sched", scheduleSpec));

    ApplicationWithPrograms appWithPrograms = mock(ApplicationWithPrograms.class);
    when(appWithPrograms.canUpdateSchedules()).thenReturn(true);
    when(appWithPrograms.getApplicationId()).thenReturn(appId);
    when(appWithPrograms.getSpecification()).thenReturn(appSpec);
    when(scheduleManager.listSchedules(appId)).thenReturn(Collections.emptyList());

    Context pipelineContext = mock(Context.class);
    when(pipelineContext.getUpStream()).thenReturn(appWithPrograms);

    DeleteAndCreateSchedulesStage stage = new DeleteAndCreateSchedulesStage(
        CConfiguration.create(), scheduleManager,
        new RuntimeImpersonationAuthorizer(contextAccessEnforcer));
    stage.process(pipelineContext);

    verify(contextAccessEnforcer).enforce(new KerberosPrincipalId(allowedPrincipal),
        AccessPermission.IMPERSONATE);
    verify(scheduleManager).listSchedules(appId);
    verify(scheduleManager).addSchedules(any());
    verify(pipelineContext).setDownStream(appWithPrograms);
  }
}
