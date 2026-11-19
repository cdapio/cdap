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

package io.cdap.cdap.scheduler;

import static org.mockito.Matchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.config.PreferencesService;
import io.cdap.cdap.internal.app.runtime.SystemArguments;
import io.cdap.cdap.internal.app.runtime.schedule.ProgramSchedule;
import io.cdap.cdap.internal.app.runtime.schedule.TimeSchedulerService;
import io.cdap.cdap.internal.app.runtime.schedule.trigger.TimeTrigger;
import io.cdap.cdap.proto.ScheduleDetail;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.KerberosPrincipalId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramId;
import io.cdap.cdap.proto.id.ScheduleId;
import io.cdap.cdap.proto.security.AccessPermission;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.security.impersonation.RuntimeImpersonationAuthorizer;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.ContextAccessEnforcer;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import java.util.Arrays;
import java.util.Collections;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Tests impersonation authorization in {@link ProgramScheduleService}.
 */
public class ProgramScheduleServiceTest {

  private static final Principal CALLER = new Principal("low-priv-user", Principal.PrincipalType.USER);
  private static final String VICTIM_PRINCIPAL = "victim-prod-sa@proj.iam.gserviceaccount.com";
  private static final KerberosPrincipalId VICTIM_ID = new KerberosPrincipalId(VICTIM_PRINCIPAL);

  private AccessEnforcer accessEnforcer;
  private ContextAccessEnforcer contextAccessEnforcer;
  private AuthenticationContext authContext;
  private Scheduler scheduler;
  private PreferencesService preferencesService;
  private ProgramScheduleService scheduleService;
  private ProgramId workflowId;
  private ScheduleId scheduleId;

  @Before
  public void setUp() {
    accessEnforcer = mock(AccessEnforcer.class);
    contextAccessEnforcer = mock(ContextAccessEnforcer.class);
    authContext = mock(AuthenticationContext.class);
    scheduler = mock(Scheduler.class);
    preferencesService = mock(PreferencesService.class);
    when(authContext.getPrincipal()).thenReturn(CALLER);
    when(preferencesService.getResolvedProperties(any(ProgramId.class)))
        .thenReturn(Collections.emptyMap());
    doThrow(new UnauthorizedException(CALLER, AccessPermission.IMPERSONATE, VICTIM_ID))
        .when(contextAccessEnforcer)
        .enforce(VICTIM_ID, AccessPermission.IMPERSONATE);

    scheduleService = new ProgramScheduleService(
        CConfiguration.create(), accessEnforcer, authContext, scheduler,
        mock(TimeSchedulerService.class), preferencesService,
        new RuntimeImpersonationAuthorizer(contextAccessEnforcer));
    ApplicationId appId = NamespaceId.DEFAULT.app("app");
    workflowId = appId.workflow("DataPipelineWorkflow");
    scheduleId = appId.schedule("sched");
  }

  @Test
  public void testAddScheduleRejectsUnauthorizedRuntimePrincipal() throws Exception {
    ProgramSchedule schedule = new ProgramSchedule(
        "sched", "desc", workflowId,
        ImmutableMap.of(SystemArguments.RUNTIME_PRINCIPAL_NAME, VICTIM_PRINCIPAL),
        new TimeTrigger("* * * * *"), Collections.emptyList());

    try {
      scheduleService.add(schedule);
      Assert.fail("Expected UnauthorizedException");
    } catch (UnauthorizedException expected) {
      // expected
    }
    verify(scheduler, never()).addSchedule(any());
  }

  @Test
  public void testAddScheduleRejectsInheritedPreferencePrincipal() throws Exception {
    when(preferencesService.getResolvedProperties(workflowId))
        .thenReturn(ImmutableMap.of(SystemArguments.RUNTIME_PRINCIPAL_NAME, VICTIM_PRINCIPAL));
    ProgramSchedule schedule = new ProgramSchedule(
        "sched", "desc", workflowId,
        Collections.emptyMap(),
        new TimeTrigger("* * * * *"), Collections.emptyList());

    try {
      scheduleService.add(schedule);
      Assert.fail("Expected UnauthorizedException for inherited preference principal");
    } catch (UnauthorizedException expected) {
      // expected
    }
    verify(scheduler, never()).addSchedule(any());
  }

  @Test
  public void testAddScheduleRejectsScopedRuntimePrincipal() throws Exception {
    ProgramSchedule schedule = new ProgramSchedule(
        "sched", "desc", workflowId,
        ImmutableMap.of("spark.*." + SystemArguments.RUNTIME_PRINCIPAL_NAME, VICTIM_PRINCIPAL),
        new TimeTrigger("* * * * *"), Collections.emptyList());

    try {
      scheduleService.add(schedule);
      Assert.fail("Expected UnauthorizedException for scoped runtime principal");
    } catch (UnauthorizedException expected) {
      // expected
    }
    verify(scheduler, never()).addSchedule(any());
  }

  @Test
  public void testUpdateScheduleRejectsUnauthorizedRuntimePrincipal() throws Exception {
    ProgramSchedule existing = new ProgramSchedule(
        "sched", "desc", workflowId,
        Collections.emptyMap(),
        new TimeTrigger("* * * * *"), Collections.emptyList());
    when(scheduler.getSchedule(scheduleId)).thenReturn(existing);

    ScheduleDetail update = new ScheduleDetail(
        "sched", "desc", null,
        ImmutableMap.of(SystemArguments.RUNTIME_PRINCIPAL_NAME, VICTIM_PRINCIPAL),
        null, null, null);

    try {
      scheduleService.update(scheduleId, update);
      Assert.fail("Expected UnauthorizedException");
    } catch (UnauthorizedException expected) {
      // expected
    }
    verify(scheduler, never()).updateSchedule(any());
  }

  @Test
  public void testResumeScheduleRejectsUnauthorizedRuntimePrincipal() throws Exception {
    ProgramSchedule existing = new ProgramSchedule(
        "sched", "desc", workflowId,
        ImmutableMap.of(SystemArguments.RUNTIME_PRINCIPAL_NAME, VICTIM_PRINCIPAL),
        new TimeTrigger("* * * * *"), Collections.emptyList());
    when(scheduler.getSchedule(scheduleId)).thenReturn(existing);

    try {
      scheduleService.resume(scheduleId);
      Assert.fail("Expected UnauthorizedException");
    } catch (UnauthorizedException expected) {
      // expected
    }
    verify(scheduler, never()).enableSchedule(any());
  }

  @Test
  public void testReEnableSchedulesRejectsUnauthorizedRuntimePrincipal() throws Exception {
    ProgramSchedule suspended = new ProgramSchedule(
        "sched", "desc", workflowId,
        ImmutableMap.of(SystemArguments.RUNTIME_PRINCIPAL_NAME, VICTIM_PRINCIPAL),
        new TimeTrigger("* * * * *"), Collections.emptyList());
    when(scheduler.listSchedulesSuspended(NamespaceId.DEFAULT, 100L, 200L))
        .thenReturn(Collections.singletonList(suspended));

    try {
      scheduleService.reEnableSchedules(NamespaceId.DEFAULT, 100L, 200L);
      Assert.fail("Expected UnauthorizedException");
    } catch (UnauthorizedException expected) {
      // expected
    }
    verify(scheduler, never()).reEnableSchedules(NamespaceId.DEFAULT, 100L, 200L);
  }

  @Test
  public void testReEnableSchedulesRejectsInheritedPreferencePrincipal() throws Exception {
    when(preferencesService.getResolvedProperties(workflowId))
        .thenReturn(ImmutableMap.of(SystemArguments.RUNTIME_PRINCIPAL_NAME, VICTIM_PRINCIPAL));
    ProgramSchedule suspended = new ProgramSchedule(
        "sched", "desc", workflowId,
        Collections.emptyMap(),
        new TimeTrigger("* * * * *"), Collections.emptyList());
    when(scheduler.listSchedulesSuspended(NamespaceId.DEFAULT, 100L, 200L))
        .thenReturn(Collections.singletonList(suspended));

    try {
      scheduleService.reEnableSchedules(NamespaceId.DEFAULT, 100L, 200L);
      Assert.fail("Expected UnauthorizedException");
    } catch (UnauthorizedException expected) {
      // expected
    }
    verify(scheduler, never()).reEnableSchedules(NamespaceId.DEFAULT, 100L, 200L);
  }

  @Test
  public void testAllowsAuthorizedPrincipalOnAddUpdateResumeAndReEnable() throws Exception {
    String allowedPrincipal = "allowed-sa@proj.iam.gserviceaccount.com";
    when(preferencesService.getResolvedProperties(workflowId)).thenReturn(null);

    ProgramSchedule schedule = new ProgramSchedule(
        "sched", "desc", workflowId,
        ImmutableMap.of(SystemArguments.RUNTIME_PRINCIPAL_NAME, allowedPrincipal),
        new TimeTrigger("* * * * *"), Collections.emptyList());
    scheduleService.add(schedule);
    verify(scheduler).addSchedule(schedule);

    when(scheduler.getSchedule(scheduleId)).thenReturn(schedule);
    ScheduleDetail update = new ScheduleDetail(
        "sched", "updated", null,
        ImmutableMap.of(SystemArguments.RUNTIME_PRINCIPAL_NAME, allowedPrincipal),
        null, null, null);
    scheduleService.update(scheduleId, update);
    verify(scheduler).updateSchedule(any(ProgramSchedule.class));

    scheduleService.resume(scheduleId);
    verify(scheduler).enableSchedule(scheduleId);

    ProgramSchedule nullPropsSchedule = mock(ProgramSchedule.class);
    when(nullPropsSchedule.getProgramId()).thenReturn(workflowId);
    when(nullPropsSchedule.getProperties()).thenReturn(null);
    when(scheduler.listSchedulesSuspended(NamespaceId.DEFAULT, 100L, 200L))
        .thenReturn(Arrays.asList(schedule, nullPropsSchedule));
    scheduleService.reEnableSchedules(NamespaceId.DEFAULT, 100L, 200L);
    verify(scheduler).reEnableSchedules(NamespaceId.DEFAULT, 100L, 200L);
  }

  @Test
  public void testNoOpSchedulerListSchedulesSuspendedReturnsEmpty() {
    NoOpScheduler noOpScheduler = new NoOpScheduler();
    Assert.assertTrue(noOpScheduler.listSchedulesSuspended(NamespaceId.DEFAULT, 0L, 100L).isEmpty());
  }
}
