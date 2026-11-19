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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.config.PreferencesService;
import io.cdap.cdap.internal.app.runtime.SystemArguments;
import io.cdap.cdap.internal.app.runtime.schedule.ProgramSchedule;
import io.cdap.cdap.internal.app.runtime.schedule.TimeSchedulerService;
import io.cdap.cdap.internal.app.runtime.schedule.trigger.TimeTrigger;
import io.cdap.cdap.proto.ScheduleDetail;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramId;
import io.cdap.cdap.proto.id.ScheduleId;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.security.impersonation.RuntimeImpersonationAuthorizer;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import java.util.Collections;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Tests JVM options validation in {@link ProgramScheduleService}.
 */
public class ProgramScheduleServiceJvmOptsTest {

  private static final String MALICIOUS_OPTS = "-XX:OnOutOfMemoryError=/bin/id -Xmx8m";

  private Scheduler scheduler;
  private PreferencesService preferencesService;
  private ProgramScheduleService scheduleService;
  private ProgramId workflowId;
  private ScheduleId scheduleId;

  @Before
  public void setUp() {
    AccessEnforcer accessEnforcer = mock(AccessEnforcer.class);
    AuthenticationContext authContext = mock(AuthenticationContext.class);
    scheduler = mock(Scheduler.class);
    preferencesService = mock(PreferencesService.class);
    when(authContext.getPrincipal())
        .thenReturn(new Principal("user", Principal.PrincipalType.USER));
    when(preferencesService.getResolvedProperties(any(ProgramId.class)))
        .thenReturn(Collections.emptyMap());

    scheduleService = new ProgramScheduleService(
        CConfiguration.create(), accessEnforcer, authContext, scheduler,
        mock(TimeSchedulerService.class), preferencesService,
        mock(RuntimeImpersonationAuthorizer.class));
    ApplicationId appId = NamespaceId.DEFAULT.app("app");
    workflowId = appId.workflow("DataPipelineWorkflow");
    scheduleId = appId.schedule("sched");
  }

  @Test
  public void testAddScheduleRejectsMaliciousJvmOpts() throws Exception {
    ProgramSchedule schedule = new ProgramSchedule(
        "sched", "desc", workflowId,
        ImmutableMap.of(SystemArguments.JVM_OPTS, MALICIOUS_OPTS),
        new TimeTrigger("* * * * *"), Collections.emptyList());

    try {
      scheduleService.add(schedule);
      Assert.fail("Expected BadRequestException");
    } catch (BadRequestException expected) {
      // expected
    }
    verify(scheduler, never()).addSchedule(any());
  }

  @Test
  public void testAddScheduleRejectsScopedJvmOpts() throws Exception {
    ProgramSchedule schedule = new ProgramSchedule(
        "sched", "desc", workflowId,
        ImmutableMap.of("spark.*." + SystemArguments.JVM_OPTS, MALICIOUS_OPTS),
        new TimeTrigger("* * * * *"), Collections.emptyList());

    try {
      scheduleService.add(schedule);
      Assert.fail("Expected BadRequestException");
    } catch (BadRequestException expected) {
      // expected
    }
    verify(scheduler, never()).addSchedule(any());
  }

  @Test
  public void testAddScheduleRejectsInheritedPreferenceJvmOpts() throws Exception {
    when(preferencesService.getResolvedProperties(workflowId))
        .thenReturn(ImmutableMap.of(SystemArguments.JVM_OPTS, MALICIOUS_OPTS));
    ProgramSchedule schedule = new ProgramSchedule(
        "sched", "desc", workflowId,
        Collections.emptyMap(),
        new TimeTrigger("* * * * *"), Collections.emptyList());

    try {
      scheduleService.add(schedule);
      Assert.fail("Expected BadRequestException");
    } catch (BadRequestException expected) {
      // expected
    }
    verify(scheduler, never()).addSchedule(any());
  }

  @Test
  public void testUpdateScheduleRejectsMaliciousJvmOpts() throws Exception {
    ProgramSchedule existing = new ProgramSchedule(
        "sched", "desc", workflowId,
        Collections.emptyMap(),
        new TimeTrigger("* * * * *"), Collections.emptyList());
    when(scheduler.getSchedule(scheduleId)).thenReturn(existing);

    ScheduleDetail update = new ScheduleDetail(
        "sched", "desc", null,
        ImmutableMap.of(SystemArguments.JVM_OPTS, MALICIOUS_OPTS),
        null, null, null);

    try {
      scheduleService.update(scheduleId, update);
      Assert.fail("Expected BadRequestException");
    } catch (BadRequestException expected) {
      // expected
    }
    verify(scheduler, never()).updateSchedule(any());
  }

  @Test
  public void testResumeScheduleRejectsMaliciousJvmOpts() throws Exception {
    ProgramSchedule existing = new ProgramSchedule(
        "sched", "desc", workflowId,
        ImmutableMap.of(SystemArguments.JVM_OPTS, MALICIOUS_OPTS),
        new TimeTrigger("* * * * *"), Collections.emptyList());
    when(scheduler.getSchedule(scheduleId)).thenReturn(existing);

    try {
      scheduleService.resume(scheduleId);
      Assert.fail("Expected BadRequestException");
    } catch (BadRequestException expected) {
      // expected
    }
    verify(scheduler, never()).enableSchedule(any());
  }

  @Test
  public void testReEnableSchedulesRejectsMaliciousJvmOpts() throws Exception {
    ProgramSchedule suspended = new ProgramSchedule(
        "sched", "desc", workflowId,
        ImmutableMap.of(SystemArguments.JVM_OPTS, MALICIOUS_OPTS),
        new TimeTrigger("* * * * *"), Collections.emptyList());
    when(scheduler.listSchedulesSuspended(NamespaceId.DEFAULT, 100L, 200L))
        .thenReturn(Collections.singletonList(suspended));

    try {
      scheduleService.reEnableSchedules(NamespaceId.DEFAULT, 100L, 200L);
      Assert.fail("Expected BadRequestException");
    } catch (BadRequestException expected) {
      Assert.assertTrue(expected.getMessage().contains(suspended.getScheduleId().toString()));
    }
    verify(scheduler, never()).reEnableSchedules(NamespaceId.DEFAULT, 100L, 200L);
  }
}
