/*
 * Copyright © 2020 Cask Data, Inc.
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

package io.cdap.cdap.internal.app.runtime.schedule;

import static org.mockito.Matchers.any;
import static org.mockito.Matchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import com.google.gson.Gson;
import com.google.inject.Guice;
import com.google.inject.Injector;
import io.cdap.cdap.api.app.ApplicationSpecification;
import io.cdap.cdap.app.store.Store;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.namespace.InMemoryNamespaceAdmin;
import io.cdap.cdap.common.namespace.NamespaceAdmin;
import io.cdap.cdap.common.namespace.NamespaceQueryAdmin;
import io.cdap.cdap.internal.app.runtime.ProgramOptionConstants;
import io.cdap.cdap.internal.app.runtime.schedule.queue.Job;
import io.cdap.cdap.internal.app.runtime.schedule.queue.SimpleJob;
import io.cdap.cdap.internal.app.runtime.schedule.trigger.ProgramStatusTrigger;
import io.cdap.cdap.internal.app.runtime.schedule.trigger.TimeTrigger;
import io.cdap.cdap.internal.app.services.ProgramLifecycleService;
import io.cdap.cdap.internal.app.services.PropertiesResolver;
import io.cdap.cdap.internal.app.store.ApplicationMeta;
import io.cdap.cdap.metadata.FakePreferencesFetcher;
import io.cdap.cdap.metadata.PreferencesFetcher;
import io.cdap.cdap.proto.NamespaceMeta;
import io.cdap.cdap.proto.Notification;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramId;
import io.cdap.cdap.security.impersonation.NoOpOwnerAdmin;
import io.cdap.cdap.security.impersonation.OwnerAdmin;
import java.util.Collections;
import java.util.Map;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

/**
 * Tests {@link ScheduleTaskRunner}.
 */
public class ScheduleTaskRunnerTest {

  private static final Gson GSON = new Gson();

  @Test
  public void testRuntimeArgumentResolution() throws Exception {
    Injector injector = Guice.createInjector(
      new ConfigModule(),
      binder -> {
        binder.bind(OwnerAdmin.class).to(NoOpOwnerAdmin.class);
        binder.bind(NamespaceAdmin.class).to(InMemoryNamespaceAdmin.class);
        binder.bind(NamespaceQueryAdmin.class).to(InMemoryNamespaceAdmin.class);
        binder.bind(PreferencesFetcher.class)
          .toInstance(new FakePreferencesFetcher(Collections.singletonMap("key", "should-be-overridden")));
      });

    PropertiesResolver propertiesResolver = injector.getInstance(PropertiesResolver.class);

    ApplicationId appId = NamespaceId.DEFAULT.app("app");
    ProgramSchedule programSchedule = new ProgramSchedule(
      "schedule", "desc", appId.workflow("wf2"),
      Collections.singletonMap("key", "val"), new ProgramStatusTrigger(appId.workflow("wf1")),
      Collections.emptyList());
    Map<String, String> userArgs = ScheduleTaskRunner.getUserArgs(programSchedule, propertiesResolver);
    Assert.assertEquals("val", userArgs.get("key"));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testLaunchPassesSystemAndUserArgsInCorrectOrder() throws Exception {
    ApplicationId appId = NamespaceId.DEFAULT.app("repro_sched_app", "v1");
    ProgramId workflowId = appId.workflow("DataPipelineWorkflow");
    String cronExpr = "* * * * *";
    String triggerLogicalStartTime = "1794477420000";
    String resolverLogicalStartTime = "1700000000000";

    Store store = mock(Store.class);
    ApplicationSpecification appSpec = mock(ApplicationSpecification.class);
    when(appSpec.getAppVersion()).thenReturn("v1");
    when(store.getLatest(appId.getAppReference()))
        .thenReturn(new ApplicationMeta(appId.getApplication(), appSpec, null));

    ProgramLifecycleService lifecycleService = mock(ProgramLifecycleService.class);
    PropertiesResolver propertiesResolver = mock(PropertiesResolver.class);
    when(propertiesResolver.getUserProperties(any(ProgramId.class)))
        .thenReturn(ImmutableMap.of(ProgramOptionConstants.LOGICAL_START_TIME,
            resolverLogicalStartTime));
    when(propertiesResolver.getSystemProperties(any(ProgramId.class)))
        .thenReturn(Collections.singletonMap("sys.existing", "sysVal"));

    NamespaceQueryAdmin namespaceQueryAdmin = mock(NamespaceQueryAdmin.class);
    when(namespaceQueryAdmin.get(NamespaceId.DEFAULT)).thenReturn(NamespaceMeta.DEFAULT);

    ProgramSchedule schedule = new ProgramSchedule(
        "repro_sched", "desc", workflowId,
        ImmutableMap.of("user.prop", "userVal"),
        new TimeTrigger(cronExpr),
        Collections.emptyList());

    Map<String, String> systemOverrides = ImmutableMap.of(
        ProgramOptionConstants.SCHEDULE_NAME, "repro_sched",
        ProgramOptionConstants.CRON_EXPRESSION, cronExpr);
    Map<String, String> userOverrides = ImmutableMap.of(
        ProgramOptionConstants.LOGICAL_START_TIME, triggerLogicalStartTime);
    Notification timeNotification = new Notification(
        Notification.Type.TIME,
        ImmutableMap.of(
            ProgramOptionConstants.SYSTEM_OVERRIDES, GSON.toJson(systemOverrides),
            ProgramOptionConstants.USER_OVERRIDES, GSON.toJson(userOverrides)));

    SimpleJob job = new SimpleJob(schedule, 0, 1000L,
        Collections.singletonList(timeNotification), Job.State.PENDING_LAUNCH, 0L);

    ScheduleTaskRunner runner = new ScheduleTaskRunner(
        store, lifecycleService, propertiesResolver, namespaceQueryAdmin, CConfiguration.create());
    runner.launch(job);

    ArgumentCaptor<Map<String, String>> userArgsCaptor = ArgumentCaptor.forClass(Map.class);
    ArgumentCaptor<Map<String, String>> sysArgsCaptor = ArgumentCaptor.forClass(Map.class);
    verify(lifecycleService).runInternal(eq(workflowId), userArgsCaptor.capture(),
        sysArgsCaptor.capture(), eq(false));

    Map<String, String> capturedUserArgs = userArgsCaptor.getValue();
    Map<String, String> capturedSysArgs = sysArgsCaptor.getValue();

    // SYSTEM_OVERRIDES must be in systemArgs and NOT in userArgs
    Assert.assertEquals("repro_sched", capturedSysArgs.get(ProgramOptionConstants.SCHEDULE_NAME));
    Assert.assertEquals(cronExpr, capturedSysArgs.get(ProgramOptionConstants.CRON_EXPRESSION));
    Assert.assertEquals("sysVal", capturedSysArgs.get("sys.existing"));
    Assert.assertNull(capturedUserArgs.get(ProgramOptionConstants.SCHEDULE_NAME));
    Assert.assertNull(capturedUserArgs.get(ProgramOptionConstants.CRON_EXPRESSION));

    // USER_OVERRIDES must override logical.start.time in userArgs (read by AbstractContext)
    // and NOT be placed into systemArgs
    Assert.assertEquals(triggerLogicalStartTime,
        capturedUserArgs.get(ProgramOptionConstants.LOGICAL_START_TIME));
    Assert.assertEquals("userVal", capturedUserArgs.get("user.prop"));
    Assert.assertNull(capturedSysArgs.get(ProgramOptionConstants.LOGICAL_START_TIME));
    Assert.assertNull(capturedSysArgs.get("user.prop"));
  }
}
