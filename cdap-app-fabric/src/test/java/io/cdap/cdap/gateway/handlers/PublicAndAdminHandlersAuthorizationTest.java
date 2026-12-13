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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.cdap.cdap.api.app.ApplicationSpecification;
import io.cdap.cdap.api.artifact.ArtifactId;
import io.cdap.cdap.api.artifact.ArtifactScope;
import io.cdap.cdap.api.artifact.ArtifactVersion;
import io.cdap.cdap.api.dataset.DatasetProperties;
import io.cdap.cdap.api.workflow.WorkflowSpecification;
import io.cdap.cdap.app.runtime.ProgramRuntimeService;
import io.cdap.cdap.app.store.Store;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.HttpExceptionHandler;
import io.cdap.cdap.common.NotFoundException;
import io.cdap.cdap.common.app.RunIds;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.data2.dataset2.DatasetFramework;
import io.cdap.cdap.features.Feature;
import io.cdap.cdap.internal.MockResponder;
import io.cdap.cdap.internal.app.runtime.schedule.ProgramSchedule;
import io.cdap.cdap.internal.app.runtime.schedule.TimeSchedulerService;
import io.cdap.cdap.internal.app.runtime.schedule.trigger.TimeTrigger;
import io.cdap.cdap.internal.app.store.RunRecordDetail;
import io.cdap.cdap.internal.bootstrap.BootstrapService;
import io.cdap.cdap.internal.dataset.DatasetCreationSpec;
import io.cdap.cdap.internal.operation.OperationLifecycleManager;
import io.cdap.cdap.internal.operation.OperationRunDetail;
import io.cdap.cdap.internal.operation.OperationStatePublisher;
import io.cdap.cdap.proto.ProgramRunStatus;
import io.cdap.cdap.proto.ScheduledRuntime;
import io.cdap.cdap.proto.element.EntityType;
import io.cdap.cdap.proto.id.DatasetId;
import io.cdap.cdap.proto.id.EntityId;
import io.cdap.cdap.proto.id.InstanceId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.OperationRunId;
import io.cdap.cdap.proto.id.ProgramId;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.proto.operation.OperationMeta;
import io.cdap.cdap.proto.operation.OperationRun;
import io.cdap.cdap.proto.operation.OperationRunStatus;
import io.cdap.cdap.proto.operation.OperationType;
import io.cdap.cdap.proto.security.ApplicationPermission;
import io.cdap.cdap.proto.security.Authorizable;
import io.cdap.cdap.proto.security.Permission;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.cdap.reporting.ProgramHeartbeatService;
import io.cdap.cdap.scheduler.Scheduler;
import io.cdap.cdap.security.authorization.InMemoryAccessControllerV2;
import io.cdap.cdap.security.spi.authorization.AuthorizationResponse;
import io.cdap.cdap.security.spi.authorization.ContextAccessEnforcer;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import java.io.ByteArrayInputStream;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.apache.hadoop.conf.Configuration;
import org.apache.tephra.Transaction;
import org.apache.tephra.TransactionSystemClient;
import org.junit.Assert;
import org.junit.Test;

/**
 * Authorization unit tests covering {@link BootstrapHttpHandler}, {@link WorkflowHttpHandler},
 * {@link OperationHttpHandler}, {@link TransactionHttpHandler}, and
 * {@link OperationsDashboardHttpHandler}.
 */
public class PublicAndAdminHandlersAuthorizationTest {

  private static final Principal TEST_PRINCIPAL =
      new Principal("tester", Principal.PrincipalType.USER);

  @Test
  public void testBootstrapHandlerRequiresInstanceUpdate() throws Exception {
    BootstrapService bootstrapService = mock(BootstrapService.class);
    StubContextAccessEnforcer enforcer = new StubContextAccessEnforcer();
    BootstrapHttpHandler handler = new BootstrapHttpHandler(bootstrapService, enforcer);

    // Unprivileged denied
    assertUnauthorized(() -> handler.bootstrap(mock(HttpRequest.class), mock(HttpResponder.class)));
    // GET alone is insufficient
    enforcer.grant(InstanceId.SELF, StandardPermission.GET);
    assertUnauthorized(() -> handler.bootstrap(mock(HttpRequest.class), mock(HttpResponder.class)));
    verifyNoInteractions(bootstrapService);

    // Instance UPDATE succeeds
    enforcer.grant(InstanceId.SELF, StandardPermission.UPDATE);
    HttpResponder responder = mock(HttpResponder.class);
    handler.bootstrap(mock(HttpRequest.class), responder);
    verify(bootstrapService).reload();
    verify(bootstrapService).bootstrap();
    verify(responder).sendStatus(HttpResponseStatus.OK);
  }

  @Test
  public void testWorkflowHandlerEnforcesBeforeStoreLookup() throws Exception {
    Store store = mock(Store.class);
    ProgramRuntimeService runtimeService = mock(ProgramRuntimeService.class);
    DatasetFramework datasetFramework = mock(DatasetFramework.class);
    StubContextAccessEnforcer enforcer = new StubContextAccessEnforcer();
    WorkflowHttpHandler handler = new WorkflowHttpHandler(
        store, runtimeService, datasetFramework, enforcer);

    HttpRequest req = mock(HttpRequest.class);
    HttpResponder responder = mock(HttpResponder.class);
    ProgramId wfId = new NamespaceId("ns1").app("app1").workflow("wf1");

    // Unauthorized denied BEFORE store.getRun (no 404 existence oracle)
    assertUnauthorized(() -> handler.suspendWorkflowRun(req, responder, "ns1", "app1", "wf1", "r1"));
    assertUnauthorized(() -> handler.resumeWorkflowRun(req, responder, "ns1", "app1", "wf1", "r1"));
    assertUnauthorized(() -> handler.getWorkflowToken(
        req, responder, "ns1", "app1", "wf1", "r1", "user", ""));
    assertUnauthorized(() -> handler.getWorkflowToken(
        req, responder, "ns1", "app1", "wf1", "r1", "node1", "user", ""));
    assertUnauthorized(() -> handler.getWorkflowNodeStates(
        req, responder, "ns1", "app1", "wf1", "r1"));
    assertUnauthorized(() -> handler.getWorkflowLocalDatasets(
        req, responder, "ns1", "app1", "wf1", "r1"));
    assertUnauthorized(() -> handler.deleteWorkflowLocalDatasets(
        req, responder, "ns1", "app1", "wf1", "r1"));
    verifyNoInteractions(store, runtimeService, datasetFramework);

    // GET permission allows read paths to proceed past auth (into store -> NotFoundException),
    // while still blocking EXECUTE (suspend/resume/deleteWorkflowLocalDatasets).
    enforcer.grant(wfId, StandardPermission.GET);
    assertUnauthorized(() -> handler.suspendWorkflowRun(req, responder, "ns1", "app1", "wf1", "r1"));
    assertUnauthorized(() -> handler.resumeWorkflowRun(req, responder, "ns1", "app1", "wf1", "r1"));
    assertUnauthorized(() -> handler.deleteWorkflowLocalDatasets(
        req, responder, "ns1", "app1", "wf1", "r1"));
    try {
      handler.getWorkflowNodeStates(req, responder, "ns1", "app1", "wf1", "r1");
      Assert.fail("Expected NotFoundException after passing GET auth");
    } catch (NotFoundException expected) {
      // expected: reached store.getRun
    }

    // Invalid workflow path identifier or invalid token scope throws BadRequestException (400)
    try {
      handler.getWorkflowNodeStates(req, responder, "bad/ns", "app1", "wf1", "r1");
      Assert.fail("Expected BadRequestException for malformed namespace");
    } catch (BadRequestException expected) {
      // expected
    }
    try {
      handler.getWorkflowToken(req, responder, "ns1", "app1", "wf1", "r1", "not-a-scope", "");
      Assert.fail("Expected BadRequestException for invalid workflow token scope");
    } catch (BadRequestException expected) {
      // expected
    }

    // EXECUTE allows suspend/resume and deleteWorkflowLocalDatasets past pre-check;
    // downstream datasetFramework.deleteInstance UnauthorizedException MUST propagate (never 500).
    enforcer.grant(wfId, ApplicationPermission.EXECUTE);
    try {
      handler.suspendWorkflowRun(req, responder, "ns1", "app1", "wf1", "r1");
      Assert.fail("Expected NotFoundException after passing EXECUTE auth");
    } catch (NotFoundException expected) {
      // expected
    }
    String runIdStr = RunIds.generate().getId();
    ProgramRunId wfRunId = new NamespaceId("ns1").app("app1", "1.0").workflow("wf1").run(runIdStr);
    RunRecordDetail runDetail = mock(RunRecordDetail.class);
    when(runDetail.getProgramRunId()).thenReturn(wfRunId);
    when(store.getRun(any(), eq(runIdStr))).thenReturn(runDetail);
    ApplicationSpecification appSpec = mock(ApplicationSpecification.class);
    DatasetCreationSpec dsSpec = new DatasetCreationSpec("localDs", "table",
        DatasetProperties.EMPTY);
    WorkflowSpecification wfSpec = new WorkflowSpecification("TestWorkflow", "wf1", "desc",
        Collections.emptyMap(), Collections.emptyList(),
        Collections.singletonMap("localDs", dsSpec), Collections.emptyMap());
    when(appSpec.getAppVersion()).thenReturn("1.0");
    when(appSpec.getWorkflows()).thenReturn(Collections.singletonMap("wf1", wfSpec));
    when(store.getApplication(wfRunId.getParent().getParent())).thenReturn(appSpec);
    DatasetId mappedDsId = new DatasetId("ns1", "localDs." + runIdStr);
    doThrow(new UnauthorizedException(TEST_PRINCIPAL, StandardPermission.DELETE, mappedDsId))
        .when(datasetFramework).deleteInstance(mappedDsId);
    assertUnauthorized(() -> handler.deleteWorkflowLocalDatasets(
        req, responder, "ns1", "app1", "wf1", runIdStr));
  }

  /**
   * Exercises real {@link WorkflowHttpHandler} over Netty HTTP with {@link HttpExceptionHandler}
   * and {@link InMemoryAccessControllerV2} to verify HTTP status mapping for {@code 403},
   * {@code 400}, and downstream dataset-delete {@code UnauthorizedException}.
   */
  @Test
  public void testWorkflowHandlerNettyHttpStatusMapping() throws Exception {
    Store store = mock(Store.class);
    ProgramRuntimeService runtimeService = mock(ProgramRuntimeService.class);
    DatasetFramework datasetFramework = mock(DatasetFramework.class);

    InMemoryAccessControllerV2 accessController = new InMemoryAccessControllerV2();
    Principal admin = new Principal("admin", Principal.PrincipalType.USER);
    ProgramId wfId = new NamespaceId("ns1").app("app1").workflow("wf1");
    Authorizable wfAuth = Authorizable.fromEntityId(wfId);
    ContextAccessEnforcer realEnforcer = new InMemoryContextAccessEnforcer(accessController);

    WorkflowHttpHandler handler = new WorkflowHttpHandler(
        store, runtimeService, datasetFramework, realEnforcer);
    NettyHttpService httpService = NettyHttpService.builder("workflow-auth-test")
        .setHost("127.0.0.1")
        .setPort(0)
        .setHttpHandlers(handler)
        .setExceptionHandler(new HttpExceptionHandler())
        .build();
    httpService.start();
    try {
      InetSocketAddress addr = httpService.getBindAddress();
      String runIdStr = RunIds.generate().getId();

      // Unauthorized caller -> 403 before store lookup
      Assert.assertEquals(403, httpCall(addr, "GET",
          "/v3/namespaces/ns1/apps/app1/workflows/wf1/runs/" + runIdStr + "/nodes/state"));
      Assert.assertEquals(403, httpCall(addr, "DELETE",
          "/v3/namespaces/ns1/apps/app1/workflows/wf1/runs/" + runIdStr + "/localdatasets"));

      // Grant GET and EXECUTE and verify invalid token scope maps to 400 Bad Request
      accessController.grant(admin, wfAuth, TEST_PRINCIPAL,
          new HashSet<>(Arrays.asList(StandardPermission.GET, ApplicationPermission.EXECUTE)));
      Assert.assertEquals(400, httpCall(addr, "GET",
          "/v3/namespaces/ns1/apps/app1/workflows/wf1/runs/" + runIdStr
              + "/token?scope=invalid"));

      // Downstream dataset DELETE UnauthorizedException maps to 403 Forbidden (not 500)
      ProgramRunId wfRunId = new NamespaceId("ns1").app("app1", "1.0").workflow("wf1")
          .run(runIdStr);
      RunRecordDetail runDetail = mock(RunRecordDetail.class);
      when(runDetail.getProgramRunId()).thenReturn(wfRunId);
      when(store.getRun(any(), eq(runIdStr))).thenReturn(runDetail);
      ApplicationSpecification appSpec = mock(ApplicationSpecification.class);
      DatasetCreationSpec dsSpec = new DatasetCreationSpec("localDs", "table",
          DatasetProperties.EMPTY);
      WorkflowSpecification wfSpec = new WorkflowSpecification("TestWorkflow", "wf1", "desc",
          Collections.emptyMap(), Collections.emptyList(),
          Collections.singletonMap("localDs", dsSpec), Collections.emptyMap());
      when(appSpec.getAppVersion()).thenReturn("1.0");
      when(appSpec.getWorkflows()).thenReturn(Collections.singletonMap("wf1", wfSpec));
      when(store.getApplication(wfRunId.getParent().getParent())).thenReturn(appSpec);
      DatasetId mappedDsId = new DatasetId("ns1", "localDs." + runIdStr);
      doThrow(new UnauthorizedException(TEST_PRINCIPAL, StandardPermission.DELETE, mappedDsId))
          .when(datasetFramework).deleteInstance(mappedDsId);
      Assert.assertEquals(403, httpCall(addr, "DELETE",
          "/v3/namespaces/ns1/apps/app1/workflows/wf1/runs/" + runIdStr + "/localdatasets"));
    } finally {
      accessController.revoke(admin, wfAuth);
      httpService.stop();
    }
  }

  @Test
  public void testOperationHandlerEnforcesNamespaceGetAndUpdate() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean("feature." + Feature.SOURCE_CONTROL_MANAGEMENT_MULTI_APP.getFeatureFlagString(),
        true);
    OperationLifecycleManager manager = mock(OperationLifecycleManager.class);
    OperationStatePublisher publisher = mock(OperationStatePublisher.class);
    StubContextAccessEnforcer enforcer = new StubContextAccessEnforcer();
    OperationHttpHandler handler = new OperationHttpHandler(cConf, manager, publisher, enforcer);

    NamespaceId ns1 = new NamespaceId("ns1");
    OperationRunId runId = new OperationRunId("ns1", "op-1");

    // Unauthorized denied BEFORE manager calls and even when feature flag is disabled
    CConfiguration flagDisabledConf = CConfiguration.create();
    flagDisabledConf.setBoolean(
        "feature." + Feature.SOURCE_CONTROL_MANAGEMENT_MULTI_APP.getFeatureFlagString(), false);
    OperationHttpHandler disabledHandler = new OperationHttpHandler(
        flagDisabledConf, manager, publisher, enforcer);
    assertUnauthorized(() -> disabledHandler.scanOperations(
        mock(HttpRequest.class), mock(HttpResponder.class), "ns1", null, 10, null));
    assertUnauthorized(() -> disabledHandler.getOperationRun(
        mock(HttpRequest.class), mock(HttpResponder.class), "ns1", "op-1"));
    assertUnauthorized(() -> disabledHandler.failOperation(
        mock(FullHttpRequest.class), mock(HttpResponder.class), "ns1", "op-1"));

    assertUnauthorized(() -> handler.scanOperations(
        mock(HttpRequest.class), mock(HttpResponder.class), "ns1", null, 10, null));
    assertUnauthorized(() -> handler.getOperationRun(
        mock(HttpRequest.class), mock(HttpResponder.class), "ns1", "op-1"));
    assertUnauthorized(() -> handler.failOperation(
        mock(FullHttpRequest.class), mock(HttpResponder.class), "ns1", "op-1"));
    verifyNoInteractions(manager);

    // Grant GET on NamespaceId: scanOperations and getOperationRun pass, failOperation denied
    OperationRunDetail detail = mock(OperationRunDetail.class);
    OperationRun realRun = OperationRun.builder()
        .setRunId("op-1")
        .setType(OperationType.PUSH_APPS)
        .setStatus(OperationRunStatus.RUNNING)
        .setMetadata(OperationMeta.builder().setCreateTime(Instant.now()).build())
        .build();
    when(detail.getRun()).thenReturn(realRun);
    when(manager.getOperationRun(runId)).thenReturn(detail);

    enforcer.grant(ns1, StandardPermission.GET);
    MockResponder scanResponder = new MockResponder();
    handler.scanOperations(mock(HttpRequest.class), scanResponder, "ns1", null, 10, null);
    Assert.assertEquals(HttpResponseStatus.OK, scanResponder.getStatus());
    verify(manager).scanOperations(any(), anyInt(), any());

    HttpResponder getResponder = mock(HttpResponder.class);
    handler.getOperationRun(mock(HttpRequest.class), getResponder, "ns1", "op-1");
    verify(getResponder).sendJson(eq(HttpResponseStatus.OK), anyString());
    assertUnauthorized(() -> handler.failOperation(
        mock(FullHttpRequest.class), mock(HttpResponder.class), "ns1", "op-1"));

    // Grant UPDATE on NamespaceId: failOperation succeeds and sends 200 OK
    enforcer.grant(ns1, StandardPermission.UPDATE);
    HttpResponder stopResponder = mock(HttpResponder.class);
    handler.failOperation(mock(FullHttpRequest.class), stopResponder, "ns1", "op-1");
    verify(manager).sendStopNotification(runId);
    verify(stopResponder).sendStatus(HttpResponseStatus.OK);
  }

  @Test
  public void testTransactionHandlerSeparatesInstanceGetAndUpdate() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    TransactionSystemClient txClient = mock(TransactionSystemClient.class);
    when(txClient.getSnapshotInputStream()).thenReturn(new ByteArrayInputStream(new byte[0]));
    when(txClient.getInvalidSize()).thenReturn(0);
    Transaction mockTx = mock(Transaction.class);
    when(mockTx.getInvalids()).thenReturn(new long[0]);
    when(txClient.startShort()).thenReturn(mockTx);
    when(txClient.invalidate(42L)).thenReturn(true);

    StubContextAccessEnforcer enforcer = new StubContextAccessEnforcer();
    TransactionHttpHandler handler = new TransactionHttpHandler(
        new Configuration(), cConf, txClient, enforcer);

    HttpRequest req = mock(HttpRequest.class);
    HttpResponder responder = mock(HttpResponder.class);
    FullHttpRequest untilReq = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST,
        "/v3/transactions/invalid/remove/until",
        Unpooled.copiedBuffer("{\"time\":100}", StandardCharsets.UTF_8));
    FullHttpRequest idsReq = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST,
        "/v3/transactions/invalid/remove/ids",
        Unpooled.copiedBuffer("{\"ids\":[1]}", StandardCharsets.UTF_8));

    // Unprivileged caller denied across all 12 endpoints (including prune debug endpoints whose
    // try/catch must never swallow UnauthorizedException as 400)
    assertUnauthorized(() -> handler.getTxManagerSnapshot(req, responder));
    assertUnauthorized(() -> handler.invalidTxSize(req, responder));
    assertUnauthorized(() -> handler.invalidList(req, responder, -1));
    assertUnauthorized(() -> handler.getPruneInfo(req, responder, "r1"));
    assertUnauthorized(() -> handler.getTimeRegions(req, responder, "now"));
    assertUnauthorized(() -> handler.getIdleRegions(req, responder, 10, "now"));
    assertUnauthorized(() -> handler.getRegionsToBeCompacted(req, responder, 10, "now"));
    assertUnauthorized(() -> handler.invalidateTx(req, responder, "42"));
    assertUnauthorized(() -> handler.truncateInvalidTxBefore(untilReq, responder));
    assertUnauthorized(() -> handler.truncateInvalidTx(idsReq, responder));
    assertUnauthorized(() -> handler.resetTxManagerState(req, responder));
    assertUnauthorized(() -> handler.pruneNow(req, responder));
    verifyNoInteractions(txClient);

    // Instance GET allows read endpoints, keeps all 5 mutating endpoints denied
    enforcer.grant(InstanceId.SELF, StandardPermission.GET);
    HttpResponder sizeResponder = mock(HttpResponder.class);
    handler.invalidTxSize(req, sizeResponder);
    verify(sizeResponder).sendJson(eq(HttpResponseStatus.OK), anyString());
    assertUnauthorized(() -> handler.invalidateTx(req, responder, "42"));
    assertUnauthorized(() -> handler.truncateInvalidTxBefore(untilReq, responder));
    assertUnauthorized(() -> handler.truncateInvalidTx(idsReq, responder));
    assertUnauthorized(() -> handler.resetTxManagerState(req, responder));
    assertUnauthorized(() -> handler.pruneNow(req, responder));

    // Instance UPDATE allows mutating admin endpoints and rejects null JSON field values with 400
    enforcer.grant(InstanceId.SELF, StandardPermission.UPDATE);
    HttpResponder resetResponder = mock(HttpResponder.class);
    handler.resetTxManagerState(req, resetResponder);
    verify(txClient).resetState();
    verify(resetResponder).sendStatus(HttpResponseStatus.OK);

    FullHttpRequest nullTimeReq = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST,
        "/v3/transactions/invalid/remove/until",
        Unpooled.copiedBuffer("{\"time\":null}", StandardCharsets.UTF_8));
    HttpResponder badTimeResponder = mock(HttpResponder.class);
    handler.truncateInvalidTxBefore(nullTimeReq, badTimeResponder);
    verify(badTimeResponder).sendString(eq(HttpResponseStatus.BAD_REQUEST), anyString());

    FullHttpRequest nullIdsReq = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST,
        "/v3/transactions/invalid/remove/ids",
        Unpooled.copiedBuffer("{\"ids\":null}", StandardCharsets.UTF_8));
    HttpResponder badIdsResponder = mock(HttpResponder.class);
    handler.truncateInvalidTx(nullIdsReq, badIdsResponder);
    verify(badIdsResponder).sendString(eq(HttpResponseStatus.BAD_REQUEST), anyString());
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testOperationsDashboardEnforcesNamespacesAndFiltersPerProgramVisibility()
      throws Exception {
    ProgramHeartbeatService heartbeatService = mock(ProgramHeartbeatService.class);
    when(heartbeatService.findRunningAtTimestamp(anyLong(), anySet()))
        .thenReturn(Collections.emptyList());
    when(heartbeatService.scan(anyLong(), anyLong(), anySet()))
        .thenReturn(Collections.emptyList());
    Scheduler scheduler = mock(Scheduler.class);
    TimeSchedulerService timeSchedulerService = mock(TimeSchedulerService.class);

    StubContextAccessEnforcer enforcer = new StubContextAccessEnforcer();
    NamespaceId ns1 = new NamespaceId("ns1");
    enforcer.grant(ns1, StandardPermission.GET);
    OperationsDashboardHttpHandler handler = new OperationsDashboardHttpHandler(
        heartbeatService, scheduler, timeSchedulerService, enforcer);

    // Mixed [authorized, unauthorized] namespace set fails closed BEFORE any heartbeat/scheduler scan
    Set<String> mixedNamespaces = new LinkedHashSet<>(Arrays.asList("ns1", "ns2"));
    assertUnauthorized(() -> handler.readDashboardDetail(
        mock(FullHttpRequest.class), mock(HttpResponder.class), 0L, 60, mixedNamespaces));
    verify(heartbeatService, never()).findRunningAtTimestamp(anyLong(), anySet());
    verify(heartbeatService, never()).scan(anyLong(), anyLong(), anySet());
    verifyNoInteractions(scheduler);

    // Invalid namespace syntax fails with BadRequestException EVEN when preceded by unauthorized ns
    Set<String> unauthThenInvalid = new LinkedHashSet<>(Arrays.asList("ns2", "invalid/ns"));
    try {
      handler.readDashboardDetail(mock(FullHttpRequest.class), mock(HttpResponder.class),
          0L, 60, unauthThenInvalid);
      Assert.fail("Expected BadRequestException before RBAC enforcement");
    } catch (BadRequestException expected) {
      // expected
    }

    // Null or blank namespace entries fail with BadRequestException (never NullPointerException)
    for (String badNs : Arrays.asList((String) null, "", "   ")) {
      Set<String> withBadNs = new LinkedHashSet<>(Arrays.asList("ns1", badNs));
      try {
        handler.readDashboardDetail(mock(FullHttpRequest.class), mock(HttpResponder.class),
            0L, 60, withBadNs);
        Assert.fail("Expected BadRequestException for null/blank namespace");
      } catch (BadRequestException expected) {
        // expected
      }
    }

    // Per-program visibility filtering: visibleApp returned, hiddenApp filtered out for both
    // run records and future time schedules.
    ProgramId visibleWf = ns1.app("visibleApp", "1.0").workflow("wf1");
    ProgramId hiddenWf = ns1.app("hiddenApp", "1.0").workflow("wf2");
    enforcer.grant(visibleWf, StandardPermission.GET);

    ArtifactId testArt = new ArtifactId("testArt", new ArtifactVersion("1.0"), ArtifactScope.USER);
    RunRecordDetail visibleRun = RunRecordDetail.builder()
        .setProgramRunId(visibleWf.run(RunIds.generate()))
        .setStartTime(100L)
        .setStatus(ProgramRunStatus.COMPLETED)
        .setArtifactId(testArt)
        .setSourceId(new byte[]{1})
        .build();
    RunRecordDetail hiddenRun = RunRecordDetail.builder()
        .setProgramRunId(hiddenWf.run(RunIds.generate()))
        .setStartTime(101L)
        .setStatus(ProgramRunStatus.COMPLETED)
        .setArtifactId(testArt)
        .setSourceId(new byte[]{2})
        .build();
    when(heartbeatService.scan(anyLong(), anyLong(), anySet()))
        .thenReturn(Arrays.asList(visibleRun, hiddenRun));

    long futureStart = TimeUnit.MILLISECONDS.toSeconds(System.currentTimeMillis()) + 300L;
    ProgramSchedule visibleSched = new ProgramSchedule("s1", "desc", visibleWf,
        Collections.emptyMap(), new TimeTrigger("* * * * *"), Collections.emptyList());
    ProgramSchedule hiddenSched = new ProgramSchedule("s2", "desc", hiddenWf,
        Collections.emptyMap(), new TimeTrigger("* * * * *"), Collections.emptyList());
    when(scheduler.listSchedules(eq(ns1), any(Predicate.class)))
        .thenReturn(Arrays.asList(visibleSched, hiddenSched));
    when(timeSchedulerService.getAllScheduledRunTimes(eq(visibleWf), any(), anyLong(), anyLong()))
        .thenReturn(Collections.singletonList(
            new ScheduledRuntime("s1", TimeUnit.SECONDS.toMillis(futureStart + 60L))));

    MockResponder okResponder = new MockResponder();
    handler.readDashboardDetail(mock(FullHttpRequest.class), okResponder,
        futureStart, 600, Collections.singleton("ns1"));
    Assert.assertEquals(HttpResponseStatus.OK, okResponder.getStatus());
    String body = okResponder.getResponseContentAsString();
    Assert.assertTrue("Visible program run/schedule must be present: " + body,
        body.contains("visibleApp"));
    Assert.assertFalse("Hidden program run/schedule must be filtered out: " + body,
        body.contains("hiddenApp"));
    verify(timeSchedulerService, never())
        .getAllScheduledRunTimes(eq(hiddenWf), any(), anyLong(), anyLong());
  }

  private static int httpCall(InetSocketAddress addr, String method, String path)
      throws Exception {
    URL url = new URL("http", addr.getHostName(), addr.getPort(), path);
    HttpURLConnection conn = (HttpURLConnection) url.openConnection();
    conn.setRequestMethod(method);
    try {
      return conn.getResponseCode();
    } finally {
      conn.disconnect();
    }
  }

  private static void assertUnauthorized(ThrowingRunnable action) throws Exception {
    try {
      action.run();
      Assert.fail("Expected UnauthorizedException");
    } catch (UnauthorizedException expected) {
      // expected
    }
  }

  @FunctionalInterface
  private interface ThrowingRunnable {
    void run() throws Exception;
  }

  private static final class StubContextAccessEnforcer implements ContextAccessEnforcer {

    private final Map<EntityId, Set<Permission>> grants = new HashMap<>();
    private final Set<String> parentGrants = new HashSet<>();

    void grant(EntityId entity, Permission permission) {
      grants.computeIfAbsent(entity, k -> new HashSet<>()).add(permission);
    }

    void grantOnParent(EntityType entityType, EntityId parentId, Permission permission) {
      parentGrants.add(entityType + "|" + parentId + "|" + permission);
    }

    @Override
    public void enforce(EntityId entity, Permission permission) throws UnauthorizedException {
      enforce(entity, Collections.singleton(permission));
    }

    @Override
    public void enforce(EntityId entity, Set<? extends Permission> permissions)
        throws UnauthorizedException {
      Authorizable.fromEntityId(entity);
      Set<Permission> allowed = grants.getOrDefault(entity, Collections.emptySet());
      if (!allowed.containsAll(permissions)) {
        throw new UnauthorizedException(TEST_PRINCIPAL, permissions, entity);
      }
    }

    @Override
    public void enforceOnParent(EntityType entityType, EntityId parentId, Permission permission)
        throws UnauthorizedException {
      Authorizable.fromEntityId(parentId, entityType);
      if (!parentGrants.contains(entityType + "|" + parentId + "|" + permission)) {
        throw new UnauthorizedException(
            TEST_PRINCIPAL, Collections.singleton(permission), parentId);
      }
    }

    @Override
    public Set<? extends EntityId> isVisible(Set<? extends EntityId> entityIds) {
      Set<EntityId> visible = new HashSet<>();
      for (EntityId entityId : entityIds) {
        Authorizable.fromEntityId(entityId);
        if (!grants.getOrDefault(entityId, Collections.emptySet()).isEmpty()) {
          visible.add(entityId);
        }
      }
      return visible;
    }
  }

  private static final class InMemoryContextAccessEnforcer implements ContextAccessEnforcer {

    private final InMemoryAccessControllerV2 accessController;

    private InMemoryContextAccessEnforcer(InMemoryAccessControllerV2 accessController) {
      this.accessController = accessController;
    }

    @Override
    public void enforce(EntityId entity, Permission permission) throws UnauthorizedException {
      accessController.enforce(entity, TEST_PRINCIPAL, permission);
    }

    @Override
    public void enforce(EntityId entity, Set<? extends Permission> permissions)
        throws UnauthorizedException {
      accessController.enforce(entity, TEST_PRINCIPAL, permissions);
    }

    @Override
    public void enforceOnParent(EntityType entityType, EntityId parentId, Permission permission)
        throws UnauthorizedException {
      accessController.enforceOnParent(entityType, parentId, TEST_PRINCIPAL, permission);
    }

    @Override
    public Set<? extends EntityId> isVisible(Set<? extends EntityId> entityIds) {
      Set<EntityId> visible = new HashSet<>();
      for (Map.Entry<? extends EntityId, AuthorizationResponse> entry
          : accessController.isVisible(entityIds, TEST_PRINCIPAL).entrySet()) {
        if (entry.getValue().isAuthorized()
            == AuthorizationResponse.AuthorizationStatus.AUTHORIZED) {
          visible.add(entry.getKey());
        }
      }
      return visible;
    }
  }
}
