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

package io.cdap.cdap.internal.app.preview;

import static org.mockito.Matchers.any;
import static org.mockito.Matchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import com.google.gson.Gson;
import io.cdap.cdap.api.artifact.ArtifactSummary;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.app.preview.DataTracerFactory;
import io.cdap.cdap.app.preview.PreviewDataPublisher;
import io.cdap.cdap.app.preview.PreviewMessage;
import io.cdap.cdap.app.preview.PreviewRequest;
import io.cdap.cdap.app.preview.PreviewRequestQueue;
import io.cdap.cdap.app.preview.PreviewStatus;
import io.cdap.cdap.app.runtime.ProgramRuntimeService;
import io.cdap.cdap.app.store.preview.PreviewStore;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.app.RunIds;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.namespace.NamespaceAdmin;
import io.cdap.cdap.data2.datafabric.dataset.service.DatasetService;
import io.cdap.cdap.data2.datafabric.dataset.service.executor.DatasetOpExecutorService;
import io.cdap.cdap.data2.dataset2.DatasetFramework;
import io.cdap.cdap.data2.dataset2.lib.table.leveldb.LevelDBTableService;
import io.cdap.cdap.internal.app.runtime.SystemArguments;
import io.cdap.cdap.internal.app.services.ApplicationLifecycleService;
import io.cdap.cdap.internal.app.services.ProgramLifecycleService;
import io.cdap.cdap.internal.app.services.ProgramNotificationSubscriberService;
import io.cdap.cdap.internal.app.services.ProgramStopSubscriberService;
import io.cdap.cdap.logging.appender.LogAppenderInitializer;
import io.cdap.cdap.messaging.spi.MessagingService;
import io.cdap.cdap.metadata.PreferencesFetcher;
import io.cdap.cdap.proto.PreferencesDetail;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.proto.artifact.AppRequest;
import io.cdap.cdap.proto.artifact.preview.PreviewConfig;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramId;
import io.cdap.cdap.security.authorization.AccessControllerInstantiator;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.spi.data.StructuredTableAdmin;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.tephra.TransactionSystemClient;
import org.apache.twill.discovery.DiscoveryServiceClient;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.ArgumentCaptor;

/**
 * Unit tests for preview JVM option validation in {@link DefaultPreviewManager} and
 * {@link DefaultPreviewRunner}.
 */
public class PreviewJvmOptsTest {

  private static final Gson GSON = new Gson();
  private static final String MALICIOUS_OPTS = "-XX:OnOutOfMemoryError=/bin/id";

  @Rule
  public TemporaryFolder tmpFolder = new TemporaryFolder();

  private PreviewRequestQueue previewRequestQueue;
  private DefaultPreviewManager previewManager;

  @Before
  public void setUp() {
    previewRequestQueue = mock(PreviewRequestQueue.class);
    previewManager = new DefaultPreviewManager(
        mock(DiscoveryServiceClient.class),
        mock(DatasetFramework.class),
        mock(TransactionSystemClient.class),
        mock(AccessControllerInstantiator.class),
        mock(AccessEnforcer.class),
        mock(AuthenticationContext.class),
        mock(LevelDBTableService.class),
        CConfiguration.create(),
        new Configuration(),
        SConfiguration.create(),
        previewRequestQueue,
        mock(PreviewStore.class),
        mock(PreviewRunStopper.class),
        mock(MessagingService.class),
        mock(PreviewDataCleanupService.class),
        mock(MetricsCollectionService.class),
        mock(CredentialCipherService.class)) {
      @Override
      protected void startUp() {
        // no-op for unit test
      }

      @Override
      protected void shutDown() {
        // no-op for unit test
      }
    };
    previewManager.startAsync().awaitRunning();
  }

  @Test
  public void testPreviewManagerStartRejectsUnscopedMaliciousJvmOpts() throws Exception {
    AppRequest<?> request = createPreviewAppRequest(
        ImmutableMap.of(SystemArguments.JVM_OPTS, MALICIOUS_OPTS));
    try {
      previewManager.start(NamespaceId.DEFAULT, request);
      Assert.fail("Expected BadRequestException");
    } catch (BadRequestException expected) {
      Assert.assertTrue(expected.getMessage().contains(MALICIOUS_OPTS));
      Assert.assertTrue(expected.getMessage().contains(SystemArguments.JVM_OPTS));
    }
    verify(previewRequestQueue, never()).add(any());
  }

  @Test
  public void testPreviewManagerStartRejectsScopedMaliciousJvmOpts() throws Exception {
    String scopedKey = "spark.*." + SystemArguments.JVM_OPTS;
    AppRequest<?> request = createPreviewAppRequest(
        ImmutableMap.of(scopedKey, "-javaagent:/tmp/evil.jar"));
    try {
      previewManager.start(NamespaceId.DEFAULT, request);
      Assert.fail("Expected BadRequestException");
    } catch (BadRequestException expected) {
      Assert.assertTrue(expected.getMessage().contains("-javaagent:/tmp/evil.jar"));
      Assert.assertTrue(expected.getMessage().contains(scopedKey));
    }
    verify(previewRequestQueue, never()).add(any());
  }

  @Test
  public void testPreviewManagerStartAllowsValidJvmOpts() throws Exception {
    AppRequest<?> request = createPreviewAppRequest(
        ImmutableMap.of(SystemArguments.JVM_OPTS, "-Duser.timezone=UTC -Dfile.encoding=UTF-8"));
    ApplicationId previewId = previewManager.start(NamespaceId.DEFAULT, request);
    Assert.assertNotNull(previewId);
    verify(previewRequestQueue).add(any(PreviewRequest.class));
  }

  @Test
  public void testPreviewRunnerTerminatesWithRunFailedWhenPrepareStartRejectsJvmOpts()
      throws Exception {
    CConfiguration cConf = CConfiguration.create();
    Path localDataDir = tmpFolder.newFolder("preview-data").toPath();
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, localDataDir.toString());
    Path previewIdDir = localDataDir.resolve("previewid");
    Files.createDirectories(previewIdDir);

    PreviewDataPublisher publisher = mock(PreviewDataPublisher.class);
    ProgramLifecycleService programLifecycleService = mock(ProgramLifecycleService.class);
    ProgramRuntimeService programRuntimeService = mock(ProgramRuntimeService.class);
    PreferencesFetcher preferencesFetcher = mock(PreferencesFetcher.class);

    ApplicationId previewApp = NamespaceId.DEFAULT.app(RunIds.generate().getId());
    ProgramId programId = previewApp.workflow("DataPipelineWorkflow");
    Map<String, String> legacyInvalidProps =
        ImmutableMap.of(SystemArguments.JVM_OPTS, MALICIOUS_OPTS);
    when(preferencesFetcher.get(eq(programId), eq(true)))
        .thenReturn(new PreferencesDetail(legacyInvalidProps, 0L, true));
    BadRequestException validationError = new BadRequestException(
        "JVM option '" + MALICIOUS_OPTS + "' is not allowed in " + SystemArguments.JVM_OPTS + ".");
    when(programLifecycleService.prepareStart(eq(programId), any(), eq(false), eq(true)))
        .thenThrow(validationError);

    DefaultPreviewRunner runner = new DefaultPreviewRunner(
        mock(MessagingService.class),
        mock(DatasetOpExecutorService.class),
        mock(DatasetService.class),
        mock(LogAppenderInitializer.class),
        mock(ApplicationLifecycleService.class),
        programRuntimeService,
        programLifecycleService,
        publisher,
        mock(DataTracerFactory.class),
        mock(NamespaceAdmin.class),
        mock(MetricsCollectionService.class),
        mock(ProgramNotificationSubscriberService.class),
        mock(ProgramStopSubscriberService.class),
        mock(LevelDBTableService.class),
        mock(StructuredTableAdmin.class),
        cConf,
        preferencesFetcher);

    PreviewRequest previewRequest = new PreviewRequest(
        programId, createPreviewAppRequest(Collections.emptyMap()), null);
    try {
      runner.startPreview(previewRequest);
      Assert.fail("Expected BadRequestException");
    } catch (BadRequestException expected) {
      Assert.assertSame(validationError, expected);
    }

    // Verify program runtime was never invoked and marker file was cleaned up
    verify(programRuntimeService, never()).run(any(), any(), any());
    Assert.assertFalse("Preview ID marker file must be deleted on RUN_FAILED",
        Files.exists(previewIdDir.resolve(previewApp.getApplication())));

    // Verify RUN_FAILED status was published with the BadRequestException cause
    ArgumentCaptor<PreviewMessage> msgCaptor = ArgumentCaptor.forClass(PreviewMessage.class);
    verify(publisher, atLeast(2)).publish(eq(previewApp), msgCaptor.capture());
    List<PreviewMessage> messages = msgCaptor.getAllValues();
    PreviewMessage lastMsg = messages.get(messages.size() - 1);
    Assert.assertEquals(PreviewMessage.Type.STATUS, lastMsg.getType());
    PreviewStatus finalStatus = lastMsg.getPayload(GSON, PreviewStatus.class);
    Assert.assertEquals(PreviewStatus.Status.RUN_FAILED, finalStatus.getStatus());
    Assert.assertNotNull(finalStatus.getThrowable());
    Assert.assertTrue(finalStatus.getThrowable().getMessage().contains(MALICIOUS_OPTS));
  }

  private AppRequest<?> createPreviewAppRequest(Map<String, String> runtimeArgs) {
    PreviewConfig previewConfig = new PreviewConfig(
        "DataPipelineWorkflow", ProgramType.WORKFLOW, runtimeArgs, 1);
    return new AppRequest<>(
        new ArtifactSummary("cdap-data-pipeline", "1.0.0"), null, previewConfig);
  }
}
