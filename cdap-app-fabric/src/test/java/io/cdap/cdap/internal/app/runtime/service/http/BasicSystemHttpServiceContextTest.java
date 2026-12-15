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

package io.cdap.cdap.internal.app.runtime.service.http;

import io.cdap.cdap.api.app.ApplicationSpecification;
import io.cdap.cdap.api.artifact.ArtifactManager;
import io.cdap.cdap.api.metadata.MetadataReader;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.api.security.store.SecureStore;
import io.cdap.cdap.api.security.store.SecureStoreData;
import io.cdap.cdap.api.security.store.SecureStoreInfo;
import io.cdap.cdap.api.security.store.SecureStoreManager;
import io.cdap.cdap.api.security.store.SecureStoreMetadata;
import io.cdap.cdap.app.program.Program;
import io.cdap.cdap.common.app.RunIds;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.http.DefaultCallerIdentityAccessor;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.internal.remote.RemoteTaskExecutorFactory;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.common.namespace.NamespaceQueryAdmin;
import io.cdap.cdap.common.security.auth.CallerIdentityAccessor;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.data2.dataset2.DatasetFramework;
import io.cdap.cdap.data2.metadata.writer.FieldLineageWriter;
import io.cdap.cdap.data2.metadata.writer.MetadataPublisher;
import io.cdap.cdap.internal.app.runtime.AppStateStoreProvider;
import io.cdap.cdap.internal.app.runtime.BasicArguments;
import io.cdap.cdap.internal.app.runtime.ProgramOptionConstants;
import io.cdap.cdap.internal.app.runtime.SimpleProgramOptions;
import io.cdap.cdap.internal.app.runtime.artifact.PluginFinder;
import io.cdap.cdap.messaging.spi.MessagingService;
import io.cdap.cdap.metadata.PreferencesFetcher;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.proto.id.ArtifactId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.authorization.ContextAccessEnforcer;
import io.cdap.cdap.spi.data.transaction.TransactionRunner;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.tephra.TransactionSystemClient;
import org.apache.twill.discovery.DiscoveryServiceClient;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

/**
 * Security unit tests for {@link BasicSystemHttpServiceContext#getSystemSecureStore()} and
 * {@link BasicSystemHttpServiceContext#getSystemSecureStoreManager()}.
 */
public class BasicSystemHttpServiceContextTest {

  @Test
  public void testNonSystemServiceCannotAccessSystemSecureStore() {
    SecureStore store = Mockito.mock(SecureStore.class);
    SecureStoreManager manager = Mockito.mock(SecureStoreManager.class);
    BasicSystemHttpServiceContext userContext = createContext(
        NamespaceId.DEFAULT.app("userApp").service("userSvc"), store, manager);

    try {
      userContext.getSystemSecureStore();
      Assert.fail("Expected IllegalStateException for non-system service");
    } catch (IllegalStateException expected) {
      // expected
    }
    try {
      userContext.getSystemSecureStoreManager();
      Assert.fail("Expected IllegalStateException for non-system service");
    } catch (IllegalStateException expected) {
      // expected
    }
  }

  @Test
  public void testSystemSecureStoreEnforcesSystemTargetNamespaceAndClearsCallerContext()
      throws Exception {
    CallerIdentityAccessor accessor = new DefaultCallerIdentityAccessor();
    AtomicReference<String> observedUserId = new AtomicReference<>();
    AtomicReference<Credential> observedCredential = new AtomicReference<>();
    AtomicReference<Boolean> observedRequestThread = new AtomicReference<>();
    SecureStore store = Mockito.mock(SecureStore.class);
    Mockito.when(store.getData(Mockito.anyString(), Mockito.anyString())).thenAnswer(inv -> {
      observedUserId.set(SecurityRequestContext.getUserId());
      observedCredential.set(SecurityRequestContext.getUserCredential());
      observedRequestThread.set(accessor.isRequestThread());
      return "client-secret".getBytes(StandardCharsets.UTF_8);
    });
    Mockito.when(store.getStoreInfo()).thenAnswer(inv -> {
      observedUserId.set(SecurityRequestContext.getUserId());
      observedCredential.set(SecurityRequestContext.getUserCredential());
      observedRequestThread.set(accessor.isRequestThread());
      return new SecureStoreInfo(EnumSet.of(SecureStoreInfo.Capability.SECRET_LEASING));
    });
    Mockito.when(store.get(Mockito.anyString(), Mockito.anyString())).thenReturn(
        new SecureStoreData(
            new SecureStoreMetadata("k", "d", 1L, Collections.emptyMap()),
            "v".getBytes(StandardCharsets.UTF_8)));

    SecureStoreManager manager = Mockito.mock(SecureStoreManager.class);
    Mockito.when(manager.acquireLease(
        Mockito.anyString(), Mockito.anyString(), Mockito.anyLong(), Mockito.anyString()))
        .thenAnswer(inv -> {
          observedUserId.set(SecurityRequestContext.getUserId());
          observedCredential.set(SecurityRequestContext.getUserCredential());
          observedRequestThread.set(accessor.isRequestThread());
          return true;
        });
    Mockito.when(manager.releaseLease(
        Mockito.anyString(), Mockito.anyString(), Mockito.anyString()))
        .thenAnswer(inv -> {
          observedUserId.set(SecurityRequestContext.getUserId());
          observedCredential.set(SecurityRequestContext.getUserCredential());
          observedRequestThread.set(accessor.isRequestThread());
          return true;
        });

    BasicSystemHttpServiceContext sysContext = createContext(
        NamespaceId.SYSTEM.app("pipeline").service("studio"), store, manager);
    SecureStore systemStore = sysContext.getSystemSecureStore();
    SecureStoreManager systemManager = sysContext.getSystemSecureStoreManager();

    // Non-system target namespaces MUST be rejected immediately
    try {
      systemStore.getData("default", "secret");
      Assert.fail("Expected IllegalArgumentException for non-system target namespace");
    } catch (IllegalArgumentException expected) {
      // expected
    }
    try {
      systemManager.put("default", "secret", "val", "desc", Collections.emptyMap());
      Assert.fail("Expected IllegalArgumentException for non-system target namespace");
    } catch (IllegalArgumentException expected) {
      // expected
    }
    try {
      systemManager.acquireLease("default", "secret", 1000L, "holder");
      Assert.fail("Expected IllegalArgumentException for non-system target namespace");
    } catch (IllegalArgumentException expected) {
      // expected
    }
    Mockito.verifyNoInteractions(store, manager);

    // Ambient RUNTIME request caller must be cleared to SYSTEM during delegation and restored
    Credential runtimeCred = new Credential("rt-token", Credential.CredentialType.INTERNAL);
    String prevUser = SecurityRequestContext.getUserId();
    Credential prevCred = SecurityRequestContext.getUserCredential();
    SecurityRequestContext.setUserId("runtime");
    SecurityRequestContext.setUserCredential(runtimeCred);
    try {
      byte[] data = systemStore.getData(NamespaceId.SYSTEM.getNamespace(), "oauthclientcreds-gh");
      Assert.assertEquals("client-secret", new String(data, StandardCharsets.UTF_8));
      Assert.assertNull("Caller userId must be cleared during system delegation",
          observedUserId.get());
      Assert.assertNull("Caller credential must be cleared during system delegation",
          observedCredential.get());
      Assert.assertEquals(Boolean.FALSE, observedRequestThread.get());
      Assert.assertEquals("runtime", SecurityRequestContext.getUserId());
      Assert.assertEquals(runtimeCred, SecurityRequestContext.getUserCredential());

      Assert.assertTrue(systemStore.getStoreInfo().getCapabilities()
          .contains(SecureStoreInfo.Capability.SECRET_LEASING));
      Assert.assertNull(observedUserId.get());
      Assert.assertNull(observedCredential.get());

      Assert.assertTrue(systemManager.acquireLease(
          NamespaceId.SYSTEM.getNamespace(), "oauthrefreshtoken-gh-c1", 5000L, "holder-1"));
      Assert.assertNull(observedUserId.get());
      Assert.assertNull(observedCredential.get());
      Assert.assertEquals("runtime", SecurityRequestContext.getUserId());
      Assert.assertEquals(runtimeCred, SecurityRequestContext.getUserCredential());

      Assert.assertTrue(systemManager.releaseLease(
          NamespaceId.SYSTEM.getNamespace(), "oauthrefreshtoken-gh-c1", "holder-1"));
      Assert.assertNull(observedUserId.get());
      Assert.assertNull(observedCredential.get());
      Assert.assertEquals("runtime", SecurityRequestContext.getUserId());
      Assert.assertEquals(runtimeCred, SecurityRequestContext.getUserCredential());
    } finally {
      SecurityRequestContext.setUserId(prevUser);
      SecurityRequestContext.setUserCredential(prevCred);
    }
  }

  @Test
  public void testGetDelegatedNamespaceOnlyForWorkerDelegatedExternalUserOnSystemService() {
    AtomicReference<VerifiedCaller> currentCaller = new AtomicReference<>();
    CallerIdentityAccessor accessor = new CallerIdentityAccessor() {
      @Override
      public Optional<VerifiedCaller> getVerifiedCaller() {
        return Optional.ofNullable(currentCaller.get());
      }

      @Override
      public boolean isRequestThread() {
        return currentCaller.get() != null;
      }
    };

    BasicSystemHttpServiceContext sysContext = createContext(
        NamespaceId.SYSTEM.app("pipeline").service("studio"),
        Mockito.mock(SecureStore.class),
        Mockito.mock(SecureStoreManager.class),
        accessor);
    BasicSystemHttpServiceContext userContext = createContext(
        NamespaceId.DEFAULT.app("userApp").service("userSvc"),
        Mockito.mock(SecureStore.class),
        Mockito.mock(SecureStoreManager.class),
        accessor);

    // No active caller
    Assert.assertEquals(Optional.empty(), sysContext.getDelegatedNamespace());

    // Worker-delegated EXTERNAL_USER (TASK_WORKER and PREVIEW_RUNNER) with non-system namespace
    currentCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
        .setDelegatedViaWorker(WorkerScope.TASK_WORKER)
        .setBoundNamespace("ns1")
        .build());
    Assert.assertEquals(Optional.of("ns1"), sysContext.getDelegatedNamespace());
    Assert.assertEquals(Optional.empty(), userContext.getDelegatedNamespace());

    currentCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
        .setDelegatedViaWorker(WorkerScope.PREVIEW_RUNNER)
        .setBoundNamespace(" ns2 ")
        .build());
    Assert.assertEquals(Optional.of("ns2"), sysContext.getDelegatedNamespace());

    // Direct EXTERNAL_USER (not worker-delegated) must return empty
    currentCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice").build());
    Assert.assertEquals(Optional.empty(), sysContext.getDelegatedNamespace());

    // SYSTEM, RUNTIME, TASK_DELEGATION, and TASK_WORKER role callers must return empty
    currentCaller.set(new VerifiedCaller.Builder(CallerTrustTier.SYSTEM, "cdap").build());
    Assert.assertEquals(Optional.empty(), sysContext.getDelegatedNamespace());

    currentCaller.set(new VerifiedCaller.Builder(CallerTrustTier.RUNTIME, "runtime")
        .setBoundRunId(new NamespaceId("ns1").app("a").spark("s").run("r1"))
        .build());
    Assert.assertEquals(Optional.empty(), sysContext.getDelegatedNamespace());

    currentCaller.set(new VerifiedCaller.Builder(CallerTrustTier.TASK_DELEGATION, "task-delegation")
        .setDelegatedViaWorker(WorkerScope.TASK_WORKER)
        .setBoundNamespace("ns1")
        .setTaskId("t1")
        .setReadOnlyDelegation(true)
        .build());
    Assert.assertEquals(Optional.empty(), sysContext.getDelegatedNamespace());

    currentCaller.set(new VerifiedCaller.Builder(CallerTrustTier.TASK_WORKER, "task-worker")
        .setBoundNamespace("ns1")
        .setPodId("pod-1")
        .build());
    Assert.assertEquals(Optional.empty(), sysContext.getDelegatedNamespace());

    // Blank, missing, or "system" (case-insensitive) bound namespaces must return empty
    for (String disallowed : new String[] {null, "", "   ", "system", "SYSTEM", "System"}) {
      currentCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
          .setDelegatedViaWorker(WorkerScope.TASK_WORKER)
          .setBoundNamespace(disallowed)
          .build());
      Assert.assertEquals("Disallowed bound namespace: " + disallowed,
          Optional.empty(), sysContext.getDelegatedNamespace());
    }
  }

  private BasicSystemHttpServiceContext createContext(ProgramId programId,
      SecureStore secureStore, SecureStoreManager secureStoreManager) {
    return createContext(programId, secureStore, secureStoreManager,
        new DefaultCallerIdentityAccessor());
  }

  private BasicSystemHttpServiceContext createContext(ProgramId programId,
      SecureStore secureStore, SecureStoreManager secureStoreManager,
      CallerIdentityAccessor callerIdentityAccessor) {
    ApplicationSpecification appSpec = Mockito.mock(ApplicationSpecification.class);
    Mockito.when(appSpec.getPlugins()).thenReturn(Collections.emptyMap());
    Program program = Mockito.mock(Program.class);
    Mockito.when(program.getId()).thenReturn(programId);
    Mockito.when(program.getType()).thenReturn(ProgramType.SERVICE);
    Mockito.when(program.getClassLoader()).thenReturn(getClass().getClassLoader());
    Mockito.when(program.getApplicationSpecification()).thenReturn(appSpec);
    Mockito.when(program.getNamespaceId()).thenReturn(programId.getNamespace());
    Mockito.when(program.getApplicationId()).thenReturn(programId.getApplication());

    ArtifactId artifactId = programId.getNamespaceId().artifact("test-art", "1.0.0");
    Map<String, String> systemArgs = new HashMap<>();
    systemArgs.put(ProgramOptionConstants.RUN_ID, RunIds.generate().getId());
    systemArgs.put(ProgramOptionConstants.ARTIFACT_ID, String.join(":", artifactId.toIdParts()));
    SimpleProgramOptions programOptions = new SimpleProgramOptions(
        programId, new BasicArguments(systemArgs), new BasicArguments());

    MetricsCollectionService metrics = new NoOpMetricsCollectionService();
    return new BasicSystemHttpServiceContext(
        program,
        programOptions,
        CConfiguration.create(),
        null,
        0,
        new AtomicInteger(1),
        metrics,
        Mockito.mock(DatasetFramework.class),
        Mockito.mock(DiscoveryServiceClient.class),
        Mockito.mock(TransactionSystemClient.class),
        null,
        secureStore,
        secureStoreManager,
        Mockito.mock(MessagingService.class),
        Mockito.mock(ArtifactManager.class),
        Mockito.mock(MetadataReader.class),
        Mockito.mock(MetadataPublisher.class),
        Mockito.mock(NamespaceQueryAdmin.class),
        Mockito.mock(PluginFinder.class),
        Mockito.mock(FieldLineageWriter.class),
        Mockito.mock(TransactionRunner.class),
        Mockito.mock(PreferencesFetcher.class),
        Mockito.mock(RemoteClientFactory.class),
        Mockito.mock(ContextAccessEnforcer.class),
        Mockito.mock(AppStateStoreProvider.class),
        Mockito.mock(RemoteTaskExecutorFactory.class),
        callerIdentityAccessor);
  }
}
