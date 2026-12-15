/*
 * Copyright © 2021-2023 Cask Data, Inc.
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

package io.cdap.cdap.common.internal.remote;

import com.google.common.util.concurrent.Service;
import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.name.Names;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.api.metrics.MetricsContext;
import io.cdap.cdap.api.service.worker.RemoteExecutionException;
import io.cdap.cdap.api.service.worker.RunnableTask;
import io.cdap.cdap.api.service.worker.RunnableTaskContext;
import io.cdap.cdap.api.service.worker.RunnableTaskRequest;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.discovery.URIScheme;
import io.cdap.cdap.common.encryption.AeadCipher;
import io.cdap.cdap.common.encryption.AeadCredentialCipherService;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.FakeAeadCipher;
import io.cdap.cdap.common.encryption.UnwrappedWorkerCredential;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.http.CommonNettyHttpServiceBuilder;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.common.security.auth.ChannelAuthenticationMode;
import io.cdap.cdap.common.security.auth.ServiceEndpointAuthPolicy;
import io.cdap.cdap.common.security.auth.TaskDelegationTokenIssuer;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.cdap.security.spi.encryption.CipherException;
import io.cdap.http.ChannelPipelineModifier;
import io.cdap.http.NettyHttpService;
import io.netty.channel.ChannelPipeline;
import io.netty.handler.codec.http.HttpContentDecompressor;
import io.netty.handler.codec.http.HttpHeaders;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.conf.Configuration;
import org.apache.twill.common.Cancellable;
import org.apache.twill.discovery.InMemoryDiscoveryService;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Tests for RemoteTaskExecutor
 */
public class RemoteTaskExecutorTest {

  private static RemoteClientFactory remoteClientFactory;
  private static CConfiguration cConf;
  private static NettyHttpService httpService;
  private static InMemoryDiscoveryService discoveryService;
  private static AeadCipher mockAeadCipher;
  private static volatile HttpHeaders lastRequestHeaders;
  private static CredentialCipherService cipherService;
  Map<Map<String, String>, Map<String, Long>> metricCollectors;
  private MetricsCollectionService mockMetricsCollector;
  private Cancellable registered;

  @BeforeClass
  public static void init() throws Exception {
    cConf = CConfiguration.create();
    discoveryService = new InMemoryDiscoveryService();
    mockAeadCipher = createMockAeadCipher();
    cipherService = Guice.createInjector(
        new ConfigModule(cConf, new Configuration(), SConfiguration.create()),
        new UserCredentialAeadEncryptionModule())
        .getInstance(CredentialCipherService.class);
    remoteClientFactory = new RemoteClientFactory(discoveryService, new NoOpInternalAuthenticator());
    InMemoryDiscoveryService discoveryService = new InMemoryDiscoveryService();
    httpService = new CommonNettyHttpServiceBuilder(cConf, "test",
        new NoOpMetricsCollectionService(), ChannelAuthenticationMode.LOOPBACK_LOCAL,
        new ServiceEndpointAuthPolicy(), null, auditLogContexts -> {})
      .setHttpHandlers(
        new TaskWorkerHttpHandlerInternal(cConf, discoveryService, discoveryService, className -> {
        }, new NoOpMetricsCollectionService(), request -> {
          lastRequestHeaders = request.headers().copy();
          return HttpResponseStatus.OK;
        })
      )
      .setChannelPipelineModifier(new ChannelPipelineModifier() {
        @Override
        public void modify(ChannelPipeline pipeline) {
          pipeline.addAfter("compressor", "decompressor", new HttpContentDecompressor());
        }
      })
      .build();
    cConf.setInt(Constants.ArtifactLocalizer.PORT, -1);
    httpService.start();
  }

  @Before
  public void beforeTest() {
    lastRequestHeaders = null;
    metricCollectors = new HashMap<>();
    mockMetricsCollector = createMockMetricsCollectionService();
    mockMetricsCollector.startAsync().awaitRunning();
    registered = discoveryService.register(URIScheme.createDiscoverable(Constants.Service.TASK_WORKER, httpService));
  }

  private static AeadCipher createMockAeadCipher() {
    return new AeadCipher() {
      @Override
      public byte[] encrypt(byte[] plainData, byte[] associatedData) throws CipherException {
        return new byte[0];
      }

      @Override
      public byte[] decrypt(byte[] cipherData, byte[] associatedData) throws CipherException {
        return new byte[0];
      }
    };
  }

  private MetricsCollectionService createMockMetricsCollectionService() {
    return new MetricsCollectionService() {

      @Override
      public Service startAsync() {
        return this;
      }

      @Override
      public void awaitRunning() {
      }

      @Override
      public void awaitRunning(long timeout, TimeUnit unit) {
      }

      @Override
      public boolean isRunning() {
        return false;
      }

      @Override
      public State state() {
        return null;
      }

      @Override
      public Service stopAsync() {
        return this;
      }

      @Override
      public void awaitTerminated() {
      }

      @Override
      public void awaitTerminated(long timeout, TimeUnit unit) {
      }

      @Override
      public Throwable failureCause() {
        return null;
      }

      @Override
      public void addListener(final Listener listener, final Executor executor) {}

      @Override
      public MetricsContext getContext(Map<String, String> context) {
        return new MetricsContext() {
          @Override
          public void increment(String metricName, long value) {
            metricCollectors.putIfAbsent(context, new HashMap<>());
            metricCollectors.get(context).merge(metricName, value, Long::sum);
          }

          @Override
          public void gauge(String metricName, long value) {
            metricCollectors.putIfAbsent(context, new HashMap<>());
            metricCollectors.get(context).put(metricName, value);
          }

          @Override
          public void event(String metricName, long value) {
            // no-op
          }

          @Override
          public MetricsContext childContext(Map<String, String> tags) {
            return this;
          }

          @Override
          public MetricsContext childContext(String tagName, String tagValue) {
            return this;
          }

          @Override
          public Map<String, String> getTags() {
            return Collections.emptyMap();
          }
        };
      }
    };
  }

  @After
  public void afterTest() {
    registered.cancel();
  }

  @AfterClass
  public static void cleanup() throws Exception {
    httpService.stop();
  }

  @Test
  public void testFailedMetrics() throws Exception {
    RemoteTaskExecutor remoteTaskExecutor = new DefaultRemoteTaskExecutorFactory(
        cConf, mockMetricsCollector, remoteClientFactory, cipherService)
        .create(RemoteTaskExecutor.Type.TASK_WORKER);
    RunnableTaskRequest runnableTaskRequest = RunnableTaskRequest.getBuilder(InValidRunnableClass.class.getName()).
      withParam("param").withNamespace("testNamespace").build();
    try {
      remoteTaskExecutor.runTask(runnableTaskRequest);
    } catch (RemoteExecutionException e) {
      // Exception thrown in the task executor should be in the exception message in the caller
      Assert.assertEquals("Invalid", e.getMessage());
    }
    mockMetricsCollector.stopAsync().awaitTerminated();
    Assert.assertSame(1, metricCollectors.size());

    //check the metrics are present
    Map<String, String> metricKeys = metricCollectors.keySet().iterator().next();
    Map<String, Long> metricValues = metricCollectors.get(metricKeys);
    Assert.assertTrue(hasMetric(metricValues, Constants.Metrics.TaskWorker.CLIENT_REQUEST_LATENCY_MS));
    Assert.assertTrue(hasMetric(metricValues, Constants.Metrics.TaskWorker.CLIENT_REQUEST_COUNT));
    //check the clz tag is set correctly
    Assert.assertEquals(InValidRunnableClass.class.getName(), metricKeys.get("clz"));
  }

  @Test
  public void testSuccessMetrics() throws Exception {
    RemoteTaskExecutor remoteTaskExecutor = new DefaultRemoteTaskExecutorFactory(
        cConf, mockMetricsCollector, remoteClientFactory, cipherService)
        .create(RemoteTaskExecutor.Type.TASK_WORKER);
    RunnableTaskRequest runnableTaskRequest = RunnableTaskRequest.getBuilder(ValidRunnableClass.class.getName()).
      withParam("param").withNamespace("testNamespace").build();
    remoteTaskExecutor.runTask(runnableTaskRequest);
    mockMetricsCollector.stopAsync().awaitTerminated();
    Assert.assertSame(1, metricCollectors.size());

    //check the metrics are present
    Map<String, String> metricsKey = metricCollectors.keySet().iterator().next();
    Map<String, Long> metricsValue = metricCollectors.get(metricsKey);
    Assert.assertTrue(hasMetric(metricsValue, Constants.Metrics.TaskWorker.CLIENT_REQUEST_LATENCY_MS));
    Assert.assertTrue(hasMetric(metricsValue, Constants.Metrics.TaskWorker.CLIENT_REQUEST_COUNT));
    //check the clz tag is set correctly
    Assert.assertEquals(ValidRunnableClass.class.getName(), metricsKey.get("clz"));
  }

  @Test
  public void testRetryMetrics() throws Exception {
    // Remove the service registration
    registered.cancel();
    RemoteTaskExecutor remoteTaskExecutor = new DefaultRemoteTaskExecutorFactory(
        cConf, mockMetricsCollector, remoteClientFactory, cipherService)
        .create(RemoteTaskExecutor.Type.TASK_WORKER);
    RunnableTaskRequest runnableTaskRequest = RunnableTaskRequest.getBuilder(ValidRunnableClass.class.getName()).
      withParam("param").withNamespace("testNamespace").build();
    try {
      remoteTaskExecutor.runTask(runnableTaskRequest);
    } catch (Exception e) {
      // expected
    }
    mockMetricsCollector.stopAsync().awaitTerminated();
    Assert.assertSame(1, metricCollectors.size());

    //check the metrics are present
    Map<String, String> metricsKey = metricCollectors.keySet().iterator().next();
    Map<String, Long> metricsValue = metricCollectors.get(metricsKey);
    Assert.assertTrue(hasMetric(metricsValue, Constants.Metrics.TaskWorker.CLIENT_REQUEST_LATENCY_MS));
    Assert.assertTrue(hasMetric(metricsValue, Constants.Metrics.TaskWorker.CLIENT_REQUEST_COUNT));
    Assert.assertEquals("failure", metricsKey.get(Constants.Metrics.Tag.STATUS));
    int retryCount = Integer.parseInt(metricsKey.get(Constants.Metrics.Tag.TRIES));
    Assert.assertTrue(retryCount > 1);
  }

  @Test
  public void testClientTokenIsDispatchToken() throws Exception {
    CredentialCipherService encryptingCipherService = createEncryptingCipherService();
    Credential userCredential = new Credential("user-token", Credential.CredentialType.EXTERNAL);
    SecurityRequestContext.setUserId("user");
    SecurityRequestContext.setUserCredential(userCredential);
    SecurityRequestContext.setUserIp("127.0.0.1");
    try {
      runTaskWithClientAuth(true, encryptingCipherService);

      Assert.assertEquals(Collections.singletonList("CDAP-Internal dispatch-token"),
          lastRequestHeaders.getAll(Constants.Security.Headers.WORKER_CLIENT_TOKEN));
      // The task still gets the user's worker-wrapped credential and ID.
      String runtimeToken = lastRequestHeaders.get(Constants.Security.Headers.RUNTIME_TOKEN);
      Assert.assertNotNull(runtimeToken);
      Assert.assertTrue(runtimeToken.startsWith("CDAP-External-Encrypted w1:TW:"));
      UnwrappedWorkerCredential unwrapped = encryptingCipherService.unwrapForWorker(
          "user", runtimeToken.substring("CDAP-External-Encrypted ".length()));
      Assert.assertEquals(WorkerScope.TASK_WORKER, unwrapped.getWorkerScope());
      Assert.assertEquals("testNamespace", unwrapped.getNamespace());
      Assert.assertEquals("user-token", unwrapped.getInnerCredential().getValue());
      Assert.assertEquals("user", lastRequestHeaders.get(Constants.Security.Headers.USER_ID));
      Assert.assertEquals("user", SecurityRequestContext.getUserId());
      Assert.assertSame(userCredential, SecurityRequestContext.getUserCredential());
      Assert.assertEquals("127.0.0.1", SecurityRequestContext.getUserIp());
    } finally {
      SecurityRequestContext.reset();
    }
  }

  @Test
  public void testNoClientTokenWithoutInternalAuth() throws Exception {
    CredentialCipherService encryptingCipherService = createEncryptingCipherService();
    runTaskWithClientAuth(false, encryptingCipherService);

    Assert.assertNull(lastRequestHeaders.get(Constants.Security.Headers.WORKER_CLIENT_TOKEN));
  }

  @Test
  public void testRestoresUserCredentialOnRetryAndFailure() throws Exception {
    CredentialCipherService encryptingCipherService = createEncryptingCipherService();
    InMemoryDiscoveryService retryDiscovery = new InMemoryDiscoveryService();
    Queue<HttpResponseStatus> statuses = new ConcurrentLinkedQueue<>(Arrays.asList(
        HttpResponseStatus.SERVICE_UNAVAILABLE, HttpResponseStatus.OK,
        HttpResponseStatus.FORBIDDEN));
    List<HttpHeaders> capturedHeaders = Collections.synchronizedList(new ArrayList<>());
    NettyHttpService retryService = new CommonNettyHttpServiceBuilder(cConf, "retry-test",
        new NoOpMetricsCollectionService(), ChannelAuthenticationMode.LOOPBACK_LOCAL,
        new ServiceEndpointAuthPolicy(), null, auditLogContexts -> { })
        .setHttpHandlers(new TaskWorkerHttpHandlerInternal(cConf, retryDiscovery, retryDiscovery,
            className -> { }, new NoOpMetricsCollectionService(), request -> {
              capturedHeaders.add(request.headers().copy());
              return statuses.remove();
            }))
        .setChannelPipelineModifier(new ChannelPipelineModifier() {
          @Override
          public void modify(ChannelPipeline pipeline) {
            pipeline.addAfter("compressor", "decompressor", new HttpContentDecompressor());
          }
        })
        .build();
    retryService.start();
    Cancellable retryRegistration = retryDiscovery.register(
        URIScheme.createDiscoverable(Constants.Service.TASK_WORKER, retryService));

    Credential userCredential = new Credential("user-token", Credential.CredentialType.EXTERNAL);
    SecurityRequestContext.setUserId("user");
    SecurityRequestContext.setUserCredential(userCredential);
    SecurityRequestContext.setUserIp("127.0.0.1");
    try {
      CConfiguration authConf = CConfiguration.copy(cConf);
      authConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
      DefaultRemoteTaskExecutorFactory factory = new DefaultRemoteTaskExecutorFactory(
          authConf, mockMetricsCollector,
          new RemoteClientFactory(retryDiscovery, new NoOpInternalAuthenticator()),
          encryptingCipherService);
      factory.setTaskDelegationTokenIssuer(stubTokenIssuer());
      RemoteTaskExecutor remoteTaskExecutor = factory.create(RemoteTaskExecutor.Type.TASK_WORKER);
      RunnableTaskRequest taskRequest = RunnableTaskRequest.getBuilder(
          ValidRunnableClass.class.getName()).withNamespace("testNamespace").build();

      byte[] result = remoteTaskExecutor.runTask(taskRequest);
      Assert.assertEquals("success", new String(result, StandardCharsets.UTF_8));
      Assert.assertEquals(2, capturedHeaders.size());
      for (HttpHeaders headers : capturedHeaders) {
        Assert.assertEquals(Collections.singletonList("CDAP-Internal dispatch-token"),
            headers.getAll(Constants.Security.Headers.WORKER_CLIENT_TOKEN));
        String runtimeToken = headers.get(Constants.Security.Headers.RUNTIME_TOKEN);
        Assert.assertNotNull(runtimeToken);
        Assert.assertTrue(runtimeToken.startsWith("CDAP-External-Encrypted w1:TW:"));
        UnwrappedWorkerCredential unwrapped = encryptingCipherService.unwrapForWorker(
            "user", runtimeToken.substring("CDAP-External-Encrypted ".length()));
        Assert.assertEquals("user-token", unwrapped.getInnerCredential().getValue());
      }
      Assert.assertEquals("user", SecurityRequestContext.getUserId());
      Assert.assertSame(userCredential, SecurityRequestContext.getUserCredential());
      Assert.assertEquals("127.0.0.1", SecurityRequestContext.getUserIp());

      try {
        remoteTaskExecutor.runTask(taskRequest);
        Assert.fail("Expected UnauthorizedException on 403");
      } catch (UnauthorizedException expected) {
        Assert.assertEquals(3, capturedHeaders.size());
        Assert.assertEquals("user", SecurityRequestContext.getUserId());
        Assert.assertSame(userCredential, SecurityRequestContext.getUserCredential());
        Assert.assertEquals("127.0.0.1", SecurityRequestContext.getUserIp());
      }
    } finally {
      SecurityRequestContext.reset();
      retryRegistration.cancel();
      retryService.stop();
    }
  }

  @Test
  public void testTaskWorkerDispatchFailsClosedWithoutTokenIssuerWhenInternalAuthEnabled()
      throws Exception {
    CredentialCipherService encryptingCipherService = createEncryptingCipherService();
    CConfiguration authConf = CConfiguration.copy(cConf);
    authConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    Credential userCredential = new Credential("user-token", Credential.CredentialType.EXTERNAL);
    SecurityRequestContext.setUserId("user");
    SecurityRequestContext.setUserCredential(userCredential);
    try {
      RemoteTaskExecutor executor = new DefaultRemoteTaskExecutorFactory(
          authConf, mockMetricsCollector, remoteClientFactory, encryptingCipherService)
          .create(RemoteTaskExecutor.Type.TASK_WORKER);
      try {
        executor.runTask(RunnableTaskRequest.getBuilder(ValidRunnableClass.class.getName())
            .withNamespace("testNamespace").build());
        Assert.fail("Expected IllegalStateException without TaskDelegationTokenIssuer");
      } catch (IllegalStateException expected) {
        Assert.assertTrue(expected.getMessage().contains("TaskDelegationTokenIssuer"));
      }
      Assert.assertEquals("user", SecurityRequestContext.getUserId());
      Assert.assertSame(userCredential, SecurityRequestContext.getUserCredential());
    } finally {
      SecurityRequestContext.reset();
    }
  }

  private void runTaskWithClientAuth(boolean internalAuthEnabled,
      CredentialCipherService taskCipherService) throws Exception {
    CConfiguration authConf = CConfiguration.copy(cConf);
    authConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, internalAuthEnabled);
    DefaultRemoteTaskExecutorFactory factory = new DefaultRemoteTaskExecutorFactory(
        authConf, mockMetricsCollector, remoteClientFactory, taskCipherService);
    factory.setTaskDelegationTokenIssuer(stubTokenIssuer());
    RemoteTaskExecutor remoteTaskExecutor = factory.create(RemoteTaskExecutor.Type.TASK_WORKER);
    remoteTaskExecutor.runTask(RunnableTaskRequest.getBuilder(ValidRunnableClass.class.getName())
        .withNamespace("testNamespace").build());
  }

  /**
   * Creates a {@link CredentialCipherService} backed by {@link FakeAeadCipher} with encryption
   * enabled for testing worker envelope wrapping.
   */
  private CredentialCipherService createEncryptingCipherService() throws Exception {
    FakeAeadCipher cipher = new FakeAeadCipher();
    cipher.initialize();
    CConfiguration encConf = CConfiguration.copy(cConf);
    encConf.set(Constants.Security.Encryption.USER_CREDENTIAL_ENCRYPTION_CIPHER_NAME, "fake");
    SConfiguration sConf = SConfiguration.create();
    sConf.setBoolean(Constants.Security.Authentication.USER_CREDENTIAL_ENCRYPTION_ENABLED, true);
    return Guice.createInjector(
        new ConfigModule(encConf, new Configuration(), sConf),
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(AeadCipher.class)
                .annotatedWith(Names.named(
                    UserCredentialAeadEncryptionModule.USER_CREDENTIAL_ENCRYPTION))
                .toInstance(cipher);
            bind(CredentialCipherService.class).to(AeadCredentialCipherService.class);
          }
        }).getInstance(CredentialCipherService.class);
  }

  /**
   * Returns a stub {@link TaskDelegationTokenIssuer} returning deterministic delegation and
   * dispatch credentials for unit tests.
   */
  private static TaskDelegationTokenIssuer stubTokenIssuer() {
    return new TaskDelegationTokenIssuer() {
      @Override
      public Credential mintTaskDelegationToken(String taskId, String namespace,
          String onBehalfOfUser, String allowedSecureKey, long ttlMs) {
        return new Credential("delegation-token", Credential.CredentialType.INTERNAL);
      }

      @Override
      public Credential mintTaskDispatchToken(String taskId, String namespace, long ttlMs) {
        return new Credential("dispatch-token", Credential.CredentialType.INTERNAL);
      }

      @Override
      public Credential mintWorkerTokenDispatchToken(String requestId, long ttlMs) {
        return new Credential("token-dispatch-token", Credential.CredentialType.INTERNAL);
      }
    };
  }

  private boolean hasMetric(Map<String, Long> metricValues, String metricName) {
    for (String metricValue : metricValues.keySet()) {
      if (metricValue.equals(metricName)) {
        return true;
      }
    }
    return false;
  }

  static class ValidRunnableClass implements RunnableTask {
    @Override
    public void run(RunnableTaskContext context) throws Exception {
      context.writeResult("success".getBytes(StandardCharsets.UTF_8));
    }
  }

  static class InValidRunnableClass implements RunnableTask {
    @Override
    public void run(RunnableTaskContext context) throws Exception {
      throw new RuntimeException("Invalid");
    }
  }
}
