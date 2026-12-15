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

package io.cdap.cdap.internal.app.worker.manager;

import com.google.common.io.ByteStreams;
import com.google.common.util.concurrent.Service;
import com.google.inject.ConfigurationException;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.TypeLiteral;
import com.google.inject.name.Names;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.discovery.URIScheme;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.internal.remote.ClientValidator;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.security.HttpsEnabler;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.internal.app.worker.sidecar.TaskDispatchClientValidator;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.auth.context.SystemInternalTokenIssuer;
import io.cdap.cdap.security.auth.verifier.DefaultTaskDelegationTokenIssuer;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Collections;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nullable;
import javax.net.ssl.HttpsURLConnection;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.twill.common.Cancellable;
import org.apache.twill.discovery.Discoverable;
import org.apache.twill.discovery.DiscoveryService;
import org.apache.twill.discovery.DiscoveryServiceClient;
import org.apache.twill.discovery.InMemoryDiscoveryService;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Unit test for {@link TaskWorkerManagerService}: stop, TLS and injection.
 */
public class TaskWorkerManagerServiceTest {

  private static final String RUN_PATH = "/v3Internal/worker/run";
  private static final String TASK_RESULT = "task-result";

  private CConfiguration cConf;
  private InMemoryDiscoveryService discoveryService;
  private CountingWorkerHandler workerHandler;
  private NettyHttpService worker;
  private Cancellable cancelWorkerDiscovery;

  @Before
  public void setUp() throws Exception {
    cConf = CConfiguration.create();
    cConf.set(Constants.TaskWorkerManager.ADDRESS, "127.0.0.1");
    cConf.setInt(Constants.TaskWorkerManager.PORT, 0);
    discoveryService = new InMemoryDiscoveryService();

    workerHandler = new CountingWorkerHandler();
    worker = NettyHttpService.builder("fake-task-worker")
        .setHost("127.0.0.1")
        .setPort(0)
        .setExecThreadPoolSize(2)
        .setHttpHandlers(workerHandler)
        .build();
    worker.start();
    cancelWorkerDiscovery = discoveryService.register(
        new Discoverable(Constants.Service.TASK_WORKER, worker.getBindAddress()));
  }

  @After
  public void tearDown() throws Exception {
    cancelWorkerDiscovery.cancel();
    worker.stop();
  }

  @Test
  public void testStopDeregistersAndTerminates() throws Exception {
    TaskWorkerManagerService service = startService();
    Assert.assertEquals(TASK_RESULT, runTask());
    InetSocketAddress manager = managerDiscoverable().getSocketAddress();

    Assert.assertEquals(Service.State.TERMINATED,
        Services.stop(service).get(10, TimeUnit.SECONDS));

    Assert.assertFalse(discoveryService.discover(Constants.Service.TASK_WORKER_MANAGER)
        .iterator().hasNext());
    // The server socket is closed, so new connections are refused.
    try (Socket socket = new Socket(manager.getHostString(), manager.getPort())) {
      Assert.fail("Expected the manager's port to refuse connections after stop");
    } catch (IOException expected) {
      // expected
    }
  }

  @Test
  public void testInternalSslEnabledServesHttpsAndRegistersHttpsScheme() throws Exception {
    cConf.setBoolean(Constants.Security.SSL.INTERNAL_ENABLED, true);
    TaskWorkerManagerService service = startService();
    try {
      Discoverable discoverable = managerDiscoverable();
      Assert.assertEquals(URIScheme.HTTPS, URIScheme.getScheme(discoverable));

      URL pingUrl =
          URIScheme.createURI(discoverable, "%s", "/ping").toURL();
      HttpsURLConnection conn = (HttpsURLConnection) pingUrl.openConnection();
      new HttpsEnabler().setTrustAll(true).enable(conn);
      try {
        Assert.assertEquals(HttpURLConnection.HTTP_OK, conn.getResponseCode());
      } finally {
        conn.disconnect();
      }
    } finally {
      Services.stopAndWait(service);
    }
  }

  @Test
  public void testInjectorProvidesOneInstance() {
    // Without a module binding it, the class's own scope must keep one lease table per process.
    Injector injector = Guice.createInjector(binder -> {
      binder.bind(CConfiguration.class).toInstance(cConf);
      binder.bind(SConfiguration.class).toInstance(SConfiguration.create());
      binder.bind(DiscoveryService.class).toInstance(discoveryService);
      binder.bind(DiscoveryServiceClient.class)
          .annotatedWith(Names.named(TaskWorkerManagerService.WORKER_DISCOVERY))
          .toInstance(discoveryService);
      binder.bind(ClientValidator.class).toInstance(ClientValidator.NO_OP);
    });

    Assert.assertSame(injector.getInstance(TaskWorkerManagerService.class),
        injector.getInstance(TaskWorkerManagerService.class));
  }

  @Test(expected = ConfigurationException.class)
  public void testInjectorDoesNotFallBackToUnnamedDiscoveryClient() {
    // The unnamed client resolves one ClusterIP for the whole pool, so the manager must never get it.
    Injector injector = Guice.createInjector(binder -> {
      binder.bind(CConfiguration.class).toInstance(cConf);
      binder.bind(SConfiguration.class).toInstance(SConfiguration.create());
      binder.bind(DiscoveryService.class).toInstance(discoveryService);
      binder.bind(DiscoveryServiceClient.class).toInstance(discoveryService);
      binder.bind(ClientValidator.class).toInstance(ClientValidator.NO_OP);
    });

    injector.getInstance(TaskWorkerManagerService.class);
  }

  @Test
  public void testStartFailsClosedWithoutClientValidatorWhenInternalAuthEnabled() {
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    TaskWorkerManagerService service = new TaskWorkerManagerService(
        cConf, SConfiguration.create(), discoveryService, discoveryService, ClientValidator.NO_OP);
    try {
      Services.startAndWait(service);
      Assert.fail("Expected startup failure when internal auth is enabled with NO_OP validator");
    } catch (RuntimeException expected) {
      Assert.assertTrue(expected.getCause() instanceof IllegalStateException);
    }
  }

  @Test
  public void testFrontDoorClientAuthEnforcedBeforeLeasingAndPingRemainsOpen() throws Exception {
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    Injector securityInjector = Guice.createInjector(
        new ConfigModule(cConf),
        new IOModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules());
    TokenManager tokenManager = securityInjector.getInstance(TokenManager.class);
    Codec<AccessToken> codec = securityInjector.getInstance(
        Key.get(new TypeLiteral<Codec<AccessToken>>() {
        }));
    Services.startAndWait(tokenManager);
    TaskWorkerManagerService service = new TaskWorkerManagerService(
        cConf, SConfiguration.create(), discoveryService, discoveryService,
        new TaskDispatchClientValidator(cConf, tokenManager, codec));
    Services.startAndWait(service);
    try {
      // Readiness probe stays open without any token.
      InetSocketAddress manager = managerDiscoverable().getSocketAddress();
      HttpURLConnection pingConn = (HttpURLConnection) new URL(
          "http", manager.getHostString(), manager.getPort(), "/ping").openConnection();
      try {
        Assert.assertEquals(HttpURLConnection.HTTP_OK, pingConn.getResponseCode());
      } finally {
        pingConn.disconnect();
      }

      // Malformed percent-encoded GET /%zz returns 400 cleanly without crashing.
      HttpURLConnection badUriConn = (HttpURLConnection) new URL(
          "http", manager.getHostString(), manager.getPort(), "/%zz").openConnection();
      try {
        Assert.assertEquals(HttpURLConnection.HTTP_BAD_REQUEST, badUriConn.getResponseCode());
      } finally {
        badUriConn.disconnect();
      }

      // Missing token is rejected with 403 before touching the worker.
      Assert.assertEquals(HttpURLConnection.HTTP_FORBIDDEN, sendTaskRequest(null));
      Assert.assertEquals(0, workerHandler.requests.get());

      // Raw SYSTEM INTERNAL token is rejected with 403 before touching the worker.
      String systemUser = UserGroupInformation.getCurrentUser().getShortUserName();
      String rawInternalToken = buildSignedToken(
          tokenManager, codec, systemUser, UserIdentity.IdentifierType.INTERNAL);
      Assert.assertEquals(HttpURLConnection.HTTP_FORBIDDEN, sendTaskRequest(rawInternalToken));
      Assert.assertEquals(0, workerHandler.requests.get());

      DefaultTaskDelegationTokenIssuer dispatchIssuer = new DefaultTaskDelegationTokenIssuer(
          new SystemInternalTokenIssuer(cConf, codec, tokenManager), new TokenClaimsCodec());

      // Token-endpoint (op:token) dispatch token is rejected on /worker/run.
      Credential tokenOpCred = dispatchIssuer.mintWorkerTokenDispatchToken(
          "req-1", TimeUnit.MINUTES.toMillis(1));
      String tokenOpHeader = tokenOpCred.getType().getQualifiedName() + " "
          + tokenOpCred.getValue();
      Assert.assertEquals(HttpURLConnection.HTTP_FORBIDDEN, sendTaskRequest(tokenOpHeader));
      Assert.assertEquals(0, workerHandler.requests.get());

      // TWM never proxies GET /v3Internal/worker/token even with an op:token credential.
      HttpURLConnection tokenProxyConn = (HttpURLConnection) new URL(
          "http", manager.getHostString(), manager.getPort(),
          "/v3Internal/worker/token").openConnection();
      try {
        tokenProxyConn.setRequestMethod("GET");
        tokenProxyConn.setRequestProperty(
            Constants.Security.Headers.WORKER_CLIENT_TOKEN, tokenOpHeader);
        Assert.assertEquals(HttpURLConnection.HTTP_FORBIDDEN, tokenProxyConn.getResponseCode());
      } finally {
        tokenProxyConn.disconnect();
      }

      // Namespace-mismatched op:run token is rejected before leasing.
      Credential wrongNsCred = dispatchIssuer.mintTaskDispatchToken(
          "task-1", "ns2", TimeUnit.MINUTES.toMillis(1));
      Assert.assertEquals(HttpURLConnection.HTTP_FORBIDDEN, sendTaskRequest(
          wrongNsCred.getType().getQualifiedName() + " " + wrongNsCred.getValue()));
      Assert.assertEquals(0, workerHandler.requests.get());

      // Valid op:run TASK_DISPATCH token bound to ns1 is admitted and forwarded to the worker.
      Credential runCred = dispatchIssuer.mintTaskDispatchToken(
          "task-1", "ns1", TimeUnit.MINUTES.toMillis(1));
      String dispatchToken = runCred.getType().getQualifiedName() + " " + runCred.getValue();
      Assert.assertEquals(TASK_RESULT, runTask(dispatchToken));
      Assert.assertEquals(1, workerHandler.requests.get());

      // Stopped TokenManager fails closed with 503 without touching the worker.
      Services.stopAndWait(tokenManager);
      Assert.assertEquals(HttpURLConnection.HTTP_UNAVAILABLE, sendTaskRequest(dispatchToken));
      Assert.assertEquals(1, workerHandler.requests.get());
    } finally {
      Services.stopAndWait(service);
      if (tokenManager.isRunning()) {
        Services.stopAndWait(tokenManager);
      }
    }
  }

  private TaskWorkerManagerService startService() {
    TaskWorkerManagerService service = new TaskWorkerManagerService(
        cConf, SConfiguration.create(), discoveryService, discoveryService, ClientValidator.NO_OP);
    Services.startAndWait(service);
    Assert.assertTrue(discoveryService.discover(Constants.Service.TASK_WORKER_MANAGER)
        .iterator().hasNext());
    return service;
  }

  private Discoverable managerDiscoverable() {
    return discoveryService.discover(Constants.Service.TASK_WORKER_MANAGER).iterator().next();
  }

  /**
   * Sends a task request through the manager, the way App Fabric does, and returns the response body.
   *
   * @throws IOException if the request fails or the manager answers anything other than 200
   */
  private String runTask() throws IOException {
    return runTask(null);
  }

  private String runTask(@Nullable String workerClientToken) throws IOException {
    InetSocketAddress manager = managerDiscoverable().getSocketAddress();
    URL url = new URL("http", manager.getHostString(), manager.getPort(), RUN_PATH);
    HttpURLConnection conn = (HttpURLConnection) url.openConnection();
    try {
      conn.setRequestMethod("POST");
      conn.setDoOutput(true);
      conn.setRequestProperty(Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE, "ns1");
      conn.setRequestProperty(Constants.Security.Headers.TASK_ID, "task-1");
      if (workerClientToken != null) {
        conn.setRequestProperty(Constants.Security.Headers.WORKER_CLIENT_TOKEN, workerClientToken);
      }
      conn.getOutputStream().write("{}".getBytes(StandardCharsets.UTF_8));
      int status = conn.getResponseCode();
      if (status != HttpURLConnection.HTTP_OK) {
        throw new IOException("Unexpected status " + status + " from the manager");
      }
      try (InputStream body = conn.getInputStream()) {
        return new String(ByteStreams.toByteArray(body), StandardCharsets.UTF_8);
      }
    } finally {
      conn.disconnect();
    }
  }

  private int sendTaskRequest(@Nullable String workerClientToken) throws IOException {
    InetSocketAddress manager = managerDiscoverable().getSocketAddress();
    URL url = new URL("http", manager.getHostString(), manager.getPort(), RUN_PATH);
    HttpURLConnection conn = (HttpURLConnection) url.openConnection();
    try {
      conn.setRequestMethod("POST");
      conn.setDoOutput(true);
      conn.setRequestProperty(Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE, "ns1");
      conn.setRequestProperty(Constants.Security.Headers.TASK_ID, "task-1");
      if (workerClientToken != null) {
        conn.setRequestProperty(Constants.Security.Headers.WORKER_CLIENT_TOKEN, workerClientToken);
      }
      conn.getOutputStream().write("{}".getBytes(StandardCharsets.UTF_8));
      return conn.getResponseCode();
    } finally {
      conn.disconnect();
    }
  }

  private static String buildSignedToken(TokenManager tokenManager, Codec<AccessToken> codec,
      String username, UserIdentity.IdentifierType type) throws IOException {
    long now = System.currentTimeMillis();
    AccessToken token = tokenManager.signIdentifier(new UserIdentity(
        username, type, Collections.emptyList(), now, now + TimeUnit.MINUTES.toMillis(1)));
    return Credential.CREDENTIAL_TYPE_INTERNAL + " "
        + Base64.getEncoder().encodeToString(codec.encode(token));
  }

  /** A task worker that counts the tasks it receives and answers each with {@link #TASK_RESULT}. */
  public static final class CountingWorkerHandler extends AbstractHttpHandler {

    private final AtomicInteger requests = new AtomicInteger();

    @POST
    @Path(RUN_PATH)
    public void run(FullHttpRequest request, HttpResponder responder) {
      requests.incrementAndGet();
      responder.sendString(HttpResponseStatus.OK, TASK_RESULT);
    }
  }
}
