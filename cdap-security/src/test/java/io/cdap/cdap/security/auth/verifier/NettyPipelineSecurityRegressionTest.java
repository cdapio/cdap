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

package io.cdap.cdap.security.auth.verifier;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.TypeLiteral;
import com.google.inject.name.Names;
import io.cdap.cdap.api.auditlogging.AuditLogWriter;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.encryption.AeadCipher;
import io.cdap.cdap.common.encryption.AeadCredentialCipherService;
import io.cdap.cdap.common.encryption.AesGcmTestAeadCipher;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.http.CommonNettyHttpServiceBuilder;
import io.cdap.cdap.common.http.RequestGuardChannelHandler;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.ChannelAuthenticationMode;
import io.cdap.cdap.common.security.auth.EndpointAuthPolicyFragment;
import io.cdap.cdap.common.security.auth.EndpointAuthRule;
import io.cdap.cdap.common.security.auth.LoopbackLocalVerifier;
import io.cdap.cdap.common.security.auth.ServiceEndpointAuthPolicy;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.features.Feature;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.AuthenticationMode;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.guice.HttpServerSecurityModule;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.authorization.AuditLogContext;
import io.cdap.cdap.security.spi.authorization.AuditLogRequest;
import io.cdap.cdap.security.spi.encryption.CipherException;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.BodyConsumer;
import io.cdap.http.ChannelPipelineModifier;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelPipeline;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpContent;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import javax.ws.rs.DELETE;
import javax.ws.rs.GET;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import org.apache.hadoop.conf.Configuration;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.LoggerFactory;

/**
 * Raw-socket Netty HTTP security pipeline regression suite exercising real AES-256-GCM AEAD and
 * HMAC token verification:
 *
 * <ul>
 *   <li>HTTP pipelining regression: {@code GET /v3/allowed} followed immediately by a validly
 *       authenticated pipelined {@code DELETE /v3/forbidden} executes the second handler 0/200
 *       times and emits {@code 400 Bad Request} with {@code Connection: close}.</li>
 *   <li>{@code Expect: 100-continue} handshake: awaiting the intermediate {@code 100 Continue}
 *       response before transmitting the body and a pipelined {@code DELETE} verifies the
 *       in-flight pipelining guard stays armed across informational responses.</li>
 *   <li>Pre-auth large body rejection: unauthenticated 2 MB POSTs are rejected at request-head
 *       time with zero body bytes reaching downstream aggregation or handler code.</li>
 *   <li>Malformed URI matrix: malformed targets return {@code 400 Bad Request} with zero
 *       {@code WARN}/{@code ERROR} logs from CDAP's HTTP security pipeline.</li>
 *   <li>Legal URI agreement matrix: dotted IDs, single-slash {@code FileLocalizer} paths, Base64
 *       app-state keys, and {@code %2F}-encoded connection names authenticate and return
 *       {@code 200 OK}.</li>
 *   <li>Duplicate identity header rejection and chunked unauthenticated {@code 401} cleanup with
 *       verified zero {@link ByteBuf} reference-count leaks.</li>
 *   <li>Keep-alive audit log isolation: immediate publication after Request 1 without cross-user
 *       IP contamination on Request 2.</li>
 *   <li>Worker executor isolation and streaming/non-streaming keep-alive mode switching: AEAD
 *       decryption executes off the Netty I/O event-loop thread across mode transitions.</li>
 * </ul>
 */
public class NettyPipelineSecurityRegressionTest {

  private static final AtomicInteger ALLOWED_INVOCATIONS = new AtomicInteger();
  private static final AtomicInteger FORBIDDEN_INVOCATIONS = new AtomicInteger();
  private static final AtomicLong HANDLER_BODY_BYTES = new AtomicLong();
  private static final AtomicLong POST_ROUTER_CONTENT_BYTES = new AtomicLong();
  private static final AtomicReference<Thread> LAST_IO_LOOP_THREAD = new AtomicReference<>();
  private static final AtomicReference<Thread> LAST_DECRYPT_THREAD = new AtomicReference<>();
  private static final List<ByteBuf> OBSERVED_INBOUND_CHUNKS = new CopyOnWriteArrayList<>();
  private static final AtomicReference<CountDownLatch> HOLD_UPLOAD_RELEASE =
      new AtomicReference<>();
  private static volatile boolean trackInboundChunks;

  private static TokenManager tokenManager;
  private static Codec<AccessToken> tokenCodec;
  private static CredentialCipherService cipherService;
  private static NettyHttpService httpService;
  private static InetSocketAddress serverAddress;

  @BeforeClass
  public static void setUpClass() throws Exception {
    AesGcmTestAeadCipher sharedGcm = new AesGcmTestAeadCipher();
    AeadCipher threadRecordingCipher = new AeadCipher() {
      @Override
      public byte[] encrypt(byte[] plainData, byte[] associatedData) throws CipherException {
        return sharedGcm.encrypt(plainData, associatedData);
      }

      @Override
      public byte[] decrypt(byte[] cipherData, byte[] associatedData) throws CipherException {
        LAST_DECRYPT_THREAD.set(Thread.currentThread());
        return sharedGcm.decrypt(cipherData, associatedData);
      }
    };

    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.set(Constants.Security.Authentication.MODE, AuthenticationMode.PROXY.name());
    cConf.setBoolean(Constants.Security.Authentication.PROPAGATE_USER_CREDENTIAL, true);
    cConf.setBoolean(Constants.Security.Authentication.PROXY_REQUIRE_CREDENTIAL, true);
    cConf.set(Constants.Security.Encryption.USER_CREDENTIAL_ENCRYPTION_CIPHER_NAME, "TEST_GCM");
    SConfiguration sConf = SConfiguration.create();
    sConf.setBoolean(Constants.Security.Authentication.USER_CREDENTIAL_ENCRYPTION_ENABLED, true);

    Injector injector = Guice.createInjector(
        new IOModule(),
        new ConfigModule(cConf, new Configuration(), sConf),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(AeadCipher.class)
                .annotatedWith(Names.named(
                    UserCredentialAeadEncryptionModule.USER_CREDENTIAL_ENCRYPTION))
                .toInstance(threadRecordingCipher);
            bind(CredentialCipherService.class).to(AeadCredentialCipherService.class);
          }
        },
        new HttpServerSecurityModule(HttpServerSecurityModule.Profile.STRICT));

    tokenManager = injector.getInstance(TokenManager.class);
    Services.startAndWait(tokenManager);
    tokenCodec = injector.getInstance(Key.get(new TypeLiteral<Codec<AccessToken>>() { }));
    cipherService = injector.getInstance(CredentialCipherService.class);
    StrictCredentialVerifier verifier = injector.getInstance(StrictCredentialVerifier.class);

    EndpointAuthRule taskWorkerReadRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER)
        .allowWorkerWrappedExternal(WorkerScope.TASK_WORKER)
        .build();
    EndpointAuthRule systemOnlyRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.SYSTEM)
        .build();

    EndpointAuthPolicyFragment fragment = new EndpointAuthPolicyFragment.Builder("pipeline-test")
        .addRule(PipelineTestHandler.class, "allowed", "GET", taskWorkerReadRule)
        .addRule(PipelineTestHandler.class, "forbidden", "DELETE", systemOnlyRule)
        .addRule(PipelineTestHandler.class, "uploadSecret", "POST", systemOnlyRule)
        .addRule(PipelineTestHandler.class, "streamUpload", "POST", systemOnlyRule)
        .addRule(PipelineTestHandler.class, "dottedApp", "GET", taskWorkerReadRule)
        .addRule(PipelineTestHandler.class, "fileLocation", "GET", systemOnlyRule)
        .addRule(PipelineTestHandler.class, "appState", "GET", taskWorkerReadRule)
        .addRule(PipelineTestHandler.class, "connection", "GET", taskWorkerReadRule)
        .build();
    ServiceEndpointAuthPolicy policy =
        new ServiceEndpointAuthPolicy(Collections.singleton(fragment));

    CommonNettyHttpServiceBuilder builder = new CommonNettyHttpServiceBuilder(
        cConf, "pipeline-regression", new NoOpMetricsCollectionService(),
        ChannelAuthenticationMode.STRICT, policy, verifier, null);
    builder.addChannelPipelineModifier(new ChannelPipelineModifier() {
      @Override
      public void modify(ChannelPipeline pipeline) {
        // I/O event-loop probe before RequestGuard records the I/O thread and tracks inbound
        // chunk ByteBufs so tests can assert refCnt() == 0 after rejected chunked uploads.
        pipeline.addBefore(RequestGuardChannelHandler.HANDLER_NAME, "test-io-probe",
            new ChannelInboundHandlerAdapter() {
              @Override
              public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
                LAST_IO_LOOP_THREAD.set(Thread.currentThread());
                if (trackInboundChunks && msg instanceof HttpContent) {
                  ByteBuf content = ((HttpContent) msg).content();
                  if (content.readableBytes() > 0) {
                    OBSERVED_INBOUND_CHUNKS.add(content);
                  }
                }
                ctx.fireChannelRead(msg);
              }
            });
        // Post-router / pre-aggregator probe measures any HttpContent bytes that get past
        // request-head authentication into body aggregation or dispatch.
        pipeline.addBefore("dispatcher", "test-post-router-byte-probe",
            new ChannelInboundHandlerAdapter() {
              @Override
              public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
                if (msg instanceof HttpContent) {
                  POST_ROUTER_CONTENT_BYTES.addAndGet(((HttpContent) msg).content()
                      .readableBytes());
                }
                ctx.fireChannelRead(msg);
              }
            });
      }
    });
    httpService = builder
        .setHost("127.0.0.1")
        .setPort(0)
        .setExecThreadPoolSize(8)
        .setHttpHandlers(new PipelineTestHandler())
        .build();
    httpService.start();
    serverAddress = httpService.getBindAddress();
  }

  @AfterClass
  public static void tearDownClass() throws Exception {
    if (httpService != null) {
      httpService.stop();
    }
    if (tokenManager != null) {
      Services.stopAndWait(tokenManager);
    }
  }

  @Before
  public void resetCounters() {
    ALLOWED_INVOCATIONS.set(0);
    FORBIDDEN_INVOCATIONS.set(0);
    HANDLER_BODY_BYTES.set(0);
    POST_ROUTER_CONTENT_BYTES.set(0);
    LAST_IO_LOOP_THREAD.set(null);
    LAST_DECRYPT_THREAD.set(null);
    trackInboundChunks = false;
    OBSERVED_INBOUND_CHUNKS.clear();
    HOLD_UPLOAD_RELEASE.set(null);
  }

  /**
   * Verifies raw-socket HTTP pipelining protection using a valid {@code SYSTEM} credential that is
   * authorized on BOTH {@code GET /v3/allowed} and {@code DELETE /v3/forbidden}: sending both
   * requests in one TCP write NEVER invokes {@code DELETE /v3/forbidden} across 200 consecutive
   * attempts against an 8-thread executor pool and returns {@code 400 Bad Request} with
   * {@code Connection: close}.
   */
  @Test
  public void testRawSocketHttpPipeliningBlockedAcross200Attempts() throws Exception {
    String sysHeader = signSystemHeader("cdap-master");

    // Positive control: a standalone (non-pipelined) DELETE with this SYSTEM credential succeeds.
    String singleDelete = String.join("\r\n",
        "DELETE /v3/forbidden HTTP/1.1",
        "Host: 127.0.0.1",
        Constants.Security.Headers.USER_ID + ": cdap-master",
        Constants.Security.Headers.RUNTIME_TOKEN + ": " + sysHeader,
        "Connection: close",
        "",
        "");
    String controlResp = sendRawBytes(singleDelete.getBytes(StandardCharsets.UTF_8));
    Assert.assertTrue("Expected positive control DELETE to return 200 OK, got: " + controlResp,
        controlResp.startsWith("HTTP/1.1 200"));
    Assert.assertEquals(1, FORBIDDEN_INVOCATIONS.get());
    FORBIDDEN_INVOCATIONS.set(0);

    String pipelinedPayload = String.join("\r\n",
        "GET /v3/allowed HTTP/1.1",
        "Host: 127.0.0.1",
        Constants.Security.Headers.USER_ID + ": cdap-master",
        Constants.Security.Headers.RUNTIME_TOKEN + ": " + sysHeader,
        "",
        "DELETE /v3/forbidden HTTP/1.1",
        "Host: 127.0.0.1",
        Constants.Security.Headers.USER_ID + ": cdap-master",
        Constants.Security.Headers.RUNTIME_TOKEN + ": " + sysHeader,
        "",
        "");
    byte[] payloadBytes = pipelinedPayload.getBytes(StandardCharsets.UTF_8);

    int badRequestWithCloseObserved = 0;
    for (int i = 0; i < 200; i++) {
      String response = sendRawBytes(payloadBytes);
      if (response.contains("400 Bad Request")) {
        Assert.assertTrue("Expected Connection: close on 400 Bad Request, got: " + response,
            response.toLowerCase().contains("connection: close"));
        badRequestWithCloseObserved++;
      }
    }

    Assert.assertEquals("Pipelined DELETE must NEVER execute even with valid SYSTEM auth",
        0, FORBIDDEN_INVOCATIONS.get());
    Assert.assertTrue("Expected pipelining guard to emit 400 Bad Request with Connection: close",
        badRequestWithCloseObserved > 0);
  }

  /**
   * Verifies that an intermediate {@code HTTP/1.1 100 Continue} response does not clear the
   * in-flight pipelining guard: flushes ONLY the {@code POST} headers first, awaits the real
   * {@code 100 Continue} response, and then writes the body plus a validly authenticated pipelined
   * {@code DELETE /v3/forbidden}.
   */
  @Test
  public void testExpectContinueDoesNotReopenPipelining() throws Exception {
    String sysHeader = signSystemHeader("cdap-master");
    String postHeaders = String.join("\r\n",
        "POST /v3Internal/secret HTTP/1.1",
        "Host: 127.0.0.1",
        "Expect: 100-continue",
        "Content-Length: 4",
        Constants.Security.Headers.USER_ID + ": cdap-master",
        Constants.Security.Headers.RUNTIME_TOKEN + ": " + sysHeader,
        "",
        "");
    String bodyAndPipelinedDelete = "hold" + String.join("\r\n",
        "DELETE /v3/forbidden HTTP/1.1",
        "Host: 127.0.0.1",
        Constants.Security.Headers.USER_ID + ": cdap-master",
        Constants.Security.Headers.RUNTIME_TOKEN + ": " + sysHeader,
        "",
        "");

    CountDownLatch releaseHold = new CountDownLatch(1);
    HOLD_UPLOAD_RELEASE.set(releaseHold);
    try (Socket socket = new Socket("127.0.0.1", serverAddress.getPort())) {
      socket.setSoTimeout(5000);
      OutputStream out = socket.getOutputStream();
      BufferedReader reader = new BufferedReader(
          new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));

      // Step 1: Send ONLY headers with Expect: 100-continue and await the 100 Continue response.
      out.write(postHeaders.getBytes(StandardCharsets.UTF_8));
      out.flush();
      String continueLine = reader.readLine();
      Assert.assertNotNull("Expected HTTP/1.1 100 Continue status line", continueLine);
      Assert.assertTrue("Expected 100 Continue before sending body, got: " + continueLine,
          continueLine.startsWith("HTTP/1.1 100"));
      // Drain blank line terminating 100 Continue response headers.
      String hdrLine;
      while ((hdrLine = reader.readLine()) != null && !hdrLine.isEmpty()) {
        // drain informational headers
      }

      // Step 2: Now write the body ("hold", which awaits releaseHold in uploadSecret) plus
      // pipelined DELETE so RequestGuardChannelHandler sees the pipelined request while in-flight.
      out.write(bodyAndPipelinedDelete.getBytes(StandardCharsets.UTF_8));
      out.flush();

      StringBuilder remainder = new StringBuilder();
      char[] buf = new char[4096];
      int n;
      try {
        while ((n = reader.read(buf)) != -1) {
          remainder.append(buf, 0, n);
        }
      } catch (SocketTimeoutException e) {
        throw e;
      } catch (IOException expectedOnClose) {
        // Server closed connection after rejecting pipelined request.
      }
      String rest = remainder.toString();
      Assert.assertEquals("Pipelined DELETE after 100 Continue must never execute",
          0, FORBIDDEN_INVOCATIONS.get());
      Assert.assertTrue("Expected 400 Bad Request after 100 Continue pipelining; got: " + rest,
          rest.contains("400 Bad Request"));
    } finally {
      releaseHold.countDown();
      HOLD_UPLOAD_RELEASE.set(null);
    }
  }

  /**
   * Verifies pre-auth rejection of a large 2 MB unauthenticated POST without forwarding any body
   * bytes past request-head authentication into aggregation or handler dispatch.
   */
  @Test
  public void testPreAuthLargePostRejectedBeforeBodyAggregation() throws Exception {
    int twoMb = 2 * 1024 * 1024;
    String headers = String.join("\r\n",
        "POST /v3Internal/secret HTTP/1.1",
        "Host: 127.0.0.1",
        "Content-Length: " + twoMb,
        "Connection: close",
        "",
        "");
    try (Socket socket = new Socket("127.0.0.1", serverAddress.getPort())) {
      socket.setSoTimeout(5000);
      OutputStream out = socket.getOutputStream();
      out.write(headers.getBytes(StandardCharsets.UTF_8));
      out.flush();

      byte[] chunk = new byte[65536];
      Arrays.fill(chunk, (byte) 'A');
      try {
        for (int sent = 0; sent < twoMb; sent += chunk.length) {
          out.write(chunk);
        }
        out.flush();
      } catch (SocketTimeoutException e) {
        throw e;
      } catch (IOException expectedBrokenPipe) {
        // Server closed connection immediately upon 401.
      }

      BufferedReader reader = new BufferedReader(
          new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
      String statusLine = reader.readLine();
      Assert.assertNotNull("Expected HTTP status line", statusLine);
      Assert.assertTrue("Expected 401 Unauthorized, got: " + statusLine,
          statusLine.contains("401"));
    }
    Assert.assertEquals("Zero body bytes may pass authentication into aggregation/dispatcher",
        0L, POST_ROUTER_CONTENT_BYTES.get());
    Assert.assertEquals("Unauthenticated upload must never buffer body bytes in handler",
        0L, HANDLER_BODY_BYTES.get());
  }

  /**
   * Verifies malformed request targets return {@code 400 Bad Request} with zero {@code WARN} or
   * {@code ERROR} log events emitted by CDAP's HTTP security pipeline.
   */
  @Test
  public void testMalformedUriMatrixReturns400WithZeroWarnOrErrorLogs() throws Exception {
    Logger httpPkgLogger = (Logger) LoggerFactory.getLogger("io.cdap.cdap.common.http");
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    httpPkgLogger.addAppender(appender);
    try {
      String[] malformedTargets = new String[]{
          "/%zz",
          "/a|b",
          "http://evil.example/v3/allowed",
          "//evil.example/v3/allowed",
          "/v3/namespaces/../secret",
          "/v3/namespaces/%2e%2e/secret",
          "/v3/namespaces/./secret",
          "/v3/..#fragment",
          "/v3/namespaces/myns/foo%2F..%2F..%2Fvictim/bar",
          "/%2fv3Internal/secret",
          "/v3/allowed%00null",
          "/v3/allowed%5cback"
      };
      for (String target : malformedTargets) {
        String raw = String.join("\r\n",
            "GET " + target + " HTTP/1.1",
            "Host: 127.0.0.1",
            "Connection: close",
            "",
            "");
        String response = sendRawBytes(raw.getBytes(StandardCharsets.UTF_8));
        Assert.assertTrue("Expected 400 Bad Request for target '" + target + "', got: " + response,
            response.startsWith("HTTP/1.1 400"));
      }
      for (ILoggingEvent event : appender.list) {
        Assert.assertFalse(
            "Unexpected WARN/ERROR log on malformed URI: " + event.getFormattedMessage(),
            event.getLevel().isGreaterOrEqual(Level.WARN));
      }
    } finally {
      httpPkgLogger.detachAppender(appender);
    }
  }

  /**
   * Verifies legal CDAP URI patterns (dotted app IDs, single-slash {@code FileLocalizer}, Base64
   * app-state keys, and {@code %2F}-encoded connection names) pass request validation and
   * authenticate.
   */
  @Test
  public void testLegalUriAgreementMatrixPasses() throws Exception {
    String sysHeader = signSystemHeader("cdap-master");
    String[] legalTargets = new String[]{
        "/v3/namespaces/default/apps/a..b",
        "/v3Internal/location/tmp/artifacts/my-plugin.jar",
        "/v3Internal/namespaces/default/apps/myApp/states/YWJj+ZGVm=",
        "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/default"
            + "/connections/my%2Fconn"
    };
    for (String target : legalTargets) {
      String raw = String.join("\r\n",
          "GET " + target + " HTTP/1.1",
          "Host: 127.0.0.1",
          Constants.Security.Headers.USER_ID + ": cdap-master",
          Constants.Security.Headers.RUNTIME_TOKEN + ": " + sysHeader,
          "Connection: close",
          "",
          "");
      String response = sendRawBytes(raw.getBytes(StandardCharsets.UTF_8));
      Assert.assertTrue("Expected 200 OK for legal target '" + target + "', got: " + response,
          response.startsWith("HTTP/1.1 200"));
    }
  }

  /**
   * Verifies duplicate identity headers are rejected with {@code 400 Bad Request} and chunked
   * unauthenticated requests return {@code 401} cleanly while releasing every inbound chunk buffer
   * ({@code refCnt() == 0}).
   */
  @Test
  public void testDuplicateIdentityHeadersAndChunked401Cleanup() throws Exception {
    String sysHeader = signSystemHeader("cdap-master");

    String dupUser = String.join("\r\n",
        "GET /v3/allowed HTTP/1.1",
        "Host: 127.0.0.1",
        Constants.Security.Headers.USER_ID + ": cdap-master",
        Constants.Security.Headers.USER_ID + ": attacker",
        Constants.Security.Headers.RUNTIME_TOKEN + ": " + sysHeader,
        "Connection: close",
        "",
        "");
    Assert.assertTrue(sendRawBytes(dupUser.getBytes(StandardCharsets.UTF_8))
        .startsWith("HTTP/1.1 400"));

    String dupToken = String.join("\r\n",
        "GET /v3/allowed HTTP/1.1",
        "Host: 127.0.0.1",
        Constants.Security.Headers.USER_ID + ": cdap-master",
        Constants.Security.Headers.RUNTIME_TOKEN + ": " + sysHeader,
        Constants.Security.Headers.RUNTIME_TOKEN + ": " + sysHeader,
        "Connection: close",
        "",
        "");
    Assert.assertTrue(sendRawBytes(dupToken.getBytes(StandardCharsets.UTF_8))
        .startsWith("HTTP/1.1 400"));
    Assert.assertEquals(0, ALLOWED_INVOCATIONS.get());

    // Chunked unauthenticated POST with multiple trailing chunks must return 401 and release chunks
    trackInboundChunks = true;
    String chunkedUnauth = String.join("\r\n",
        "POST /v3Internal/stream HTTP/1.1",
        "Host: 127.0.0.1",
        "Transfer-Encoding: chunked",
        "Connection: close",
        "",
        "5",
        "hello",
        "6",
        " world",
        "0",
        "",
        "");
    String chunkedResp = sendRawBytes(chunkedUnauth.getBytes(StandardCharsets.UTF_8));
    Assert.assertTrue("Expected 401 on chunked unauthenticated POST, got: " + chunkedResp,
        chunkedResp.startsWith("HTTP/1.1 401"));
    Assert.assertEquals(0L, POST_ROUTER_CONTENT_BYTES.get());
    Assert.assertEquals(0L, HANDLER_BODY_BYTES.get());
    // Poll briefly for Netty channel pipeline cleanup to finish releasing chunk buffers.
    long deadline = System.currentTimeMillis() + 2000L;
    while (System.currentTimeMillis() < deadline) {
      boolean allReleased = true;
      for (ByteBuf chunk : OBSERVED_INBOUND_CHUNKS) {
        if (chunk.refCnt() != 0) {
          allReleased = false;
          break;
        }
      }
      if (allReleased) {
        break;
      }
      Thread.sleep(10L);
    }
    for (ByteBuf chunk : OBSERVED_INBOUND_CHUNKS) {
      Assert.assertEquals("Inbound chunk ByteBuf must be released on 401 cleanup",
          0, chunk.refCnt());
    }
  }

  /**
   * Verifies that sequential keep-alive requests from two different callers on the same TCP socket
   * publish Request 1's audit log immediately with User A's IP (before Request 2 arrives) and
   * publish Request 2's audit log with User B's IP without cross-request IP contamination.
   */
  @Test
  public void testKeepAliveAuditLogPublishedImmediatelyWithoutCrossUserIpContamination()
      throws Exception {
    CConfiguration auditConf = CConfiguration.create();
    auditConf.setBoolean(Constants.Security.ENABLED, true);
    auditConf.setBoolean("feature." + Feature.DATAPLANE_AUDIT_LOGGING
        .getFeatureFlagString(), true);
    List<AuditLogRequest> published = new CopyOnWriteArrayList<>();
    CountDownLatch firstPublished = new CountDownLatch(1);
    CountDownLatch secondPublished = new CountDownLatch(2);

    AuditLogWriter writer = req -> {
      published.add(req);
      firstPublished.countDown();
      secondPublished.countDown();
    };

    NettyHttpService auditSvc = new CommonNettyHttpServiceBuilder(
        auditConf, "keepalive-audit-test", new NoOpMetricsCollectionService(),
        ChannelAuthenticationMode.LOOPBACK_LOCAL,
        new ServiceEndpointAuthPolicy(),
        new LoopbackLocalVerifier(),
        writer)
        .setHost("127.0.0.1")
        .setPort(0)
        .setHttpHandlers(new AuditedTestHandler())
        .build();
    auditSvc.start();
    try (Socket socket = new Socket("127.0.0.1", auditSvc.getBindAddress().getPort())) {
      socket.setSoTimeout(5000);
      OutputStream out = socket.getOutputStream();
      BufferedReader reader = new BufferedReader(
          new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));

      // Request 1 on keep-alive socket from IP 1.1.1.1
      String req1 = String.join("\r\n",
          "GET /v3/audited HTTP/1.1",
          "Host: 127.0.0.1",
          "Connection: keep-alive",
          Constants.Security.Headers.USER_ID + ": alice",
          Constants.Security.Headers.USER_IP + ": 1.1.1.1",
          "",
          "");
      out.write(req1.getBytes(StandardCharsets.UTF_8));
      out.flush();
      readSingleHttpResponse(reader);

      // Request 1's audit entry MUST publish immediately without waiting for Request 2 or close.
      Assert.assertTrue("Audit log for Request 1 must publish immediately on keep-alive",
          firstPublished.await(5, TimeUnit.SECONDS));
      Assert.assertEquals(1, published.size());
      Assert.assertEquals("1.1.1.1", published.get(0).getUserIp());

      // Request 2 on the SAME keep-alive socket from IP 2.2.2.2
      String req2 = String.join("\r\n",
          "GET /v3/audited HTTP/1.1",
          "Host: 127.0.0.1",
          "Connection: close",
          Constants.Security.Headers.USER_ID + ": bob",
          Constants.Security.Headers.USER_IP + ": 2.2.2.2",
          "",
          "");
      out.write(req2.getBytes(StandardCharsets.UTF_8));
      out.flush();
      readSingleHttpResponse(reader);

      Assert.assertTrue("Audit log for Request 2 must publish",
          secondPublished.await(5, TimeUnit.SECONDS));
      Assert.assertEquals(2, published.size());
      Assert.assertEquals("1.1.1.1", published.get(0).getUserIp());
      Assert.assertEquals("2.2.2.2", published.get(1).getUserIp());
    } finally {
      auditSvc.stop();
    }
  }

  /**
   * Verifies that an audited request without a {@code CDAP-UserIP} header, as sent by internal
   * callers, publishes the {@code CDAP-empty-user-ip} placeholder instead of a {@code null} caller
   * IP, and that the placeholder does not leak into the next keep-alive request that does send an
   * IP.
   */
  @Test
  public void testAuditLogWithoutUserIpHeaderPublishesPlaceholder() throws Exception {
    CConfiguration auditConf = CConfiguration.create();
    auditConf.setBoolean(Constants.Security.ENABLED, true);
    auditConf.setBoolean("feature." + Feature.DATAPLANE_AUDIT_LOGGING
        .getFeatureFlagString(), true);
    List<AuditLogRequest> published = new CopyOnWriteArrayList<>();
    CountDownLatch firstPublished = new CountDownLatch(1);
    CountDownLatch secondPublished = new CountDownLatch(2);

    AuditLogWriter writer = req -> {
      published.add(req);
      firstPublished.countDown();
      secondPublished.countDown();
    };

    NettyHttpService auditSvc = new CommonNettyHttpServiceBuilder(
        auditConf, "missing-user-ip-audit-test", new NoOpMetricsCollectionService(),
        ChannelAuthenticationMode.LOOPBACK_LOCAL,
        new ServiceEndpointAuthPolicy(),
        new LoopbackLocalVerifier(),
        writer)
        .setHost("127.0.0.1")
        .setPort(0)
        .setHttpHandlers(new AuditedTestHandler())
        .build();
    auditSvc.start();
    try (Socket socket = new Socket("127.0.0.1", auditSvc.getBindAddress().getPort())) {
      socket.setSoTimeout(5000);
      OutputStream out = socket.getOutputStream();
      BufferedReader reader = new BufferedReader(
          new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));

      // Request 1 has no CDAP-UserIP header, like an internal service-to-service call.
      String req1 = String.join("\r\n",
          "GET /v3/audited HTTP/1.1",
          "Host: 127.0.0.1",
          "Connection: keep-alive",
          Constants.Security.Headers.USER_ID + ": internal",
          "",
          "");
      out.write(req1.getBytes(StandardCharsets.UTF_8));
      out.flush();
      readSingleHttpResponse(reader);

      Assert.assertTrue("Audit log for Request 1 must publish",
          firstPublished.await(5, TimeUnit.SECONDS));
      Assert.assertEquals(1, published.size());
      Assert.assertEquals("CDAP-empty-user-ip", published.get(0).getUserIp());

      // Request 2 on the same keep-alive socket sends an IP, which must win over the placeholder.
      String req2 = String.join("\r\n",
          "GET /v3/audited HTTP/1.1",
          "Host: 127.0.0.1",
          "Connection: close",
          Constants.Security.Headers.USER_ID + ": bob",
          Constants.Security.Headers.USER_IP + ": 2.2.2.2",
          "",
          "");
      out.write(req2.getBytes(StandardCharsets.UTF_8));
      out.flush();
      readSingleHttpResponse(reader);

      Assert.assertTrue("Audit log for Request 2 must publish",
          secondPublished.await(5, TimeUnit.SECONDS));
      Assert.assertEquals(2, published.size());
      Assert.assertEquals("CDAP-empty-user-ip", published.get(0).getUserIp());
      Assert.assertEquals("2.2.2.2", published.get(1).getUserIp());
    } finally {
      auditSvc.stop();
    }
  }

  /**
   * Verifies that {@code AuthenticationHandlerHook} cryptographic verification (including AEAD
   * decryption) executes off the Netty I/O event-loop thread, and that a single keep-alive TCP
   * connection cleanly switches between non-streaming ({@code HttpObjectAggregator}), streaming
   * ({@code HttpServerExpectContinueHandler}), and non-streaming requests.
   */
  @Test
  public void testAuthCryptoRunsOnWorkerExecutorAndKeepAliveSwitchesStreamingModes()
      throws Exception {
    String sysHeader = signSystemHeader("cdap");
    Credential encryptedUserCred = cipherService.wrapExternalCredential("alice", "oauth-alice");
    String extHeader = encryptedUserCred.getType().getQualifiedName()
        + " " + encryptedUserCred.getValue();

    try (Socket socket = new Socket("127.0.0.1", serverAddress.getPort())) {
      socket.setTcpNoDelay(true);
      socket.setSoTimeout(5000);
      OutputStream out = socket.getOutputStream();
      BufferedReader reader = new BufferedReader(
          new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));

      // 1. Non-streaming POST sent in two separate writes (exercises HttpObjectAggregator).
      String part1 = "hello-";
      String part2 = "world!";
      int totalLen = part1.length() + part2.length();
      String req1Headers = "POST /v3Internal/secret HTTP/1.1\r\n"
          + "Host: localhost\r\n"
          + "Connection: keep-alive\r\n"
          + "Content-Length: " + totalLen + "\r\n"
          + Constants.Security.Headers.USER_ID + ": cdap\r\n"
          + Constants.Security.Headers.RUNTIME_TOKEN + ": " + sysHeader + "\r\n\r\n"
          + part1;
      out.write(req1Headers.getBytes(StandardCharsets.UTF_8));
      out.flush();
      Thread.sleep(20L);
      out.write(part2.getBytes(StandardCharsets.UTF_8));
      out.flush();
      readSingleHttpResponse(reader);
      Assert.assertEquals(totalLen, HANDLER_BODY_BYTES.get());

      // 2. Streaming POST on the SAME keep-alive connection (switches aggregator -> continue).
      HANDLER_BODY_BYTES.set(0);
      String streamBody = "streaming-payload-bytes";
      String req2 = "POST /v3Internal/stream HTTP/1.1\r\n"
          + "Host: localhost\r\n"
          + "Connection: keep-alive\r\n"
          + "Content-Length: " + streamBody.length() + "\r\n"
          + Constants.Security.Headers.USER_ID + ": cdap\r\n"
          + Constants.Security.Headers.RUNTIME_TOKEN + ": " + sysHeader + "\r\n\r\n"
          + streamBody;
      out.write(req2.getBytes(StandardCharsets.UTF_8));
      out.flush();
      readSingleHttpResponse(reader);
      Assert.assertEquals(streamBody.length(), HANDLER_BODY_BYTES.get());

      // 3. Non-streaming GET with AEAD-encrypted credential (switches continue -> aggregator)
      // and verifies AEAD decryption executed off the Netty I/O event-loop thread.
      LAST_IO_LOOP_THREAD.set(null);
      LAST_DECRYPT_THREAD.set(null);
      String req3 = "GET /v3/namespaces/default/apps/a..b HTTP/1.1\r\n"
          + "Host: localhost\r\n"
          + "Connection: close\r\n"
          + Constants.Security.Headers.USER_ID + ": alice\r\n"
          + Constants.Security.Headers.RUNTIME_TOKEN + ": " + extHeader + "\r\n\r\n";
      out.write(req3.getBytes(StandardCharsets.UTF_8));
      out.flush();
      readSingleHttpResponse(reader);

      Thread ioThread = LAST_IO_LOOP_THREAD.get();
      Thread decryptThread = LAST_DECRYPT_THREAD.get();
      Assert.assertNotNull("Expected I/O event loop thread to be recorded", ioThread);
      Assert.assertNotNull("Expected AEAD decryption to execute during auth", decryptThread);
      Assert.assertNotSame(
          "AEAD decryption must run on executor pool rather than I/O event-loop thread ("
              + ioThread.getName() + ")",
          ioThread, decryptThread);
    }
  }

  private static void readSingleHttpResponse(BufferedReader reader) throws IOException {
    String status = reader.readLine();
    Assert.assertNotNull(status);
    Assert.assertTrue("Expected 200 OK, got: " + status, status.startsWith("HTTP/1.1 200"));
    int contentLength = 0;
    String line;
    while ((line = reader.readLine()) != null && !line.isEmpty()) {
      int idx = line.indexOf(':');
      if (idx > 0 && line.substring(0, idx).trim().equalsIgnoreCase("content-length")) {
        contentLength = Integer.parseInt(line.substring(idx + 1).trim());
      }
    }
    for (int i = 0; i < contentLength; i++) {
      Assert.assertTrue(reader.read() != -1);
    }
  }

  private static String signSystemHeader(String username) throws IOException {
    long now = System.currentTimeMillis();
    AccessToken token = tokenManager.signIdentifier(new UserIdentity(
        username, UserIdentity.IdentifierType.INTERNAL, Collections.emptyList(),
        now, now + 60_000L));
    return Credential.CredentialType.INTERNAL.getQualifiedName() + " "
        + Base64.getEncoder().encodeToString(tokenCodec.encode(token));
  }

  private static String sendRawBytes(byte[] bytes) throws IOException {
    try (Socket socket = new Socket("127.0.0.1", serverAddress.getPort())) {
      socket.setSoTimeout(5000);
      OutputStream out = socket.getOutputStream();
      out.write(bytes);
      out.flush();
      StringBuilder sb = new StringBuilder();
      byte[] buf = new byte[4096];
      int read;
      try {
        while ((read = socket.getInputStream().read(buf)) != -1) {
          sb.append(new String(buf, 0, read, StandardCharsets.UTF_8));
        }
      } catch (SocketTimeoutException e) {
        throw e;
      } catch (IOException ignoredOnClose) {
        // Server closed connection after error response
      }
      return sb.toString();
    }
  }

  /**
   * Public handler enqueueing an {@code AuditLogContext} for keep-alive audit verification.
   */
  public static final class AuditedTestHandler extends AbstractHttpHandler {

    @GET
    @Path("/v3/audited")
    public void audited(HttpRequest request, HttpResponder responder) {
      SecurityRequestContext.enqueueAuditLogContext(
          new AuditLogContext.Builder()
              .setAuditLoggingRequired(true)
              .setAuditLogBody("audited")
              .build());
      responder.sendString(HttpResponseStatus.OK, "ok");
    }
  }

  /**
   * Minimal handler exercising pipelining, body buffering, and legal CDAP URI patterns.
   */
  public static final class PipelineTestHandler extends AbstractHttpHandler {

    @GET
    @Path("/v3/allowed")
    public void allowed(HttpRequest request, HttpResponder responder) {
      ALLOWED_INVOCATIONS.incrementAndGet();
      responder.sendString(HttpResponseStatus.OK, "allowed");
    }

    @DELETE
    @Path("/v3/forbidden")
    public void forbidden(HttpRequest request, HttpResponder responder) {
      FORBIDDEN_INVOCATIONS.incrementAndGet();
      responder.sendString(HttpResponseStatus.OK, "forbidden-executed");
    }

    @POST
    @Path("/v3Internal/secret")
    public void uploadSecret(FullHttpRequest request, HttpResponder responder) throws Exception {
      String body = request.content().toString(StandardCharsets.UTF_8);
      HANDLER_BODY_BYTES.addAndGet(request.content().readableBytes());
      if ("hold".equals(body)) {
        CountDownLatch latch = HOLD_UPLOAD_RELEASE.get();
        if (latch != null) {
          latch.await(5, TimeUnit.SECONDS);
        }
      }
      responder.sendString(HttpResponseStatus.OK, "uploaded");
    }

    @POST
    @Path("/v3Internal/stream")
    public BodyConsumer streamUpload(HttpRequest request, HttpResponder responder) {
      return new BodyConsumer() {
        @Override
        public void chunk(ByteBuf content, HttpResponder r) {
          HANDLER_BODY_BYTES.addAndGet(content.readableBytes());
        }

        @Override
        public void finished(HttpResponder r) {
          r.sendString(HttpResponseStatus.OK, "streamed");
        }

        @Override
        public void handleError(Throwable cause) {
          // no-op
        }
      };
    }

    @GET
    @Path("/v3/namespaces/{ns}/apps/{app}")
    public void dottedApp(HttpRequest request, HttpResponder responder,
        @PathParam("ns") String ns, @PathParam("app") String app) {
      responder.sendString(HttpResponseStatus.OK, ns + "/" + app);
    }

    @GET
    @Path("/v3Internal/location/**")
    public void fileLocation(HttpRequest request, HttpResponder responder) {
      responder.sendString(HttpResponseStatus.OK, request.uri());
    }

    @GET
    @Path("/v3Internal/namespaces/{ns}/apps/{app}/states/{key}")
    public void appState(HttpRequest request, HttpResponder responder,
        @PathParam("key") String key) {
      responder.sendString(HttpResponseStatus.OK, key);
    }

    @GET
    @Path("/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/contexts/{ctx}"
        + "/connections/**")
    public void connection(HttpRequest request, HttpResponder responder) {
      responder.sendString(HttpResponseStatus.OK, request.uri());
    }
  }
}
