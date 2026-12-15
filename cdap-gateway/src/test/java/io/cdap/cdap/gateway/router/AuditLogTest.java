/*
 * Copyright © 2017-2021 Cask Data, Inc.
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

package io.cdap.cdap.gateway.router;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import ch.qos.logback.core.status.OnConsoleStatusListener;
import ch.qos.logback.core.status.StatusManager;
import com.google.common.collect.Iterators;
import com.google.common.io.ByteStreams;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.encryption.DisabledCredentialCipherService;
import io.cdap.cdap.common.security.AuditDetail;
import io.cdap.cdap.common.security.AuditPolicy;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.security.auth.TokenValidator;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.handler.codec.http.EmptyHttpHeaders;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import javax.ws.rs.GET;
import javax.ws.rs.HeaderParam;
import javax.ws.rs.POST;
import javax.ws.rs.PUT;
import javax.ws.rs.Path;
import javax.ws.rs.QueryParam;
import org.apache.twill.common.Cancellable;
import org.apache.twill.discovery.Discoverable;
import org.apache.twill.discovery.InMemoryDiscoveryService;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.slf4j.LoggerFactory;

/**
 * Unit-test for audit log.
 */
public class AuditLogTest {

  @ClassRule
  public static final TemporaryFolder TEMP_FOLDER = new TemporaryFolder();

  private static NettyRouter router;
  private static NettyHttpService httpService;
  private static Cancellable cancelDiscovery;
  private static URI baseURI;

  @BeforeClass
  public static void init() throws Exception {
    // Configure a log appender programmatically for the audit log
    TestLogAppender.addAppender(Constants.Router.AUDIT_LOGGER_NAME);
    ((ch.qos.logback.classic.Logger) LoggerFactory.getLogger(Constants.Router.AUDIT_LOGGER_NAME))
        .setLevel(Level.TRACE);

    CConfiguration cConf = CConfiguration.create();
    SConfiguration sConf = SConfiguration.create();

    cConf.set(Constants.Router.ADDRESS, InetAddress.getLoopbackAddress().getHostAddress());
    cConf.setInt(Constants.Router.ROUTER_PORT, 0);
    cConf.setBoolean(Constants.Router.ROUTER_AUDIT_LOG_ENABLED, true);

    InMemoryDiscoveryService discoveryService = new InMemoryDiscoveryService();

    RouterServiceLookup serviceLookup = new RouterServiceLookup(cConf, discoveryService,
        new RouterPathLookup());

    TokenValidator successValidator = new SuccessTokenValidator();
    router = new NettyRouter(cConf, sConf, InetAddress.getLoopbackAddress(), serviceLookup,
        successValidator,
        new MockAccessTokenIdentityExtractor(successValidator), discoveryService,
        new DisabledCredentialCipherService(), null, null);
    Services.startAndWait(router);

    httpService = NettyHttpService.builder("test").setHttpHandlers(new TestHandler()).build();
    httpService.start();

    cancelDiscovery = discoveryService.register(new Discoverable(Constants.Service.APP_FABRIC_HTTP,
        httpService.getBindAddress()));

    int port = router.getBoundAddress().orElseThrow(IllegalStateException::new).getPort();
    baseURI = URI.create(String.format("http://%s:%d", cConf.get(Constants.Router.ADDRESS), port));
  }

  @AfterClass
  public static void finish() throws Exception {
    cancelDiscovery.cancel();
    httpService.stop();
    Services.stopAndWait(router);
  }

  @Test
  public void testAuditLog() throws IOException {
    HttpURLConnection urlConn = createURLConnection("/v3/test/get", HttpMethod.GET);
    Assert.assertEquals(200, urlConn.getResponseCode());
    urlConn.getInputStream().close();

    urlConn = createURLConnection("/v3/test/put", HttpMethod.PUT);
    urlConn.getOutputStream().write("Test Put".getBytes(StandardCharsets.UTF_8));
    Assert.assertEquals(200, urlConn.getResponseCode());
    Assert.assertEquals("Test Put",
        new String(ByteStreams.toByteArray(urlConn.getInputStream()), "UTF-8"));
    urlConn.getInputStream().close();

    urlConn = createURLConnection("/v3/test/post", HttpMethod.POST);
    urlConn.getOutputStream().write("Test Post".getBytes(StandardCharsets.UTF_8));
    Assert.assertEquals(200, urlConn.getResponseCode());
    Assert.assertEquals("Test Post",
        new String(ByteStreams.toByteArray(urlConn.getInputStream()), "UTF-8"));
    urlConn.getInputStream().close();

    urlConn = createURLConnection("/v3/test/postHeaders", HttpMethod.POST);
    urlConn.setRequestProperty("user-id", "cdap");
    urlConn.getOutputStream().write("Post Headers".getBytes(StandardCharsets.UTF_8));
    Assert.assertEquals(200, urlConn.getResponseCode());
    Assert.assertEquals("Post Headers",
        new String(ByteStreams.toByteArray(urlConn.getInputStream()), "UTF-8"));
    urlConn.getInputStream().close();

    List<String> loggedMessages = TestLogAppender.INSTANCE.getLoggedMessages();
    Assert.assertEquals(4, loggedMessages.size());

    Assert.assertTrue(loggedMessages.get(0).endsWith("\"GET /v3/test/get HTTP/1.1\" - - 200 0 -"));
    Assert.assertTrue(loggedMessages.get(1).endsWith("\"PUT /v3/test/put HTTP/1.1\" - Test Put 200 8 -"));
    Assert.assertTrue(
        loggedMessages.get(2).endsWith("\"POST /v3/test/post HTTP/1.1\" - Test Post 200 9 Test Post"));
    Assert.assertTrue(
        loggedMessages.get(3).endsWith(
            "\"POST /v3/test/postHeaders HTTP/1.1\" {user-id=cdap} Post Headers 200 12 Post Headers"));
  }

  private HttpURLConnection createURLConnection(String path, HttpMethod method) throws IOException {
    HttpURLConnection urlConn = (HttpURLConnection) baseURI.resolve(path).toURL().openConnection();
    urlConn.setRequestMethod(method.name());
    if (method.equals(HttpMethod.PUT) || method.equals(HttpMethod.POST)) {
      urlConn.setDoOutput(true);
    }

    return urlConn;
  }

  /**
   * A testing handler.
   */
  public static final class TestHandler extends AbstractHttpHandler {

    @Path("/v3/test/get")
    @GET
    public void get(HttpRequest request, HttpResponder responder, @QueryParam("q") String query) {
      responder.sendString(HttpResponseStatus.OK, query);
    }

    @Path("/v3/test/put")
    @PUT
    @AuditPolicy(AuditDetail.REQUEST_BODY)
    public void put(FullHttpRequest request, HttpResponder responder) {
      responder.sendContent(HttpResponseStatus.OK, request.content().retainedDuplicate(),
          EmptyHttpHeaders.INSTANCE);
    }

    @Path("/v3/test/post")
    @POST
    @AuditPolicy({AuditDetail.REQUEST_BODY, AuditDetail.RESPONSE_BODY})
    public void post(FullHttpRequest request, HttpResponder responder) {
      responder.sendContent(HttpResponseStatus.OK, request.content().retainedDuplicate(),
          EmptyHttpHeaders.INSTANCE);
    }

    @Path("/v3/test/postHeaders")
    @POST
    @AuditPolicy({AuditDetail.REQUEST_BODY, AuditDetail.RESPONSE_BODY, AuditDetail.HEADERS})
    public void postHeaders(FullHttpRequest request, HttpResponder responder,
        @HeaderParam("user-id") String userId) {
      responder.sendContent(HttpResponseStatus.OK, request.content().retainedDuplicate(),
          EmptyHttpHeaders.INSTANCE);
    }
  }

  /**
   * A log appender for holding audit log events.
   */
  private static final class TestLogAppender extends AppenderBase<ILoggingEvent> {

    private static final TestLogAppender INSTANCE = new TestLogAppender();

    private final Queue<String> loggedMessages = new ConcurrentLinkedQueue<>();

    static void addAppender(String loggerName) {
      LoggerContext loggerContext = (LoggerContext) LoggerFactory.getILoggerFactory();
      Logger logger = loggerContext.getLogger(loggerName);

      // Check if the logger already contains the logAppender
      if (Iterators.contains(logger.iteratorForAppenders(), INSTANCE)) {
        return;
      }

      INSTANCE.setContext(loggerContext);

      // Display any errors during initialization of log appender to console
      StatusManager statusManager = loggerContext.getStatusManager();
      OnConsoleStatusListener onConsoleListener = new OnConsoleStatusListener();
      statusManager.add(onConsoleListener);

      INSTANCE.start();
      logger.addAppender(INSTANCE);
    }

    @Override
    protected void append(ILoggingEvent event) {
      loggedMessages.add(event.getFormattedMessage());
    }

    List<String> getLoggedMessages() {
      return new ArrayList<>(loggedMessages);
    }
  }
}
