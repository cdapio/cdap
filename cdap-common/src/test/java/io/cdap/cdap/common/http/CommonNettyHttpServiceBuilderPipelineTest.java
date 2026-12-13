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

package io.cdap.cdap.common.http;

import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.ChannelAuthenticationMode;
import io.cdap.cdap.common.security.auth.CredentialVerifier;
import io.cdap.cdap.common.security.auth.ServiceEndpointAuthPolicy;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.ChannelPipelineModifier;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.channel.ChannelPipeline;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.URL;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.ws.rs.GET;
import javax.ws.rs.Path;
import org.junit.Assert;
import org.junit.Test;

/**
 * Verifies {@link CommonNettyHttpServiceBuilder} pipeline fail-closed invariants when an
 * additional {@link ChannelPipelineModifier} attempts to remove mandatory security handlers.
 */
public class CommonNettyHttpServiceBuilderPipelineTest {

  @Test
  public void testAdditionalModifierRemovingSecurityHandlerClosesChannel() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);

    CredentialVerifier allowSystem = (req, rule) ->
        new VerifiedCaller.Builder(CallerTrustTier.SYSTEM, "sys").build();
    AtomicBoolean modifierInvoked = new AtomicBoolean(false);

    NettyHttpService service = new CommonNettyHttpServiceBuilder(
        cConf, "tamper-test", new NoOpMetricsCollectionService(),
        ChannelAuthenticationMode.STRICT,
        new ServiceEndpointAuthPolicy(Collections.emptyList()),
        allowSystem, null)
        .setHost("127.0.0.1")
        .setPort(0)
        .setHttpHandlers(new PingTestHandler())
        .setChannelPipelineModifier(new ChannelPipelineModifier() {
          @Override
          public void modify(ChannelPipeline pipeline) {
            modifierInvoked.set(true);
            pipeline.remove(RequestGuardChannelHandler.HANDLER_NAME);
          }
        })
        .build();

    service.start();
    try {
      InetSocketAddress addr = service.getBindAddress();
      HttpURLConnection conn = (HttpURLConnection) new URL(
          "http", addr.getHostString(), addr.getPort(), "/v3/ping").openConnection();
      conn.setConnectTimeout(5000);
      conn.setReadTimeout(5000);
      try {
        conn.getResponseCode();
        Assert.fail("Expected connection failure when security pipeline invariant is violated");
      } catch (IOException expected) {
        // ChannelInitializer throws IllegalStateException and closes the channel fail-closed.
      } finally {
        conn.disconnect();
      }
      Assert.assertTrue("Additional modifier should have run before invariant failure",
          modifierInvoked.get());
    } finally {
      service.stop();
    }
  }

  /**
   * Minimal HTTP handler for pipeline invariant verification.
   */
  public static final class PingTestHandler extends AbstractHttpHandler {

    @GET
    @Path("/v3/ping")
    public void ping(HttpRequest request, HttpResponder responder) {
      responder.sendStatus(HttpResponseStatus.OK);
    }
  }
}
