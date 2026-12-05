/*
 * Copyright © 2017-2019 Cask Data, Inc.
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

package io.cdap.cdap.app.runtime.spark;

import com.google.common.util.concurrent.AbstractIdleService;
import io.cdap.cdap.common.HttpExceptionHandler;
import io.cdap.cdap.common.http.CommonNettyHttpServiceFactory;
import io.cdap.cdap.common.security.auth.ChannelAuthenticationMode;
import io.cdap.cdap.common.security.auth.CredentialVerifier;
import io.cdap.cdap.common.security.auth.PerRunTokenVerifier;
import io.cdap.cdap.common.security.auth.ServiceEndpointAuthPolicy;
import io.cdap.http.HttpHandler;
import io.cdap.http.NettyHttpService;
import java.net.InetSocketAddress;
import java.net.URI;
import javax.annotation.Nullable;

/**
 * An HTTP service that runs in the Spark driver process for providing various functionalities to executors,
 * such as transaction and file services.
 */
final class SparkDriverHttpService extends AbstractIdleService {

  private final NettyHttpService httpServer;

  /**
   * Creates a {@link SparkDriverHttpService} routed through {@link CommonNettyHttpServiceFactory}
   * with {@link ChannelAuthenticationMode#PER_RUN_TOKEN}.
   *
   * @param programName Spark program name
   * @param hostname bind hostname
   * @param commonNettyHttpServiceFactory HTTP service factory
   * @param runtimeToken optional per-submission shared secret
   * @param handlers HTTP handlers to mount
   */
  SparkDriverHttpService(String programName, String hostname,
      CommonNettyHttpServiceFactory commonNettyHttpServiceFactory,
      @Nullable String runtimeToken, HttpHandler... handlers) {
    CredentialVerifier verifier = (runtimeToken != null && !runtimeToken.trim().isEmpty())
        ? new PerRunTokenVerifier(runtimeToken) : null;
    this.httpServer = commonNettyHttpServiceFactory.builder(programName + "-http-service",
            ChannelAuthenticationMode.PER_RUN_TOKEN,
            new ServiceEndpointAuthPolicy(), verifier)
      .setHttpHandlers(handlers)
      .setExceptionHandler(new HttpExceptionHandler())
      .setHost(hostname)
      .build();
  }

  @Override
  protected void startUp() throws Exception {
    httpServer.start();
  }

  @Override
  protected void shutDown() throws Exception {
    httpServer.stop();
  }

  /**
   * Returns the base {@link URI} for talking to this service remotely through HTTP.
   */
  URI getBaseURI() {
    InetSocketAddress bindAddress = httpServer.getBindAddress();
    if (bindAddress == null) {
      throw new IllegalStateException("SparkDriverHttpService hasn't been started");
    }
    return URI.create(String.format("http://%s:%d", bindAddress.getHostName(), bindAddress.getPort()));
  }
}
