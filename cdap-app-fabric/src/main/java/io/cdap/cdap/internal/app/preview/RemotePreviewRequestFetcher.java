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

package io.cdap.cdap.internal.app.preview;

import com.google.common.base.Charsets;
import com.google.gson.Gson;
import com.google.inject.Inject;
import com.google.inject.name.Named;
import io.cdap.cdap.app.preview.PreviewRequest;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.http.DefaultHttpRequestConfig;
import io.cdap.cdap.common.internal.remote.InternalAuthenticator;
import io.cdap.cdap.common.internal.remote.RemoteClient;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.common.http.HttpMethod;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Fetch preview requests from remote server.
 */
public class RemotePreviewRequestFetcher implements PreviewRequestFetcher {

  private static final Logger LOG = LoggerFactory.getLogger(RemotePreviewRequestFetcher.class);
  private static final Gson GSON = new Gson();

  private final RemoteClient remoteClientInternal;
  private final PreviewRequestPollerInfoProvider pollerInfoProvider;

  /**
   * Creates a {@link RemotePreviewRequestFetcher} authenticated with the pod's
   * {@code PREVIEW_RUNNER} worker role credential.
   */
  @Inject
  RemotePreviewRequestFetcher(PreviewRequestPollerInfoProvider pollerInfoProvider,
      RemoteClientFactory remoteClientFactory,
      @Named(Constants.Security.Authentication.WORKER_ROLE_INTERNAL_AUTHENTICATOR)
      InternalAuthenticator workerRoleAuthenticator) {
    this.remoteClientInternal = remoteClientFactory.createRemoteClient(
        Constants.Service.PREVIEW_HTTP,
        new DefaultHttpRequestConfig(false),
        Constants.Gateway.INTERNAL_API_VERSION_3 + "/previews",
        workerRoleAuthenticator);
    this.pollerInfoProvider = pollerInfoProvider;
  }

  @Override
  public Optional<PreviewRequest> fetch() throws IOException, UnauthorizedException {
    byte[] runnerInfo = pollerInfoProvider.get();
    HttpRequest request = remoteClientInternal.requestBuilder(HttpMethod.POST, "requests/pull")
        .withBody(ByteBuffer.wrap(runnerInfo))
        .build();

    HttpResponse httpResponse = remoteClientInternal.execute(request);
    if (httpResponse.getResponseCode() == HttpResponseStatus.OK.code()) {
      PreviewRequest previewRequest = GSON.fromJson(httpResponse.getResponseBodyAsString(),
          PreviewRequest.class);
      return Optional.ofNullable(previewRequest)
          .map(req -> {
            if (req.getPrincipal() != null) {
              SecurityRequestContext.setUserId(req.getPrincipal().getName());
              SecurityRequestContext.setUserCredential(req.getPrincipal().getFullCredential());
            }
            req.setRunnerInfo(runnerInfo);
            return req;
          });
    }
    if (httpResponse.getResponseCode() == HttpResponseStatus.TOO_MANY_REQUESTS.code()) {
      LOG.debug("Preview runner pod reached active preview cap; backing off before polling again");
      return Optional.empty();
    }
    throw new IOException(
        String.format("Received status code:%s and body: %s", httpResponse.getResponseCode(),
            httpResponse.getResponseBodyAsString(Charsets.UTF_8)));
  }
}
