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

package io.cdap.cdap.security.auth.context;

import io.cdap.cdap.api.retry.Idempotency;
import io.cdap.cdap.api.retry.RetryableException;
import io.cdap.cdap.common.http.DefaultHttpRequestConfig;
import io.cdap.cdap.common.internal.remote.DefaultInternalAuthenticator;
import io.cdap.cdap.common.internal.remote.RemoteClient;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.common.http.HttpMethod;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import org.apache.twill.discovery.Discoverable;
import org.apache.twill.discovery.InMemoryDiscoveryService;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

/**
 * Verifies that {@link WorkerAuthenticationContext} wraps transient sidecar {@link IOException}
 * failures in {@link UncheckedIOException} so idempotent {@link RemoteClient} requests map them to
 * {@link RetryableException}.
 */
public class WorkerAuthenticationContextTest {

  @After
  public void tearDown() {
    SecurityRequestContext.reset();
  }

  @Test
  public void testSidecarIoExceptionTranslatesToUncheckedAndRetryableInRemoteClient() {
    WorkerAuthenticationContext ctx = new WorkerAuthenticationContext();
    ctx.setWorkerRoleTokenSupplier(() -> {
      throw new IOException("sidecar starting");
    });

    try {
      ctx.getPrincipal();
      Assert.fail("Expected UncheckedIOException");
    } catch (UncheckedIOException expected) {
      Assert.assertEquals("sidecar starting", expected.getCause().getMessage());
    }

    InMemoryDiscoveryService discovery = new InMemoryDiscoveryService();
    discovery.register(new Discoverable("svc", new InetSocketAddress("127.0.0.1", 1)));
    RemoteClient client = new RemoteClientFactory(discovery, new DefaultInternalAuthenticator(ctx))
        .createRemoteClient("svc", new DefaultHttpRequestConfig(false), "/v3");
    try {
      client.execute(client.requestBuilder(HttpMethod.GET, "/test").build(), Idempotency.IDEMPOTENT);
      Assert.fail("Expected RetryableException");
    } catch (RetryableException expected) {
      Assert.assertTrue(expected.getCause() instanceof IOException);
      Assert.assertEquals("sidecar starting", expected.getCause().getMessage());
    } catch (IOException e) {
      Assert.fail("Expected RetryableException for idempotent request, got " + e);
    }
  }
}
