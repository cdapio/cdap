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

package io.cdap.cdap.common.security.auth;

import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.proto.security.Credential;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nullable;
import org.junit.Assert;
import org.junit.Test;

/**
 * Unit tests for {@link TaskWorkerClientAuthHeaders}.
 */
public class TaskWorkerClientAuthHeadersTest {

  @Test
  public void testReturnsEmptyWhenInternalAuthDisabled() {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, false);
    TaskWorkerClientAuthHeaders headers = new TaskWorkerClientAuthHeaders(cConf);

    Assert.assertTrue(headers.isAvailable());
    Assert.assertTrue(headers.get().isEmpty());
  }

  @Test
  public void testFailsClosedWithoutIssuerWhenInternalAuthEnabled() {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    TaskWorkerClientAuthHeaders headers = new TaskWorkerClientAuthHeaders(cConf);

    Assert.assertFalse(headers.isAvailable());
    try {
      headers.get();
      Assert.fail("Expected IllegalStateException when issuer is not configured");
    } catch (IllegalStateException expected) {
      // expected
    }
  }

  @Test
  public void testLazilyMintsFreshDispatchTokenPerCall() {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    TaskWorkerClientAuthHeaders headers = new TaskWorkerClientAuthHeaders(cConf);

    AtomicInteger counter = new AtomicInteger();
    List<String> taskIds = new ArrayList<>();
    headers.setTaskDelegationTokenIssuer(new TaskDelegationTokenIssuer() {
      @Override
      public Credential mintTaskDelegationToken(String taskId, String namespace,
          @Nullable String onBehalfOfUser, @Nullable String allowedSecureKey, long ttlMs) {
        throw new UnsupportedOperationException();
      }

      @Override
      public Credential mintTaskDispatchToken(String taskId, long ttlMs) {
        taskIds.add(taskId);
        return new Credential("tok-" + counter.incrementAndGet(),
            Credential.CredentialType.INTERNAL);
      }
    });

    Assert.assertTrue(headers.isAvailable());
    Map<String, String> first = headers.get();
    Map<String, String> second = headers.get();

    Assert.assertEquals("CDAP-Internal tok-1",
        first.get(Constants.Security.Headers.WORKER_CLIENT_TOKEN));
    Assert.assertEquals("CDAP-Internal tok-2",
        second.get(Constants.Security.Headers.WORKER_CLIENT_TOKEN));
    Assert.assertEquals(2, taskIds.size());
    Assert.assertNotEquals(taskIds.get(0), taskIds.get(1));
  }

  @Test
  public void testWrapsIoExceptionInUncheckedIoException() {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    TaskWorkerClientAuthHeaders headers = new TaskWorkerClientAuthHeaders(cConf);
    headers.setTaskDelegationTokenIssuer(new TaskDelegationTokenIssuer() {
      @Override
      public Credential mintTaskDelegationToken(String taskId, String namespace,
          @Nullable String onBehalfOfUser, @Nullable String allowedSecureKey, long ttlMs) {
        throw new UnsupportedOperationException();
      }

      @Override
      public Credential mintTaskDispatchToken(String taskId, long ttlMs) throws IOException {
        throw new IOException("TokenManager not running");
      }
    });

    try {
      headers.get();
      Assert.fail("Expected UncheckedIOException when issuer fails");
    } catch (UncheckedIOException expected) {
      // expected
    }
  }
}
