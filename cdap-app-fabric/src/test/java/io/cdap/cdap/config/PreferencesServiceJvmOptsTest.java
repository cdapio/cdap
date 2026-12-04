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

package io.cdap.cdap.config;

import static org.mockito.Matchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import com.google.common.collect.ImmutableMap;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.internal.app.runtime.SystemArguments;
import io.cdap.cdap.messaging.spi.MessagingService;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramId;
import io.cdap.cdap.spi.data.transaction.TransactionRunner;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Unit tests for JVM option validation in {@link PreferencesService}.
 */
public class PreferencesServiceJvmOptsTest {

  private static final String MALICIOUS_OPTS = "-XX:OnOutOfMemoryError=/bin/id -Xmx8m";

  private TransactionRunner transactionRunner;
  private PreferencesService preferencesService;

  @Before
  public void setUp() {
    transactionRunner = mock(TransactionRunner.class);
    preferencesService = new PreferencesService(
        mock(MessagingService.class), CConfiguration.create(), transactionRunner);
  }

  @Test
  public void testSetInstancePropertiesRejectsMaliciousJvmOpts() throws Exception {
    try {
      preferencesService.setProperties(ImmutableMap.of(SystemArguments.JVM_OPTS, MALICIOUS_OPTS));
      Assert.fail("Expected BadRequestException");
    } catch (BadRequestException expected) {
      // expected
    }
    verify(transactionRunner, never()).run(any());
  }

  @Test
  public void testAddInstancePropertiesRejectsMaliciousJvmOpts() throws Exception {
    try {
      preferencesService.addProperties(ImmutableMap.of(SystemArguments.JVM_OPTS, MALICIOUS_OPTS));
      Assert.fail("Expected BadRequestException");
    } catch (BadRequestException expected) {
      // expected
    }
    verify(transactionRunner, never()).run(any());
  }

  @Test
  public void testSetNamespacePropertiesRejectsScopedMaliciousJvmOpts() throws Exception {
    try {
      preferencesService.setProperties(
          NamespaceId.DEFAULT,
          ImmutableMap.of("spark.*." + SystemArguments.JVM_OPTS, MALICIOUS_OPTS));
      Assert.fail("Expected BadRequestException");
    } catch (BadRequestException expected) {
      Assert.assertTrue(expected.getMessage().contains("spark.*." + SystemArguments.JVM_OPTS));
    }
    verify(transactionRunner, never()).run(any());
  }

  @Test
  public void testSetAppPropertiesRejectsMaliciousJvmOpts() throws Exception {
    ApplicationId appId = NamespaceId.DEFAULT.app("myApp");
    try {
      preferencesService.setProperties(
          appId, ImmutableMap.of(SystemArguments.JVM_OPTS, MALICIOUS_OPTS));
      Assert.fail("Expected BadRequestException");
    } catch (BadRequestException expected) {
      // expected
    }
    verify(transactionRunner, never()).run(any());
  }

  @Test
  public void testSetProgramPropertiesRejectsMaliciousJvmOpts() throws Exception {
    ProgramId programId = NamespaceId.DEFAULT.app("myApp").workflow("wf");
    try {
      preferencesService.setProperties(
          programId, ImmutableMap.of(SystemArguments.JVM_OPTS, MALICIOUS_OPTS));
      Assert.fail("Expected BadRequestException");
    } catch (BadRequestException expected) {
      // expected
    }
    verify(transactionRunner, never()).run(any());
  }
}
