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

package io.cdap.cdap.security.impersonation;

import static org.mockito.Matchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.google.common.collect.ImmutableMap;
import io.cdap.cdap.internal.app.runtime.SystemArguments;
import io.cdap.cdap.proto.id.KerberosPrincipalId;
import io.cdap.cdap.proto.security.AccessPermission;
import io.cdap.cdap.proto.security.Permission;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.security.spi.authorization.ContextAccessEnforcer;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Unit tests for {@link RuntimeImpersonationAuthorizer}.
 */
public class RuntimeImpersonationAuthorizerTest {

  private static final Principal CALLER = new Principal("low-priv-user", Principal.PrincipalType.USER);
  private static final String VICTIM_PRINCIPAL = "victim-prod-sa@proj.iam.gserviceaccount.com";
  private static final KerberosPrincipalId VICTIM_ID = new KerberosPrincipalId(VICTIM_PRINCIPAL);

  private ContextAccessEnforcer contextAccessEnforcer;
  private RuntimeImpersonationAuthorizer authorizer;

  @Before
  public void setUp() {
    contextAccessEnforcer = mock(ContextAccessEnforcer.class);
    doThrow(new UnauthorizedException(CALLER, AccessPermission.IMPERSONATE, VICTIM_ID))
        .when(contextAccessEnforcer)
        .enforce(VICTIM_ID, AccessPermission.IMPERSONATE);
    authorizer = new RuntimeImpersonationAuthorizer(contextAccessEnforcer);
  }

  @Test
  public void testEnforcesUnscopedPrincipalWithoutKeytab() {
    Map<String, String> args =
        ImmutableMap.of(SystemArguments.RUNTIME_PRINCIPAL_NAME, VICTIM_PRINCIPAL);
    try {
      authorizer.authorize(args);
      Assert.fail("Expected UnauthorizedException");
    } catch (UnauthorizedException expected) {
      // expected
    }
    verify(contextAccessEnforcer).enforce(VICTIM_ID, AccessPermission.IMPERSONATE);
  }

  @Test
  public void testEnforcesScopedPrincipals() {
    String[] scopedKeys = {
        "spark.*." + SystemArguments.RUNTIME_PRINCIPAL_NAME,
        "workflow.DataPipelineWorkflow." + SystemArguments.RUNTIME_PRINCIPAL_NAME,
        "app.myApp." + SystemArguments.RUNTIME_PRINCIPAL_NAME,
        "cluster.myCluster." + SystemArguments.RUNTIME_PRINCIPAL_NAME
    };
    for (String scopedKey : scopedKeys) {
      Map<String, String> args = ImmutableMap.of(scopedKey, VICTIM_PRINCIPAL);
      try {
        authorizer.authorize(args);
        Assert.fail("Expected UnauthorizedException for scoped key: " + scopedKey);
      } catch (UnauthorizedException expected) {
        // expected
      }
    }
    verify(contextAccessEnforcer, times(scopedKeys.length))
        .enforce(VICTIM_ID, AccessPermission.IMPERSONATE);
  }

  @Test
  public void testIgnoresNullEmptyBlankAndUnrelatedKeys() {
    authorizer.authorize(null);
    authorizer.authorize(Collections.emptyMap());
    Map<String, String> ignoredArgs = new HashMap<>();
    ignoredArgs.put(null, VICTIM_PRINCIPAL);
    ignoredArgs.put(SystemArguments.RUNTIME_PRINCIPAL_NAME, null);
    ignoredArgs.put("spark.*." + SystemArguments.RUNTIME_PRINCIPAL_NAME, "");
    ignoredArgs.put("app.myApp." + SystemArguments.RUNTIME_PRINCIPAL_NAME, "   ");
    ignoredArgs.put("custom_" + SystemArguments.RUNTIME_PRINCIPAL_NAME, VICTIM_PRINCIPAL);
    authorizer.authorize(ignoredArgs);
    verify(contextAccessEnforcer, never()).enforce(any(), any(Permission.class));
  }

  @Test
  public void testDeduplicatesSamePrincipalAcrossScopes() {
    String allowedPrincipal = "allowed-sa@proj.iam.gserviceaccount.com";
    String secondAllowedPrincipal = "second-allowed-sa@proj.iam.gserviceaccount.com";
    KerberosPrincipalId allowedId = new KerberosPrincipalId(allowedPrincipal);
    KerberosPrincipalId secondAllowedId = new KerberosPrincipalId(secondAllowedPrincipal);

    authorizer.authorize(
        ImmutableMap.of(
            SystemArguments.RUNTIME_PRINCIPAL_NAME, allowedPrincipal,
            "spark.*." + SystemArguments.RUNTIME_PRINCIPAL_NAME, allowedPrincipal,
            "workflow.wf." + SystemArguments.RUNTIME_PRINCIPAL_NAME, secondAllowedPrincipal));
    verify(contextAccessEnforcer, times(1)).enforce(allowedId, AccessPermission.IMPERSONATE);
    verify(contextAccessEnforcer, times(1)).enforce(secondAllowedId, AccessPermission.IMPERSONATE);
  }
}
