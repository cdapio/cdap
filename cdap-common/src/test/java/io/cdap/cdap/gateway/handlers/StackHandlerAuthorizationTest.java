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

package io.cdap.cdap.gateway.handlers;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.NotFoundException;
import io.cdap.cdap.proto.element.EntityType;
import io.cdap.cdap.proto.id.EntityId;
import io.cdap.cdap.proto.id.InstanceId;
import io.cdap.cdap.proto.id.SystemServiceId;
import io.cdap.cdap.proto.security.Authorizable;
import io.cdap.cdap.proto.security.Permission;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.cdap.security.spi.authorization.ContextAccessEnforcer;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.http.HttpResponder;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.junit.Assert;
import org.junit.Test;

/**
 * Authorization unit tests for {@link StackHandler}.
 */
public class StackHandlerAuthorizationTest {

  private static final Principal TEST_PRINCIPAL =
      new Principal("tester", Principal.PrincipalType.USER);

  @Test
  public void testStacksDeniedWhenUnauthorized() throws Exception {
    StubContextAccessEnforcer enforcer = new StubContextAccessEnforcer();
    StackHandler handler = new StackHandler(enforcer, "appfabric");
    HttpResponder responder = mock(HttpResponder.class);

    try {
      handler.stacks(mock(HttpRequest.class), responder, "appfabric", 20);
      Assert.fail("Expected UnauthorizedException");
    } catch (UnauthorizedException expected) {
      // expected
    }
    verify(responder, never()).sendString(eq(HttpResponseStatus.OK), anyString());
  }

  @Test
  public void testStacksBoundToHostingServiceBlocksCrossServiceSpoofing() throws Exception {
    StubContextAccessEnforcer enforcer = new StubContextAccessEnforcer();
    enforcer.grant(new SystemServiceId("metrics"), StandardPermission.GET);
    StackHandler appFabricHandler = new StackHandler(enforcer, "appfabric");

    // Caller holding GET only on "metrics" MUST NOT dump appfabric's JVM by requesting "metrics"
    HttpResponder spoofResponder = mock(HttpResponder.class);
    try {
      appFabricHandler.stacks(mock(HttpRequest.class), spoofResponder, "metrics", 10);
      Assert.fail("Expected UnauthorizedException when caller lacks hosting service GET");
    } catch (UnauthorizedException expected) {
      // expected
    }
    verify(spoofResponder, never()).sendString(eq(HttpResponseStatus.OK), anyString());

    // Grant GET on hosting "appfabric": matching path succeeds; mismatched service returns 404
    enforcer.grant(new SystemServiceId("appfabric"), StandardPermission.GET);
    HttpResponder okResponder = mock(HttpResponder.class);
    appFabricHandler.stacks(mock(HttpRequest.class), okResponder, "appfabric", 10);
    verify(okResponder).sendString(eq(HttpResponseStatus.OK), anyString());

    HttpResponder mismatchResponder = mock(HttpResponder.class);
    try {
      appFabricHandler.stacks(mock(HttpRequest.class), mismatchResponder, "metrics", 10);
      Assert.fail("Expected NotFoundException for mismatched path service name");
    } catch (NotFoundException expected) {
      // expected
    }
    verify(mismatchResponder, never()).sendString(eq(HttpResponseStatus.OK), anyString());
  }

  @Test
  public void testUnboundStackHandlerRequiresInstanceGet() throws Exception {
    StubContextAccessEnforcer enforcer = new StubContextAccessEnforcer();
    enforcer.grant(new SystemServiceId("metrics"), StandardPermission.GET);
    StackHandler unboundHandler = new StackHandler(enforcer);

    try {
      unboundHandler.stacks(mock(HttpRequest.class), mock(HttpResponder.class), "metrics", 10);
      Assert.fail("Expected UnauthorizedException without InstanceId.SELF GET");
    } catch (UnauthorizedException expected) {
      // expected
    }

    enforcer.grant(InstanceId.SELF, StandardPermission.GET);
    HttpResponder okResponder = mock(HttpResponder.class);
    unboundHandler.stacks(mock(HttpRequest.class), okResponder, "metrics", 10);
    verify(okResponder).sendString(eq(HttpResponseStatus.OK), anyString());
  }

  @Test
  public void testStacksRejectsInvalidServiceNameAndNegativeDepth() throws Exception {
    StubContextAccessEnforcer enforcer = new StubContextAccessEnforcer();
    StackHandler handler = new StackHandler(enforcer, "appfabric");

    try {
      handler.stacks(mock(HttpRequest.class), mock(HttpResponder.class), "", 10);
      Assert.fail("Expected BadRequestException for empty service name");
    } catch (BadRequestException expected) {
      // expected
    }

    try {
      handler.stacks(mock(HttpRequest.class), mock(HttpResponder.class), "appfabric", -1);
      Assert.fail("Expected BadRequestException for negative depth");
    } catch (BadRequestException expected) {
      // expected
    }
  }

  private static final class StubContextAccessEnforcer implements ContextAccessEnforcer {

    private final Map<EntityId, Set<Permission>> grants = new HashMap<>();

    void grant(EntityId entity, Permission permission) {
      grants.computeIfAbsent(entity, k -> new HashSet<>()).add(permission);
    }

    @Override
    public void enforce(EntityId entity, Permission permission) throws UnauthorizedException {
      enforce(entity, Collections.singleton(permission));
    }

    @Override
    public void enforce(EntityId entity, Set<? extends Permission> permissions)
        throws UnauthorizedException {
      Authorizable.fromEntityId(entity);
      Set<Permission> allowed = grants.getOrDefault(entity, Collections.emptySet());
      if (!allowed.containsAll(permissions)) {
        throw new UnauthorizedException(TEST_PRINCIPAL, permissions, entity);
      }
    }

    @Override
    public void enforceOnParent(EntityType entityType, EntityId parentId, Permission permission)
        throws UnauthorizedException {
      Authorizable.fromEntityId(parentId, entityType);
      throw new UnauthorizedException(TEST_PRINCIPAL, Collections.singleton(permission), parentId);
    }

    @Override
    public Set<? extends EntityId> isVisible(Set<? extends EntityId> entityIds) {
      return Collections.emptySet();
    }
  }
}
