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

package io.cdap.cdap.internal.tethering;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.internal.profile.ProfileService;
import io.cdap.cdap.messaging.spi.MessagingService;
import io.cdap.cdap.proto.element.EntityType;
import io.cdap.cdap.proto.id.EntityId;
import io.cdap.cdap.proto.id.InstanceId;
import io.cdap.cdap.proto.security.Authorizable;
import io.cdap.cdap.proto.security.InstancePermission;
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
 * Authorization unit tests for {@link TetheringHandler}.
 */
public class TetheringHandlerAuthorizationTest {

  private static final Principal TEST_PRINCIPAL =
      new Principal("tester", Principal.PrincipalType.USER);

  @Test
  public void testTetheringEndpointsRequireInstanceTetherPermission() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    TetheringStore store = mock(TetheringStore.class);
    MessagingService messagingService = mock(MessagingService.class);
    ProfileService profileService = mock(ProfileService.class);
    StubContextAccessEnforcer enforcer = new StubContextAccessEnforcer();

    TetheringHandler handler = new TetheringHandler(
        cConf, store, messagingService, profileService, enforcer);

    // Unprivileged and Instance GET-only callers are rejected BEFORE touching store or messaging
    assertUnauthorized(() -> handler.getTethers(mock(HttpRequest.class), mock(HttpResponder.class)));
    assertUnauthorized(() -> handler.getTether(
        mock(HttpRequest.class), mock(HttpResponder.class), "peer-1"));
    assertUnauthorized(() -> handler.deleteTether(
        mock(HttpRequest.class), mock(HttpResponder.class), "peer-1"));

    enforcer.grant(InstanceId.SELF, StandardPermission.GET);
    assertUnauthorized(() -> handler.getTethers(mock(HttpRequest.class), mock(HttpResponder.class)));
    assertUnauthorized(() -> handler.deleteTether(
        mock(HttpRequest.class), mock(HttpResponder.class), "peer-1"));
    verifyNoInteractions(store, messagingService, profileService);

    // InstancePermission.TETHER permits list, get, and delete
    enforcer.grant(InstanceId.SELF, InstancePermission.TETHER);
    when(store.getPeers()).thenReturn(Collections.emptyList());
    PeerInfo peerInfo = new PeerInfo("peer-1", "http://peer-1", TetheringStatus.ACCEPTED,
        new PeerMetadata(Collections.emptyList(), Collections.emptyMap(), null), 100L);
    when(store.getPeer("peer-1")).thenReturn(peerInfo);

    HttpResponder listResponder = mock(HttpResponder.class);
    handler.getTethers(mock(HttpRequest.class), listResponder);
    verify(listResponder).sendJson(eq(HttpResponseStatus.OK), eq("[]"));

    HttpResponder getResponder = mock(HttpResponder.class);
    handler.getTether(mock(HttpRequest.class), getResponder, "peer-1");
    verify(getResponder).sendJson(eq(HttpResponseStatus.OK), anyString());

    HttpResponder delResponder = mock(HttpResponder.class);
    handler.deleteTether(mock(HttpRequest.class), delResponder, "peer-1");
    verify(store).deletePeer("peer-1", true);
    verify(messagingService).deleteTopic(any());
    verify(delResponder).sendStatus(HttpResponseStatus.OK);
  }

  private static void assertUnauthorized(ThrowingRunnable action) throws Exception {
    try {
      action.run();
      Assert.fail("Expected UnauthorizedException");
    } catch (UnauthorizedException expected) {
      // expected
    }
  }

  @FunctionalInterface
  private interface ThrowingRunnable {
    void run() throws Exception;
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
