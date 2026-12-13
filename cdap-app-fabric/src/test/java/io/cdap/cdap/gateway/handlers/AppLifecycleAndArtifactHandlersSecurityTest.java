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

import static org.mockito.Matchers.any;
import static org.mockito.Matchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.gson.Gson;
import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.util.Modules;
import io.cdap.cdap.api.artifact.ArtifactScope;
import io.cdap.cdap.api.artifact.ArtifactVersion;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.api.plugin.PluginClass;
import io.cdap.cdap.app.runtime.ProgramRuntimeService;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.guice.NoOpAuditLogModule;
import io.cdap.cdap.common.id.Id;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.common.namespace.NamespaceQueryAdmin;
import io.cdap.cdap.common.security.auth.CallerIdentityAccessor;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactDescriptor;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactRepository;
import io.cdap.cdap.internal.app.runtime.artifact.AuthorizationArtifactRepository;
import io.cdap.cdap.internal.app.services.ApplicationLifecycleService;
import io.cdap.cdap.proto.app.AppVersion;
import io.cdap.cdap.proto.app.MarkLatestAppsRequest;
import io.cdap.cdap.proto.app.UpdateMultiSourceControlMetaReqeust;
import io.cdap.cdap.proto.app.UpdateSourceControlMetaRequest;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.ArtifactId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.security.Authorizable;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.cdap.security.authorization.AccessControllerInstantiator;
import io.cdap.cdap.security.authorization.AuthorizationEnforcementModule;
import io.cdap.cdap.security.authorization.DefaultAccessEnforcer;
import io.cdap.cdap.security.authorization.InMemoryAccessControllerV2;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.guice.HttpServerSecurityModule;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.http.HttpResponder;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Optional;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Handler-level security tests for {@link AppLifecycleHttpHandlerInternal} and
 * {@link AuthorizationArtifactRepository#getPlugins} backed by real {@link DefaultAccessEnforcer}
 * and {@link InMemoryAccessControllerV2}.
 */
public class AppLifecycleAndArtifactHandlersSecurityTest {

  private static final Gson GSON = new Gson();
  private static final Principal ADMIN = new Principal("admin", Principal.PrincipalType.USER);
  private static final Principal ALICE = new Principal("alice", Principal.PrincipalType.USER);
  private static final Principal BOB = new Principal("bob", Principal.PrincipalType.USER);

  private InMemoryAccessControllerV2 accessController;
  private AtomicReference<Principal> activePrincipal;
  private AtomicReference<VerifiedCaller> activeCaller;
  private AccessEnforcer accessEnforcer;
  private AuthenticationContext authCtx;
  private CallerIdentityAccessor callerAccessor;

  @Before
  public void setUp() {
    accessController = new InMemoryAccessControllerV2();
    activePrincipal = new AtomicReference<>();
    activeCaller = new AtomicReference<>();

    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, false);
    cConf.setBoolean(Constants.Security.Authorization.ENABLED, true);
    cConf.setInt(Constants.Security.Authorization.CACHE_MAX_ENTRIES, 0);

    AccessControllerInstantiator instantiator = mock(AccessControllerInstantiator.class);
    when(instantiator.get()).thenReturn(accessController);
    authCtx = activePrincipal::get;
    callerAccessor = new CallerIdentityAccessor() {
      @Override
      public Optional<VerifiedCaller> getVerifiedCaller() {
        return Optional.ofNullable(activeCaller.get());
      }

      @Override
      public boolean isRequestThread() {
        return activeCaller.get() != null;
      }
    };

    Injector injector = Guice.createInjector(
        new IOModule(),
        new NoOpAuditLogModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new UserCredentialAeadEncryptionModule(),
        new AuthorizationEnforcementModule().getInMemoryModules(),
        Modules.override(new HttpServerSecurityModule(HttpServerSecurityModule.Profile.STRICT))
            .with(new AbstractModule() {
              @Override
              protected void configure() {
                bind(CallerIdentityAccessor.class).toInstance(callerAccessor);
              }
            }),
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(CConfiguration.class).toInstance(cConf);
            bind(SConfiguration.class).toInstance(SConfiguration.create());
            bind(MetricsCollectionService.class).toInstance(new NoOpMetricsCollectionService());
            bind(AccessControllerInstantiator.class).toInstance(instantiator);
            bind(AuthenticationContext.class).toInstance(authCtx);
          }
        }
    );

    accessEnforcer = injector.getInstance(AccessEnforcer.class);
  }

  @Test
  public void testMarkLatestAndUpdateSourceControlMetaAuthorization() throws Exception {
    NamespaceId ns1 = new NamespaceId("ns1");
    ApplicationId app1 = ns1.app("app1", "v1");
    NamespaceQueryAdmin namespaceQueryAdmin = mock(NamespaceQueryAdmin.class);
    when(namespaceQueryAdmin.exists(ns1)).thenReturn(true);
    when(namespaceQueryAdmin.exists(new NamespaceId("ghostNs"))).thenReturn(false);

    ApplicationLifecycleService lifecycleService = mock(ApplicationLifecycleService.class);
    AppLifecycleHttpHandlerInternal handler = new AppLifecycleHttpHandlerInternal(
        CConfiguration.create(), namespaceQueryAdmin, mock(ProgramRuntimeService.class),
        lifecycleService, accessEnforcer, authCtx, callerAccessor);

    MarkLatestAppsRequest markReq = new MarkLatestAppsRequest(
        Collections.singletonList(new AppVersion("app1", "v1")));
    UpdateMultiSourceControlMetaReqeust scmReq = new UpdateMultiSourceControlMetaReqeust(
        Collections.singletonList(new UpdateSourceControlMetaRequest("app1", "v1", null)),
        "commit-1");

    // 1. Worker-wrapped caller targeting system namespace -> 403
    activePrincipal.set(ALICE);
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
        .setBoundNamespace("ns1").setDelegatedViaWorker(WorkerScope.TASK_WORKER).build());
    assertUnauthorized(() -> handler.markApplicationsAsLatest(
        jsonRequest(markReq), mock(HttpResponder.class), "system"));
    assertUnauthorized(() -> handler.updateSourceControlMeta(
        jsonRequest(scmReq), mock(HttpResponder.class), "system"));

    // 2. Unauthorized caller on nonexistent namespace -> 403 (never 404 existence oracle)
    activePrincipal.set(BOB);
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "bob")
        .setBoundNamespace("ghostNs").setDelegatedViaWorker(WorkerScope.TASK_WORKER).build());
    assertUnauthorized(() -> handler.markApplicationsAsLatest(
        jsonRequest(markReq), mock(HttpResponder.class), "ghostNs"));
    verify(namespaceQueryAdmin, never()).exists(new NamespaceId("ghostNs"));

    // 3. Unauthorized caller on existing namespace -> 403
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "bob")
        .setBoundNamespace("ns1").setDelegatedViaWorker(WorkerScope.TASK_WORKER).build());
    assertUnauthorized(() -> handler.markApplicationsAsLatest(
        jsonRequest(markReq), mock(HttpResponder.class), "ns1"));
    assertUnauthorized(() -> handler.updateSourceControlMeta(
        jsonRequest(scmReq), mock(HttpResponder.class), "ns1"));

    // 4. Malformed app identifier -> 400 BadRequestException
    MarkLatestAppsRequest badAppReq = new MarkLatestAppsRequest(
        Collections.singletonList(new AppVersion("bad app!", "v1")));
    try {
      handler.markApplicationsAsLatest(jsonRequest(badAppReq), mock(HttpResponder.class), "ns1");
      Assert.fail("Expected BadRequestException");
    } catch (BadRequestException expected) {
      // expected
    }

    // 5. Authorized worker-wrapped caller with per-app UPDATE permission succeeds -> 200
    accessController.grant(ADMIN, Authorizable.fromEntityId(app1), ALICE,
        Collections.singleton(StandardPermission.UPDATE));
    activePrincipal.set(ALICE);
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
        .setBoundNamespace("ns1").setDelegatedViaWorker(WorkerScope.TASK_WORKER).build());
    HttpResponder markResp = mock(HttpResponder.class);
    handler.markApplicationsAsLatest(jsonRequest(markReq), markResp, "ns1");
    verify(markResp).sendString(eq(HttpResponseStatus.OK), eq(""));

    HttpResponder scmResp = mock(HttpResponder.class);
    handler.updateSourceControlMeta(jsonRequest(scmReq), scmResp, "ns1");
    verify(scmResp).sendString(eq(HttpResponseStatus.OK), eq(""));
  }

  @Test
  public void testAuthorizationArtifactRepositoryGetPluginsEnforcesAndFiltersVisibility()
      throws Exception {
    NamespaceId ns1 = new NamespaceId("ns1");
    ArtifactId userParent = ns1.artifact("user-parent", "1.0.0");
    ArtifactId systemParent = NamespaceId.SYSTEM.artifact("sys-parent", "1.0.0");
    ArtifactId visiblePluginId = ns1.artifact("visible-plugin", "1.0.0");
    ArtifactId hiddenPluginId = ns1.artifact("hidden-plugin", "1.0.0");

    ArtifactDescriptor sysPluginDesc = new ArtifactDescriptor(
        NamespaceId.SYSTEM.getNamespace(),
        new io.cdap.cdap.api.artifact.ArtifactId(
            "sys-plugin", new ArtifactVersion("1.0.0"), ArtifactScope.SYSTEM),
        URI.create("file:///tmp/sys.jar"));
    ArtifactDescriptor visiblePluginDesc = new ArtifactDescriptor(
        ns1.getNamespace(),
        new io.cdap.cdap.api.artifact.ArtifactId(
            "visible-plugin", new ArtifactVersion("1.0.0"), ArtifactScope.USER),
        URI.create("file:///tmp/vis.jar"));
    ArtifactDescriptor hiddenPluginDesc = new ArtifactDescriptor(
        ns1.getNamespace(),
        new io.cdap.cdap.api.artifact.ArtifactId(
            "hidden-plugin", new ArtifactVersion("1.0.0"), ArtifactScope.USER),
        URI.create("file:///tmp/hid.jar"));

    SortedMap<ArtifactDescriptor, Set<PluginClass>> allPlugins = new TreeMap<>();
    allPlugins.put(sysPluginDesc, Collections.emptySet());
    allPlugins.put(visiblePluginDesc, Collections.emptySet());
    allPlugins.put(hiddenPluginDesc, Collections.emptySet());

    ArtifactRepository delegate = mock(ArtifactRepository.class);
    when(delegate.getPlugins(eq(ns1), any())).thenReturn(allPlugins);

    AuthorizationArtifactRepository repo = new AuthorizationArtifactRepository(
        delegate, accessEnforcer, authCtx);

    // 1. Unauthorized user querying plugins of a user parent artifact -> 403
    activePrincipal.set(BOB);
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "bob").build());
    assertUnauthorized(() -> repo.getPlugins(ns1, Id.Artifact.fromEntityId(userParent)));

    // 2. Authorized user on system parent sees system plugins + visible user plugins, NOT hidden
    accessController.grant(ADMIN, Authorizable.fromEntityId(visiblePluginId), ALICE,
        Collections.singleton(StandardPermission.GET));
    activePrincipal.set(ALICE);
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice").build());
    SortedMap<ArtifactDescriptor, Set<PluginClass>> result =
        repo.getPlugins(ns1, Id.Artifact.fromEntityId(systemParent));
    Assert.assertTrue(result.containsKey(sysPluginDesc));
    Assert.assertTrue(result.containsKey(visiblePluginDesc));
    Assert.assertFalse("Hidden user plugin artifact must be filtered out",
        result.containsKey(hiddenPluginDesc));
  }

  private static FullHttpRequest jsonRequest(Object body) {
    return new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/",
        Unpooled.copiedBuffer(GSON.toJson(body), StandardCharsets.UTF_8));
  }

  private interface ThrowingAction {
    void run() throws Exception;
  }

  private static void assertUnauthorized(ThrowingAction action) throws Exception {
    try {
      action.run();
      Assert.fail("Expected UnauthorizedException");
    } catch (UnauthorizedException expected) {
      // expected
    }
  }
}
