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

package io.cdap.cdap.internal.namespace.credential.handler;

import static org.mockito.Matchers.any;
import static org.mockito.Matchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.util.Modules;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.guice.NoOpAuditLogModule;
import io.cdap.cdap.common.http.DefaultInternalSystemContextRunner;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.common.namespace.NamespaceAdmin;
import io.cdap.cdap.common.namespace.NamespaceQueryAdmin;
import io.cdap.cdap.common.security.auth.CallerIdentityAccessor;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.InternalSystemContextRunner;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.internal.credential.CredentialIdentityManager;
import io.cdap.cdap.internal.credential.CredentialProfileManager;
import io.cdap.cdap.internal.namespace.credential.DefaultNamespaceCredentialProviderService;
import io.cdap.cdap.internal.namespace.credential.GcpWorkloadIdentityUtil;
import io.cdap.cdap.internal.namespace.credential.NamespaceCredentialProviderService;
import io.cdap.cdap.proto.NamespaceMeta;
import io.cdap.cdap.proto.credential.CredentialIdentity;
import io.cdap.cdap.proto.credential.CredentialProvider;
import io.cdap.cdap.proto.credential.NamespaceCredentialProvider;
import io.cdap.cdap.proto.credential.ProvisionedCredential;
import io.cdap.cdap.proto.id.CredentialIdentityId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.security.Authorizable;
import io.cdap.cdap.proto.security.NamespacePermission;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.cdap.security.authorization.AccessControllerInstantiator;
import io.cdap.cdap.security.authorization.AuthorizationEnforcementModule;
import io.cdap.cdap.security.authorization.DefaultAccessEnforcer;
import io.cdap.cdap.security.authorization.InMemoryAccessControllerV2;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.guice.HttpServerSecurityModule;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authorization.ContextAccessEnforcer;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.http.HttpResponder;
import io.netty.handler.codec.http.DefaultHttpRequest;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import java.time.Instant;
import java.util.Collections;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Handler-level security tests for {@link GcpWorkloadIdentityHttpHandler} and
 * {@link GcpWorkloadIdentityHttpHandlerInternal} backed by real {@link DefaultAccessEnforcer},
 * real {@link DefaultNamespaceCredentialProviderService}, and {@link InMemoryAccessControllerV2}.
 */
public class GcpWorkloadIdentityHandlersSecurityTest {

  private static final Principal ADMIN = new Principal("admin", Principal.PrincipalType.USER);
  private static final Principal ALICE = new Principal("alice", Principal.PrincipalType.USER);
  private static final Principal BOB = new Principal("bob", Principal.PrincipalType.USER);

  private InMemoryAccessControllerV2 accessController;
  private AtomicReference<Principal> activePrincipal;
  private AtomicReference<VerifiedCaller> activeCaller;
  private NamespaceAdmin namespaceAdmin;
  private CredentialProvider credentialProvider;
  private ContextAccessEnforcer contextAccessEnforcer;
  private NamespaceCredentialProviderService credentialProviderService;
  private CallerIdentityAccessor callerAccessor;

  @Before
  public void setUp() {
    accessController = new InMemoryAccessControllerV2();
    activePrincipal = new AtomicReference<>();
    activeCaller = new AtomicReference<>();
    namespaceAdmin = mock(NamespaceAdmin.class);
    credentialProvider = mock(CredentialProvider.class);

    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, false);
    cConf.setBoolean(Constants.Security.Authorization.ENABLED, true);
    cConf.setInt(Constants.Security.Authorization.CACHE_MAX_ENTRIES, 0);

    AccessControllerInstantiator instantiator = mock(AccessControllerInstantiator.class);
    when(instantiator.get()).thenReturn(accessController);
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
                bind(InternalSystemContextRunner.class)
                    .to(DefaultInternalSystemContextRunner.class);
              }
            }),
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(CConfiguration.class).toInstance(cConf);
            bind(SConfiguration.class).toInstance(SConfiguration.create());
            bind(MetricsCollectionService.class).toInstance(new NoOpMetricsCollectionService());
            bind(AccessControllerInstantiator.class).toInstance(instantiator);
            bind(AuthenticationContext.class).toInstance(activePrincipal::get);
            bind(NamespaceAdmin.class).toInstance(namespaceAdmin);
            bind(CredentialProvider.class).toInstance(credentialProvider);
            bind(CredentialProfileManager.class).toInstance(mock(CredentialProfileManager.class));
            bind(NamespaceCredentialProviderService.class)
                .to(DefaultNamespaceCredentialProviderService.class);
          }
        }
    );

    contextAccessEnforcer = injector.getInstance(ContextAccessEnforcer.class);
    credentialProviderService = injector.getInstance(NamespaceCredentialProviderService.class);
  }

  @Test
  public void testGetIdentityEnforcesRbacOnSystemAndTenantNamespaces() throws Exception {
    NamespaceId ns1 = new NamespaceId("ns1");
    NamespaceQueryAdmin namespaceQueryAdmin = mock(NamespaceQueryAdmin.class);
    when(namespaceQueryAdmin.get(ns1)).thenReturn(new NamespaceMeta.Builder().setName("ns1").build());

    CredentialIdentityManager identityManager = mock(CredentialIdentityManager.class);
    CredentialIdentityId systemWiId = new CredentialIdentityId(
        NamespaceId.SYSTEM.getNamespace(),
        GcpWorkloadIdentityUtil.getWorkloadIdentityName(NamespaceId.SYSTEM));
    CredentialIdentityId ns1WiId = new CredentialIdentityId(
        NamespaceId.SYSTEM.getNamespace(),
        GcpWorkloadIdentityUtil.getWorkloadIdentityName(ns1));
    when(identityManager.get(systemWiId)).thenReturn(Optional.of(new CredentialIdentity(
        NamespaceId.SYSTEM.getNamespace(), GcpWorkloadIdentityUtil.SYSTEM_PROFILE_NAME,
        "system-wi", "system-sa@proj.iam.gserviceaccount.com")));
    when(identityManager.get(ns1WiId)).thenReturn(Optional.of(new CredentialIdentity(
        NamespaceId.SYSTEM.getNamespace(), GcpWorkloadIdentityUtil.SYSTEM_PROFILE_NAME,
        "ns1-wi", "ns1-sa@proj.iam.gserviceaccount.com")));

    GcpWorkloadIdentityHttpHandler handler = new GcpWorkloadIdentityHttpHandler(
        contextAccessEnforcer, namespaceQueryAdmin, identityManager,
        mock(NamespaceCredentialProvider.class), mock(MetricsCollectionService.class),
        new DefaultInternalSystemContextRunner());

    DefaultHttpRequest req = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/");

    // Unauthorized EXTERNAL_USER cannot read system or ns1 workload identity
    activePrincipal.set(BOB);
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "bob").build());
    assertUnauthorized(() -> handler.getIdentity(req, mock(HttpResponder.class), "system"));
    assertUnauthorized(() -> handler.getIdentity(req, mock(HttpResponder.class), "ns1"));

    // Invalid namespace syntax translates to 400 BadRequestException
    try {
      handler.getIdentity(req, mock(HttpResponder.class), "bad ns!");
      Assert.fail("Expected BadRequestException");
    } catch (BadRequestException expected) {
      // expected
    }

    // Authorized EXTERNAL_USER with StandardPermission.GET succeeds on granted namespace only
    accessController.grant(ADMIN, Authorizable.fromEntityId(ns1), ALICE,
        Collections.singleton(StandardPermission.GET));
    activePrincipal.set(ALICE);
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice").build());
    HttpResponder okNs1 = mock(HttpResponder.class);
    handler.getIdentity(req, okNs1, "ns1");
    verify(okNs1).sendJson(eq(HttpResponseStatus.OK), any(String.class));

    // Alice still denied on system namespace without explicit system GET grant
    assertUnauthorized(() -> handler.getIdentity(req, mock(HttpResponder.class), "system"));
  }

  @Test
  public void testInternalProvisionCredentialAndValidateIdentityAuthorization() throws Exception {
    NamespaceId ns1 = new NamespaceId("ns1");
    when(namespaceAdmin.get(ns1)).thenReturn(new NamespaceMeta.Builder().setName("ns1").build());
    when(credentialProvider.provision(eq(NamespaceId.SYSTEM.getNamespace()), any(), any()))
        .thenReturn(new ProvisionedCredential("gcp-token", Instant.now().plusSeconds(300)));

    GcpWorkloadIdentityHttpHandlerInternal internalHandler =
        new GcpWorkloadIdentityHttpHandlerInternal(credentialProviderService, callerAccessor);

    DefaultHttpRequest req = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/");

    // 1. Worker-wrapped EXTERNAL_USER and TASK_DELEGATION targeting system namespace -> 403
    activePrincipal.set(ALICE);
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
        .setBoundNamespace("ns1").setDelegatedViaWorker(WorkerScope.TASK_WORKER).build());
    assertUnauthorized(() -> internalHandler.provisionCredential(
        req, mock(HttpResponder.class), "system", "scope"));

    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.TASK_DELEGATION, "task-delegation")
        .setBoundNamespace("ns1").setTaskId("t1").setReadOnlyDelegation(true)
        .setDelegatedViaWorker(WorkerScope.TASK_WORKER).build());
    assertUnauthorized(() -> internalHandler.provisionCredential(
        req, mock(HttpResponder.class), "system", "scope"));

    // 2. Unauthorized EXTERNAL_USER on ns1 -> 403 for both provision and validateIdentity
    activePrincipal.set(BOB);
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "bob").build());
    assertUnauthorized(() -> internalHandler.provisionCredential(
        req, mock(HttpResponder.class), "ns1", "scope"));
    assertUnauthorized(() -> credentialProviderService.validateIdentity(
        "ns1", "sa@proj.iam.gserviceaccount.com"));

    // 3. Authorized EXTERNAL_USER holding ONLY PROVISION_CREDENTIAL (no NamespaceId:GET) succeeds
    accessController.grant(ADMIN, Authorizable.fromEntityId(ns1), ALICE,
        Collections.singleton(NamespacePermission.PROVISION_CREDENTIAL));
    activePrincipal.set(ALICE);
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice").build());
    HttpResponder okResp = mock(HttpResponder.class);
    internalHandler.provisionCredential(req, okResp, "ns1", "scope");
    verify(okResp).sendJson(eq(HttpResponseStatus.OK), any(String.class));
    credentialProviderService.validateIdentity("ns1", "sa@proj.iam.gserviceaccount.com");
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
