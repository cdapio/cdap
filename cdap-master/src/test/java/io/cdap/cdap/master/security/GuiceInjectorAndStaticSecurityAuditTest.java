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

package io.cdap.cdap.master.security;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.Provider;
import com.google.inject.Scopes;
import com.google.inject.TypeLiteral;
import com.google.inject.name.Names;
import com.google.inject.util.Modules;
import io.cdap.cdap.api.auditlogging.AuditLogWriter;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.app.guice.ClusterMode;
import io.cdap.cdap.app.guice.DistributedProgramContainerModule;
import io.cdap.cdap.common.app.RunIds;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.guice.UserCredentialAeadEncryptionModule;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.guice.InMemoryDiscoveryModule;
import io.cdap.cdap.common.guice.NoOpAuditLogModule;
import io.cdap.cdap.common.guice.RemoteAuthenticatorModules;
import io.cdap.cdap.common.http.CommonNettyHttpServiceFactory;
import io.cdap.cdap.common.internal.remote.InternalAuthenticator;
import io.cdap.cdap.common.internal.remote.TaskWorkerHttpHandlerInternal;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.common.security.auth.AllowAllInternalCallAuthorizer;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.ChannelAuthenticationMode;
import io.cdap.cdap.common.security.auth.CredentialVerifier;
import io.cdap.cdap.common.security.auth.EndpointAuthAnnotationScanner;
import io.cdap.cdap.common.security.auth.EndpointAuthPolicyFragment;
import io.cdap.cdap.common.security.auth.EndpointAuthRule;
import io.cdap.cdap.common.security.auth.HandlerKey;
import io.cdap.cdap.common.security.auth.InternalCallAuthorizer;
import io.cdap.cdap.common.security.auth.ServiceEndpointAuthPolicy;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.common.service.ServiceDiscoverable;
import io.cdap.cdap.data2.datafabric.dataset.service.DatasetInstanceHandler;
import io.cdap.cdap.data2.datafabric.dataset.service.executor.DatasetAdminOpHTTPHandler;
import io.cdap.cdap.data2.metadata.writer.MetadataServiceClient;
import io.cdap.cdap.data2.metadata.writer.NoOpMetadataServiceClient;
import io.cdap.cdap.gateway.handlers.AppStateHandler;
import io.cdap.cdap.gateway.handlers.ArtifactHttpHandler;
import io.cdap.cdap.gateway.handlers.ArtifactHttpHandlerInternal;
import io.cdap.cdap.gateway.handlers.FileFetcherHttpHandlerInternal;
import io.cdap.cdap.gateway.handlers.ImpersonationHandler;
import io.cdap.cdap.gateway.handlers.NamespaceHttpHandler;
import io.cdap.cdap.gateway.handlers.PingHandler;
import io.cdap.cdap.gateway.handlers.meta.RemotePrivilegesHandler;
import io.cdap.cdap.gateway.handlers.preview.PreviewHttpHandlerInternal;
import io.cdap.cdap.gateway.router.NettyRouter;
import io.cdap.cdap.gateway.router.RouterModules;
import io.cdap.cdap.internal.app.runtime.BasicArguments;
import io.cdap.cdap.internal.app.runtime.ProgramOptionConstants;
import io.cdap.cdap.internal.app.runtime.SimpleProgramOptions;
import io.cdap.cdap.internal.app.runtime.monitor.InternalServiceRoutingHandler;
import io.cdap.cdap.internal.app.runtime.monitor.RuntimeHandler;
import io.cdap.cdap.internal.app.runtime.monitor.RuntimeServerEndpointAuthPolicyFragment;
import io.cdap.cdap.internal.app.services.SystemServiceEndpointAuthPolicyFragment;
import io.cdap.cdap.internal.namespace.credential.handler.GcpWorkloadIdentityHttpHandlerInternal;
import io.cdap.cdap.logging.logbuffer.handler.LogBufferHandler;
import io.cdap.cdap.messaging.guice.MessagingServerRuntimeModule;
import io.cdap.cdap.messaging.server.FetchHandler;
import io.cdap.cdap.messaging.server.MetadataHandler;
import io.cdap.cdap.messaging.server.StoreHandler;
import io.cdap.cdap.metadata.MetadataHttpHandler;
import io.cdap.cdap.proto.element.EntityType;
import io.cdap.cdap.proto.id.ConnectionEntityId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramId;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.UserIdentity;
import io.cdap.cdap.security.auth.context.AuthenticationContextModules;
import io.cdap.cdap.security.auth.verifier.SecurityStartupValidator;
import io.cdap.cdap.security.authorization.AuthorizationContextFactory;
import io.cdap.cdap.security.authorization.AuthorizationEnforcementModule;
import io.cdap.cdap.security.authorization.DefaultAccessEnforcer;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.guice.ExternalAuthenticationModule;
import io.cdap.cdap.security.guice.HttpServerSecurityModule;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.NoOpAccessController;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.cdap.security.store.SecureStoreHandler;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.lang.annotation.Annotation;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.ws.rs.DELETE;
import javax.ws.rs.GET;
import javax.ws.rs.POST;
import javax.ws.rs.PUT;
import org.apache.hadoop.conf.Configuration;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Guice security-profile injector smoke tests (all 4 {@link HttpServerSecurityModule.Profile}s plus
 * non-server master injectors), repository-wide {@code @EndpointAuth} golden-manifest and
 * trust-tier contract assertions, and build-time static source audits verifying zero raw
 * {@code NettyHttpService.builder} servers, zero deleted legacy symbols, and zero concrete-class
 * {@code instanceof} checks in main sources.
 */
public class GuiceInjectorAndStaticSecurityAuditTest {

  @Rule
  public final TemporaryFolder tmpFolder = new TemporaryFolder();

  /**
   * Verifies master {@code STRICT} server injector binds every required mode verifier,
   * {@link CommonNettyHttpServiceFactory}, {@link InternalCallAuthorizer},
   * {@link SecurityStartupValidator}, and {@code @Named("system")} {@link InternalAuthenticator}.
   */
  @Test
  public void testMasterStrictServerInjectorBindings() throws Exception {
    CConfiguration cConf = createBaseConf();
    Injector injector = Guice.createInjector(
        new ConfigModule(cConf, new Configuration(), SConfiguration.create()),
        new IOModule(),
        new InMemoryDiscoveryModule(),
        RemoteAuthenticatorModules.getNoOpModule(),
        new NoOpAuditLogModule(),
        new UserCredentialAeadEncryptionModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new AuthenticationContextModules().getMasterModule(),
        new HttpServerSecurityModule(HttpServerSecurityModule.Profile.STRICT),
        new ExternalAuthenticationModule(),
        new RouterModules().getDistributedModules(),
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(MetricsCollectionService.class).toInstance(new NoOpMetricsCollectionService());
          }
        });

    Assert.assertNotNull(injector.getInstance(CommonNettyHttpServiceFactory.class));
    Assert.assertNotNull(injector.getInstance(InternalCallAuthorizer.class));
    Assert.assertFalse(
        injector.getInstance(InternalCallAuthorizer.class) instanceof AllowAllInternalCallAuthorizer);
    Assert.assertNotNull(injector.getInstance(SecurityStartupValidator.class));
    Assert.assertNotNull(injector.getInstance(NettyRouter.class));
    Assert.assertNotNull(injector.getInstance(
        Key.get(InternalAuthenticator.class, Names.named("system"))));

    Map<ChannelAuthenticationMode, Provider<CredentialVerifier>> verifiers = injector.getInstance(
        Key.get(new TypeLiteral<Map<ChannelAuthenticationMode, Provider<CredentialVerifier>>>() {
        }));
    Assert.assertTrue(verifiers.containsKey(ChannelAuthenticationMode.STRICT));
    Assert.assertTrue(verifiers.containsKey(ChannelAuthenticationMode.PROXY_PASSTHROUGH));
    Assert.assertTrue(verifiers.containsKey(ChannelAuthenticationMode.LOOPBACK_LOCAL));
    Assert.assertTrue(verifiers.containsKey(ChannelAuthenticationMode.UNTRUSTED_WORKER_DISPATCH));
    Assert.assertTrue(verifiers.containsKey(ChannelAuthenticationMode.USER_PROGRAM_SERVICE));
    Assert.assertTrue(verifiers.containsKey(ChannelAuthenticationMode.PER_RUN_TOKEN));

    Assert.assertEquals(ChannelAuthenticationMode.STRICT,
        injector.getInstance(Key.get(ChannelAuthenticationMode.class,
            Names.named(Constants.Service.DATASET_MANAGER))));
    Assert.assertEquals(ChannelAuthenticationMode.STRICT,
        injector.getInstance(Key.get(ChannelAuthenticationMode.class,
            Names.named(Constants.Service.DATASET_EXECUTOR))));
    Assert.assertEquals(ChannelAuthenticationMode.STRICT,
        injector.getInstance(Key.get(ChannelAuthenticationMode.class,
            Names.named(Constants.Service.MESSAGING_SERVICE))));
  }

  /**
   * Verifies secret-less {@code WORKER}, {@code PREVIEW_RUNNER}, and {@code ISOLATED_RUNTIME}
   * injectors resolve cleanly WITHOUT {@code CoreSecurityModule} or {@link TokenManager}.
   */
  @Test
  public void testSecretlessWorkerPreviewAndIsolatedRuntimeInjectorsHaveNoTokenManager()
      throws Exception {
    CConfiguration cConf = createBaseConf();

    for (HttpServerSecurityModule.Profile profile : new HttpServerSecurityModule.Profile[]{
        HttpServerSecurityModule.Profile.WORKER,
        HttpServerSecurityModule.Profile.PREVIEW_RUNNER,
        HttpServerSecurityModule.Profile.ISOLATED_RUNTIME}) {
      Injector injector = Guice.createInjector(
          new ConfigModule(cConf, new Configuration(), SConfiguration.create()),
          new IOModule(),
          new InMemoryDiscoveryModule(),
          new NoOpAuditLogModule(),
          new UserCredentialAeadEncryptionModule(),
          new HttpServerSecurityModule(profile),
          new AbstractModule() {
            @Override
            protected void configure() {
              bind(MetricsCollectionService.class).toInstance(new NoOpMetricsCollectionService());
            }
          });

      Assert.assertNotNull("Factory must resolve for profile " + profile,
          injector.getInstance(CommonNettyHttpServiceFactory.class));
      Assert.assertNotNull("Authorizer must resolve for profile " + profile,
          injector.getInstance(InternalCallAuthorizer.class));
      Assert.assertNull("Secret-less profile " + profile + " must not bind TokenManager",
          injector.getExistingBinding(Key.get(TokenManager.class)));
      if (profile == HttpServerSecurityModule.Profile.PREVIEW_RUNNER) {
        Assert.assertEquals(ChannelAuthenticationMode.LOOPBACK_LOCAL,
            injector.getInstance(Key.get(ChannelAuthenticationMode.class,
                Names.named(Constants.Service.DATASET_MANAGER))));
        Assert.assertEquals(ChannelAuthenticationMode.LOOPBACK_LOCAL,
            injector.getInstance(Key.get(ChannelAuthenticationMode.class,
                Names.named(Constants.Service.DATASET_EXECUTOR))));
      }
    }
  }

  /**
   * Verifies that the real {@link DistributedProgramContainerModule} resolves cleanly in both
   * {@link ClusterMode#ISOLATED} (Dataproc remote runtime) and user-namespace
   * {@link ClusterMode#ON_PREMISE} modes without requiring {@link TokenManager} or
   * {@code @Named("system") InternalAuthenticator}, and binds {@link NoOpMetadataServiceClient}.
   */
  @Test
  public void testDistributedProgramContainerInjectorsResolveWithoutSystemCredentials()
      throws Exception {
    ProgramRunId userRunId = NamespaceId.DEFAULT.app("demo").workflow("wf").run(RunIds.generate());

    // 1. ISOLATED (Dataproc) container module (mirroring DefaultRuntimeJob)
    CConfiguration isolatedConf = createBaseConf();
    isolatedConf.setBoolean(Constants.Transaction.TX_ENABLED, false);
    SimpleProgramOptions isolatedOpts = new SimpleProgramOptions(
        userRunId.getParent(),
        new BasicArguments(Collections.singletonMap(
            ProgramOptionConstants.CLUSTER_MODE, ClusterMode.ISOLATED.name())),
        new BasicArguments());
    Injector isolatedInjector = Guice.createInjector(
        Modules.override(new DistributedProgramContainerModule(
                isolatedConf, new Configuration(), userRunId, isolatedOpts))
            .with(new MessagingServerRuntimeModule().getStandaloneModules()),
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(ClusterMode.class).toInstance(ClusterMode.ISOLATED);
            bind(AccessEnforcer.class)
                .annotatedWith(Names.named(DefaultAccessEnforcer.INTERNAL_ACCESS_ENFORCER))
                .to(NoOpAccessController.class).in(Scopes.SINGLETON);
          }
        });
    Assert.assertTrue("ISOLATED container must bind NoOpMetadataServiceClient",
        isolatedInjector.getInstance(MetadataServiceClient.class)
            instanceof NoOpMetadataServiceClient);
    Assert.assertNotNull(isolatedInjector.getInstance(CommonNettyHttpServiceFactory.class));
    Assert.assertNull("ISOLATED container must not bind TokenManager",
        isolatedInjector.getExistingBinding(Key.get(TokenManager.class)));
    Assert.assertNull("ISOLATED container must not bind @Named(\"system\") InternalAuthenticator",
        isolatedInjector.getExistingBinding(Key.get(InternalAuthenticator.class,
            Names.named(Constants.Security.Authentication.SYSTEM_INTERNAL_AUTHENTICATOR))));

    // 2. User-namespace ON_PREMISE container module
    CConfiguration onPremConf = createBaseConf();
    onPremConf.set(Constants.Zookeeper.QUORUM, "127.0.0.1:2181");
    onPremConf.setBoolean(Constants.Transaction.TX_ENABLED, true);
    SimpleProgramOptions onPremOpts = new SimpleProgramOptions(
        userRunId.getParent(),
        new BasicArguments(Collections.singletonMap(
            ProgramOptionConstants.CLUSTER_MODE, ClusterMode.ON_PREMISE.name())),
        new BasicArguments());
    Injector onPremInjector = Guice.createInjector(
        new DistributedProgramContainerModule(
            onPremConf, new Configuration(), userRunId, onPremOpts));
    Assert.assertTrue("User-namespace ON_PREMISE container must bind NoOpMetadataServiceClient",
        onPremInjector.getInstance(MetadataServiceClient.class)
            instanceof NoOpMetadataServiceClient);
    Assert.assertNotNull(onPremInjector.getInstance(CommonNettyHttpServiceFactory.class));
    Assert.assertNull("User-namespace ON_PREMISE container must not bind TokenManager",
        onPremInjector.getExistingBinding(Key.get(TokenManager.class)));
    Assert.assertNull("User-namespace ON_PREMISE container must not bind @Named(\"system\")",
        onPremInjector.getExistingBinding(Key.get(InternalAuthenticator.class,
            Names.named(Constants.Security.Authentication.SYSTEM_INTERNAL_AUTHENTICATOR))));
  }

  /**
   * Verifies non-server injectors (e.g., {@code MasterEnvironmentMain}, {@code StorageMain},
   * {@code JobQueueDebugger}) installing {@code AuthenticationContextModules.getMasterModule()}
   * resolve cleanly WITHOUT {@link HttpServerSecurityModule}, {@link CredentialCipherService}, or
   * {@link CommonNettyHttpServiceFactory}.
   */
  @Test
  public void testNonServerMasterInjectorNeedsNoHttpServerOrAeadBindings() throws Exception {
    CConfiguration cConf = createBaseConf();
    Injector nonServerInjector = Guice.createInjector(
        new ConfigModule(cConf, new Configuration(), SConfiguration.create()),
        new IOModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new AuthenticationContextModules().getMasterModule());

    Assert.assertNotNull(nonServerInjector.getInstance(AuthenticationContext.class));
    Assert.assertNotNull(nonServerInjector.getInstance(TokenManager.class));
    Assert.assertNotNull(nonServerInjector.getInstance(
        Key.get(InternalAuthenticator.class, Names.named("system"))));
    Assert.assertNull("Non-server injector must not pull in HttpServerSecurityModule",
        nonServerInjector.getExistingBinding(Key.get(CommonNettyHttpServiceFactory.class)));
    Assert.assertNull("Non-server injector must not pull in CredentialCipherService",
        nonServerInjector.getExistingBinding(Key.get(CredentialCipherService.class)));
    Assert.assertNull("Non-server injector must not pull in AuditLogWriter",
        nonServerInjector.getExistingBinding(Key.get(AuditLogWriter.class)));
  }

  /**
   * Discovers EVERY {@code @EndpointAuth}-annotated HTTP handler class across all
   * {@code src/main/java} modules, scans them with {@link EndpointAuthAnnotationScanner}, verifies
   * exact equality against the checked-in golden manifest
   * ({@code security/endpoint-auth-golden-manifest.txt}), validates
   * {@link RuntimeServerEndpointAuthPolicyFragment} via reflection, and enforces real trust-tier
   * security contracts across all services.
   */
  @Test
  public void testEndpointAuthGoldenManifestAndSecurityContracts() throws Exception {
    Path repoRoot = findRepoRoot();
    Assert.assertNotNull("Could not locate repository root containing pom.xml", repoRoot);

    Set<Class<?>> annotatedHandlerClasses = discoverAnnotatedHandlerClasses(repoRoot);
    Assert.assertTrue("Expected at least 15 @EndpointAuth handler classes, found "
        + annotatedHandlerClasses.size(), annotatedHandlerClasses.size() >= 15);

    EndpointAuthPolicyFragment scannedFragment = new EndpointAuthAnnotationScanner()
        .scanClasses(annotatedHandlerClasses);

    // 1. Golden-manifest audit: exact sorted match against checked-in security snapshot
    List<String> actualManifest = scannedFragment.getHandlerRules().entrySet().stream()
        .map(e -> formatManifestEntry(e.getKey(), e.getValue()))
        .sorted()
        .collect(Collectors.toList());
    List<String> expectedManifest = loadGoldenManifest();
    Assert.assertEquals(
        "Scanned @EndpointAuth rules diverge from security/endpoint-auth-golden-manifest.txt. "
            + "Review every changed endpoint and update the golden manifest intentionally.",
        expectedManifest, actualManifest);

    // 2. Reflection audit on RuntimeServerEndpointAuthPolicyFragment + zero-conflict merge
    EndpointAuthPolicyFragment runtimeServerFrag =
        new RuntimeServerEndpointAuthPolicyFragment().getFragment();
    List<String> brokenKeys = new ArrayList<>();
    for (HandlerKey key : runtimeServerFrag.getHandlerRules().keySet()) {
      Class<?> handlerClass = Class.forName(key.getHandlerClassName());
      if (!hasMatchingJaxRsMethod(handlerClass, key.getMethodName(), key.getHttpMethod())) {
        brokenKeys.add(runtimeServerFrag.getName() + " -> " + key);
      }
    }
    Assert.assertTrue("RuntimeServer fragment contains mismatched JAX-RS HandlerKeys:\n"
        + String.join("\n", brokenKeys), brokenKeys.isEmpty());

    // Prove zero HandlerKey conflicts between scanned annotations and RuntimeServer fragment
    ServiceEndpointAuthPolicy allServicesPolicy = new ServiceEndpointAuthPolicy(
        Collections.singletonList(runtimeServerFrag)).mergeWithAnnotations(scannedFragment);
    Set<HandlerKey> overlappingKeys = new TreeSet<>(
        (a, b) -> a.toString().compareTo(b.toString()));
    for (HandlerKey key : runtimeServerFrag.getHandlerRules().keySet()) {
      if (scannedFragment.getHandlerRules().containsKey(key)) {
        overlappingKeys.add(key);
      }
    }
    Assert.assertTrue("Unexpected overlap between @EndpointAuth and RuntimeServer fragment: "
        + overlappingKeys, overlappingKeys.isEmpty());

    VerifiedCaller anonymous = new VerifiedCaller.Builder(CallerTrustTier.ANONYMOUS, "").build();
    VerifiedCaller systemCaller = new VerifiedCaller.Builder(CallerTrustTier.SYSTEM, "cdap-master")
        .setCredential(new Credential("tok", Credential.CredentialType.INTERNAL)).build();
    VerifiedCaller taskWorker = new VerifiedCaller.Builder(CallerTrustTier.TASK_WORKER,
        "task-worker")
        .setCredential(new Credential("tok", Credential.CredentialType.INTERNAL)).build();
    VerifiedCaller previewRunner = new VerifiedCaller.Builder(CallerTrustTier.PREVIEW_RUNNER,
        "preview-runner")
        .setCredential(new Credential("tok", Credential.CredentialType.INTERNAL)).build();
    VerifiedCaller runtimeCaller = new VerifiedCaller.Builder(CallerTrustTier.RUNTIME, "runtime")
        .setCredential(new Credential("tok", Credential.CredentialType.INTERNAL)).build();
    VerifiedCaller directUser = new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
        .setCredential(new Credential("tok", Credential.CredentialType.EXTERNAL)).build();
    VerifiedCaller twWrappedUser = new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER,
        "alice")
        .setCredential(new Credential("enc", Credential.CredentialType.EXTERNAL_ENCRYPTED))
        .setDelegatedViaWorker(WorkerScope.TASK_WORKER)
        .build();
    VerifiedCaller prWrappedDelegation = new VerifiedCaller.Builder(CallerTrustTier.TASK_DELEGATION,
        "task-delegation")
        .setCredential(new Credential("tok", Credential.CredentialType.INTERNAL))
        .setDelegatedViaWorker(WorkerScope.PREVIEW_RUNNER)
        .build();
    VerifiedCaller twWrappedDelegation = new VerifiedCaller.Builder(CallerTrustTier.TASK_DELEGATION,
        "task-delegation")
        .setCredential(new Credential("tok", Credential.CredentialType.INTERNAL))
        .setDelegatedViaWorker(WorkerScope.TASK_WORKER)
        .build();

    // Common: GET /ping and per-service /status are anonymous liveness probes (used by Kubernetes
    // startupProbe directly against service ports; external Router traffic is still authenticated).
    // allowAnonymous=true permits both unauthenticated callers and any validly verified caller.
    Assert.assertTrue(allServicesPolicy.resolve(
        new HandlerKey(PingHandler.class, "ping", "GET"), "/ping").isAllowed(anonymous));
    EndpointAuthRule statusRule = allServicesPolicy.resolve(
        new HandlerKey(PingHandler.class, "status", "GET"), "/v3/system/services/appfabric/status");
    Assert.assertTrue(statusRule.isAllowed(anonymous));
    Assert.assertTrue(statusRule.isAllowed(taskWorker));
    Assert.assertTrue(statusRule.isAllowed(systemCaller));
    Assert.assertTrue(statusRule.isAllowed(directUser));

    // TaskWorker: run allows ONLY TW-wrapped callers (Option A: no unwrapped SYSTEM tier);
    // denies direct SYSTEM, PR-wrapped, direct users, and raw task-worker tokens.
    EndpointAuthRule taskRunRule = allServicesPolicy.resolve(
        new HandlerKey(TaskWorkerHttpHandlerInternal.class, "run", "POST"), "/v3Internal/worker/run");
    Assert.assertFalse(taskRunRule.isAllowed(systemCaller));
    Assert.assertTrue(taskRunRule.isAllowed(twWrappedUser));
    Assert.assertTrue(taskRunRule.isAllowed(twWrappedDelegation));
    Assert.assertFalse(taskRunRule.isAllowed(prWrappedDelegation));
    Assert.assertFalse(taskRunRule.isAllowed(directUser));
    Assert.assertFalse(taskRunRule.isAllowed(taskWorker));

    // TaskWorker: /token allows anonymous at Netty layer so requests without X-CDAP-Runtime-Token
    // reach clientValidator (which enforces X-CDAP-Worker-Client-Token TASK_DISPATCH via sidecar).
    // allowAnonymous=true permits any validly verified caller to reach clientValidator as well.
    EndpointAuthRule taskTokenRule = allServicesPolicy.resolve(
        new HandlerKey(TaskWorkerHttpHandlerInternal.class, "token", "GET"),
        "/v3Internal/worker/token");
    Assert.assertTrue(taskTokenRule.isAllowed(anonymous));
    Assert.assertTrue(taskTokenRule.isAllowed(systemCaller));
    Assert.assertTrue(taskTokenRule.isAllowed(taskWorker));

    // TMS: StoreHandler#publish allows SYSTEM/TASK_WORKER/PREVIEW_RUNNER; store/fetch = SYSTEM only
    EndpointAuthRule publishRule = allServicesPolicy.resolve(
        new HandlerKey(StoreHandler.class, "publish", "POST"),
        "/v1/namespaces/system/topics/metrics0/publish");
    Assert.assertTrue(publishRule.isAllowed(systemCaller));
    Assert.assertTrue(publishRule.isAllowed(taskWorker));
    Assert.assertTrue(publishRule.isAllowed(previewRunner));
    Assert.assertFalse(publishRule.isAllowed(runtimeCaller));
    Assert.assertFalse(publishRule.isAllowed(directUser));

    // Preview: PreviewHttpHandlerInternal#poll allows SYSTEM & PREVIEW_RUNNER ONLY (denies TASK_WORKER)
    EndpointAuthRule previewPoll = allServicesPolicy.resolve(
        new HandlerKey(PreviewHttpHandlerInternal.class, "poll", "POST"),
        "/v3Internal/previews/requests/pull");
    Assert.assertTrue(previewPoll.isAllowed(systemCaller));
    Assert.assertTrue(previewPoll.isAllowed(previewRunner));
    Assert.assertFalse(previewPoll.isAllowed(taskWorker));
    Assert.assertFalse(previewPoll.isAllowed(runtimeCaller));
    Assert.assertFalse(previewPoll.isAllowed(directUser));

    // InternalRouter: allows SYSTEM, workers, and worker-wrapped callers; DENIES direct EXTERNAL_USER
    EndpointAuthRule internalRouterRule = allServicesPolicy.resolve(
        new HandlerKey(InternalServiceRoutingHandler.class, "routeService", "GET"),
        "/v3Internal/router/services/appfabric/v3/ping");
    Assert.assertTrue(internalRouterRule.isAllowed(systemCaller));
    Assert.assertTrue(internalRouterRule.isAllowed(taskWorker));
    Assert.assertTrue(internalRouterRule.isAllowed(previewRunner));
    Assert.assertTrue(internalRouterRule.isAllowed(twWrappedUser));
    Assert.assertTrue(internalRouterRule.isAllowed(prWrappedDelegation));
    Assert.assertFalse("InternalRouter must reject direct EXTERNAL_USER",
        internalRouterRule.isAllowed(directUser));
    Assert.assertFalse("InternalRouter must reject RUNTIME",
        internalRouterRule.isAllowed(runtimeCaller));

    // RuntimeServer: allows RUNTIME & SYSTEM only
    EndpointAuthRule runtimeRelay = allServicesPolicy.resolve(
        new HandlerKey(RuntimeHandler.class, "writeMessages", "POST"),
        "/v3Internal/runtime/namespaces/ns1/apps/a/workflows/w/runs/r/services/messaging/topics/t");
    Assert.assertTrue(runtimeRelay.isAllowed(runtimeCaller));
    Assert.assertTrue(runtimeRelay.isAllowed(systemCaller));
    Assert.assertFalse(runtimeRelay.isAllowed(taskWorker));
    Assert.assertFalse(runtimeRelay.isAllowed(directUser));

    // AppFabric: GcpWorkloadIdentityHttpHandlerInternal#provisionCredential allows worker-wrapped
    // TASK_DELEGATION and denies RUNTIME; RemotePrivilegesHandler#grant is SYSTEM-only
    EndpointAuthRule provisionRule = allServicesPolicy.resolve(
        new HandlerKey(GcpWorkloadIdentityHttpHandlerInternal.class, "provisionCredential", "GET"),
        "/v3Internal/namespaces/ns1/credentials/workloadIdentity/provision");
    Assert.assertTrue(provisionRule.isAllowed(prWrappedDelegation));
    Assert.assertTrue(provisionRule.isAllowed(twWrappedUser));
    Assert.assertFalse(provisionRule.isAllowed(runtimeCaller));

    // AppFabric: ArtifactHttpHandlerInternal#getStagedArtifactBytes allows SYSTEM and
    // TASK_WORKER-wrapped callers only; denies RUNTIME, PREVIEW_RUNNER, raw TASK_WORKER,
    // direct EXTERNAL_USER, and anonymous callers.
    EndpointAuthRule stagedArtifactRule = allServicesPolicy.resolve(
        new HandlerKey(ArtifactHttpHandlerInternal.class, "getStagedArtifactBytes", "GET"),
        "/v3Internal/namespaces/ns1/artifact-staging/00000000-0000-0000-0000-000000000001/download");
    Assert.assertTrue(stagedArtifactRule.isAllowed(systemCaller));
    Assert.assertTrue(stagedArtifactRule.isAllowed(twWrappedUser));
    Assert.assertTrue(stagedArtifactRule.isAllowed(twWrappedDelegation));
    Assert.assertFalse(stagedArtifactRule.isAllowed(runtimeCaller));
    Assert.assertFalse(stagedArtifactRule.isAllowed(previewRunner));
    Assert.assertFalse(stagedArtifactRule.isAllowed(prWrappedDelegation));
    Assert.assertFalse(stagedArtifactRule.isAllowed(directUser));
    Assert.assertFalse(stagedArtifactRule.isAllowed(taskWorker));
    Assert.assertFalse(stagedArtifactRule.isAllowed(anonymous));

    // SYSTEM-only internal routes across real handlers
    for (HandlerKey sysOnly : new HandlerKey[]{
        new HandlerKey(StoreHandler.class, "store", "POST"),
        new HandlerKey(StoreHandler.class, "rollback", "POST"),
        new HandlerKey(FetchHandler.class, "fetch", "POST"),
        new HandlerKey(MetadataHandler.class, "getMetadata", "GET"),
        new HandlerKey(DatasetAdminOpHTTPHandler.class, "create", "POST"),
        new HandlerKey(DatasetAdminOpHTTPHandler.class, "drop", "POST"),
        new HandlerKey(FileFetcherHttpHandlerInternal.class, "fetchFile", "GET"),
        new HandlerKey(ImpersonationHandler.class, "getCredentials", "POST"),
        new HandlerKey(RemotePrivilegesHandler.class, "grant", "POST"),
        new HandlerKey(MetadataHttpHandler.class, "create", "POST"),
        new HandlerKey(MetadataHttpHandler.class, "batch", "POST")
    }) {
      EndpointAuthRule rule = allServicesPolicy.resolve(sysOnly, "/v3Internal/default-check");
      Assert.assertTrue("SYSTEM allowed on " + sysOnly, rule.isAllowed(systemCaller));
      Assert.assertFalse("TASK_WORKER denied on " + sysOnly, rule.isAllowed(taskWorker));
      Assert.assertFalse("PREVIEW_RUNNER denied on " + sysOnly, rule.isAllowed(previewRunner));
      Assert.assertFalse("RUNTIME denied on " + sysOnly, rule.isAllowed(runtimeCaller));
      Assert.assertFalse("EXTERNAL_USER denied on " + sysOnly, rule.isAllowed(directUser));
    }

    // DatasetInstanceHandler#create denies worker-wrapped callers; SecureStore#create denies them
    Assert.assertFalse(allServicesPolicy.resolve(
        new HandlerKey(DatasetInstanceHandler.class, "create", "PUT"),
        "/v3/namespaces/default/data/datasets/ds1").isAllowed(twWrappedUser));
    EndpointAuthRule secureStorePut = allServicesPolicy.resolve(
        new HandlerKey(SecureStoreHandler.class, "create", "PUT"),
        "/v3/namespaces/default/securekeys/secret");
    Assert.assertTrue(secureStorePut.isAllowed(systemCaller));
    Assert.assertTrue(secureStorePut.isAllowed(directUser));
    Assert.assertFalse("Worker-wrapped user must never PUT securekeys",
        secureStorePut.isAllowed(twWrappedUser));

    // LogBuffer: allows SYSTEM, RUNTIME, TASK_WORKER, PREVIEW_RUNNER; denies EXTERNAL_USER
    EndpointAuthRule logPublish = allServicesPolicy.resolve(
        new HandlerKey(LogBufferHandler.class, "publish", "POST"),
        "/v1/logs/partitions/0/publish");
    Assert.assertTrue(logPublish.isAllowed(systemCaller));
    Assert.assertTrue(logPublish.isAllowed(runtimeCaller));
    Assert.assertTrue(logPublish.isAllowed(taskWorker));
    Assert.assertTrue(logPublish.isAllowed(previewRunner));
    Assert.assertFalse(logPublish.isAllowed(directUser));
  }

  /**
   * Drift-prevention contract test verifying that EVERY callback rule in
   * {@code runtime-callback-allowlist.json} is accepted by both its destination endpoint
   * authorization policy ({@code @EndpointAuth} or {@link SystemServiceEndpointAuthPolicyFragment})
   * AND {@link DefaultAccessEnforcer} for {@link CallerTrustTier#RUNTIME} callers, while keeping
   * non-allowlisted sibling operations denied.
   */
  @Test
  public void testRuntimeCallbackAllowlistMatchesDestinationPolicies() throws Exception {
    Path repoRoot = findRepoRoot();
    Assert.assertNotNull("Could not locate repository root containing pom.xml", repoRoot);

    EndpointAuthPolicyFragment scannedFragment = new EndpointAuthAnnotationScanner()
        .scanClasses(discoverAnnotatedHandlerClasses(repoRoot));
    ServiceEndpointAuthPolicy scannedPolicy =
        new ServiceEndpointAuthPolicy(Collections.singletonList(scannedFragment));

    // Real DefaultAccessEnforcer wired via Guice with security & authorization enabled
    CConfiguration cConf = createBaseConf();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.setBoolean(Constants.Security.Authorization.ENABLED, true);
    Injector injector = Guice.createInjector(
        new ConfigModule(cConf, new Configuration(), SConfiguration.create()),
        new IOModule(),
        new UserCredentialAeadEncryptionModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new AuthorizationEnforcementModule().getMasterModule(),
        new AuthenticationContextModules().getNoOpModule(),
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(MetricsCollectionService.class).toInstance(new NoOpMetricsCollectionService());
            bind(AuthorizationContextFactory.class).toInstance(props -> null);
          }
        });
    TokenManager tokenManager = injector.getInstance(TokenManager.class);
    tokenManager.startAsync().awaitRunning();
    try {
      Codec<AccessToken> tokenCodec = injector.getInstance(
          Key.get(new TypeLiteral<Codec<AccessToken>>() { }));
      TokenClaimsCodec claimsCodec = injector.getInstance(TokenClaimsCodec.class);
      AccessEnforcer accessEnforcer = injector.getInstance(AccessEnforcer.class);

      ProgramRunId boundRun = NamespaceId.DEFAULT.app("myApp", "1.0")
          .workflow("wf").run(RunIds.generate());
      long now = System.currentTimeMillis();
      AccessToken plainToken = tokenManager.signIdentifier(new UserIdentity(
          claimsCodec.encodeRuntimeUsername(boundRun),
          UserIdentity.IdentifierType.RUNTIME,
          Collections.emptyList(),
          now, now + 60_000L));
      Principal plainRt = new Principal("runtime", Principal.PrincipalType.USER,
          new Credential(Base64.getEncoder().encodeToString(tokenCodec.encode(plainToken)),
              Credential.CredentialType.INTERNAL));

      AccessToken oauthToken = tokenManager.signIdentifier(new UserIdentity(
          claimsCodec.encodeRuntimeUsername(boundRun),
          UserIdentity.IdentifierType.RUNTIME,
          claimsCodec.encodeRuntimeOAuthClaims("github", "cred-1"),
          now, now + 60_000L));
      Principal oauthRt = new Principal("runtime", Principal.PrincipalType.USER,
          new Credential(Base64.getEncoder().encodeToString(tokenCodec.encode(oauthToken)),
              Credential.CredentialType.INTERNAL));

      VerifiedCaller runtimeCaller = new VerifiedCaller.Builder(CallerTrustTier.RUNTIME, "runtime")
          .setBoundRunId(boundRun)
          .setCredential(plainRt.getFullCredential())
          .build();

      // Explicit mapping from every non-system-app allowlist (service, method, pathTemplate)
      // to its destination @EndpointAuth HandlerKey; any newly added unmapped rule fails this test.
      Map<String, HandlerKey> nonSystemHandlerMap = new HashMap<>();
      nonSystemHandlerMap.put(
          "secure.store.service|GET|/v3/namespaces/{namespace}/securekeys/{name}",
          new HandlerKey(SecureStoreHandler.class, "get", "GET"));
      nonSystemHandlerMap.put(
          "secure.store.service|GET|/v3/namespaces/{namespace}/securekeys/{name}/metadata",
          new HandlerKey(SecureStoreHandler.class, "getMetadata", "GET"));
      nonSystemHandlerMap.put(
          "appfabric|GET|/v3Internal/namespaces/{namespace}/artifacts/{artifact}/versions/{version}/download",
          new HandlerKey(ArtifactHttpHandlerInternal.class, "getArtifactBytes", "GET"));
      nonSystemHandlerMap.put(
          "appfabric|GET|/v3/namespaces/{namespace}/artifacts/{artifact}/versions/{version}"
              + "/extensions/{type}/plugins/{plugin}",
          new HandlerKey(ArtifactHttpHandler.class, "getArtifactPlugin", "GET"));
      nonSystemHandlerMap.put(
          "appfabric|GET|/v3Internal/namespaces/{namespace}/apps/{app}/states/{key}",
          new HandlerKey(AppStateHandler.class, "getState", "GET"));
      nonSystemHandlerMap.put(
          "appfabric|PUT|/v3Internal/namespaces/{namespace}/apps/{app}/states/{key}",
          new HandlerKey(AppStateHandler.class, "saveState", "PUT"));
      nonSystemHandlerMap.put(
          "appfabric|DELETE|/v3Internal/namespaces/{namespace}/apps/{app}/states/{key}",
          new HandlerKey(AppStateHandler.class, "deleteState", "DELETE"));
      nonSystemHandlerMap.put(
          "appfabric|GET|/v3/namespaces/{namespace}",
          new HandlerKey(NamespaceHttpHandler.class, "getNamespace", "GET"));
      nonSystemHandlerMap.put(
          "dataset.service|GET|/v3/namespaces/{namespace}/data/datasets/{name}",
          new HandlerKey(DatasetInstanceHandler.class, "get", "GET"));
      nonSystemHandlerMap.put(
          "dataset.service|PUT|/v3/namespaces/{namespace}/data/datasets/{name}",
          new HandlerKey(DatasetInstanceHandler.class, "create", "PUT"));
      nonSystemHandlerMap.put(
          "dataset.service|DELETE|/v3/namespaces/{namespace}/data/datasets/{name}",
          new HandlerKey(DatasetInstanceHandler.class, "drop", "DELETE"));

      JsonArray rules = loadRuntimeCallbackAllowlist();
      Assert.assertTrue("Expected at least 14 runtime callback allowlist rules, found "
          + rules.size(), rules.size() >= 14);

      for (JsonElement ruleEl : rules) {
        JsonObject rule = ruleEl.getAsJsonObject();
        String service = rule.get("service").getAsString();
        String pathTemplate = rule.get("pathTemplate").getAsString();
        JsonArray methods = rule.getAsJsonArray("methods");
        for (JsonElement methodEl : methods) {
          String method = methodEl.getAsString();
          String concretePath = materializeRuntimeCallbackPath(pathTemplate, boundRun);

          // 1. Destination endpoint policy check
          if (ServiceDiscoverable.isUserService(service)) {
            ProgramId svcId = ServiceDiscoverable.getId(service);
            Assert.assertEquals("Allowlisted user service must be in system namespace: " + service,
                NamespaceId.SYSTEM, svcId.getNamespaceId());
            ServiceEndpointAuthPolicy sysPolicy = new SystemServiceEndpointAuthPolicyFragment(
                svcId.getApplication(), svcId.getProgram()).toPolicy();
            EndpointAuthRule resolved = sysPolicy.resolve(
                new HandlerKey("DynamicSystemService", "handle", method), concretePath);
            Assert.assertTrue("System service policy must allow RUNTIME for "
                    + service + " " + method + " " + pathTemplate,
                resolved.isAllowed(runtimeCaller));
          } else {
            String key = service + "|" + method + "|" + pathTemplate;
            HandlerKey handlerKey = nonSystemHandlerMap.get(key);
            Assert.assertNotNull(
                "Unmapped runtime-callback-allowlist.json rule (" + key + "). Update contract test "
                    + "and verify destination @EndpointAuth + DefaultAccessEnforcer alignment.",
                handlerKey);
            EndpointAuthRule resolved = scannedPolicy.resolve(handlerKey, concretePath);
            Assert.assertTrue("@EndpointAuth must allow RUNTIME for " + key + " -> " + handlerKey,
                resolved.isAllowed(runtimeCaller));
          }

          // 2. Destination DefaultAccessEnforcer check
          verifyRuntimeAllowlistAccessEnforcerContract(
              service, method, pathTemplate, boundRun, accessEnforcer, plainRt, oauthRt);
        }
      }

      // 3. Negative checks: sibling OAuth endpoints stay closed to RUNTIME
      ServiceEndpointAuthPolicy studioPolicy =
          new SystemServiceEndpointAuthPolicyFragment("pipeline", "studio").toPolicy();
      Assert.assertFalse("RUNTIME must be denied on OAuth authurl",
          studioPolicy.resolve(new HandlerKey("DynamicSystemService", "handle", "GET"),
              "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/github/authurl")
              .isAllowed(runtimeCaller));
      Assert.assertFalse("RUNTIME must be denied on OAuth /valid",
          studioPolicy.resolve(new HandlerKey("DynamicSystemService", "handle", "GET"),
              "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/github"
                  + "/credential/cred-1/valid")
              .isAllowed(runtimeCaller));
      Assert.assertFalse("RUNTIME must be denied on PUT OAuth provider",
          studioPolicy.resolve(new HandlerKey("DynamicSystemService", "handle", "PUT"),
              "/v3/namespaces/system/apps/pipeline/services/studio/methods/v1/oauth/provider/github")
              .isAllowed(runtimeCaller));
    } finally {
      tokenManager.stopAsync().awaitTerminated();
    }
  }

  /**
   * Verifies that {@link SystemServiceEndpointAuthPolicyFragment} permits worker-delegated reads
   * on {@code dataprep/service} {@code GET .../methods/config} (required by Wrangler during
   * preview and task-worker configuration) while continuing to deny bare worker role tokens,
   * write methods, unrelated dataprep paths, and worker-delegated calls to {@code delta/assessor}.
   */
  @Test
  public void testSystemServiceEndpointAuthPolicyDelegationRules() {
    ServiceEndpointAuthPolicy dataprepPolicy =
        new SystemServiceEndpointAuthPolicyFragment("dataprep", "service").toPolicy();
    String configPath = "/v3/namespaces/system/apps/dataprep/services/service/methods/config";
    String otherDataprepPath =
        "/v3/namespaces/system/apps/dataprep/services/service/methods/v1/contexts/default/workspaces";

    VerifiedCaller previewDelegatedUser =
        new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
            .setDelegatedViaWorker(WorkerScope.PREVIEW_RUNNER)
            .setBoundNamespace("default")
            .setTaskId("preview-1")
            .build();
    VerifiedCaller taskWorkerDelegatedUser =
        new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
            .setDelegatedViaWorker(WorkerScope.TASK_WORKER)
            .setBoundNamespace("default")
            .setTaskId("task-1")
            .build();
    VerifiedCaller previewTaskDelegation =
        new VerifiedCaller.Builder(CallerTrustTier.TASK_DELEGATION,
            Constants.Security.Authentication.TASK_DELEGATION_IDENTITY)
            .setDelegatedViaWorker(WorkerScope.PREVIEW_RUNNER)
            .setBoundNamespace("default")
            .setTaskId("preview-1")
            .setReadOnlyDelegation(true)
            .build();
    VerifiedCaller barePreviewRole =
        new VerifiedCaller.Builder(CallerTrustTier.PREVIEW_RUNNER,
            Constants.Security.Authentication.PREVIEW_RUNNER_IDENTITY)
            .setPodId("preview-runner-0")
            .build();
    VerifiedCaller bareTaskWorkerRole =
        new VerifiedCaller.Builder(CallerTrustTier.TASK_WORKER,
            Constants.Security.Authentication.TASK_WORKER_IDENTITY)
            .setPodId("task-worker-0")
            .build();

    EndpointAuthRule getConfigRule = dataprepPolicy.resolve(
        new HandlerKey("DynamicSystemService", "handle", "GET"), configPath);
    Assert.assertTrue("PREVIEW_RUNNER wrapped EXTERNAL_USER must be allowed on dataprep GET config",
        getConfigRule.isAllowed(previewDelegatedUser));
    Assert.assertTrue("TASK_WORKER wrapped EXTERNAL_USER must be allowed on dataprep GET config",
        getConfigRule.isAllowed(taskWorkerDelegatedUser));
    Assert.assertTrue("PREVIEW_RUNNER wrapped TASK_DELEGATION must be allowed on dataprep GET config",
        getConfigRule.isAllowed(previewTaskDelegation));
    Assert.assertFalse("Bare PREVIEW_RUNNER role token must be denied on dataprep GET config",
        getConfigRule.isAllowed(barePreviewRole));
    Assert.assertFalse("Bare TASK_WORKER role token must be denied on dataprep GET config",
        getConfigRule.isAllowed(bareTaskWorkerRole));

    Assert.assertFalse("POST on dataprep config must stay denied to delegated preview callers",
        dataprepPolicy.resolve(new HandlerKey("DynamicSystemService", "handle", "POST"), configPath)
            .isAllowed(previewDelegatedUser));
    Assert.assertFalse("Unrelated dataprep paths must stay denied to delegated preview callers",
        dataprepPolicy.resolve(
            new HandlerKey("DynamicSystemService", "handle", "GET"), otherDataprepPath)
            .isAllowed(previewDelegatedUser));

    ServiceEndpointAuthPolicy deltaPolicy =
        new SystemServiceEndpointAuthPolicyFragment("delta", "assessor").toPolicy();
    String deltaOffsetPath =
        "/v3/namespaces/system/apps/delta/services/assessor/methods/v1/contexts/default/apps/a1"
            + "/generations/1/instances/0/offset";
    Assert.assertFalse("Worker-delegated callers must stay denied on delta assessor state callbacks",
        deltaPolicy.resolve(new HandlerKey("DynamicSystemService", "handle", "GET"),
            deltaOffsetPath).isAllowed(previewDelegatedUser));
  }

  /**
   * Loads the bundled {@code runtime-callback-allowlist.json} rules array from the classpath.
   */
  private JsonArray loadRuntimeCallbackAllowlist() throws IOException {
    try (InputStream in = getClass().getClassLoader()
        .getResourceAsStream("runtime-callback-allowlist.json")) {
      Assert.assertNotNull("Missing runtime-callback-allowlist.json on test classpath", in);
      try (BufferedReader reader = new BufferedReader(
          new InputStreamReader(in, StandardCharsets.UTF_8))) {
        return new JsonParser().parse(reader).getAsJsonArray();
      }
    }
  }

  /**
   * Substitutes template placeholders in a {@code runtime-callback-allowlist.json} path template
   * with valid concrete identifiers for {@code boundRun}.
   */
  private String materializeRuntimeCallbackPath(String pathTemplate, ProgramRunId boundRun) {
    return pathTemplate
        .replace("{namespace}", boundRun.getNamespace())
        .replace("{app}", boundRun.getApplication())
        .replace("{artifact}", "art1")
        .replace("{version}", "1.0.0")
        .replace("{type}", "batchsource")
        .replace("{plugin}", "File")
        .replace("{key}", "stateKey")
        .replace("{name}", "tmpds." + boundRun.getRun())
        .replace("{connection}", "conn-1")
        .replace("{provider}", "github")
        .replace("{credential}", "cred-1")
        .replace("{generation}", "1")
        .replace("{instance}", "inst-1");
  }

  /**
   * Verifies that {@link DefaultAccessEnforcer} allows the entity and permission checked by the
   * destination handler for each allowlisted runtime callback rule (and rejects negative bounds).
   */
  private void verifyRuntimeAllowlistAccessEnforcerContract(String service, String method,
      String pathTemplate, ProgramRunId boundRun, AccessEnforcer enforcer, Principal plainRt,
      Principal oauthRt) throws Exception {
    NamespaceId boundNs = boundRun.getNamespaceId();
    switch (service) {
      case Constants.Service.SECURE_STORE_SERVICE:
        enforcer.enforce(boundNs.secureKey("my-secret"), plainRt, StandardPermission.GET);
        break;
      case Constants.Service.APP_FABRIC_HTTP:
        if (pathTemplate.contains("/artifacts/")) {
          enforcer.enforce(boundNs.artifact("art1", "1.0.0"), plainRt, StandardPermission.GET);
          if (pathTemplate.contains("/download")) {
            enforcer.enforce(NamespaceId.SYSTEM.artifact("sys-art", "1.0.0"),
                plainRt, StandardPermission.GET);
          }
        } else if (pathTemplate.contains("/states/")) {
          StandardPermission perm = "GET".equals(method)
              ? StandardPermission.GET : StandardPermission.UPDATE;
          enforcer.enforce(boundRun.getParent().getParent(), plainRt, perm);
        } else if ("/v3/namespaces/{namespace}".equals(pathTemplate)) {
          enforcer.enforce(boundNs, plainRt, StandardPermission.GET);
        } else {
          Assert.fail("Unhandled appfabric allowlist pathTemplate in contract test: "
              + pathTemplate);
        }
        break;
      case Constants.Service.DATASET_MANAGER:
        if ("GET".equals(method)) {
          enforcer.enforce(boundNs.dataset("ds1"), plainRt, StandardPermission.GET);
        } else if ("PUT".equals(method)) {
          enforcer.enforce(boundNs.dataset("ds1"), plainRt, StandardPermission.CREATE);
          enforcer.enforce(boundNs.dataset("ds1"), plainRt, StandardPermission.UPDATE);
        } else if ("DELETE".equals(method)) {
          enforcer.enforce(boundNs.dataset("tmpds." + boundRun.getRun()),
              plainRt, StandardPermission.DELETE);
        } else {
          Assert.fail("Unhandled dataset.service method in contract test: " + method);
        }
        break;
      case "svc.system.pipeline.studio":
        if (pathTemplate.contains("/connections/")) {
          enforcer.enforce(new ConnectionEntityId(boundNs.getNamespace(), "conn-1"),
              plainRt, StandardPermission.GET);
          try {
            enforcer.enforceOnParent(EntityType.SYSTEM_APP_ENTITY, boundNs,
                plainRt, StandardPermission.LIST);
            Assert.fail("RUNTIME must not be allowed to LIST connections");
          } catch (UnauthorizedException expected) {
            // expected
          }
        } else if (pathTemplate.contains("/oauth/provider/")) {
          enforcer.enforce(NamespaceId.SYSTEM.secureKey("oauthrefreshtoken-github-cred-1"),
              oauthRt, StandardPermission.GET);
          try {
            enforcer.enforce(NamespaceId.SYSTEM.secureKey("oauthrefreshtoken-github-cred-1"),
                plainRt, StandardPermission.GET);
            Assert.fail("Plain RUNTIME token without oauth: claim must be denied OAuth refresh key");
          } catch (UnauthorizedException expected) {
            // expected
          }
        } else {
          Assert.fail("Unhandled studio allowlist pathTemplate in contract test: " + pathTemplate);
        }
        break;
      case "svc.system.dataprep.service":
      case "svc.system.delta.assessor":
        // Verified at endpoint auth policy layer above; handlers do not enforce extra RBAC entities
        // beyond namespace/app scoping enforced by RuntimeCallbackAllowlist.
        break;
      default:
        Assert.fail("Unhandled service in runtime-callback-allowlist.json contract test: "
            + service);
    }
  }

  /**
   * Walks all {@code src/main/java} source files in the repository, finds every class declaring
   * {@code @EndpointAuth}, and loads the top-level class and any declared inner classes.
   */
  private Set<Class<?>> discoverAnnotatedHandlerClasses(Path repoRoot)
      throws IOException, ClassNotFoundException {
    Pattern annotationUsage = Pattern.compile("(?m)^\\s*@EndpointAuth\\b");
    Pattern packageDecl = Pattern.compile("(?m)^package\\s+([\\w.]+);");
    Set<Class<?>> result = new LinkedHashSet<>();

    try (Stream<Path> walk = Files.walk(repoRoot)) {
      List<Path> annotatedFiles = walk
          .filter(p -> p.toString().endsWith(".java"))
          .filter(p -> p.toString().contains("/src/main/java/"))
          .filter(p -> !p.getFileName().toString().equals("EndpointAuth.java"))
          .sorted()
          .collect(Collectors.toList());

      for (Path file : annotatedFiles) {
        String content = new String(Files.readAllBytes(file), StandardCharsets.UTF_8);
        if (!annotationUsage.matcher(content).find()) {
          continue;
        }
        Matcher pkgMatcher = packageDecl.matcher(content);
        Assert.assertTrue("Missing package declaration in " + file, pkgMatcher.find());
        String className = file.getFileName().toString().replace(".java", "");
        String fqcn = pkgMatcher.group(1) + "." + className;
        Class<?> topLevel = Class.forName(fqcn);
        collectClasses(topLevel, result);
      }
    }
    return result;
  }

  /**
   * Collects {@code clazz} and all of its non-interface declared nested classes.
   */
  private void collectClasses(Class<?> clazz, Set<Class<?>> target) {
    if (!clazz.isInterface() && !clazz.isAnnotation()) {
      target.add(clazz);
    }
    for (Class<?> nested : clazz.getDeclaredClasses()) {
      collectClasses(nested, target);
    }
  }

  /**
   * Formats a scanned {@link HandlerKey} and {@link EndpointAuthRule} into a deterministic,
   * reviewable single-line manifest entry.
   */
  private String formatManifestEntry(HandlerKey key, EndpointAuthRule rule) {
    List<String> clauses = new ArrayList<>();
    if (rule.isAllowAnonymous()) {
      clauses.add("allowAnonymous=true");
    }
    if (!rule.getAllowedDirectTiers().isEmpty()) {
      clauses.add("tiers=" + rule.getAllowedDirectTiers());
    }
    if (!rule.getAllowedWorkerExternalScopes().isEmpty()) {
      clauses.add("workerExternal=" + rule.getAllowedWorkerExternalScopes());
    }
    if (!rule.getAllowedWorkerTaskDelegationScopes().isEmpty()) {
      clauses.add("workerDelegation=" + rule.getAllowedWorkerTaskDelegationScopes());
    }
    return key.getHandlerClassName() + "#" + key.getMethodName() + " " + key.getHttpMethod()
        + " -> " + String.join(" ", clauses);
  }

  /**
   * Loads the checked-in golden manifest resource, ignoring blank lines and {@code #} comments.
   */
  private List<String> loadGoldenManifest() throws IOException {
    String resource = "/security/endpoint-auth-golden-manifest.txt";
    try (InputStream in = getClass().getResourceAsStream(resource)) {
      Assert.assertNotNull("Missing golden manifest resource " + resource, in);
      try (BufferedReader reader = new BufferedReader(
          new InputStreamReader(in, StandardCharsets.UTF_8))) {
        return reader.lines()
            .map(String::trim)
            .filter(line -> !line.isEmpty() && !line.startsWith("#"))
            .collect(Collectors.toList());
      }
    }
  }

  private boolean hasMatchingJaxRsMethod(Class<?> handlerClass, String methodName,
      String httpMethod) {
    Class<? extends Annotation> jaxRsAnnotation;
    switch (httpMethod) {
      case "GET":
        jaxRsAnnotation = GET.class;
        break;
      case "POST":
        jaxRsAnnotation = POST.class;
        break;
      case "PUT":
        jaxRsAnnotation = PUT.class;
        break;
      case "DELETE":
        jaxRsAnnotation = DELETE.class;
        break;
      default:
        return false;
    }
    for (Class<?> cur = handlerClass; cur != null && cur != Object.class;
        cur = cur.getSuperclass()) {
      for (Method m : cur.getDeclaredMethods()) {
        if (m.getName().equals(methodName) && m.isAnnotationPresent(jaxRsAnnotation)) {
          return true;
        }
      }
    }
    return false;
  }

  /**
   * Build-time static security audit over all {@code src/main/java} files in the CDAP repository:
   * <ul>
   *   <li>Zero raw {@code NettyHttpService.builder(} server instantiations outside
   *       {@code CommonNettyHttpServiceBuilder} and dry-run {@code HttpHandlerFactory}.</li>
   *   <li>Zero deleted legacy auth/exemption classes or constants remain in main sources.</li>
   *   <li>Zero concrete-class {@code instanceof} checks against security implementation classes.</li>
   * </ul>
   */
  @Test
  public void testBuildTimeStaticSecurityInvariants() throws IOException {
    Path repoRoot = findRepoRoot();
    Assert.assertNotNull("Could not locate repository root containing pom.xml", repoRoot);

    Pattern forbiddenLegacy = Pattern.compile(
        "\\b(EncryptionExemptionHook|WORKER_DECRYPTION_HDR|EMPTY_WORKER_CREDENTIAL"
            + "|RuntimeIdentityHandler|replaceDefaultChannelPipelineModifier"
            + "|AuthenticationChannelHandler|RUNTIME_IDENTITY_COMPATIBILITY_ENABLED)\\b");
    Pattern forbiddenInstanceof = Pattern.compile(
        "instanceof\\s+(LazyDelegateAeadCipher|NoOpAeadCipher|SystemAuthenticationContext"
            + "|NoOpAccessController|EncryptionExemptionHook)\\b");

    List<String> violations = new ArrayList<>();
    try (Stream<Path> walk = Files.walk(repoRoot)) {
      walk.filter(p -> p.toString().endsWith(".java"))
          .filter(p -> p.toString().contains("/src/main/java/"))
          .forEach(file -> {
            try {
              String content = new String(Files.readAllBytes(file), StandardCharsets.UTF_8);
              String rel = repoRoot.relativize(file).toString();

              if (content.contains("NettyHttpService.builder(")
                  && !rel.endsWith("CommonNettyHttpServiceBuilder.java")
                  && !rel.endsWith("HttpHandlerFactory.java")) {
                violations.add("Raw NettyHttpService.builder in " + rel);
              }
              if (forbiddenLegacy.matcher(content).find()
                  && !rel.endsWith("RuntimeServer.java")
                  && !rel.endsWith("RuntimeServerEndpointAuthPolicyFragment.java")) {
                violations.add("Legacy auth symbol found in " + rel);
              }
              if (forbiddenInstanceof.matcher(content).find()) {
                violations.add("Concrete security instanceof found in " + rel);
              }
              if (content.contains("enableRuntimeTokenIdentityDerivation")
                  && !rel.endsWith("EndpointAuthRule.java")
                  && !rel.endsWith("RuntimeServerEndpointAuthPolicyFragment.java")) {
                violations.add("Runtime token identity derivation escaped RuntimeServer in " + rel);
              }
            } catch (IOException e) {
              violations.add("Failed reading " + file + ": " + e.getMessage());
            }
          });
    }

    Assert.assertTrue("Static security audit violations:\n" + String.join("\n", violations),
        violations.isEmpty());
  }

  private CConfiguration createBaseConf() throws IOException {
    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, tmpFolder.newFolder().getAbsolutePath());
    cConf.set(Constants.Router.ADDRESS, "127.0.0.1");
    cConf.setInt(Constants.Router.ROUTER_PORT, 0);
    return cConf;
  }

  private static Path findRepoRoot() {
    Path current = Paths.get(System.getProperty("user.dir")).toAbsolutePath();
    while (current != null) {
      if (Files.exists(current.resolve("cdap-common/pom.xml"))
          && Files.exists(current.resolve("cdap-master/pom.xml"))) {
        return current;
      }
      current = current.getParent();
    }
    return null;
  }
}
