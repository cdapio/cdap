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

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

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
import io.cdap.cdap.internal.namespace.credential.handler.GcpWorkloadIdentityHttpHandlerInternal;
import io.cdap.cdap.logging.logbuffer.handler.LogBufferHandler;
import io.cdap.cdap.master.environment.MasterEnvironments;
import io.cdap.cdap.master.spi.environment.MasterEnvironment;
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
import io.cdap.cdap.security.auth.AuthenticationMode;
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
import io.cdap.http.HttpHandler;
import java.io.BufferedReader;
import java.io.File;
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
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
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
import org.apache.twill.discovery.InMemoryDiscoveryService;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Guice security-profile injector smoke tests (all 4 {@link HttpServerSecurityModule.Profile}s plus
 * non-server master injectors), repository-wide {@code @EndpointAuth} and
 * {@link RuntimeServerEndpointAuthPolicyFragment} golden-manifest and trust-tier contract
 * assertions, and build-time static source audits verifying zero raw
 * {@code NettyHttpService.builder} servers, zero deleted legacy symbols, and zero concrete-class
 * {@code instanceof} checks in main sources.
 */
public class GuiceInjectorAndStaticSecurityAuditTest {

  private static final int MIN_EXPECTED_MAIN_JAVA_FILES = 1000;
  private static final Set<String> NON_MASTER_CLASSPATH_MODULES = new HashSet<>(Arrays.asList(
      "cdap-app-templates",
      "cdap-client-tests",
      "cdap-spark-core-base"));
  private static final Key<InternalAuthenticator> SYSTEM_INTERNAL_AUTHENTICATOR_KEY = Key.get(
      InternalAuthenticator.class,
      Names.named(Constants.Security.Authentication.SYSTEM_INTERNAL_AUTHENTICATOR));

  @Rule
  public final TemporaryFolder tmpFolder = new TemporaryFolder();

  /**
   * Verifies master {@code STRICT} server injector binds every required mode verifier,
   * {@link CommonNettyHttpServiceFactory}, {@link InternalCallAuthorizer},
   * {@link SecurityStartupValidator}, and system {@link InternalAuthenticator} with security and
   * internal authentication enabled.
   */
  @Test
  public void testMasterStrictServerInjectorBindings() throws Exception {
    CConfiguration cConf = createSecuredConf();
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
    Assert.assertNotNull(injector.getInstance(SYSTEM_INTERNAL_AUTHENTICATOR_KEY));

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
   * injectors resolve cleanly WITHOUT {@code CoreSecurityModule} or {@link TokenManager} when
   * security and internal authentication are enabled.
   */
  @Test
  public void testSecretlessWorkerPreviewAndIsolatedRuntimeInjectorsHaveNoTokenManager()
      throws Exception {
    CConfiguration cConf = createSecuredConf();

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
      Assert.assertFalse("Secret-less profile " + profile + " must not expose TokenManager",
          injector.getAllBindings().containsKey(Key.get(TokenManager.class)));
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
   * Verifies that {@link DistributedProgramContainerModule} omits {@link TokenManager} and system
   * {@link InternalAuthenticator} in both {@link ClusterMode#ISOLATED} (remote runtime) and
   * Kubernetes user-namespace {@link ClusterMode#ON_PREMISE} ({@code masterEnv != null}) modes,
   * while preserving YARN user-namespace {@link ClusterMode#ON_PREMISE} ({@code masterEnv == null})
   * security module bindings.
   */
  @Test
  public void testDistributedProgramContainerInjectorsMatchDeploymentSecurityModel()
      throws Exception {
    ProgramRunId userRunId = NamespaceId.DEFAULT.app("demo").workflow("wf").run(RunIds.generate());

    // 1. ISOLATED (remote cluster) container module
    CConfiguration isolatedConf = createSecuredConf();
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
    Assert.assertFalse("ISOLATED container must not expose TokenManager",
        isolatedInjector.getAllBindings().containsKey(Key.get(TokenManager.class)));
    Assert.assertNull("ISOLATED container must not bind system InternalAuthenticator",
        isolatedInjector.getExistingBinding(SYSTEM_INTERNAL_AUTHENTICATOR_KEY));

    // 2. Kubernetes user-namespace ON_PREMISE (masterEnv != null): secret-less
    CConfiguration k8sOnPremConf = createSecuredConf();
    k8sOnPremConf.setBoolean(Constants.Transaction.TX_ENABLED, false);
    SimpleProgramOptions onPremOpts = new SimpleProgramOptions(
        userRunId.getParent(),
        new BasicArguments(Collections.singletonMap(
            ProgramOptionConstants.CLUSTER_MODE, ClusterMode.ON_PREMISE.name())),
        new BasicArguments());
    InMemoryDiscoveryService discovery = new InMemoryDiscoveryService();
    MasterEnvironment mockMasterEnv = mock(MasterEnvironment.class);
    when(mockMasterEnv.getDiscoveryServiceSupplier()).thenReturn(() -> discovery);
    when(mockMasterEnv.getDiscoveryServiceClientSupplier()).thenReturn(() -> discovery);
    MasterEnvironments.setMasterEnvironment(mockMasterEnv);
    try {
      Injector k8sInjector = Guice.createInjector(
          new DistributedProgramContainerModule(
              k8sOnPremConf, new Configuration(), userRunId, onPremOpts));
      Assert.assertTrue("Kubernetes user-namespace container must bind NoOpMetadataServiceClient",
          k8sInjector.getInstance(MetadataServiceClient.class) instanceof NoOpMetadataServiceClient);
      Assert.assertNotNull(k8sInjector.getInstance(CommonNettyHttpServiceFactory.class));
      Assert.assertNull("Kubernetes user-namespace container must not bind TokenManager",
          k8sInjector.getExistingBinding(Key.get(TokenManager.class)));
      Assert.assertFalse("Kubernetes user-namespace container must not expose TokenManager",
          k8sInjector.getAllBindings().containsKey(Key.get(TokenManager.class)));
      Assert.assertNull("Kubernetes user-namespace container must not bind system authenticator",
          k8sInjector.getExistingBinding(SYSTEM_INTERNAL_AUTHENTICATOR_KEY));
    } finally {
      MasterEnvironments.setMasterEnvironment(null);
    }

    // 3. YARN user-namespace ON_PREMISE (masterEnv == null): retains master security module
    // without overriding CoreSecurityRuntimeModule, proving DistributedProgramContainerModule
    // itself provides TokenManager and SYSTEM_INTERNAL_AUTHENTICATOR on YARN.
    CConfiguration yarnOnPremConf = createSecuredConf();
    yarnOnPremConf.set(Constants.Zookeeper.QUORUM, "127.0.0.1:2181");
    yarnOnPremConf.setBoolean(Constants.Transaction.TX_ENABLED, true);
    Injector yarnInjector = Guice.createInjector(
        new DistributedProgramContainerModule(
            yarnOnPremConf, new Configuration(), userRunId, onPremOpts));
    Assert.assertTrue("YARN user-namespace container must bind NoOpMetadataServiceClient",
        yarnInjector.getInstance(MetadataServiceClient.class) instanceof NoOpMetadataServiceClient);
    Assert.assertNotNull(yarnInjector.getInstance(CommonNettyHttpServiceFactory.class));
    Assert.assertNotNull("YARN user-namespace container retains TokenManager binding",
        yarnInjector.getExistingBinding(Key.get(TokenManager.class)));
    Assert.assertNotNull("YARN user-namespace container retains system InternalAuthenticator",
        yarnInjector.getExistingBinding(SYSTEM_INTERNAL_AUTHENTICATOR_KEY));
  }

  /**
   * Verifies non-server injectors (e.g., {@code MasterEnvironmentMain}, {@code StorageMain},
   * {@code JobQueueDebugger}) installing {@code AuthenticationContextModules.getMasterModule()}
   * resolve cleanly WITHOUT {@link HttpServerSecurityModule}, {@link CredentialCipherService}, or
   * {@link CommonNettyHttpServiceFactory}.
   */
  @Test
  public void testNonServerMasterInjectorNeedsNoHttpServerOrAeadBindings() throws Exception {
    CConfiguration cConf = createSecuredConf();
    Injector nonServerInjector = Guice.createInjector(
        new ConfigModule(cConf, new Configuration(), SConfiguration.create()),
        new IOModule(),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new AuthenticationContextModules().getMasterModule());

    Assert.assertNotNull(nonServerInjector.getInstance(AuthenticationContext.class));
    Assert.assertNotNull(nonServerInjector.getInstance(TokenManager.class));
    Assert.assertNotNull(nonServerInjector.getInstance(SYSTEM_INTERNAL_AUTHENTICATOR_KEY));
    Assert.assertNull("Non-server injector must not pull in HttpServerSecurityModule",
        nonServerInjector.getExistingBinding(Key.get(CommonNettyHttpServiceFactory.class)));
    Assert.assertNull("Non-server injector must not pull in CredentialCipherService",
        nonServerInjector.getExistingBinding(Key.get(CredentialCipherService.class)));
    Assert.assertNull("Non-server injector must not pull in AuditLogWriter",
        nonServerInjector.getExistingBinding(Key.get(AuditLogWriter.class)));
  }

  /**
   * Discovers all HTTP handler classes and {@code @EndpointAuth}-annotated classes across all
   * {@code src/main/java} modules, scans them with {@link EndpointAuthAnnotationScanner}, combines
   * with {@link RuntimeServerEndpointAuthPolicyFragment}, verifies exact equality against the
   * checked-in golden manifest ({@code security/endpoint-auth-golden-manifest.txt}), validates
   * every tested {@link HandlerKey} reflectively against real JAX-RS methods, and enforces
   * trust-tier security contracts across all services.
   */
  @Test
  public void testEndpointAuthGoldenManifestAndSecurityContracts() throws Exception {
    Path repoRoot = findRepoRoot();
    Assert.assertNotNull("Could not locate repository root containing pom.xml", repoRoot);

    List<Path> mainJavaFiles = listMainJavaFiles(repoRoot);
    Set<Class<?>> discoveredHandlerClasses = discoverHttpHandlerClasses(repoRoot, mainJavaFiles);
    Assert.assertTrue("Expected at least 45 HttpHandler classes, found "
        + discoveredHandlerClasses.size(), discoveredHandlerClasses.size() >= 45);

    EndpointAuthPolicyFragment scannedFragment = new EndpointAuthAnnotationScanner()
        .scanClasses(discoveredHandlerClasses);
    EndpointAuthPolicyFragment runtimeServerFrag =
        new RuntimeServerEndpointAuthPolicyFragment().get();

    // 1. Reflection audit on RuntimeServerEndpointAuthPolicyFragment + zero-conflict merge
    List<String> brokenRuntimeKeys = new ArrayList<>();
    for (HandlerKey key : runtimeServerFrag.getHandlerRules().keySet()) {
      Class<?> handlerClass = Class.forName(key.getHandlerClassName());
      if (!hasMatchingJaxRsMethod(handlerClass, key.getMethodName(), key.getHttpMethod())) {
        brokenRuntimeKeys.add(runtimeServerFrag.getName() + " -> " + key);
      }
    }
    Assert.assertTrue("RuntimeServer fragment contains mismatched JAX-RS HandlerKeys:\n"
        + String.join("\n", brokenRuntimeKeys), brokenRuntimeKeys.isEmpty());

    Set<HandlerKey> overlappingKeys = new TreeSet<>(
        (a, b) -> a.toString().compareTo(b.toString()));
    for (HandlerKey key : runtimeServerFrag.getHandlerRules().keySet()) {
      if (scannedFragment.getHandlerRules().containsKey(key)) {
        overlappingKeys.add(key);
      }
    }
    Assert.assertTrue("Unexpected overlap between @EndpointAuth and RuntimeServer fragment: "
        + overlappingKeys, overlappingKeys.isEmpty());

    // 2. Golden-manifest audit covering both scanned @EndpointAuth rules and RuntimeServer rules
    Map<HandlerKey, EndpointAuthRule> combinedRules = new LinkedHashMap<>();
    combinedRules.putAll(scannedFragment.getHandlerRules());
    combinedRules.putAll(runtimeServerFrag.getHandlerRules());
    List<String> actualManifest = combinedRules.entrySet().stream()
        .map(e -> formatManifestEntry(e.getKey(), e.getValue()))
        .sorted()
        .collect(Collectors.toList());
    List<String> expectedManifest = loadGoldenManifest();
    Assert.assertEquals(
        "Scanned @EndpointAuth / RuntimeServer rules diverge from "
            + "security/endpoint-auth-golden-manifest.txt. Review every changed endpoint and "
            + "update the golden manifest intentionally.",
        expectedManifest, actualManifest);

    ServiceEndpointAuthPolicy allServicesPolicy = new ServiceEndpointAuthPolicy(
        Collections.singletonList(runtimeServerFrag)).mergeWithAnnotations(scannedFragment);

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

    // Common: GET /ping and per-service /status are anonymous liveness probes
    EndpointAuthRule pingRule = resolveVerifiedKey(allServicesPolicy,
        new HandlerKey(PingHandler.class, "ping", "GET"), "/ping");
    Assert.assertTrue(pingRule.isAllowed(anonymous));
    EndpointAuthRule statusRule = resolveVerifiedKey(allServicesPolicy,
        new HandlerKey(PingHandler.class, "status", "GET"),
        "/v3/system/services/appfabric/status");
    Assert.assertTrue(statusRule.isAllowed(anonymous));
    Assert.assertTrue(statusRule.isAllowed(taskWorker));
    Assert.assertTrue(statusRule.isAllowed(systemCaller));
    Assert.assertTrue(statusRule.isAllowed(directUser));

    // TaskWorker: run allows ONLY TW-wrapped callers (no unwrapped SYSTEM tier)
    EndpointAuthRule taskRunRule = resolveVerifiedKey(allServicesPolicy,
        new HandlerKey(TaskWorkerHttpHandlerInternal.class, "run", "POST"),
        "/v3Internal/worker/run");
    Assert.assertFalse(taskRunRule.isAllowed(systemCaller));
    Assert.assertTrue(taskRunRule.isAllowed(twWrappedUser));
    Assert.assertTrue(taskRunRule.isAllowed(twWrappedDelegation));
    Assert.assertFalse(taskRunRule.isAllowed(prWrappedDelegation));
    Assert.assertFalse(taskRunRule.isAllowed(directUser));
    Assert.assertFalse(taskRunRule.isAllowed(taskWorker));

    // TaskWorker: /token allows anonymous at Netty layer so clientValidator checks TASK_DISPATCH
    EndpointAuthRule taskTokenRule = resolveVerifiedKey(allServicesPolicy,
        new HandlerKey(TaskWorkerHttpHandlerInternal.class, "token", "GET"),
        "/v3Internal/worker/token");
    Assert.assertTrue(taskTokenRule.isAllowed(anonymous));
    Assert.assertTrue(taskTokenRule.isAllowed(systemCaller));
    Assert.assertTrue(taskTokenRule.isAllowed(taskWorker));

    // TMS: StoreHandler#publish allows SYSTEM/TASK_WORKER/PREVIEW_RUNNER
    EndpointAuthRule publishRule = resolveVerifiedKey(allServicesPolicy,
        new HandlerKey(StoreHandler.class, "publish", "POST"),
        "/v1/namespaces/system/topics/metrics0/publish");
    Assert.assertTrue(publishRule.isAllowed(systemCaller));
    Assert.assertTrue(publishRule.isAllowed(taskWorker));
    Assert.assertTrue(publishRule.isAllowed(previewRunner));
    Assert.assertFalse(publishRule.isAllowed(runtimeCaller));
    Assert.assertFalse(publishRule.isAllowed(directUser));

    // Preview: PreviewHttpHandlerInternal#poll allows SYSTEM & PREVIEW_RUNNER ONLY
    EndpointAuthRule previewPoll = resolveVerifiedKey(allServicesPolicy,
        new HandlerKey(PreviewHttpHandlerInternal.class, "poll", "POST"),
        "/v3Internal/previews/requests/pull");
    Assert.assertTrue(previewPoll.isAllowed(systemCaller));
    Assert.assertTrue(previewPoll.isAllowed(previewRunner));
    Assert.assertFalse(previewPoll.isAllowed(taskWorker));
    Assert.assertFalse(previewPoll.isAllowed(runtimeCaller));
    Assert.assertFalse(previewPoll.isAllowed(directUser));

    // InternalRouter: allows SYSTEM, workers, and worker-wrapped callers; DENIES direct users
    EndpointAuthRule internalRouterRule = resolveVerifiedKey(allServicesPolicy,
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
    EndpointAuthRule runtimeRelay = resolveVerifiedKey(allServicesPolicy,
        new HandlerKey(RuntimeHandler.class, "writeMessages", "POST"),
        "/v3Internal/runtime/namespaces/ns1/apps/a/workflows/w/runs/r/services/messaging/topics/t");
    Assert.assertTrue(runtimeRelay.isAllowed(runtimeCaller));
    Assert.assertTrue(runtimeRelay.isAllowed(systemCaller));
    Assert.assertFalse(runtimeRelay.isAllowed(taskWorker));
    Assert.assertFalse(runtimeRelay.isAllowed(directUser));

    // AppFabric: GcpWorkloadIdentityHttpHandlerInternal#provisionCredential allows worker-wrapped
    // callers and denies RUNTIME
    EndpointAuthRule provisionRule = resolveVerifiedKey(allServicesPolicy,
        new HandlerKey(GcpWorkloadIdentityHttpHandlerInternal.class, "provisionCredential", "GET"),
        "/v3Internal/namespaces/ns1/credentials/workloadIdentity/provision");
    Assert.assertTrue(provisionRule.isAllowed(prWrappedDelegation));
    Assert.assertTrue(provisionRule.isAllowed(twWrappedUser));
    Assert.assertFalse(provisionRule.isAllowed(runtimeCaller));

    // AppFabric: ArtifactHttpHandlerInternal#getStagedArtifactBytes allows SYSTEM and TW-wrapped
    EndpointAuthRule stagedArtifactRule = resolveVerifiedKey(allServicesPolicy,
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

    // SYSTEM-only internal routes verified against real JAX-RS methods and real paths
    Map<HandlerKey, String> systemOnlyRoutes = new LinkedHashMap<>();
    systemOnlyRoutes.put(new HandlerKey(StoreHandler.class, "store", "POST"),
        "/v1/namespaces/system/topics/metrics0/store");
    systemOnlyRoutes.put(new HandlerKey(StoreHandler.class, "rollback", "POST"),
        "/v1/namespaces/system/topics/metrics0/rollback");
    systemOnlyRoutes.put(new HandlerKey(FetchHandler.class, "poll", "POST"),
        "/v1/namespaces/system/topics/metrics0/poll");
    systemOnlyRoutes.put(new HandlerKey(MetadataHandler.class, "createTopic", "PUT"),
        "/v1/namespaces/system/topics/metrics0");
    systemOnlyRoutes.put(new HandlerKey(MetadataHandler.class, "getTopic", "GET"),
        "/v1/namespaces/system/topics/metrics0");
    systemOnlyRoutes.put(new HandlerKey(MetadataHandler.class, "listTopics", "GET"),
        "/v1/namespaces/system/topics");
    systemOnlyRoutes.put(new HandlerKey(DatasetAdminOpHTTPHandler.class, "create", "POST"),
        "/v3/namespaces/default/data/datasets/ds1/admin/create");
    systemOnlyRoutes.put(new HandlerKey(DatasetAdminOpHTTPHandler.class, "drop", "POST"),
        "/v3/namespaces/default/data/datasets/ds1/admin/drop");
    systemOnlyRoutes.put(new HandlerKey(FileFetcherHttpHandlerInternal.class, "download", "GET"),
        "/v3Internal/location/tmp/a");
    systemOnlyRoutes.put(new HandlerKey(ImpersonationHandler.class, "getCredentials", "POST"),
        "/v1/impersonation/credentials");
    systemOnlyRoutes.put(new HandlerKey(RemotePrivilegesHandler.class, "grant", "POST"),
        "/v1/execute/grant");
    systemOnlyRoutes.put(new HandlerKey(MetadataHttpHandler.class, "create", "POST"),
        "/v3/metadata-internals/create");
    systemOnlyRoutes.put(new HandlerKey(MetadataHttpHandler.class, "update", "POST"),
        "/v3/metadata-internals/update");
    systemOnlyRoutes.put(new HandlerKey(MetadataHttpHandler.class, "drop", "DELETE"),
        "/v3/metadata-internals/drop");
    systemOnlyRoutes.put(new HandlerKey(MetadataHttpHandler.class, "remove", "DELETE"),
        "/v3/metadata-internals/remove");
    systemOnlyRoutes.put(new HandlerKey(MetadataHttpHandler.class, "batch", "POST"),
        "/v3/metadata-internals/batch");

    for (Map.Entry<HandlerKey, String> entry : systemOnlyRoutes.entrySet()) {
      EndpointAuthRule rule = resolveVerifiedKey(allServicesPolicy, entry.getKey(),
          entry.getValue());
      Assert.assertTrue("SYSTEM allowed on " + entry.getKey(), rule.isAllowed(systemCaller));
      Assert.assertFalse("TASK_WORKER denied on " + entry.getKey(), rule.isAllowed(taskWorker));
      Assert.assertFalse("PREVIEW_RUNNER denied on " + entry.getKey(),
          rule.isAllowed(previewRunner));
      Assert.assertFalse("RUNTIME denied on " + entry.getKey(), rule.isAllowed(runtimeCaller));
      Assert.assertFalse("EXTERNAL_USER denied on " + entry.getKey(), rule.isAllowed(directUser));
    }

    // DatasetInstanceHandler#create and SecureStoreHandler#create deny worker-wrapped callers
    Assert.assertFalse(resolveVerifiedKey(allServicesPolicy,
        new HandlerKey(DatasetInstanceHandler.class, "create", "PUT"),
        "/v3/namespaces/default/data/datasets/ds1").isAllowed(twWrappedUser));
    EndpointAuthRule secureStorePut = resolveVerifiedKey(allServicesPolicy,
        new HandlerKey(SecureStoreHandler.class, "create", "PUT"),
        "/v3/namespaces/default/securekeys/secret");
    Assert.assertTrue(secureStorePut.isAllowed(systemCaller));
    Assert.assertTrue(secureStorePut.isAllowed(directUser));
    Assert.assertFalse("Worker-wrapped user must never PUT securekeys",
        secureStorePut.isAllowed(twWrappedUser));

    // SecureStoreHandler#list denies TASK_DELEGATION
    EndpointAuthRule secureStoreList = resolveVerifiedKey(allServicesPolicy,
        new HandlerKey(SecureStoreHandler.class, "list", "GET"),
        "/v3/namespaces/default/securekeys");
    Assert.assertTrue(secureStoreList.isAllowed(twWrappedUser));
    Assert.assertFalse("TASK_DELEGATION must not list securekeys",
        secureStoreList.isAllowed(twWrappedDelegation));

    // LogBuffer: allows SYSTEM, RUNTIME, TASK_WORKER, PREVIEW_RUNNER; denies EXTERNAL_USER
    EndpointAuthRule logPublish = resolveVerifiedKey(allServicesPolicy,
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
   * authorization policy ({@code @EndpointAuth} for core services; system services are verified in
   * {@code SystemServiceEndpointAuthContractTest}) AND {@link DefaultAccessEnforcer} for
   * {@link CallerTrustTier#RUNTIME} callers, while keeping negative scope boundaries enforced.
   */
  @Test
  public void testRuntimeCallbackAllowlistMatchesDestinationPolicies() throws Exception {
    Path repoRoot = findRepoRoot();
    Assert.assertNotNull("Could not locate repository root containing pom.xml", repoRoot);

    List<Path> mainJavaFiles = listMainJavaFiles(repoRoot);
    EndpointAuthPolicyFragment scannedFragment = new EndpointAuthAnnotationScanner()
        .scanClasses(discoverHttpHandlerClasses(repoRoot, mainJavaFiles));
    ServiceEndpointAuthPolicy scannedPolicy =
        new ServiceEndpointAuthPolicy(Collections.singletonList(scannedFragment));

    CConfiguration cConf = createSecuredConf();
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
      nonSystemHandlerMap.put(
          "log.saver|POST|/v1/logs/partitions/{partition}/publish",
          new HandlerKey(LogBufferHandler.class, "publish", "POST"));

      JsonArray rules = loadRuntimeCallbackAllowlist();
      Assert.assertTrue("Expected at least 15 runtime callback allowlist rules, found "
          + rules.size(), rules.size() >= 15);

      for (JsonElement ruleEl : rules) {
        JsonObject rule = ruleEl.getAsJsonObject();
        String service = rule.get("service").getAsString();
        String pathTemplate = rule.get("pathTemplate").getAsString();
        JsonArray methods = rule.getAsJsonArray("methods");
        for (JsonElement methodEl : methods) {
          String method = methodEl.getAsString();
          String concretePath = materializeRuntimeCallbackPath(pathTemplate, boundRun);

          if (ServiceDiscoverable.isUserService(service)) {
            ProgramId svcId = ServiceDiscoverable.getId(service);
            Assert.assertEquals("Allowlisted user service must be in system namespace: " + service,
                NamespaceId.SYSTEM, svcId.getNamespaceId());
          } else {
            String key = service + "|" + method + "|" + pathTemplate;
            HandlerKey handlerKey = nonSystemHandlerMap.get(key);
            Assert.assertNotNull(
                "Unmapped runtime-callback-allowlist.json rule (" + key + "). Update contract test "
                    + "and verify destination @EndpointAuth + DefaultAccessEnforcer alignment.",
                handlerKey);
            EndpointAuthRule resolved = resolveVerifiedKey(scannedPolicy, handlerKey, concretePath);
            Assert.assertTrue("@EndpointAuth must allow RUNTIME for " + key + " -> " + handlerKey,
                resolved.isAllowed(runtimeCaller));
          }

          verifyRuntimeAllowlistAccessEnforcerContract(
              service, method, pathTemplate, boundRun, accessEnforcer, plainRt, oauthRt);
        }
      }
    } finally {
      tokenManager.stopAsync().awaitTerminated();
    }
  }

  /**
   * Build-time static security audit over all {@code src/main/java} files in the CDAP repository:
   * <ul>
   *   <li>Zero raw {@code NettyHttpService.builder(} server instantiations outside
   *       {@code CommonNettyHttpServiceBuilder} and dry-run {@code HttpHandlerFactory}.</li>
   *   <li>Zero deleted legacy auth/exemption classes, methods, or constants remain in main
   *       sources.</li>
   *   <li>Zero concrete-class {@code instanceof} checks against security implementation classes.</li>
   *   <li>Zero uses of {@code enableRuntimeTokenIdentityDerivation} outside
   *       {@code EndpointAuthRule} and {@code RuntimeServerEndpointAuthPolicyFragment}.</li>
   * </ul>
   */
  @Test
  public void testBuildTimeStaticSecurityInvariants() throws IOException {
    Path repoRoot = findRepoRoot();
    Assert.assertNotNull("Could not locate repository root containing pom.xml", repoRoot);

    Pattern rawNettyBuilder = Pattern.compile("\\bNettyHttpService\\s*\\.\\s*builder\\s*\\(");
    Pattern forbiddenLegacy = Pattern.compile(
        "\\b(EncryptionExemptionHook|WORKER_DECRYPTION_HDR|EMPTY_WORKER_CREDENTIAL"
            + "|RuntimeIdentityHandler|replaceDefaultChannelPipelineModifier"
            + "|AuthenticationChannelHandler|RUNTIME_IDENTITY_COMPATIBILITY_ENABLED"
            + "|MONITOR_AUDIT_LOG_ENABLED|MONITOR_AUDIT_LOGGER_NAME"
            + "|setResolvedHandlerAuthEnabled|WorkerDecryptionScope"
            + "|validateLegacyRequest|usesRuntimeToken|allowLegacyRuntimeToken"
            + "|isLegacyRuntimeTokenAllowed|LEGACY_TOKEN)\\b"
            + "|\\bSystemWorker\\s*\\.\\s*MESSAGING_TOPICS\\b");
    Pattern forbiddenInstanceof = Pattern.compile(
        "instanceof\\s+(LazyDelegateAeadCipher|NoOpAeadCipher|SystemAuthenticationContext"
            + "|NoOpAccessController|EncryptionExemptionHook)\\b");
    Set<String> requiredStartupValidatorFiles = new LinkedHashSet<>(Arrays.asList(
        "AbstractServiceMain.java",
        "MasterServiceMain.java",
        "RouterMain.java",
        "RouterServiceMain.java",
        "StandaloneMain.java",
        "AuthenticationServerMain.java",
        "AbstractSecureMasterTwillRunnable.java",
        "TaskWorkerManagerTwillRunnable.java",
        "ArtifactLocalizerTwillRunnable.java",
        "SystemWorkerTwillRunnable.java"));
    Set<String> verifiedStartupValidatorFiles = new HashSet<>();

    List<Path> mainJavaFiles = listMainJavaFiles(repoRoot);
    List<String> violations = new ArrayList<>();
    for (Path file : mainJavaFiles) {
      String content = new String(Files.readAllBytes(file), StandardCharsets.UTF_8);
      String rel = toNormalizedRelPath(repoRoot, file);
      String fileName = file.getFileName().toString();

      if (rawNettyBuilder.matcher(content).find()
          && !rel.endsWith("CommonNettyHttpServiceBuilder.java")
          && !rel.endsWith("HttpHandlerFactory.java")) {
        violations.add("Raw NettyHttpService.builder in " + rel);
      }
      if (forbiddenLegacy.matcher(content).find()) {
        violations.add("Legacy auth symbol found in " + rel);
      }
      if (content.contains("\"system.worker.messaging.topics\"")
          && !rel.endsWith("StoreHandler.java")) {
        violations.add("Removed system.worker.messaging.topics key referenced in " + rel);
      }
      if (forbiddenInstanceof.matcher(content).find()) {
        violations.add("Concrete security instanceof found in " + rel);
      }
      if (content.contains("enableRuntimeTokenIdentityDerivation")
          && !rel.endsWith("EndpointAuthRule.java")
          && !rel.endsWith("RuntimeServerEndpointAuthPolicyFragment.java")) {
        violations.add("Runtime token identity derivation escaped RuntimeServer in " + rel);
      }
      if (requiredStartupValidatorFiles.contains(fileName)) {
        verifiedStartupValidatorFiles.add(fileName);
        if (!content.contains("SecurityStartupValidator")) {
          violations.add("Missing SecurityStartupValidator wiring in " + rel);
        }
      }
    }

    for (Path scalaFile : listMainScalaFiles(repoRoot)) {
      String content = new String(Files.readAllBytes(scalaFile), StandardCharsets.UTF_8);
      String rel = toNormalizedRelPath(repoRoot, scalaFile);
      if (rawNettyBuilder.matcher(content).find()) {
        violations.add("Raw NettyHttpService.builder in " + rel);
      }
      if (forbiddenLegacy.matcher(content).find()) {
        violations.add("Legacy auth symbol found in " + rel);
      }
    }

    for (String required : requiredStartupValidatorFiles) {
      if (!verifiedStartupValidatorFiles.contains(required)) {
        violations.add("Required startup-validated entrypoint file not found: " + required);
      }
    }

    Assert.assertTrue("Static security audit violations:\n" + String.join("\n", violations),
        violations.isEmpty());
  }

  /**
   * Asserts that {@code handlerKey} refers to a real JAX-RS annotated method whose class-level
   * {@code @Path} prefix (when non-template) matches {@code path} before resolving its
   * {@link EndpointAuthRule} from {@code policy}.
   */
  private EndpointAuthRule resolveVerifiedKey(ServiceEndpointAuthPolicy policy,
      HandlerKey handlerKey, String path) throws ClassNotFoundException {
    Class<?> handlerClass = Class.forName(handlerKey.getHandlerClassName());
    Assert.assertTrue("HandlerKey does not match any real JAX-RS method: " + handlerKey,
        hasMatchingJaxRsMethod(handlerClass, handlerKey.getMethodName(),
            handlerKey.getHttpMethod()));
    javax.ws.rs.Path classPath = handlerClass.getAnnotation(javax.ws.rs.Path.class);
    if (classPath != null && !classPath.value().isEmpty() && !classPath.value().contains("{")) {
      String prefix = classPath.value().startsWith("/")
          ? classPath.value() : "/" + classPath.value();
      if (prefix.endsWith("/") && prefix.length() > 1) {
        prefix = prefix.substring(0, prefix.length() - 1);
      }
      Assert.assertTrue("Test path '" + path + "' does not match @Path prefix '" + prefix
              + "' on " + handlerClass.getSimpleName(),
          path.equals(prefix) || path.startsWith(prefix + "/"));
    }
    return policy.resolve(handlerKey, path);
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
        return JsonParser.parseReader(reader).getAsJsonArray();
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
        .replace("{instance}", "inst-1")
        .replace("{partition}", "0");
  }

  /**
   * Verifies that {@link DefaultAccessEnforcer} allows the entity and permission checked by the
   * destination handler for each allowlisted runtime callback rule (and rejects negative bounds).
   */
  private void verifyRuntimeAllowlistAccessEnforcerContract(String service, String method,
      String pathTemplate, ProgramRunId boundRun, AccessEnforcer enforcer, Principal plainRt,
      Principal oauthRt) throws Exception {
    NamespaceId boundNs = boundRun.getNamespaceId();
    NamespaceId otherNs = new NamespaceId("otherNs");
    switch (service) {
      case Constants.Service.SECURE_STORE_SERVICE:
        enforcer.enforce(boundNs.secureKey("my-secret"), plainRt, StandardPermission.GET);
        assertUnauthorized(() -> enforcer.enforce(otherNs.secureKey("my-secret"),
            plainRt, StandardPermission.GET));
        break;
      case Constants.Service.APP_FABRIC_HTTP:
        if (pathTemplate.contains("/artifacts/")) {
          enforcer.enforce(boundNs.artifact("art1", "1.0.0"), plainRt, StandardPermission.GET);
          if (pathTemplate.contains("/download")) {
            enforcer.enforce(NamespaceId.SYSTEM.artifact("sys-art", "1.0.0"),
                plainRt, StandardPermission.GET);
          }
          assertUnauthorized(() -> enforcer.enforce(otherNs.artifact("art1", "1.0.0"),
              plainRt, StandardPermission.GET));
        } else if (pathTemplate.contains("/states/")) {
          StandardPermission perm = "GET".equals(method)
              ? StandardPermission.GET : StandardPermission.UPDATE;
          enforcer.enforce(boundRun.getParent().getParent(), plainRt, perm);
          assertUnauthorized(() -> enforcer.enforce(
              otherNs.app(boundRun.getApplication()), plainRt, perm));
          assertUnauthorized(() -> enforcer.enforce(
              boundNs.app("otherApp"), plainRt, StandardPermission.UPDATE));
        } else if ("/v3/namespaces/{namespace}".equals(pathTemplate)) {
          enforcer.enforce(boundNs, plainRt, StandardPermission.GET);
          assertUnauthorized(() -> enforcer.enforce(otherNs, plainRt, StandardPermission.GET));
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
          assertUnauthorized(() -> enforcer.enforce(boundNs.dataset("persistentDs"),
              plainRt, StandardPermission.DELETE));
        } else {
          Assert.fail("Unhandled dataset.service method in contract test: " + method);
        }
        break;
      case "svc.system.pipeline.studio":
        if (pathTemplate.contains("/connections/")) {
          enforcer.enforce(new ConnectionEntityId(boundNs.getNamespace(), "conn-1"),
              plainRt, StandardPermission.GET);
          assertUnauthorized(() -> enforcer.enforceOnParent(EntityType.SYSTEM_APP_ENTITY, boundNs,
              plainRt, StandardPermission.LIST));
        } else if (pathTemplate.contains("/oauth/provider/")) {
          enforcer.enforce(NamespaceId.SYSTEM.secureKey("oauthrefreshtoken-github-cred-1"),
              oauthRt, StandardPermission.GET);
          assertUnauthorized(() -> enforcer.enforce(
              NamespaceId.SYSTEM.secureKey("oauthrefreshtoken-github-cred-1"),
              plainRt, StandardPermission.GET));
        } else {
          Assert.fail("Unhandled studio allowlist pathTemplate in contract test: " + pathTemplate);
        }
        break;
      case "svc.system.dataprep.service":
        // Dataprep config serves non-entity runtime configuration; prove RUNTIME stays denied on
        // arbitrary system entities and foreign namespaces in DefaultAccessEnforcer.
        assertUnauthorized(() -> enforcer.enforce(NamespaceId.SYSTEM.secureKey("any-secret"),
            plainRt, StandardPermission.GET));
        assertUnauthorized(() -> enforcer.enforce(otherNs, plainRt, StandardPermission.GET));
        break;
      case "svc.system.delta.assessor":
        // Delta assessor callbacks are app-scoped; prove DefaultAccessEnforcer scopes RUNTIME to
        // its bound application and denies sibling apps and foreign namespaces.
        StandardPermission deltaPerm = "GET".equals(method)
            ? StandardPermission.GET : StandardPermission.UPDATE;
        enforcer.enforce(boundRun.getParent().getParent(), plainRt, deltaPerm);
        assertUnauthorized(() -> enforcer.enforce(boundNs.app("otherDeltaApp"),
            plainRt, StandardPermission.UPDATE));
        assertUnauthorized(() -> enforcer.enforce(otherNs.app(boundRun.getApplication()),
            plainRt, deltaPerm));
        break;
      case Constants.Service.LOGSAVER:
        // LogBufferHandler enforces trust tier, partition bounds, and MDC logging-context ownership
        // directly; prove RUNTIME remains denied on foreign namespaces and system secrets.
        assertUnauthorized(() -> enforcer.enforce(NamespaceId.SYSTEM.secureKey("any-secret"),
            plainRt, StandardPermission.GET));
        assertUnauthorized(() -> enforcer.enforce(otherNs, plainRt, StandardPermission.GET));
        break;
      default:
        Assert.fail("Unhandled service in runtime-callback-allowlist.json contract test: "
            + service);
    }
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

  /**
   * Lists all {@code src/main/java/*.java} files across the repository and verifies a minimum file
   * count so path resolution regressions cannot silently turn audits into empty passes.
   */
  private List<Path> listMainJavaFiles(Path repoRoot) throws IOException {
    List<Path> files;
    try (Stream<Path> walk = Files.walk(repoRoot)) {
      files = walk
          .filter(p -> {
            String normalized = toNormalizedRelPath(repoRoot, p);
            return normalized.endsWith(".java")
                && normalized.contains("/src/main/java/")
                && !normalized.contains("/target/");
          })
          .sorted()
          .collect(Collectors.toList());
    }
    Assert.assertTrue("Expected at least " + MIN_EXPECTED_MAIN_JAVA_FILES
            + " main Java files under " + repoRoot + ", found " + files.size(),
        files.size() >= MIN_EXPECTED_MAIN_JAVA_FILES);
    return files;
  }

  /**
   * Lists all {@code src/main/scala/*.scala} files across the repository so static security
   * invariants also cover Scala sources.
   */
  private List<Path> listMainScalaFiles(Path repoRoot) throws IOException {
    try (Stream<Path> walk = Files.walk(repoRoot)) {
      return walk
          .filter(p -> {
            String normalized = toNormalizedRelPath(repoRoot, p);
            return normalized.endsWith(".scala")
                && normalized.contains("/src/main/scala/")
                && !normalized.contains("/target/");
          })
          .sorted()
          .collect(Collectors.toList());
    }
  }

  private static String toNormalizedRelPath(Path repoRoot, Path file) {
    return repoRoot.relativize(file).toString().replace(File.separatorChar, '/');
  }

  /**
   * Discovers all {@link HttpHandler} implementations and {@code @EndpointAuth}-annotated classes
   * across {@code mainJavaFiles}, ensuring inherited or inline {@code @EndpointAuth} annotations
   * on any handler class are captured.
   */
  private Set<Class<?>> discoverHttpHandlerClasses(Path repoRoot, List<Path> mainJavaFiles)
      throws IOException, ClassNotFoundException {
    Pattern annotationUsage = Pattern.compile("@EndpointAuth\\b");
    Pattern handlerHint = Pattern.compile(
        "\\b(?:extends\\s+\\w*(?:HttpHandler|RemoteSystemOpsHandler|PingHandler)"
            + "|implements\\s+[^{]*\\bHttpHandler\\b)");
    Pattern packageDecl = Pattern.compile("(?m)^package\\s+([\\w.]+);");
    Set<Class<?>> result = new LinkedHashSet<>();

    for (Path file : mainJavaFiles) {
      String fileName = file.getFileName().toString();
      if ("EndpointAuth.java".equals(fileName)
          || "EndpointAuthAnnotationScanner.java".equals(fileName)) {
        continue;
      }
      String content = new String(Files.readAllBytes(file), StandardCharsets.UTF_8);
      boolean hasEndpointAuth = annotationUsage.matcher(content).find();
      boolean isCandidateHandler = handlerHint.matcher(content).find()
          || (content.contains("@Path(") && content.contains("HttpResponder"));
      if (!hasEndpointAuth && !isCandidateHandler) {
        continue;
      }

      String rel = repoRoot.relativize(file).toString();
      int slash = rel.indexOf('/');
      String moduleName = slash > 0 ? rel.substring(0, slash) : "";
      if (!hasEndpointAuth && NON_MASTER_CLASSPATH_MODULES.contains(moduleName)) {
        continue;
      }

      Matcher pkgMatcher = packageDecl.matcher(content);
      Assert.assertTrue("Missing package declaration in " + file, pkgMatcher.find());
      String className = fileName.replace(".java", "");
      String fqcn = pkgMatcher.group(1) + "." + className;
      Class<?> topLevel = Class.forName(fqcn);
      collectHandlerOrAnnotatedClasses(topLevel, hasEndpointAuth, result);
    }
    return result;
  }

  /**
   * Collects {@code clazz} and all of its non-interface declared nested classes that either
   * implement {@link HttpHandler} or come from an {@code @EndpointAuth}-annotated source file.
   */
  private void collectHandlerOrAnnotatedClasses(Class<?> clazz, boolean forceInclude,
      Set<Class<?>> target) {
    if (!clazz.isInterface() && !clazz.isAnnotation()
        && (forceInclude || HttpHandler.class.isAssignableFrom(clazz))) {
      target.add(clazz);
    }
    for (Class<?> nested : clazz.getDeclaredClasses()) {
      collectHandlerOrAnnotatedClasses(nested, forceInclude, target);
    }
  }

  /**
   * Formats a {@link HandlerKey} and {@link EndpointAuthRule} into a deterministic, reviewable
   * single-line manifest entry covering every rule flag.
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
    if (rule.isAllowSystemNamespace()) {
      clauses.add("allowSystemNamespace=true");
    }
    if (rule.isRuntimeTokenIdentityDerivation()) {
      clauses.add("deriveRuntimeIdentity=true");
    }
    if (rule.isRequireBoundApplication()) {
      clauses.add("requireBoundApplication=true");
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

  private CConfiguration createSecuredConf() throws IOException {
    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, tmpFolder.newFolder().getAbsolutePath());
    cConf.set(Constants.Router.ADDRESS, "127.0.0.1");
    cConf.setInt(Constants.Router.ROUTER_PORT, 0);
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);
    cConf.set(Constants.Security.Authentication.MODE, AuthenticationMode.PROXY.name());
    cConf.set(Constants.Security.Authentication.PROXY_USER_ID_HEADER, "X-Forwarded-User");
    cConf.setBoolean(Constants.Security.Authentication.PROPAGATE_USER_CREDENTIAL, true);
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
