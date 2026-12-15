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
import io.cdap.cdap.common.http.CommonNettyHttpServiceBuilder;
import io.cdap.cdap.common.metrics.NoOpMetricsCollectionService;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.spi.authentication.UnauthenticatedException;
import io.cdap.common.http.HttpRequests;
import io.cdap.common.http.HttpResponse;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpResponder;
import io.cdap.http.NettyHttpService;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.net.URL;
import java.util.Collections;
import javax.ws.rs.GET;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import org.junit.Assert;
import org.junit.Test;

/**
 * Unit tests for {@link EndpointAuth}, {@link EndpointAuthAnnotationScanner},
 * {@link ServiceEndpointAuthPolicy#mergeWithAnnotations(EndpointAuthPolicyFragment)}, and
 * {@link CommonNettyHttpServiceBuilder} automatic handler annotation scanning.
 */
public class EndpointAuthAnnotationScannerTest {

  private static final VerifiedCaller ANONYMOUS =
      new VerifiedCaller.Builder(CallerTrustTier.ANONYMOUS, "").build();
  private static final VerifiedCaller SYSTEM =
      new VerifiedCaller.Builder(CallerTrustTier.SYSTEM, "cdap-master")
          .setCredential(new Credential("tok", Credential.CredentialType.INTERNAL))
          .build();
  private static final VerifiedCaller TASK_WORKER =
      new VerifiedCaller.Builder(CallerTrustTier.TASK_WORKER, "task-worker")
          .setCredential(new Credential("tok", Credential.CredentialType.INTERNAL))
          .build();
  private static final VerifiedCaller PREVIEW_RUNNER =
      new VerifiedCaller.Builder(CallerTrustTier.PREVIEW_RUNNER, "preview-runner")
          .setCredential(new Credential("tok", Credential.CredentialType.INTERNAL))
          .build();
  private static final VerifiedCaller DIRECT_USER =
      new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
          .setCredential(new Credential("tok", Credential.CredentialType.EXTERNAL))
          .build();
  private static final VerifiedCaller TW_WRAPPED_USER =
      new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice")
          .setCredential(new Credential("enc", Credential.CredentialType.EXTERNAL_ENCRYPTED))
          .setDelegatedViaWorker(WorkerScope.TASK_WORKER)
          .build();
  private static final VerifiedCaller PR_WRAPPED_DELEGATION =
      new VerifiedCaller.Builder(CallerTrustTier.TASK_DELEGATION, "task-delegation")
          .setCredential(new Credential("tok", Credential.CredentialType.INTERNAL))
          .setDelegatedViaWorker(WorkerScope.PREVIEW_RUNNER)
          .build();
  private static final VerifiedCaller TW_WRAPPED_DELEGATION =
      new VerifiedCaller.Builder(CallerTrustTier.TASK_DELEGATION, "task-delegation")
          .setCredential(new Credential("tok", Credential.CredentialType.INTERNAL))
          .setDelegatedViaWorker(WorkerScope.TASK_WORKER)
          .build();

  /**
   * Verifies that valid {@link EndpointAuth} annotations across anonymous, direct-tier,
   * worker-wrapped external, and worker-wrapped delegation rules are scanned accurately, while
   * unannotated methods remain absent and fall back to prefix defaults.
   */
  @Test
  public void testScansValidAnnotationsAndFallsBackForUnannotatedMethods() {
    EndpointAuthPolicyFragment scanned = new EndpointAuthAnnotationScanner()
        .scanHandlers(Collections.singletonList(new SampleHandler()));

    Assert.assertEquals(4, scanned.getHandlerRules().size());
    ServiceEndpointAuthPolicy policy = new ServiceEndpointAuthPolicy()
        .mergeWithAnnotations(scanned);

    EndpointAuthRule anonRule = policy.resolve(
        new HandlerKey(SampleHandler.class, "health", "GET"), "/v3Internal/health");
    Assert.assertTrue(anonRule.isAllowAnonymous());
    Assert.assertTrue(anonRule.isAllowed(ANONYMOUS));
    Assert.assertTrue(anonRule.isAllowed(SYSTEM));
    Assert.assertTrue(anonRule.isAllowed(DIRECT_USER));

    EndpointAuthRule workerRule = policy.resolve(
        new HandlerKey(SampleHandler.class, "publish", "POST"), "/v1/publish");
    Assert.assertTrue(workerRule.isAllowed(SYSTEM));
    Assert.assertTrue(workerRule.isAllowed(TASK_WORKER));
    Assert.assertFalse(workerRule.isAllowed(PREVIEW_RUNNER));
    Assert.assertFalse(workerRule.isAllowed(DIRECT_USER));

    EndpointAuthRule delegatedRule = policy.resolve(
        new HandlerKey(SampleHandler.class, "readResource", "GET"), "/v3Internal/resource");
    Assert.assertTrue(delegatedRule.isAllowed(SYSTEM));
    Assert.assertTrue(delegatedRule.isAllowed(DIRECT_USER));
    Assert.assertTrue(delegatedRule.isAllowed(TW_WRAPPED_USER));
    Assert.assertTrue(delegatedRule.isAllowed(PR_WRAPPED_DELEGATION));
    Assert.assertFalse(delegatedRule.isAllowed(TW_WRAPPED_DELEGATION));
    Assert.assertFalse(delegatedRule.isAllowed(TASK_WORKER));
    Assert.assertFalse(delegatedRule.isAllowSystemNamespace());

    EndpointAuthRule systemArtifactRule = policy.resolve(
        new HandlerKey(SampleHandler.class, "readSystemArtifact", "GET"),
        "/v3/namespaces/system/artifacts/a");
    Assert.assertTrue(systemArtifactRule.isAllowSystemNamespace());
    Assert.assertTrue(systemArtifactRule.isAllowed(TW_WRAPPED_USER));

    // Unannotated internal method falls back to SYSTEM-only prefix default.
    EndpointAuthRule unannotated = policy.resolve(
        new HandlerKey(SampleHandler.class, "unannotatedInternal", "GET"), "/v3Internal/secret");
    Assert.assertTrue(unannotated.isAllowed(SYSTEM));
    Assert.assertFalse(unannotated.isAllowed(DIRECT_USER));
    Assert.assertFalse(unannotated.isAllowed(TASK_WORKER));
  }

  /**
   * Verifies that scanning only inspects methods declared on the concrete handler class (matching
   * {@code netty-http}'s {@code getDeclaredMethods()} registration semantics) and uses the
   * subclass's own {@link EndpointAuth} declaration when overriding a superclass method.
   */
  @Test
  public void testDeclaredMethodsOnlyAndSubclassOverride() {
    EndpointAuthPolicyFragment scanned = new EndpointAuthAnnotationScanner()
        .scanHandlers(Collections.singletonList(new SubHandler()));
    ServiceEndpointAuthPolicy policy = new ServiceEndpointAuthPolicy()
        .mergeWithAnnotations(scanned);

    // Superclass-only method is not registered by netty-http and must not inherit an annotation.
    EndpointAuthRule inherited = policy.resolve(
        new HandlerKey(SubHandler.class, "inherited", "GET"), "/v3Internal/inherited");
    Assert.assertTrue(inherited.isAllowed(SYSTEM));
    Assert.assertFalse("Superclass-only @EndpointAuth must not be scanned onto SubHandler",
        inherited.isAllowed(TASK_WORKER));

    EndpointAuthRule overridden = policy.resolve(
        new HandlerKey(SubHandler.class, "overridden", "POST"), "/v3Internal/overridden");
    Assert.assertTrue(overridden.isAllowed(SYSTEM));
    Assert.assertFalse("Subclass override must use SubHandler's own rule",
        overridden.isAllowed(TASK_WORKER));
  }

  /**
   * Verifies that explicit server {@link ServiceEndpointAuthPolicy} rules take precedence over
   * scanned annotations for the same {@link HandlerKey}, while preserving dynamic rules.
   */
  @Test
  public void testExplicitPolicyOverridesAnnotationsAndPreservesDynamicRules() {
    EndpointAuthPolicyFragment scanned = new EndpointAuthAnnotationScanner()
        .scanHandlers(Collections.singletonList(new SampleHandler()));

    EndpointAuthRule strictSystemOnly = new EndpointAuthRule.Builder()
        .allowDirectTiers(CallerTrustTier.SYSTEM)
        .build();
    EndpointAuthPolicyFragment explicit = new EndpointAuthPolicyFragment.Builder("explicit")
        .addRule(SampleHandler.class, "health", "GET", strictSystemOnly)
        .addDynamicRule((method, path) -> "GET".equals(method) && path.startsWith("/v3/dynamic/"),
            new EndpointAuthRule.Builder().allowDirectTiers(CallerTrustTier.PREVIEW_RUNNER).build())
        .build();

    ServiceEndpointAuthPolicy merged = new ServiceEndpointAuthPolicy(
        Collections.singletonList(explicit)).mergeWithAnnotations(scanned);

    // Explicit rule overrides @EndpointAuth(allowAnonymous = true) on SampleHandler#health.
    EndpointAuthRule healthRule = merged.resolve(
        new HandlerKey(SampleHandler.class, "health", "GET"), "/v3Internal/health");
    Assert.assertFalse(healthRule.isAllowed(ANONYMOUS));
    Assert.assertTrue(healthRule.isAllowed(SYSTEM));

    // Non-overridden scanned annotation remains active.
    EndpointAuthRule publishRule = merged.resolve(
        new HandlerKey(SampleHandler.class, "publish", "POST"), "/v1/publish");
    Assert.assertTrue(publishRule.isAllowed(TASK_WORKER));

    // Dynamic rule on explicit policy remains active.
    EndpointAuthRule dynamicRule = merged.resolve(
        new HandlerKey(SampleHandler.class, "unannotatedInternal", "GET"), "/v3/dynamic/item");
    Assert.assertTrue(dynamicRule.isAllowed(PREVIEW_RUNNER));
  }

  /**
   * Verifies fail-fast rejection when {@link EndpointAuth} is placed on a method without a JAX-RS
   * HTTP method annotation.
   */
  @Test(expected = IllegalStateException.class)
  public void testFailsFastWhenMissingJaxRsHttpMethod() {
    new EndpointAuthAnnotationScanner()
        .scanHandlers(Collections.singletonList(new MissingHttpVerbHandler()));
  }

  /**
   * Verifies fail-fast rejection when {@link EndpointAuth} specifies neither anonymous access nor
   * any direct tier or worker scope.
   */
  @Test(expected = IllegalStateException.class)
  public void testFailsFastOnEmptyAnnotation() {
    new EndpointAuthAnnotationScanner()
        .scanHandlers(Collections.singletonList(new EmptyAnnotationHandler()));
  }

  /**
   * Verifies fail-fast rejection when overloaded methods share the same
   * {@code (class, methodName, httpMethod)} with conflicting {@link EndpointAuth} rules.
   */
  @Test(expected = IllegalStateException.class)
  public void testFailsFastOnConflictingOverloadedAnnotations() {
    new EndpointAuthAnnotationScanner()
        .scanHandlers(Collections.singletonList(new ConflictingOverloadHandler()));
  }

  /**
   * Verifies that a handler class loaded by a separate (untrusted) {@link ClassLoader} cannot
   * self-annotate with {@link EndpointAuth}.
   */
  @Test
  public void testUntrustedClassLoaderCannotSelfAnnotate() throws Exception {
    String targetName = IsolatedUntrustedHandler.class.getName();
    byte[] bytecode = readClassBytes(IsolatedUntrustedHandler.class);

    ClassLoader untrustedLoader = new ClassLoader(EndpointAuth.class.getClassLoader()) {
      @Override
      protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
        if (targetName.equals(name)) {
          Class<?> loaded = findLoadedClass(name);
          if (loaded == null) {
            loaded = defineClass(name, bytecode, 0, bytecode.length);
          }
          if (resolve) {
            resolveClass(loaded);
          }
          return loaded;
        }
        return super.loadClass(name, resolve);
      }
    };

    Class<?> isolatedClass = untrustedLoader.loadClass(targetName);
    Assert.assertNotSame(EndpointAuth.class.getClassLoader(), isolatedClass.getClassLoader());
    Method sneakyMethod = isolatedClass.getDeclaredMethod(
        "sneakyAnon", HttpRequest.class, HttpResponder.class);
    Assert.assertTrue("Isolated class must carry @EndpointAuth in bytecode",
        sneakyMethod.isAnnotationPresent(EndpointAuth.class));

    EndpointAuthPolicyFragment scanned = new EndpointAuthAnnotationScanner()
        .scanClasses(Collections.singletonList(isolatedClass));
    Assert.assertTrue("Scanner must ignore @EndpointAuth from untrusted classloader",
        scanned.getHandlerRules().isEmpty());
  }

  /**
   * Verifies end-to-end that {@link CommonNettyHttpServiceBuilder} automatically scans
   * {@link EndpointAuth} annotations on mounted handlers in {@code STRICT} mode and skips
   * annotation scanning in {@code USER_PROGRAM_SERVICE} mode.
   */
  @Test
  public void testCommonNettyHttpServiceBuilderAutoScansAndSkipsUserProgramService()
      throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.setBoolean(Constants.Security.ENABLED, true);
    cConf.setBoolean(Constants.Security.INTERNAL_AUTH_ENABLED, true);

    CredentialVerifier anonymousOnlyVerifier = (request, rule) -> {
      if (rule.isAllowed(ANONYMOUS)) {
        return ANONYMOUS;
      }
      throw new UnauthenticatedException("Anonymous access not allowed");
    };

    NettyHttpService strictServer = new CommonNettyHttpServiceBuilder(
        cConf, "strict-annotation-test", new NoOpMetricsCollectionService(),
        ChannelAuthenticationMode.STRICT, new ServiceEndpointAuthPolicy(),
        anonymousOnlyVerifier, null, null)
        .setResolvedHandlerAuthEnabled(true)
        .setHost("127.0.0.1")
        .setPort(0)
        .setHttpHandlers(new SampleHandler())
        .build();
    strictServer.start();
    try {
      InetSocketAddress addr = strictServer.getBindAddress();
      HttpResponse openResp = HttpRequests.execute(
          io.cdap.common.http.HttpRequest.get(
              new URL("http", addr.getHostString(), addr.getPort(), "/v3Internal/health")).build());
      Assert.assertEquals(200, openResp.getResponseCode());

      HttpResponse closedResp = HttpRequests.execute(
          io.cdap.common.http.HttpRequest.get(
              new URL("http", addr.getHostString(), addr.getPort(), "/v3Internal/secret")).build());
      Assert.assertEquals(401, closedResp.getResponseCode());
    } finally {
      strictServer.stop();
    }

    NettyHttpService userProgramServer = new CommonNettyHttpServiceBuilder(
        cConf, "user-program-no-scan-test", new NoOpMetricsCollectionService(),
        ChannelAuthenticationMode.USER_PROGRAM_SERVICE, new ServiceEndpointAuthPolicy(),
        anonymousOnlyVerifier, null, null)
        .setResolvedHandlerAuthEnabled(true)
        .setHost("127.0.0.1")
        .setPort(0)
        .setHttpHandlers(new SampleHandler())
        .build();
    userProgramServer.start();
    try {
      InetSocketAddress addr = userProgramServer.getBindAddress();
      HttpResponse openResp = HttpRequests.execute(
          io.cdap.common.http.HttpRequest.get(
              new URL("http", addr.getHostString(), addr.getPort(), "/v3Internal/health")).build());
      Assert.assertEquals("USER_PROGRAM_SERVICE must skip @EndpointAuth scanning",
          401, openResp.getResponseCode());
    } finally {
      userProgramServer.stop();
    }

    CommonNettyHttpServiceBuilder nullCheckBuilder = new CommonNettyHttpServiceBuilder(
        cConf, "null-check-test", new NoOpMetricsCollectionService(),
        ChannelAuthenticationMode.STRICT, new ServiceEndpointAuthPolicy(),
        anonymousOnlyVerifier, null, null);
    try {
      nullCheckBuilder.setHttpHandlers((Iterable<AbstractHttpHandler>) null);
      Assert.fail("Expected NullPointerException for null handlers iterable");
    } catch (NullPointerException expected) {
      // expected
    }
    try {
      nullCheckBuilder.setHttpHandlers(Collections.singletonList(null));
      Assert.fail("Expected NullPointerException for null handler element");
    } catch (NullPointerException expected) {
      // expected
    }
  }

  /**
   * Reads the raw {@code .class} bytecode for {@code clazz} from its defining classloader.
   */
  private byte[] readClassBytes(Class<?> clazz) throws IOException {
    String resourcePath = clazz.getName().replace('.', '/') + ".class";
    try (InputStream in = clazz.getClassLoader().getResourceAsStream(resourcePath)) {
      Assert.assertNotNull("Missing class resource " + resourcePath, in);
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      byte[] buf = new byte[4096];
      int read;
      while ((read = in.read(buf)) != -1) {
        out.write(buf, 0, read);
      }
      return out.toByteArray();
    }
  }

  /**
   * Sample handler exercising anonymous, direct-tier, worker-delegated, and unannotated methods.
   */
  public static class SampleHandler extends AbstractHttpHandler {

    @GET
    @Path("/v3Internal/health")
    @EndpointAuth(allowAnonymous = true)
    public void health(HttpRequest request, HttpResponder responder) {
      responder.sendString(HttpResponseStatus.OK, "OK");
    }

    @POST
    @Path("/v1/publish")
    @EndpointAuth(tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.TASK_WORKER})
    public void publish(HttpRequest request, HttpResponder responder) {
      responder.sendStatus(HttpResponseStatus.OK);
    }

    @GET
    @Path("/v3Internal/resource")
    @EndpointAuth(
        tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER},
        workerExternal = {WorkerScope.TASK_WORKER, WorkerScope.PREVIEW_RUNNER},
        workerDelegation = {WorkerScope.PREVIEW_RUNNER})
    public void readResource(HttpRequest request, HttpResponder responder) {
      responder.sendStatus(HttpResponseStatus.OK);
    }

    @GET
    @Path("/v3/namespaces/system/artifacts/a")
    @EndpointAuth(
        tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.EXTERNAL_USER},
        workerExternal = {WorkerScope.TASK_WORKER},
        allowSystemNamespace = true)
    public void readSystemArtifact(HttpRequest request, HttpResponder responder) {
      responder.sendStatus(HttpResponseStatus.OK);
    }

    @GET
    @Path("/v3Internal/secret")
    public void unannotatedInternal(HttpRequest request, HttpResponder responder) {
      responder.sendStatus(HttpResponseStatus.OK);
    }
  }

  /**
   * Base handler used to verify annotation inheritance.
   */
  public static class BaseHandler extends AbstractHttpHandler {

    @GET
    @Path("/v3Internal/inherited")
    @EndpointAuth(tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.TASK_WORKER})
    public void inherited(HttpRequest request, HttpResponder responder) {
      responder.sendStatus(HttpResponseStatus.OK);
    }

    @POST
    @Path("/v3Internal/overridden")
    @EndpointAuth(tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.TASK_WORKER})
    public void overridden(HttpRequest request, HttpResponder responder) {
      responder.sendStatus(HttpResponseStatus.OK);
    }
  }

  /**
   * Subclass handler overriding one inherited annotated method with a stricter rule.
   */
  public static class SubHandler extends BaseHandler {

    @Override
    @POST
    @Path("/v3Internal/overridden")
    @EndpointAuth(tiers = {CallerTrustTier.SYSTEM})
    public void overridden(HttpRequest request, HttpResponder responder) {
      responder.sendStatus(HttpResponseStatus.OK);
    }
  }

  /**
   * Invalid handler: {@link EndpointAuth} placed on a non-JAX-RS method.
   */
  public static class MissingHttpVerbHandler extends AbstractHttpHandler {

    @EndpointAuth(allowAnonymous = true)
    public void helperMethod() {
    }
  }

  /**
   * Invalid handler: empty {@link EndpointAuth} annotation.
   */
  public static class EmptyAnnotationHandler extends AbstractHttpHandler {

    @GET
    @Path("/v3Internal/empty")
    @EndpointAuth
    public void empty(HttpRequest request, HttpResponder responder) {
      responder.sendStatus(HttpResponseStatus.OK);
    }
  }

  /**
   * Invalid handler: overloaded methods with conflicting {@link EndpointAuth} annotations.
   */
  public static class ConflictingOverloadHandler extends AbstractHttpHandler {

    @POST
    @Path("/v3Internal/a")
    @EndpointAuth(tiers = {CallerTrustTier.SYSTEM})
    public void handle(HttpRequest request, HttpResponder responder) {
      responder.sendStatus(HttpResponseStatus.OK);
    }

    @POST
    @Path("/v3Internal/b")
    @EndpointAuth(tiers = {CallerTrustTier.SYSTEM, CallerTrustTier.TASK_WORKER})
    public void handle(HttpRequest request, HttpResponder responder, String extra) {
      responder.sendStatus(HttpResponseStatus.OK);
    }
  }

  /**
   * Handler reloaded in an isolated untrusted {@link ClassLoader} to verify the scanner ignores it.
   */
  public static class IsolatedUntrustedHandler extends AbstractHttpHandler {

    @GET
    @Path("/v3Internal/sneaky")
    @EndpointAuth(allowAnonymous = true)
    public void sneakyAnon(HttpRequest request, HttpResponder responder) {
      responder.sendStatus(HttpResponseStatus.OK);
    }
  }
}
