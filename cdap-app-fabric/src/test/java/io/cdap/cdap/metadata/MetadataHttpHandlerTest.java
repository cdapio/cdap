/*
 * Copyright © 2018 Cask Data, Inc.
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
package io.cdap.cdap.metadata;

import static org.mockito.Matchers.any;
import static org.mockito.Matchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.cdap.cdap.api.metadata.MetadataEntity;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.security.auth.CallerIdentityAccessor;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.EndpointAuth;
import io.cdap.cdap.common.security.auth.InternalCallAuthorizer;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.proto.id.DatasetId;
import io.cdap.cdap.proto.id.InstanceId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.cdap.spi.metadata.Metadata;
import io.cdap.cdap.spi.metadata.MetadataRecord;
import io.cdap.cdap.spi.metadata.MetadataStorage;
import io.cdap.cdap.spi.metadata.SearchRequest;
import io.cdap.cdap.spi.metadata.SearchResponse;
import io.cdap.http.HttpResponder;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.DefaultHttpRequest;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpVersion;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Assert;
import org.junit.Test;

/**
 * Unit and security tests for {@link MetadataHttpHandler} and {@link DefaultMetadataAdmin}.
 */
public class MetadataHttpHandlerTest {

  @Test
  public void testMakeBackwardCompatible() {
    MetadataEntity.Builder entity = MetadataEntity.builder().append(MetadataEntity.NAMESPACE, "ns")
      .append(MetadataEntity.APPLICATION, "app")
      .append(MetadataEntity.VERSION, "ver");

    MetadataEntity.Builder actual = MetadataHttpHandler.makeBackwardCompatible(entity);
    MetadataEntity expected = MetadataEntity.builder().append(MetadataEntity.NAMESPACE, "ns")
      .appendAsType(MetadataEntity.APPLICATION, "app")
      .append(MetadataEntity.VERSION, "ver").build();
    Assert.assertEquals(expected, actual.build());

    entity = MetadataEntity.builder().append(MetadataEntity.NAMESPACE, "ns")
      .append(MetadataEntity.ARTIFACT, "art")
      .append(MetadataEntity.VERSION, "ver");

    actual = MetadataHttpHandler.makeBackwardCompatible(entity);
    expected = MetadataEntity.builder().append(MetadataEntity.NAMESPACE, "ns")
      .appendAsType(MetadataEntity.ARTIFACT, "art")
      .append(MetadataEntity.VERSION, "ver").build();
    Assert.assertEquals(expected, actual.build());

    // apps can have no version information
    entity = MetadataEntity.builder().append(MetadataEntity.NAMESPACE, "ns")
      .append(MetadataEntity.APPLICATION, "app");
    actual = MetadataHttpHandler.makeBackwardCompatible(entity);
    expected = MetadataEntity.builder().append(MetadataEntity.NAMESPACE, "ns")
      .appendAsType(MetadataEntity.APPLICATION, "app").build();
    Assert.assertEquals(expected, actual.build());
  }

  @Test
  public void testCustomChildAndSingularNamespaceMetadataEnforcesRbacAndRuntimeContainment()
      throws Exception {
    MetadataAdmin metadataAdmin = mock(MetadataAdmin.class);
    when(metadataAdmin.getMetadata(any())).thenReturn(Metadata.EMPTY);
    AccessEnforcer accessEnforcer = mock(AccessEnforcer.class);
    Principal alice = new Principal("alice", Principal.PrincipalType.USER);
    AtomicReference<VerifiedCaller> activeCaller = new AtomicReference<>();
    AuthenticationContext authCtx = () -> alice;
    InternalCallAuthorizer authorizer = tiers -> activeCaller.get();
    CallerIdentityAccessor accessor = new CallerIdentityAccessor() {
      @Override
      public Optional<VerifiedCaller> getVerifiedCaller() {
        return Optional.ofNullable(activeCaller.get());
      }

      @Override
      public boolean isRequestThread() {
        return true;
      }
    };

    MetadataHttpHandler handler = new MetadataHttpHandler(
        metadataAdmin, accessEnforcer, authCtx, authorizer, accessor);

    // 1. Custom child entity under a dataset enforces on the parent DatasetId (never skipped)
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.EXTERNAL_USER, "alice").build());
    DatasetId secretDs = new DatasetId("secretNs", "ds1");
    doThrow(new UnauthorizedException("denied"))
        .when(accessEnforcer).enforce(eq(secretDs), eq(alice), eq(StandardPermission.GET));
    doThrow(new UnauthorizedException("denied"))
        .when(accessEnforcer).enforce(eq(secretDs), eq(alice), eq(StandardPermission.UPDATE));

    assertUnauthorized(() -> handler.getMetadata(
        new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET,
            "/v3/namespaces/secretNs/datasets/ds1/field/col1/metadata"),
        mock(HttpResponder.class), null, null, "v5"));
    assertUnauthorized(() -> handler.addProperties(
        new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST,
            "/v3/namespaces/secretNs/datasets/ds1/field/col1/metadata/properties",
            Unpooled.copiedBuffer("{\"k\":\"v\"}", StandardCharsets.UTF_8)),
        mock(HttpResponder.class), null, false));

    // 2. Namespace-less custom entity enforces on InstanceId.SELF
    doThrow(new UnauthorizedException("denied"))
        .when(accessEnforcer).enforce(eq(InstanceId.SELF), eq(alice), eq(StandardPermission.GET));
    assertUnauthorized(() -> handler.getMetadata(
        new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET,
            "/v3/customType/customId/metadata"),
        mock(HttpResponder.class), null, null, "v5"));

    // 3. RUNTIME caller targeting singular /v3/namespace/<otherNs>/... or system/namespace-less -> 403
    ProgramRunId boundRun = new NamespaceId("nsA").app("appA").spark("spA").run("run1");
    activeCaller.set(new VerifiedCaller.Builder(CallerTrustTier.RUNTIME, "runtime")
        .setBoundRunId(boundRun).build());

    assertUnauthorized(() -> handler.getMetadata(
        new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET,
            "/v3/namespace/nsB/datasets/ds2/field/col1/metadata"),
        mock(HttpResponder.class), null, null, "v5"));
    assertUnauthorized(() -> handler.getMetadata(
        new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET,
            "/v3/namespace/system/datasets/ds2/metadata"),
        mock(HttpResponder.class), null, null, "v5"));
    assertUnauthorized(() -> handler.getMetadata(
        new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET,
            "/v3/customType/customId/metadata"),
        mock(HttpResponder.class), null, null, "v5"));

    // 4. RUNTIME caller cannot use global /v3/metadata/search (must use namespace-scoped search)
    assertUnauthorized(() -> handler.searchMetadata(
        new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/v3/metadata/search"),
        mock(HttpResponder.class), Collections.singletonList("nsB"), null, "*", null, null,
        0, 10, null, false, null, false, null, "v5"));
    Method searchMethod = Arrays.stream(MetadataHttpHandler.class.getMethods())
        .filter(m -> "searchMetadata".equals(m.getName()))
        .findFirst()
        .orElseThrow(AssertionError::new);
    EndpointAuth searchAuth = searchMethod.getAnnotation(EndpointAuth.class);
    Assert.assertNotNull(searchAuth);
    Assert.assertFalse(Arrays.asList(searchAuth.tiers()).contains(CallerTrustTier.RUNTIME));
  }

  @Test
  public void testSearchTotalResultsAdjustedWhenResultsFilteredOut() throws Exception {
    MetadataStorage storage = mock(MetadataStorage.class);
    AccessEnforcer accessEnforcer = mock(AccessEnforcer.class);
    Principal alice = new Principal("alice", Principal.PrincipalType.USER);
    MetadataEntity hiddenEntity = MetadataEntity.ofDataset("nsB", "secretDs");
    SearchRequest request = SearchRequest.of("*").build();
    when(storage.search(request)).thenReturn(new SearchResponse(
        request, null, 0, 10, 5,
        Collections.singletonList(new MetadataRecord(hiddenEntity, Metadata.EMPTY))));
    when(accessEnforcer.isVisible(any(), eq(alice))).thenReturn(Collections.emptySet());

    DefaultMetadataAdmin admin = new DefaultMetadataAdmin(
        storage, CConfiguration.create(), accessEnforcer, () -> alice);
    SearchResponse response = admin.search(request);
    Assert.assertTrue(response.getResults().isEmpty());
    Assert.assertEquals("Filtered search must not leak unfiltered totalResults count",
        0, response.getTotalResults());
    verify(accessEnforcer).isVisible(any(), eq(alice));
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
