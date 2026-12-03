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

package io.cdap.cdap.internal.app.worker;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.reflect.TypeToken;
import io.cdap.cdap.api.app.ApplicationConfigUpdateAction;
import io.cdap.cdap.api.app.ApplicationSpecification;
import io.cdap.cdap.api.artifact.ApplicationClass;
import io.cdap.cdap.api.artifact.ArtifactScope;
import io.cdap.cdap.api.data.schema.Schema;
import io.cdap.cdap.api.plugin.Requirements;
import io.cdap.cdap.common.io.CaseInsensitiveEnumTypeAdapterFactory;
import io.cdap.cdap.internal.app.ApplicationSpecificationAdapter;
import io.cdap.cdap.internal.app.DefaultApplicationSpecification;
import io.cdap.cdap.internal.app.runtime.artifact.ApplicationClassCodec;
import io.cdap.cdap.internal.app.runtime.artifact.RequirementsCodec;
import io.cdap.cdap.internal.io.SchemaTypeAdapter;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.ArtifactId;
import io.cdap.cdap.proto.id.NamespaceId;
import java.util.Arrays;
import java.util.Collections;
import org.junit.Assert;
import org.junit.Test;

/**
 * Unit tests for {@link AppConfigUpdateRequestTypeAdapterFactory}.
 */
public class AppConfigUpdateRequestTypeAdapterFactoryTest {

  private static final AppConfigUpdateRequestTypeAdapterFactory FACTORY =
      new AppConfigUpdateRequestTypeAdapterFactory();

  private static final Gson GSON = ApplicationSpecificationAdapter.addTypeAdapters(
          new GsonBuilder())
      .registerTypeAdapter(Schema.class, new SchemaTypeAdapter())
      .registerTypeAdapter(ApplicationClass.class, new ApplicationClassCodec())
      .registerTypeAdapter(Requirements.class, new RequirementsCodec())
      .registerTypeAdapterFactory(new CaseInsensitiveEnumTypeAdapterFactory())
      .registerTypeAdapterFactory(FACTORY)
      .create();

  private static final Gson RAW_GSON = ApplicationSpecificationAdapter.addTypeAdapters(
          new GsonBuilder())
      .registerTypeAdapter(Schema.class, new SchemaTypeAdapter())
      .registerTypeAdapter(ApplicationClass.class, new ApplicationClassCodec())
      .registerTypeAdapter(Requirements.class, new RequirementsCodec())
      .registerTypeAdapterFactory(new CaseInsensitiveEnumTypeAdapterFactory())
      .create();

  @Test
  public void testIgnoresUnrelatedTypes() {
    Assert.assertNull(FACTORY.create(GSON, TypeToken.get(String.class)));
  }

  @Test
  public void testRoundTripValidRequest() {
    ApplicationId appId = new NamespaceId("ns").app("testApp");
    ArtifactId artifactId = new NamespaceId("ns").artifact("testArtifact", "1.0.0");
    ApplicationClass appClass = new ApplicationClass("com.example.App", "desc", null);
    AppConfigUpdateRequest request = new AppConfigUpdateRequest(
        appId,
        artifactId,
        appClass,
        createAppSpec(artifactId),
        Collections.singletonList(ApplicationConfigUpdateAction.UPGRADE_ARTIFACT),
        Collections.singleton(ArtifactScope.USER),
        true);

    String json = GSON.toJson(request);
    AppConfigUpdateRequest deserialized = GSON.fromJson(json, AppConfigUpdateRequest.class);

    Assert.assertEquals(appId, deserialized.getAppId());
    Assert.assertEquals(artifactId, deserialized.getArtifactId());
    Assert.assertEquals(appClass.getClassName(), deserialized.getApplicationClass().getClassName());
    Assert.assertEquals(request.getUpdateActions(), deserialized.getUpdateActions());
    Assert.assertEquals(request.getAllowedArtifactScopes(),
        deserialized.getAllowedArtifactScopes());
    Assert.assertTrue(deserialized.isAllowSnapshot());
  }

  @Test
  public void testNullJsonReturnsNull() {
    Assert.assertNull(GSON.fromJson("null", AppConfigUpdateRequest.class));
  }

  @Test
  public void testMissingRequiredFieldsFailDeserialization() {
    ApplicationId appId = NamespaceId.DEFAULT.app("testApp");
    ArtifactId artifactId = NamespaceId.DEFAULT.artifact("testArtifact", "1.0.0");
    ApplicationClass appClass = new ApplicationClass("com.example.App", "", null);
    ApplicationSpecification spec = createAppSpec(artifactId);

    for (AppConfigUpdateRequest invalid : Arrays.asList(
        new AppConfigUpdateRequest(
            null, artifactId, appClass, spec, Collections.emptyList(), Collections.emptySet(),
            false),
        new AppConfigUpdateRequest(
            appId, null, appClass, spec, Collections.emptyList(), Collections.emptySet(), false),
        new AppConfigUpdateRequest(
            appId, artifactId, null, spec, Collections.emptyList(), Collections.emptySet(), false),
        new AppConfigUpdateRequest(
            appId, artifactId, appClass, null, Collections.emptyList(), Collections.emptySet(),
            false),
        new AppConfigUpdateRequest(
            appId, artifactId, appClass, spec, null, Collections.emptySet(), false),
        new AppConfigUpdateRequest(
            appId, artifactId, appClass, spec, Collections.emptyList(), null, false))) {
      try {
        GSON.fromJson(RAW_GSON.toJson(invalid), AppConfigUpdateRequest.class);
        Assert.fail("Expected IllegalArgumentException for missing required field");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage().contains("Invalid AppConfigUpdateRequest:"));
      }
    }
  }

  private static ApplicationSpecification createAppSpec(ArtifactId artifactId) {
    return new DefaultApplicationSpecification(
        "testApp", "1.0.0", "desc", "{}",
        artifactId.toApiArtifactId(),
        Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(),
        Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(),
        Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap());
  }
}
