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

package io.cdap.cdap.internal.app.runtime.artifact;

import io.cdap.cdap.api.plugin.PluginClass;
import io.cdap.cdap.proto.id.ArtifactId;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import javax.annotation.Nullable;

/**
 * Request payload sent to a task worker to inspect a staged artifact jar.
 */
public class ArtifactInspectionRequest {

  private final ArtifactId artifactId;
  private final String stagingId;
  private final List<ArtifactId> parentArtifactIds;
  private final Set<PluginClass> additionalPlugins;

  /**
   * Creates a request for inspecting a staged artifact.
   *
   * @param artifactId the artifact being inspected
   * @param stagingId opaque staging identifier for downloading the jar from app-fabric
   * @param parentArtifactIds ordered parent and grandparent (if any) artifact ids
   * @param additionalPlugins additional plugins declared alongside the artifact
   */
  public ArtifactInspectionRequest(ArtifactId artifactId,
      String stagingId,
      @Nullable List<ArtifactId> parentArtifactIds,
      @Nullable Set<PluginClass> additionalPlugins) {
    this.artifactId = artifactId;
    this.stagingId = stagingId;
    this.parentArtifactIds = parentArtifactIds == null
        ? Collections.emptyList() : Collections.unmodifiableList(parentArtifactIds);
    this.additionalPlugins = additionalPlugins == null
        ? Collections.emptySet() : Collections.unmodifiableSet(additionalPlugins);
  }

  public ArtifactId getArtifactId() {
    return artifactId;
  }

  public String getStagingId() {
    return stagingId;
  }

  public List<ArtifactId> getParentArtifactIds() {
    return parentArtifactIds == null ? Collections.emptyList() : parentArtifactIds;
  }

  public Set<PluginClass> getAdditionalPlugins() {
    return additionalPlugins == null ? Collections.emptySet() : additionalPlugins;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    ArtifactInspectionRequest that = (ArtifactInspectionRequest) o;
    return Objects.equals(artifactId, that.artifactId)
        && Objects.equals(stagingId, that.stagingId)
        && Objects.equals(getParentArtifactIds(), that.getParentArtifactIds())
        && Objects.equals(getAdditionalPlugins(), that.getAdditionalPlugins());
  }

  @Override
  public int hashCode() {
    return Objects.hash(artifactId, stagingId, getParentArtifactIds(), getAdditionalPlugins());
  }
}
