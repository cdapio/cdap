/*
 * Copyright © 2023 Cask Data, Inc.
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

package io.cdap.cdap.proto.sourcecontrol;

import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Objects;
import javax.annotation.Nullable;

/**
 * Represents the repository configuration of a namespace. This class needs to be GSON
 * serializable.
 */
public class RepositoryConfig {

  private final Provider provider;
  private final String link;
  private final String defaultBranch;
  private final String pathPrefix;
  private final AuthConfig auth;

  private RepositoryConfig(Provider provider,
      String link,
      @Nullable String defaultBranch,
      AuthConfig auth,
      @Nullable String pathPrefix) {
    this.provider = provider;
    this.link = link;
    this.defaultBranch = defaultBranch;
    this.auth = auth;
    this.pathPrefix = pathPrefix;
  }

  public Provider getProvider() {
    return provider;
  }

  public String getLink() {
    return link;
  }

  @Nullable
  public String getDefaultBranch() {
    return defaultBranch;
  }

  @Nullable
  public String getPathPrefix() {
    return pathPrefix;
  }

  public AuthConfig getAuth() {
    return auth;
  }

  /**
   * Validate if the {@link RepositoryConfig} is valid.
   */
  public void validate() {
    Collection<RepositoryValidationFailure> failures = new ArrayList<>();

    if (provider == null) {
      failures.add(new RepositoryValidationFailure("'provider' field must be specified."));
    }

    if (link == null || link.equals("")) {
      failures.add(new RepositoryValidationFailure("'link' field must be specified."));
    }

    if (auth == null) {
      failures.add(new RepositoryValidationFailure("'auth' field must be specified."));
    } else {
      failures.addAll(auth.validate(provider));
    }

    failures.addAll(validatePathPrefix(pathPrefix));

    if (!failures.isEmpty()) {
      throw new RepositoryConfigValidationException(failures);
    }
  }

  /**
   * Validates that {@code pathPrefix}, if specified, is a relative path within the repository that
   * does not traverse outside the repository root or reference the {@code .git} directory.
   *
   * @param pathPrefix optional path prefix within the repository
   * @return a collection of validation failures, empty if {@code pathPrefix} is valid
   */
  public static Collection<RepositoryValidationFailure> validatePathPrefix(
      @Nullable String pathPrefix) {
    Collection<RepositoryValidationFailure> failures = new ArrayList<>();
    if (pathPrefix == null || pathPrefix.isEmpty()) {
      return failures;
    }

    if (pathPrefix.indexOf('\0') >= 0) {
      failures.add(new RepositoryValidationFailure(
          "'pathPrefix' must not contain null characters."));
      return failures;
    }

    if (pathPrefix.contains("\\") || pathPrefix.contains(":")) {
      failures.add(new RepositoryValidationFailure(
          "'pathPrefix' must use '/' as path separator and must not contain '\\' or ':'."));
      return failures;
    }

    if (pathPrefix.startsWith("/")) {
      failures.add(new RepositoryValidationFailure(
          "'pathPrefix' must be a relative path within the repository."));
      return failures;
    }

    Path path;
    try {
      path = Paths.get(pathPrefix);
    } catch (InvalidPathException e) {
      failures.add(new RepositoryValidationFailure(
          String.format("'pathPrefix' is not a valid path: %s", e.getMessage())));
      return failures;
    }

    if (path.isAbsolute() || path.getRoot() != null) {
      failures.add(new RepositoryValidationFailure(
          "'pathPrefix' must be a relative path within the repository."));
      return failures;
    }

    for (Path element : path) {
      String segment = element.toString();
      if ("..".equals(segment)) {
        failures.add(new RepositoryValidationFailure(
            "'pathPrefix' must not contain '..' path traversal segments."));
        return failures;
      }
      if (".git".equalsIgnoreCase(segment)) {
        failures.add(new RepositoryValidationFailure(
            "'pathPrefix' must not reference '.git' directory."));
        return failures;
      }
    }

    Path normalized = path.normalize();
    if (normalized.isAbsolute() || normalized.getRoot() != null || normalized.startsWith("..")) {
      failures.add(new RepositoryValidationFailure(
          "'pathPrefix' must stay within the repository root."));
    }

    return failures;
  }

  /**
   * Builder used to build {@link RepositoryConfig}.
   */
  public static final class Builder {

    private Provider provider;
    private String link;
    private String defaultBranch;
    private String pathPrefix;
    private AuthConfig auth;

    public Builder() {
      // no-op
    }

    /**
     * Builder to build {@link RepositoryConfig}.

     * @param repoConfig {@link RepositoryConfig} to build with
     */
    public Builder(RepositoryConfig repoConfig) {
      this.provider = repoConfig.getProvider();
      this.link = repoConfig.getLink();
      this.defaultBranch = repoConfig.getDefaultBranch();
      this.pathPrefix = repoConfig.getPathPrefix();
      if (repoConfig.getAuth() != null) {
        AuthConfig authConfig = repoConfig.getAuth();
        this.auth = new AuthConfig(authConfig.getType(), authConfig.getPatConfig());
      }
    }

    public Builder setProvider(Provider provider) {
      this.provider = provider;
      return this;
    }

    public Builder setLink(String link) {
      this.link = link;
      return this;
    }

    public Builder setDefaultBranch(String defaultBranch) {
      this.defaultBranch = defaultBranch;
      return this;
    }

    public Builder setPathPrefix(String pathPrefix) {
      this.pathPrefix = pathPrefix;
      return this;
    }

    public Builder setAuth(AuthConfig auth) {
      this.auth = auth;
      return this;
    }

    /**
     * Build a RepositoryConfig.

     * @return The built {@link RepositoryConfig}.
     */
    public RepositoryConfig build() {
      RepositoryConfig repoConfig = new RepositoryConfig(provider, link, defaultBranch,
          auth, pathPrefix);
      repoConfig.validate();
      return repoConfig;
    }
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    RepositoryConfig that = (RepositoryConfig) o;
    return Objects.equals(provider, that.provider)
        && Objects.equals(link, that.link)
        && Objects.equals(defaultBranch, that.defaultBranch)
        && Objects.equals(auth, that.auth)
        && Objects.equals(pathPrefix, that.pathPrefix);
  }

  @Override
  public int hashCode() {
    return Objects.hash(provider, link, defaultBranch, auth, pathPrefix);
  }

  @Override
  public String toString() {
    return "RepositoryConfig{"
        + "provider=" + provider
        + ", link=" + link
        + ", defaultBranch=" + defaultBranch
        + ", auth=" + auth
        + ", pathPrefix=" + pathPrefix
        + '}';
  }
}
