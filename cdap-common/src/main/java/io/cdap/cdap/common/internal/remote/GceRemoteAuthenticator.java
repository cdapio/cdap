/*
 * Copyright © 2020-2022 Cask Data, Inc.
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

package io.cdap.cdap.common.internal.remote;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Strings;
import com.google.gson.Gson;
import com.google.gson.JsonObject;
import io.cdap.cdap.common.discovery.URIScheme;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.spi.authenticator.RemoteAuthenticator;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpRequests;
import io.cdap.common.http.HttpResponse;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.Clock;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;

/**
 * A {@link RemoteAuthenticator} that authenticate remote calls using Google Cloud token acquired
 * from GCE metadata.
 */
public class GceRemoteAuthenticator implements RemoteAuthenticator {

  public static final String GCE_REMOTE_AUTHENTICATOR_NAME = "gce-remote-authenticator";

  private static final Gson GSON = new Gson();
  private static final URI METADATA_SERVER_URI = URI.create(
      URIScheme.HTTP.getScheme() + "://metadata.google.internal");
  private static final String TOKEN_PATH =
      "/computeMetadata/v1/instance/service-accounts/default/token";

  private final URI metadataServerUri;
  private final Clock clock;
  private volatile AccessToken accessToken;

  public GceRemoteAuthenticator() {
    this(METADATA_SERVER_URI, Clock.systemUTC());
  }

  @VisibleForTesting
  GceRemoteAuthenticator(URI metadataServerUri, Clock clock) {
    this.metadataServerUri = metadataServerUri;
    this.clock = clock;
  }

  @Override
  public String getName() {
    return GCE_REMOTE_AUTHENTICATOR_NAME;
  }

  @Override
  public Credential getCredentials() throws IOException {
    return getAccessToken(null).toCredential();
  }

  /**
   * Returns the credentials for the authentication with scopes.
   */
  @Nullable
  @Override
  public Credential getCredentials(String scopes) throws IOException {
    return getAccessToken(scopes).toCredential();
  }

  /**
   * Returns an unexpired access token for authentication.
   */
  private AccessToken getAccessToken(@Nullable String scopes) throws IOException {
    AccessToken accessToken = this.accessToken;
    if (accessToken != null && !accessToken.isExpired(clock)) {
      return accessToken;
    }

    URI uri;
    try {
      uri = new URI(metadataServerUri.getScheme(), metadataServerUri.getAuthority(), TOKEN_PATH,
          Strings.isNullOrEmpty(scopes) ? null : String.format("scopes=%s", scopes), null);
    } catch (URISyntaxException e) {
      throw new IOException(e);
    }

    HttpResponse response = HttpRequests.execute(
        HttpRequest.get(uri.toURL()).addHeader("Metadata-Flavor", "Google").build());
    if (response.getResponseCode() != 200) {
      throw new IOException("Failed to default service account token");
    }
    JsonObject jsonObj = GSON.fromJson(response.getResponseBodyAsString(), JsonObject.class);
    this.accessToken = accessToken = new AccessToken(
        jsonObj.getAsJsonPrimitive("token_type").getAsString(),
        jsonObj.getAsJsonPrimitive("access_token").getAsString(),
        jsonObj.getAsJsonPrimitive("expires_in").getAsLong(),
        clock.millis()
    );
    return accessToken;
  }

  /**
   * Private class to hold the access token that contains the type and the token.
   */
  private static final class AccessToken {

    private final String type;
    private final String token;
    private final long expiryMillis;
    private final long creationTimeMillis;

    AccessToken(String type, String token, long expirySeconds, long creationTimeMillis) {
      this.type = type;
      this.token = token;
      // It's safe to reduce 5 seconds since the metadata server will not return token that expires in < 60 seconds.
      this.expiryMillis = TimeUnit.SECONDS.toMillis(expirySeconds - 5);
      this.creationTimeMillis = creationTimeMillis;
    }

    String getType() {
      return type;
    }

    String getToken() {
      return token;
    }

    boolean isExpired(Clock clock) {
      return clock.millis() - creationTimeMillis >= expiryMillis;
    }

    /**
     * Returns the token as a {@link Credential} whose expiry is in epoch seconds, as other
     * {@link RemoteAuthenticator}s report it. It uses the same 5 second margin as
     * {@link #isExpired}, so callers never hold the token past the point this class would renew it.
     */
    Credential toCredential() {
      return new Credential(token, Credential.CredentialType.EXTERNAL_BEARER,
          TimeUnit.MILLISECONDS.toSeconds(creationTimeMillis + expiryMillis));
    }
  }
}
