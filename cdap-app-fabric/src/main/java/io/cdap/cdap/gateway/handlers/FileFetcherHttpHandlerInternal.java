/*
 * Copyright © 2021 Cask Data, Inc.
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

import com.google.inject.Inject;
import com.google.inject.Singleton;
import com.google.inject.name.Named;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.NotFoundException;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.http.HttpRequestTargetValidator;
import io.cdap.cdap.common.http.LocationBodyProducer;
import io.cdap.cdap.common.io.Locations;
import io.cdap.cdap.proto.id.InstanceId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.AccessTokenCodec;
import io.cdap.cdap.security.authorization.DefaultAccessEnforcer;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.http.AbstractHttpHandler;
import io.cdap.http.HttpHandler;
import io.cdap.http.HttpResponder;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.net.URI;
import java.util.Base64;
import javax.annotation.Nullable;
import javax.ws.rs.GET;
import javax.ws.rs.Path;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.MediaType;
import org.apache.twill.filesystem.Location;
import org.apache.twill.filesystem.LocationFactory;

/**
 * Internal {@link HttpHandler} for fetching file from {@link LocationFactory}
 */
@Singleton
@Path(Constants.Gateway.INTERNAL_API_VERSION_3)
public class FileFetcherHttpHandlerInternal extends AbstractHttpHandler {

  private static final String LOCATION_PREFIX =
      Constants.Gateway.INTERNAL_API_VERSION_3 + "/location/";
  private static final HttpRequestTargetValidator TARGET_VALIDATOR =
      new HttpRequestTargetValidator();

  private final LocationFactory locationFactory;
  private final AuthenticationContext authenticationContext;
  private final AccessEnforcer internalAccessEnforcer;
  private final AccessTokenCodec accessTokenCodec;

  @Inject
  FileFetcherHttpHandlerInternal(LocationFactory locationFactory,
      AuthenticationContext authenticationContext,
      @Named(DefaultAccessEnforcer.INTERNAL_ACCESS_ENFORCER) AccessEnforcer internalAccessEnforcer,
      AccessTokenCodec accessTokenCodec) {
    this.locationFactory = locationFactory;
    this.authenticationContext = authenticationContext;
    this.internalAccessEnforcer = internalAccessEnforcer;
    this.accessTokenCodec = accessTokenCodec;
  }

  /**
   * Download the file specified by the given path in the URL.
   *
   * @param request {@link HttpRequest}
   * @param responder {@link HttpResponse}
   */
  @GET
  @Path("/location/**")
  public void download(HttpRequest request, HttpResponder responder) throws Exception {
    if (!isSystemService(authenticationContext.getPrincipal())) {
      throw new UnauthorizedException(
          "Only CDAP system services can download files from this endpoint");
    }
    Location location = resolveLocation(request.uri());

    if (!location.exists()) {
      throw new NotFoundException(
          String.format("Path %s is not found", location.toURI().getPath()));
    }
    responder.sendContent(HttpResponseStatus.OK, new LocationBodyProducer(location),
        new DefaultHttpHeaders().add(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_OCTET_STREAM));
  }

  /**
   * Validates the raw HTTP request target via {@link HttpRequestTargetValidator}, collapses
   * duplicate slashes, verifies the {@code /v3Internal/location/} prefix, and resolves the
   * corresponding {@link Location} via
   * {@link Locations#getLocationFromAbsolutePath(LocationFactory, String)}.
   */
  private Location resolveLocation(String requestUri) throws BadRequestException {
    if (TARGET_VALIDATOR.validate(requestUri) != null) {
      throw new BadRequestException("Invalid path");
    }
    String rawUriPath = URI.create(requestUri).getRawPath();
    if (rawUriPath == null) {
      throw new BadRequestException("Invalid location path");
    }
    String collapsedRawPath = rawUriPath.replaceAll("/+", "/");
    if (!collapsedRawPath.startsWith(LOCATION_PREFIX)
        || collapsedRawPath.length() <= LOCATION_PREFIX.length()) {
      throw new BadRequestException("Invalid location path");
    }
    // Keep the trailing slash from LOCATION_PREFIX so rawLocationPath stays an absolute RFC-2396
    // path whose percent-encoding is decoded once by Locations.getLocationFromAbsolutePath.
    String rawLocationPath = collapsedRawPath.substring(LOCATION_PREFIX.length() - 1);
    try {
      return Locations.getLocationFromAbsolutePath(locationFactory, rawLocationPath);
    } catch (IllegalArgumentException e) {
      throw new BadRequestException("Invalid path", e);
    }
  }

  private boolean isSystemService(Principal caller) {
    try {
      internalAccessEnforcer.enforce(InstanceId.SELF, caller, StandardPermission.GET);
      return !isProgramRunToken(caller.getFullCredential());
    } catch (IOException | RuntimeException e) {
      return false;
    }
  }

  private boolean isProgramRunToken(@Nullable Credential credential) throws IOException {
    if (credential == null) {
      return false;
    }
    AccessToken token = accessTokenCodec.decode(Base64.getDecoder().decode(credential.getValue()));
    return Constants.Security.Authentication.RUNTIME_IDENTITY.equals(
        token.getIdentifier().getUsername());
  }
}
