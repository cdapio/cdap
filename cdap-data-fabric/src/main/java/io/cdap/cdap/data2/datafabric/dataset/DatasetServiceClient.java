/*
 * Copyright © 2014-2018 Cask Data, Inc.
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

package io.cdap.cdap.data2.datafabric.dataset;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;
import io.cdap.cdap.api.dataset.DatasetManagementException;
import io.cdap.cdap.api.dataset.DatasetProperties;
import io.cdap.cdap.api.dataset.InstanceConflictException;
import io.cdap.cdap.api.dataset.InstanceNotFoundException;
import io.cdap.cdap.api.retry.Idempotency;
import io.cdap.cdap.api.service.ServiceUnavailableException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.http.DefaultHttpRequestConfig;
import io.cdap.cdap.common.internal.remote.InternalAuthenticator;
import io.cdap.cdap.common.internal.remote.RemoteClient;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.security.auth.CallerIdentityAccessor;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.data2.dataset2.ModuleConflictException;
import io.cdap.cdap.proto.DatasetInstanceConfiguration;
import io.cdap.cdap.proto.DatasetMeta;
import io.cdap.cdap.proto.DatasetSpecificationSummary;
import io.cdap.cdap.proto.DatasetTypeMeta;
import io.cdap.cdap.proto.id.KerberosPrincipalId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.security.authorization.AuthorizationUtil;
import io.cdap.cdap.security.impersonation.SecurityUtil;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.common.http.HttpMethod;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.lang.management.LockInfo;
import java.lang.management.ManagementFactory;
import java.lang.management.MonitorInfo;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.lang.reflect.Type;
import java.net.SocketTimeoutException;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.authentication.util.KerberosName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Provides programmatic APIs to access {@link io.cdap.cdap.data2.datafabric.dataset.service.DatasetService}.
 * Just a java wrapper for accessing service's REST API.
 */
public class DatasetServiceClient {

  private static final Logger LOG = LoggerFactory.getLogger(DatasetServiceClient.class);
  private static final Gson GSON = new Gson();
  private static final Type SUMMARY_LIST_TYPE = new TypeToken<List<DatasetSpecificationSummary>>() {
  }.getType();

  private final RemoteClient remoteClient;
  @Nullable
  private final RemoteClient systemInternalRemoteClient;
  @Nullable
  private final CallerIdentityAccessor callerIdentityAccessor;
  private final NamespaceId namespaceId;
  private final boolean securityEnabled;
  private final boolean internalAuthEnabled;
  private final boolean authorizationEnabled;
  private final String masterShortUserName;

  /**
   * Creates a {@link DatasetServiceClient} with an optional master-service {@code SYSTEM}
   * authenticator for system-namespace and impersonation hops.
   *
   * <p>{@code systemInternalAuthenticator} must be {@code null} outside master-service injectors
   * (e.g. in worker or preview pods) so non-master processes never route system-namespace or
   * impersonation hops through worker-role credentials.
   */
  DatasetServiceClient(NamespaceId namespaceId,
      CConfiguration cConf,
      RemoteClientFactory remoteClientFactory,
      @Nullable InternalAuthenticator systemInternalAuthenticator,
      @Nullable CallerIdentityAccessor callerIdentityAccessor) {
    String basePath = String.format("%s/namespaces/%s/data", Constants.Gateway.API_VERSION_3,
        namespaceId.getNamespace());
    this.remoteClient = remoteClientFactory.createRemoteClient(
        Constants.Service.DATASET_MANAGER, new DefaultHttpRequestConfig(false), basePath);
    this.systemInternalRemoteClient = systemInternalAuthenticator == null
        ? null
        : remoteClientFactory.createRemoteClient(Constants.Service.DATASET_MANAGER,
            new DefaultHttpRequestConfig(false), basePath, systemInternalAuthenticator);
    this.callerIdentityAccessor = callerIdentityAccessor;
    this.namespaceId = namespaceId;
    this.securityEnabled = cConf.getBoolean(Constants.Security.ENABLED);
    this.internalAuthEnabled = cConf.getBoolean(Constants.Security.INTERNAL_AUTH_ENABLED);
    this.authorizationEnabled = cConf.getBoolean(Constants.Security.Authorization.ENABLED);
    this.masterShortUserName = resolveMasterShortUserName(cConf);
  }

  /**
   * Resolves the master short user name whenever security is enabled with either authorization or
   * internal authentication enabled, matching {@code SystemInternalTokenIssuer}: only uses
   * {@code cdap.master.kerberos.principal} when Kerberos security is actually active, otherwise
   * uses the OS login user.
   */
  @Nullable
  private String resolveMasterShortUserName(CConfiguration cConf) {
    if (!securityEnabled || (!authorizationEnabled && !internalAuthEnabled)) {
      return null;
    }
    String masterPrincipal = cConf.getTrimmed(Constants.Security.CFG_CDAP_MASTER_KRB_PRINCIPAL);
    try {
      if (SecurityUtil.isKerberosEnabled(cConf)
          && UserGroupInformation.isSecurityEnabled()
          && masterPrincipal != null && !masterPrincipal.isEmpty()) {
        return new KerberosName(masterPrincipal).getShortName();
      }
      return UserGroupInformation.getLoginUser().getShortUserName();
    } catch (IOException e) {
      throw new RuntimeException(
          String.format("Failed to translate the principal name %s to an operating system "
              + "user name.", masterPrincipal), e);
    }
  }

  @Nullable
  public DatasetMeta getInstance(String instanceName)
      throws DatasetManagementException, UnauthorizedException {

    HttpResponse response = doGet("datasets/" + instanceName);
    if (HttpResponseStatus.NOT_FOUND.code() == response.getResponseCode()) {
      return null;
    }
    if (HttpResponseStatus.FORBIDDEN.code() == response.getResponseCode()) {
      throw new DatasetManagementException(
          String.format("Failed to get dataset instance %s, details: %s",
              instanceName, response),
          new UnauthorizedException(response.getResponseBodyAsString()));
    }
    if (HttpResponseStatus.OK.code() != response.getResponseCode()) {
      throw new DatasetManagementException(
          String.format("Cannot retrieve dataset instance %s info, details: %s",
              instanceName, response));
    }

    return GSON.fromJson(response.getResponseBodyAsString(), DatasetMeta.class);
  }

  Collection<DatasetSpecificationSummary> getAllInstances()
      throws DatasetManagementException, UnauthorizedException {
    HttpResponse response = doGet("datasets");
    if (HttpResponseStatus.OK.code() != response.getResponseCode()) {
      throw new DatasetManagementException(
          String.format("Cannot retrieve all dataset instances, details: %s",
              response));
    }

    return GSON.fromJson(response.getResponseBodyAsString(), SUMMARY_LIST_TYPE);
  }

  /**
   * Get the dataset instances which have the specified dataset properties.
   */
  Collection<DatasetSpecificationSummary> getInstances(Map<String, String> properties)
      throws DatasetManagementException, UnauthorizedException {
    HttpResponse response = doPost("datasets", GSON.toJson(properties));
    if (HttpResponseStatus.OK.code() != response.getResponseCode()) {
      throw new DatasetManagementException(
          String.format("Cannot retrieve all dataset instances, details: %s",
              response));
    }

    return GSON.fromJson(response.getResponseBodyAsString(), SUMMARY_LIST_TYPE);
  }

  @Nullable
  public DatasetTypeMeta getType(String typeName)
      throws DatasetManagementException, UnauthorizedException {
    HttpResponse response = doGet("types/" + typeName);
    if (HttpResponseStatus.NOT_FOUND.code() == response.getResponseCode()) {
      return null;
    }
    if (HttpResponseStatus.OK.code() != response.getResponseCode()) {
      throw new DatasetManagementException(
          String.format("Cannot retrieve dataset type %s info, details: %s",
              typeName, response));
    }
    return GSON.fromJson(response.getResponseBodyAsString(), DatasetTypeMeta.class);
  }

  public void addInstance(String datasetInstanceName, String datasetType,
      DatasetProperties props) throws DatasetManagementException, UnauthorizedException {
    addInstance(datasetInstanceName, datasetType, props, null);
  }

  public void addInstance(String datasetInstanceName, String datasetType, DatasetProperties props,
      @Nullable KerberosPrincipalId owner)
      throws DatasetManagementException, UnauthorizedException {
    String ownerPrincipal = owner == null ? null : owner.getPrincipal();
    DatasetInstanceConfiguration creationProperties =
        new DatasetInstanceConfiguration(datasetType, props.getProperties(), props.getDescription(),
            ownerPrincipal);

    HttpResponse response = doPut("datasets/" + datasetInstanceName,
        GSON.toJson(creationProperties));

    if (HttpResponseStatus.CONFLICT.code() == response.getResponseCode()) {
      throw new InstanceConflictException(
          String.format("Failed to add instance %s due to conflict, details: %s",
              datasetInstanceName, response));
    }
    if (HttpResponseStatus.FORBIDDEN.code() == response.getResponseCode()) {
      throw new DatasetManagementException(String.format("Failed to add instance %s, details: %s",
          datasetInstanceName, response),
          new UnauthorizedException(response.getResponseBodyAsString()));
    }
    if (HttpResponseStatus.OK.code() != response.getResponseCode()) {
      throw new DatasetManagementException(String.format("Failed to add instance %s, details: %s",
          datasetInstanceName, response));
    }
  }

  public void updateInstance(String datasetInstanceName, DatasetProperties props)
      throws DatasetManagementException, UnauthorizedException {

    HttpResponse response = doPut("datasets/" + datasetInstanceName + "/properties",
        GSON.toJson(props.getProperties()));

    if (HttpResponseStatus.NOT_FOUND.code() == response.getResponseCode()) {
      throw new InstanceNotFoundException(datasetInstanceName);
    }
    if (HttpResponseStatus.CONFLICT.code() == response.getResponseCode()) {
      throw new InstanceConflictException(
          String.format("Failed to update instance %s due to conflict, details: %s",
              datasetInstanceName, response));
    }
    if (HttpResponseStatus.OK.code() != response.getResponseCode()) {
      throw new DatasetManagementException(
          String.format("Failed to update instance %s, details: %s",
              datasetInstanceName, response));
    }
  }

  void truncateInstance(String datasetInstanceName)
      throws DatasetManagementException, UnauthorizedException {
    HttpResponse response = doPost("datasets/" + datasetInstanceName + "/admin/truncate");
    if (HttpResponseStatus.NOT_FOUND.code() == response.getResponseCode()) {
      throw new InstanceNotFoundException(datasetInstanceName);
    }
    if (HttpResponseStatus.OK.code() != response.getResponseCode()) {
      throw new DatasetManagementException(
          String.format("Failed to truncate instance %s, details: %s",
              datasetInstanceName, response));
    }
  }

  public void deleteInstance(String datasetInstanceName)
      throws DatasetManagementException, UnauthorizedException {
    HttpResponse response = doDelete("datasets/" + datasetInstanceName);
    if (HttpResponseStatus.NOT_FOUND.code() == response.getResponseCode()) {
      throw new InstanceNotFoundException(datasetInstanceName);
    }
    if (HttpResponseStatus.CONFLICT.code() == response.getResponseCode()) {
      throw new InstanceConflictException(
          String.format("Failed to delete instance %s due to conflict, details: %s",
              datasetInstanceName, response));
    }
    if (HttpResponseStatus.OK.code() != response.getResponseCode()) {
      throw new DatasetManagementException(
          String.format("Failed to delete instance %s, details: %s",
              datasetInstanceName, response));
    }
  }

  /**
   * Deletes all dataset instances inside the namespace of this client is operating in.
   */
  void deleteInstances() throws DatasetManagementException, UnauthorizedException {
    HttpResponse response = doDelete("datasets");
    if (HttpResponseStatus.OK.code() != response.getResponseCode()) {
      throw new DatasetManagementException(
          String.format("Failed to delete instances, details: %s", response));
    }
  }

  public void deleteModule(String moduleName)
      throws DatasetManagementException, UnauthorizedException {
    HttpResponse response = doDelete("modules/" + moduleName);

    if (HttpResponseStatus.CONFLICT.code() == response.getResponseCode()) {
      throw new ModuleConflictException(
          String.format("Failed to delete module %s due to conflict, details: %s",
              moduleName, response));
    }
    if (HttpResponseStatus.OK.code() != response.getResponseCode()) {
      throw new DatasetManagementException(String.format("Failed to delete module %s, details: %s",
          moduleName, response));
    }
  }

  void deleteModules() throws DatasetManagementException, UnauthorizedException {
    HttpResponse response = doDelete("modules");

    if (HttpResponseStatus.OK.code() != response.getResponseCode()) {
      throw new DatasetManagementException(
          String.format("Failed to delete modules, details: %s", response));
    }
  }

  private HttpResponse doGet(String resource)
      throws DatasetManagementException, UnauthorizedException {
    return doRequest(remoteClient.requestBuilder(HttpMethod.GET, resource));
  }

  private HttpResponse doPut(String resource, String body)
      throws DatasetManagementException, UnauthorizedException {
    return doRequest(remoteClient.requestBuilder(HttpMethod.PUT, resource).withBody(body));
  }

  private HttpResponse doPost(String resource)
      throws DatasetManagementException, UnauthorizedException {
    return doRequest(remoteClient.requestBuilder(HttpMethod.POST, resource));
  }

  private HttpResponse doPost(String resource, String body)
      throws DatasetManagementException, UnauthorizedException {
    return doRequest(remoteClient.requestBuilder(HttpMethod.POST, resource).withBody(body));
  }

  private HttpResponse doDelete(String resource)
      throws DatasetManagementException, UnauthorizedException {
    return doRequest(remoteClient.requestBuilder(HttpMethod.DELETE, resource));
  }

  private HttpResponse doRequest(HttpRequest.Builder requestBuilder)
      throws DatasetManagementException, UnauthorizedException {
    RemoteClient clientToUse = selectClientAndHeaders(requestBuilder);
    HttpRequest request = requestBuilder.build();
    try {
      LOG.trace("Executing {} {}", request.getMethod(), request.getURL().getPath());
      HttpResponse response = clientToUse.execute(request, Idempotency.AUTO);
      LOG.trace("Executed {} {}", request.getMethod(), request.getURL().getPath());
      return response;
    } catch (ServiceUnavailableException e) { // thrown by RemoteClient in case of ConnectException
      logThreadDump();
      LOG.trace("Caught exception for {} {}", request.getMethod(), request.getURL().getPath(), e);
      throw e;
    } catch (SocketTimeoutException e) { // passed through by RemoteClient
      logThreadDump();
      LOG.trace("Caught exception for {} {}", request.getMethod(), request.getURL().getPath(), e);
      throw new DatasetManagementException(clientToUse.createErrorMessage(request, null), e);
    } catch (IOException e) { // other network exceptions
      LOG.trace("Caught exception for {} {}", request.getMethod(), request.getURL().getPath(), e);
      throw new DatasetManagementException(clientToUse.createErrorMessage(request, null), e);
    } catch (Throwable e) { // anything unexpected
      LOG.trace("Caught exception for {} {}", request.getMethod(), request.getURL().getPath(), e);
      throw e;
    }
  }

  public static String getCallerId(io.netty.handler.codec.http.HttpRequest request) {
    String callerId = request.headers().get("callerId");
    return callerId != null ? callerId : "unknown http client";
  }

  /**
   * Selects the {@link RemoteClient} to authenticate this hop without emitting duplicate
   * {@code CDAP-UserId} headers. Master-service {@code SYSTEM} calls (determined strictly from the
   * master-injector {@link #systemInternalRemoteClient} binding and verified caller tier, never
   * {@code UserGroupInformation.getCurrentUser()}) authenticate directly with the service-internal
   * authenticator; cross-user {@link AuthorizationUtil#authorizeAs} hops pass the target user in
   * {@code X-CDAP-Impersonation-User}.
   */
  private RemoteClient selectClientAndHeaders(HttpRequest.Builder builder) {
    if (LOG.isTraceEnabled()) {
      builder.addHeader("callerId", Thread.currentThread().getName());
    }
    if (!securityEnabled || (!authorizationEnabled && !internalAuthEnabled)) {
      return remoteClient;
    }

    VerifiedCaller verifiedCaller = callerIdentityAccessor != null
        ? callerIdentityAccessor.getVerifiedCaller().orElse(null)
        : null;
    String requestedUserId = SecurityRequestContext.getUserId();

    boolean isTrustedSystemThread = systemInternalRemoteClient != null
        && (verifiedCaller == null || verifiedCaller.getTrustTier() == CallerTrustTier.SYSTEM);
    boolean isMasterSelfCall = isTrustedSystemThread
        && (requestedUserId == null || requestedUserId.equals(masterShortUserName))
        && (verifiedCaller == null || requestedUserId == null
            || requestedUserId.equals(verifiedCaller.getPrincipalName()));

    // Evaluate explicit impersonation and cross-user propagation before any NamespaceId.SYSTEM
    // master shortcut so an HTTP request or authorizeAs() hop targeting a distinct or non-master
    // user never silently escalates to un-impersonated SYSTEM authority.
    if (internalAuthEnabled && systemInternalRemoteClient != null && !isMasterSelfCall) {
      if (requestedUserId != null
          && ((verifiedCaller != null && !requestedUserId.equals(verifiedCaller.getPrincipalName()))
              || AuthorizationUtil.isAuthorizingAs(requestedUserId)
              || (SecurityRequestContext.getUserCredential() == null
                  && !requestedUserId.equals(masterShortUserName)))) {
        // Inside AuthorizationUtil.authorizeAs(impersonatedUser, ...) or a thread carrying a
        // distinct non-master userId without a caller credential (e.g. in-memory Spark/MapReduce):
        // authenticate this hop as SYSTEM and pass the target user via X-CDAP-Impersonation-User
        // so DatasetImpersonationEnforcer binds the target user for RBAC enforcement.
        builder.addHeader(Constants.Security.Headers.IMPERSONATION_USER, requestedUserId);
        return systemInternalRemoteClient;
      }
    }

    // Master-service SYSTEM self-calls on NamespaceId.SYSTEM or inside
    // AuthorizationUtil.authorizeAs(masterShortUserName, ...) authenticate directly with the
    // master-injector SYSTEM authenticator without emitting X-CDAP-Impersonation-User.
    if (isMasterSelfCall
        && (NamespaceId.SYSTEM.equals(namespaceId)
            || (internalAuthEnabled && requestedUserId != null
                && AuthorizationUtil.isAuthorizingAs(requestedUserId)))) {
      LOG.trace(
          "Accessing dataset in namespace {} using the master system authenticator "
              + "for verified master caller {}.",
          namespaceId, masterShortUserName);
      return systemInternalRemoteClient;
    }

    // Normal hop: RemoteClient's configured InternalAuthenticator attaches the single verified
    // CDAP-UserId and X-CDAP-Runtime-Token headers from AuthenticationContext.
    return remoteClient;
  }

  private static void logThreadDump() {
    if (LOG.isTraceEnabled()) {
      StringBuilder sb = new StringBuilder(
          "Timeout while making request to dataset service. Thread dump follows:\n");
      ThreadMXBean bean = ManagementFactory.getThreadMXBean();
      for (ThreadInfo threadInfo : bean.dumpAllThreads(true, true)) {
        append(sb, threadInfo);
        sb.append("\n");
      }
      LOG.trace(sb.toString());
    }
  }

  @SuppressWarnings("StringConcatenationInsideStringBufferAppend")
  private static void append(StringBuilder sb, ThreadInfo threadInfo) {
    sb.append("\"" + threadInfo.getThreadName() + "\""
        + " Id=" + threadInfo.getThreadId() + " "
        + threadInfo.getThreadState());
    if (threadInfo.getLockName() != null) {
      sb.append(" on " + threadInfo.getLockName());
    }
    if (threadInfo.getLockOwnerName() != null) {
      sb.append(" owned by \"" + threadInfo.getLockOwnerName()
          + "\" Id=" + threadInfo.getLockOwnerId());
    }
    if (threadInfo.isSuspended()) {
      sb.append(" (suspended)");
    }
    if (threadInfo.isInNative()) {
      sb.append(" (in native)");
    }
    sb.append('\n');
    int i = 0;
    StackTraceElement[] stackTrace = threadInfo.getStackTrace();
    for (; i < stackTrace.length && i < 1000; i++) {
      StackTraceElement ste = stackTrace[i];
      sb.append("\tat " + ste.toString());
      sb.append('\n');
      if (i == 0 && threadInfo.getLockInfo() != null) {
        Thread.State ts = threadInfo.getThreadState();
        switch (ts) {
          case BLOCKED:
            sb.append("\t-  blocked on " + threadInfo.getLockInfo());
            sb.append('\n');
            break;
          case WAITING:
            sb.append("\t-  waiting on " + threadInfo.getLockInfo());
            sb.append('\n');
            break;
          case TIMED_WAITING:
            sb.append("\t-  waiting on " + threadInfo.getLockInfo());
            sb.append('\n');
            break;
          default:
        }
      }

      for (MonitorInfo mi : threadInfo.getLockedMonitors()) {
        if (mi.getLockedStackDepth() == i) {
          sb.append("\t-  locked " + mi);
          sb.append('\n');
        }
      }
    }
    if (i < stackTrace.length) {
      sb.append("\t...");
      sb.append('\n');
    }

    LockInfo[] locks = threadInfo.getLockedSynchronizers();
    if (locks.length > 0) {
      sb.append("\n\tNumber of locked synchronizers = " + locks.length);
      sb.append('\n');
      for (LockInfo li : locks) {
        sb.append("\t- " + li);
        sb.append('\n');
      }
    }
    sb.append('\n');
  }
}
