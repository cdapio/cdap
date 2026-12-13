/*
 * Copyright © 2021-2026 Cask Data, Inc.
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

import com.google.common.net.HttpHeaders;
import com.google.gson.Gson;
import com.google.gson.JsonSyntaxException;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.api.retry.RetryCountProvider;
import io.cdap.cdap.api.retry.RetryableException;
import io.cdap.cdap.api.service.worker.RemoteExecutionException;
import io.cdap.cdap.api.service.worker.RunnableTaskRequest;
import io.cdap.cdap.common.ServiceException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.WorkerWrapContext;
import io.cdap.cdap.common.encryption.WrappedWorkerCredential;
import io.cdap.cdap.common.http.DefaultCallerIdentityAccessor;
import io.cdap.cdap.common.http.HttpCodes;
import io.cdap.cdap.common.security.auth.CallerIdentityAccessor;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.TaskDelegationTokenIssuer;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.common.service.Retries;
import io.cdap.cdap.common.service.RetryStrategies;
import io.cdap.cdap.common.service.RetryStrategy;
import io.cdap.cdap.internal.io.ExposedByteArrayOutputStream;
import io.cdap.cdap.proto.BasicThrowable;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.cdap.security.spi.encryption.CipherException;
import io.cdap.common.http.HttpMethod;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpRequestConfig;
import io.cdap.common.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.net.HttpURLConnection;
import java.net.NoRouteToHostException;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.zip.GZIPOutputStream;
import javax.annotation.Nullable;

/**
 * Dispatches {@link RunnableTaskRequest} instances to untrusted {@code TaskWorker} pods or trusted
 * {@code SystemWorker} pods without ever mutating thread-local {@link SecurityRequestContext} or
 * leaking raw {@code SYSTEM} tokens to untrusted task workers.
 */
public class RemoteTaskExecutor {

  private static final Gson GSON = new Gson();
  private static final String TASK_WORKER_URL = "worker/run";
  private static final String SYSTEM_WORKER_URL = "system/run";
  private static final long MAX_TASK_DELEGATION_TTL_MS = TimeUnit.HOURS.toMillis(24);
  private static final long MAX_TASK_DISPATCH_TTL_MS = TimeUnit.MINUTES.toMillis(15);
  private static final Predicate<Throwable> RETRYABLE_PREDICATE_SYSTEM_WORKER = throwable ->
      (throwable instanceof RetryableException)
          || (throwable instanceof ServiceException
              && HttpCodes.isRetryable(((ServiceException) throwable).getStatusCode()))
          || (throwable instanceof SocketTimeoutException);
  private static final Predicate<Throwable> RETRYABLE_PREDICATE_TASK_WORKER = throwable ->
      (throwable instanceof RetryableException);

  private final boolean compression;
  private final boolean securityEnabled;
  private final boolean internalAuthEnabled;
  private final long taskDelegationTtlMs;
  private final long taskDispatchTtlMs;
  private final RemoteClient remoteClient;
  private final RetryStrategy retryStrategy;
  private final Predicate<Throwable> retryablePredicate;
  private final MetricsCollectionService metricsCollectionService;
  private final CredentialCipherService cipherService;
  @Nullable
  private final TaskDelegationTokenIssuer taskDelegationTokenIssuer;
  @Nullable
  private final InternalAuthenticator systemAuthenticator;
  private final CallerIdentityAccessor callerIdentityAccessor;
  private final String workerUrl;
  private final Type workerType;
  private final boolean taskWorkerManagerEnabled;

  /**
   * Package-private constructor invoked by {@link DefaultRemoteTaskExecutorFactory}.
   *
   * @param cConf cluster configuration
   * @param metricsCollectionService metrics service
   * @param remoteClientFactory remote client factory
   * @param workerType target worker pool type
   * @param httpRequestConfig HTTP timeout settings
   * @param cipherService unified AEAD credential cipher service
   * @param taskDelegationTokenIssuer optional issuer for read-only {@code TASK_DELEGATION} tokens
   * @param systemAuthenticator optional {@code SYSTEM} authenticator for {@code SYSTEM_WORKER}
   */
  RemoteTaskExecutor(CConfiguration cConf, MetricsCollectionService metricsCollectionService,
      RemoteClientFactory remoteClientFactory, Type workerType,
      HttpRequestConfig httpRequestConfig, CredentialCipherService cipherService,
      @Nullable TaskDelegationTokenIssuer taskDelegationTokenIssuer,
      @Nullable InternalAuthenticator systemAuthenticator) {
    this(cConf, metricsCollectionService, remoteClientFactory, workerType, httpRequestConfig,
        cipherService, taskDelegationTokenIssuer, systemAuthenticator,
        new DefaultCallerIdentityAccessor());
  }

  /**
   * Package-private constructor accepting an explicit {@link CallerIdentityAccessor}.
   */
  RemoteTaskExecutor(CConfiguration cConf, MetricsCollectionService metricsCollectionService,
      RemoteClientFactory remoteClientFactory, Type workerType,
      HttpRequestConfig httpRequestConfig, CredentialCipherService cipherService,
      @Nullable TaskDelegationTokenIssuer taskDelegationTokenIssuer,
      @Nullable InternalAuthenticator systemAuthenticator,
      CallerIdentityAccessor callerIdentityAccessor) {
    this.compression = cConf.getBoolean(Constants.TaskWorker.COMPRESSION_ENABLED);
    this.securityEnabled = cConf.getBoolean(Constants.Security.ENABLED);
    this.internalAuthEnabled = cConf.getBoolean(Constants.Security.INTERNAL_AUTH_ENABLED);
    this.taskDelegationTtlMs = cConf.getLong(
        Constants.Security.Authentication.TASK_DELEGATION_TOKEN_TTL_MS,
        Constants.Security.Authentication.DEFAULT_TASK_DELEGATION_TOKEN_TTL_MS);
    if (taskDelegationTtlMs <= 0L || taskDelegationTtlMs > MAX_TASK_DELEGATION_TTL_MS) {
      throw new IllegalArgumentException(
          Constants.Security.Authentication.TASK_DELEGATION_TOKEN_TTL_MS
              + " must be in (0, " + MAX_TASK_DELEGATION_TTL_MS + "] ms: " + taskDelegationTtlMs);
    }
    this.taskDispatchTtlMs = cConf.getLong(
        Constants.Security.Authentication.TASK_DISPATCH_TOKEN_TTL_MS,
        Constants.Security.Authentication.DEFAULT_TASK_DISPATCH_TOKEN_TTL_MS);
    if (taskDispatchTtlMs <= 0L || taskDispatchTtlMs > MAX_TASK_DISPATCH_TTL_MS) {
      throw new IllegalArgumentException(
          Constants.Security.Authentication.TASK_DISPATCH_TOKEN_TTL_MS
              + " must be in (0, " + MAX_TASK_DISPATCH_TTL_MS + "] ms: " + taskDispatchTtlMs);
    }
    this.workerType = Objects.requireNonNull(workerType, "workerType");
    this.taskWorkerManagerEnabled =
        workerType == Type.TASK_WORKER && TaskWorkerManagerUtil.isEnabled(cConf);
    this.metricsCollectionService = Objects.requireNonNull(metricsCollectionService,
        "metricsCollectionService");
    this.cipherService = Objects.requireNonNull(cipherService, "cipherService");
    this.taskDelegationTokenIssuer = taskDelegationTokenIssuer;
    this.systemAuthenticator = systemAuthenticator;
    this.callerIdentityAccessor = Objects.requireNonNull(callerIdentityAccessor,
        "callerIdentityAccessor");

    if (workerType == Type.TASK_WORKER) {
      String serviceName = taskWorkerManagerEnabled
          ? Constants.Service.TASK_WORKER_MANAGER : Constants.Service.TASK_WORKER;
      // Threshold 0 streams every request body, so HttpURLConnection can't silently resend a POST
      // (and run a task twice) if the connection breaks after the request was sent.
      HttpRequestConfig clientConfig = taskWorkerManagerEnabled
          ? new HttpRequestConfig(httpRequestConfig.getConnectTimeout(),
              httpRequestConfig.getReadTimeout(), httpRequestConfig.isVerifySSLCert(), 0)
          : httpRequestConfig;
      // TaskWorker calls NEVER use default/SystemAuthenticationContext fallback on RemoteClient.
      this.remoteClient = remoteClientFactory.createRemoteClient(serviceName,
          clientConfig, Constants.Gateway.INTERNAL_API_VERSION_3,
          new NoOpInternalAuthenticator());
      this.workerUrl = TASK_WORKER_URL;
      this.retryStrategy = RetryStrategies.fromConfiguration(cConf,
          Constants.Service.TASK_WORKER + ".");
      this.retryablePredicate = RETRYABLE_PREDICATE_TASK_WORKER;
    } else {
      if (internalAuthEnabled && systemAuthenticator == null) {
        throw new IllegalStateException(
            "SYSTEM InternalAuthenticator is required for SYSTEM_WORKER dispatch when internal "
                + "authentication is enabled");
      }
      String serviceName = Constants.Service.SYSTEM_WORKER;
      this.remoteClient = systemAuthenticator != null
          ? remoteClientFactory.createRemoteClient(serviceName, httpRequestConfig,
              Constants.Gateway.INTERNAL_API_VERSION_3, systemAuthenticator)
          : remoteClientFactory.createRemoteClient(serviceName, httpRequestConfig,
              Constants.Gateway.INTERNAL_API_VERSION_3);
      this.workerUrl = SYSTEM_WORKER_URL;
      this.retryStrategy = RetryStrategies.fromConfiguration(cConf,
          Constants.Service.SYSTEM_WORKER + ".");
      this.retryablePredicate = RETRYABLE_PREDICATE_SYSTEM_WORKER;
    }
  }

  /**
   * Sends the {@link RunnableTaskRequest} to a remote worker and returns the result.
   *
   * @param runnableTaskRequest {@link RunnableTaskRequest} with details of task
   * @return byte[] response from remote task
   * @throws Exception returned by remote task if any
   */
  public byte[] runTask(RunnableTaskRequest runnableTaskRequest) throws Exception {
    return runTask(runnableTaskRequest, TaskDelegationSpec.empty());
  }

  /**
   * Sends the {@link RunnableTaskRequest} to a remote worker with task-delegation metadata (such as
   * a single exact Git PAT secure key name).
   *
   * @param runnableTaskRequest task payload
   * @param delegationSpec delegation overrides (use {@link TaskDelegationSpec#empty()} for none)
   * @return byte[] response from remote task
   * @throws Exception returned by remote task if any
   */
  public byte[] runTask(RunnableTaskRequest runnableTaskRequest,
      TaskDelegationSpec delegationSpec) throws Exception {
    Objects.requireNonNull(runnableTaskRequest, "runnableTaskRequest");
    Objects.requireNonNull(delegationSpec, "delegationSpec");
    long startTime = System.currentTimeMillis();
    ByteBuffer requestBody = encodeTaskRequest(runnableTaskRequest);
    String resolvedTaskNamespace = workerType == Type.TASK_WORKER
        ? resolveOptionalTargetNamespace(runnableTaskRequest, delegationSpec)
        : null;

    try {
      return Retries.callWithRetries((retryContext) -> {
        try {
          String taskId = UUID.randomUUID().toString();
          HttpRequest.Builder requestBuilder = remoteClient
              .requestBuilder(HttpMethod.POST, workerUrl)
              .withBody(requestBody.duplicate())
              .addHeader(Constants.Security.Headers.TASK_ID, taskId);
          // Emit X-CDAP-Namespace on every TaskWorker dispatch (both direct and via TWM) so
          // TaskDispatchClientValidator and TaskWorkerHttpHandlerInternal bind the header to both
          // the TASK_DISPATCH ns: claim and the JSON body namespace.
          if (workerType == Type.TASK_WORKER && resolvedTaskNamespace != null) {
            requestBuilder.addHeader(
                Constants.TaskWorkerManager.HEADER_CDAP_NAMESPACE, resolvedTaskNamespace);
          }
          if (compression) {
            requestBuilder.addHeader(HttpHeaders.CONTENT_ENCODING, "gzip");
            requestBuilder.addHeader(HttpHeaders.ACCEPT_ENCODING, "gzip, deflate");
          }

          HttpRequest httpRequest = requestBuilder.build();
          HttpResponse httpResponse;
          if (workerType == Type.TASK_WORKER) {
            InternalAuthenticator perTaskAuth = buildTaskWorkerAuthenticator(
                taskId, runnableTaskRequest, delegationSpec, resolvedTaskNamespace);
            httpResponse = remoteClient.executeWithAuthenticator(httpRequest, perTaskAuth);
          } else {
            httpResponse = remoteClient.execute(httpRequest);
          }

          if (httpResponse.getResponseCode() == HttpResponseStatus.TOO_MANY_REQUESTS.code()) {
            throw new RetryableException(
                String.format("Received response code %s for %s", httpResponse.getResponseCode(),
                    runnableTaskRequest.getClassName()));
          }
          if (httpResponse.getResponseCode() != HttpURLConnection.HTTP_OK) {
            String responseBody = httpResponse.getResponseBodyAsString();
            BasicThrowable basicThrowable = null;
            try {
              basicThrowable = GSON.fromJson(responseBody, BasicThrowable.class);
            } catch (JsonSyntaxException ignored) {
              // Not a task error, such as a plain-text body; reported as ServiceException below.
            }
            if (basicThrowable == null || basicThrowable.getClassName() == null
                || basicThrowable.getStackTraces() == null) {
              throw new ServiceException(
                  String.format("Request for %s failed with status %d: %s",
                      runnableTaskRequest.getClassName(), httpResponse.getResponseCode(),
                      responseBody),
                  null, HttpResponseStatus.valueOf(httpResponse.getResponseCode()));
            }
            throw RemoteExecutionException.fromBasicThrowable(basicThrowable);
          }
          byte[] result = httpResponse.getUncompressedResponseBody();
          emitMetrics(startTime, true, runnableTaskRequest, retryContext.getRetryAttempt());
          return result;
        } catch (NoRouteToHostException e) {
          throw new RetryableException(
              String.format("Received exception %s for %s", e.getMessage(),
                  runnableTaskRequest.getClassName()));
        }
      }, retryStrategy, retryablePredicate);
    } catch (ServiceException se) {
      Exception ex = getTaskException(se);
      emitMetrics(startTime, false, runnableTaskRequest, getAttempts(ex));
      throw ex;
    } catch (Exception e) {
      emitMetrics(startTime, false, runnableTaskRequest, getAttempts(e));
      throw e;
    }
  }

  /**
   * Builds a per-request {@link InternalAuthenticator} for an untrusted {@code TaskWorker} call
   * without mutating {@link SecurityRequestContext}.
   *
   * <p>External user credentials are wrapped in a {@code w1:TW:} worker envelope bound to the
   * user ID, namespace, task ID, and expiry. Background or {@code SYSTEM}-originated tasks receive
   * a short-lived read-only {@code TASK_DELEGATION} token wrapped in {@code w1:TW:} and NEVER an
   * unwrapped or wrapped {@code SYSTEM} token. When internal auth is enabled, a short-lived
   * {@code op:run} {@code TASK_DISPATCH} caller-attestation token bound to the task ID and target
   * namespace (rejected on all control-plane endpoints) is also emitted in
   * {@code X-CDAP-Worker-Client-Token}.
   */
  private InternalAuthenticator buildTaskWorkerAuthenticator(String taskId,
      RunnableTaskRequest request, TaskDelegationSpec delegationSpec,
      @Nullable String resolvedTargetNamespace)
      throws CipherException, IOException {
    String userId = SecurityRequestContext.getUserId();
    Credential currentCredential = SecurityRequestContext.getUserCredential();
    String userIp = SecurityRequestContext.getUserIp();

    if (currentCredential != null
        && currentCredential.getType() != Credential.CredentialType.INTERNAL) {
      if (userId == null || userId.trim().isEmpty()) {
        throw new IllegalStateException(
            "User ID is required when dispatching an external user credential to TaskWorker");
      }
      if (!cipherService.isEncryptionEnabled()) {
        if (securityEnabled || internalAuthEnabled) {
          throw new IllegalStateException(
              "Credential AEAD encryption is required before dispatching user credentials to "
                  + "TaskWorker");
        }
        String headerVal = currentCredential.getType().getQualifiedName() + " "
            + currentCredential.getValue();
        return staticAuthenticator(userId, headerVal, userIp, null);
      }
      String targetNamespace = requireResolvedTargetNamespace(request, resolvedTargetNamespace);
      String workerClientTokenHeader =
          mintWorkerClientTokenHeaderIfEnabled(taskId, targetNamespace);
      long expiryMs = System.currentTimeMillis() + taskDelegationTtlMs;
      WrappedWorkerCredential wrapped = cipherService.wrapForWorker(
          WorkerScope.TASK_WORKER, userId, currentCredential,
          new WorkerWrapContext(targetNamespace, taskId, expiryMs));
      return staticAuthenticator(userId, wrapped.toHeaderValue(), userIp,
          workerClientTokenHeader);
    }

    // No external user credential on thread (background or SYSTEM caller):
    // Mint a short-lived read-only TASK_DELEGATION token wrapped in w1:TW: when internal auth is on.
    if (!internalAuthEnabled) {
      return new NoOpInternalAuthenticator();
    }
    if (callerIdentityAccessor.isRequestThread()) {
      VerifiedCaller activeCaller = callerIdentityAccessor.getVerifiedCaller().orElse(null);
      if (activeCaller == null || activeCaller.getTrustTier() != CallerTrustTier.SYSTEM) {
        throw new IllegalStateException(
            "Only verified SYSTEM callers may mint TASK_DELEGATION credentials on HTTP request "
                + "threads");
      }
    }
    if (!cipherService.isEncryptionEnabled()) {
      throw new IllegalStateException(
          "Credential AEAD encryption is required to wrap TASK_DELEGATION credentials for "
              + "TaskWorker");
    }
    if (taskDelegationTokenIssuer == null) {
      throw new IllegalStateException(
          "TaskDelegationTokenIssuer is required to dispatch background tasks to TaskWorker "
              + "when internal authentication is enabled");
    }
    String targetNamespace = requireResolvedTargetNamespace(request, resolvedTargetNamespace);
    String workerClientTokenHeader =
        mintWorkerClientTokenHeaderIfEnabled(taskId, targetNamespace);
    String oboUser = delegationSpec.getOnBehalfOfUser()
        .orElse(userId != null && !userId.trim().isEmpty() ? userId : null);
    String allowedKey = delegationSpec.getAllowedSecureKey().orElse(null);
    Credential delegationCred = taskDelegationTokenIssuer.mintTaskDelegationToken(
        taskId, targetNamespace, oboUser, allowedKey, taskDelegationTtlMs);
    String delegationUser = Constants.Security.Authentication.TASK_DELEGATION_IDENTITY;
    long expiryMs = System.currentTimeMillis() + taskDelegationTtlMs;
    WrappedWorkerCredential wrapped = cipherService.wrapForWorker(
        WorkerScope.TASK_WORKER, delegationUser, delegationCred,
        new WorkerWrapContext(targetNamespace, taskId, expiryMs));
    return staticAuthenticator(delegationUser, wrapped.toHeaderValue(), userIp,
        workerClientTokenHeader);
  }

  /**
   * Mints the {@code X-CDAP-Worker-Client-Token} header value carrying a short-lived
   * {@code op:run} {@code TASK_DISPATCH} token bound to {@code taskId} and {@code targetNamespace}
   * when internal auth is enabled, or returns {@code null} when disabled.
   */
  @Nullable
  private String mintWorkerClientTokenHeaderIfEnabled(String taskId, String targetNamespace)
      throws IOException {
    if (!internalAuthEnabled) {
      return null;
    }
    if (taskDelegationTokenIssuer == null) {
      throw new IllegalStateException(
          "TaskDelegationTokenIssuer is required to dispatch tasks to TaskWorker "
              + "when internal authentication is enabled");
    }
    Credential dispatchCred = taskDelegationTokenIssuer.mintTaskDispatchToken(
        taskId, targetNamespace, taskDispatchTtlMs);
    return dispatchCred.getType().getQualifiedName() + " " + dispatchCred.getValue();
  }

  /**
   * Creates an immutable single-request {@link InternalAuthenticator} emitting the supplied
   * identity and optional worker client attestation headers.
   */
  private InternalAuthenticator staticAuthenticator(String userId, String runtimeTokenHeader,
      @Nullable String userIp, @Nullable String workerClientTokenHeader) {
    return headerSetter -> {
      headerSetter.accept(Constants.Security.Headers.USER_ID, userId);
      headerSetter.accept(Constants.Security.Headers.RUNTIME_TOKEN, runtimeTokenHeader);
      if (userIp != null && !userIp.isEmpty()) {
        headerSetter.accept(Constants.Security.Headers.USER_IP, userIp);
      }
      if (workerClientTokenHeader != null && !workerClientTokenHeader.isEmpty()) {
        headerSetter.accept(Constants.Security.Headers.WORKER_CLIENT_TOKEN,
            workerClientTokenHeader);
      }
    };
  }

  /**
   * Resolves and validates the target namespace across {@code delegationSpec} and {@code request},
   * rejecting blank/whitespace-padded namespaces and conflicting values between the two sources.
   */
  @Nullable
  private String resolveOptionalTargetNamespace(RunnableTaskRequest request,
      TaskDelegationSpec delegationSpec) {
    String specNamespace = normalizeAndValidateNamespace(
        delegationSpec.getNamespace().orElse(null), "delegationSpec.namespace");
    String taskNamespace = normalizeAndValidateNamespace(
        getTaskNamespace(request), "runnableTaskRequest.namespace");
    if (specNamespace != null && taskNamespace != null && !specNamespace.equals(taskNamespace)) {
      throw new IllegalArgumentException(
          "Conflicting target namespaces between delegationSpec ('" + specNamespace
              + "') and RunnableTaskRequest ('" + taskNamespace + "')");
    }
    return specNamespace != null ? specNamespace : taskNamespace;
  }

  /**
   * Validates that a non-null namespace string is neither blank nor padded with whitespace.
   */
  @Nullable
  private String normalizeAndValidateNamespace(@Nullable String rawNamespace, String source) {
    if (rawNamespace == null) {
      return null;
    }
    String trimmed = rawNamespace.trim();
    if (trimmed.isEmpty() || !trimmed.equals(rawNamespace)) {
      throw new IllegalArgumentException(
          "Invalid blank or whitespace-padded target namespace from " + source);
    }
    return trimmed;
  }

  /**
   * Ensures a validated target namespace was resolved before minting an authenticated
   * {@code TaskWorker} {@code w1:TW:} envelope or {@code TASK_DELEGATION} token.
   */
  private String requireResolvedTargetNamespace(RunnableTaskRequest request,
      @Nullable String resolvedTargetNamespace) {
    if (resolvedTargetNamespace == null || resolvedTargetNamespace.isEmpty()) {
      throw new IllegalArgumentException(
          "Target namespace is required for authenticated TaskWorker dispatch of "
              + request.getClassName());
    }
    return resolvedTargetNamespace;
  }

  /**
   * Unwraps a remote task exception embedded in {@link ServiceException#getJsonDetails()}, if any.
   */
  private Exception getTaskException(ServiceException e) {
    if (e.getJsonDetails() == null) {
      return e;
    }
    try {
      BasicThrowable basicThrowable = GSON.fromJson(e.getJsonDetails(), BasicThrowable.class);
      return RemoteExecutionException.fromBasicThrowable(basicThrowable);
    } catch (JsonSyntaxException jse) {
      e.addSuppressed(jse);
      return e;
    }
  }

  /**
   * Extracts the retry attempt count attached to {@code e} as a suppressed
   * {@link RetryCountProvider}.
   */
  private int getAttempts(Exception e) {
    Throwable[] suppressed = e.getSuppressed();
    for (Throwable t : suppressed) {
      if (t instanceof RetryCountProvider) {
        return ((RetryCountProvider) t).getRetries();
      }
    }
    return 0;
  }

  private void emitMetrics(long startTime, boolean success, RunnableTaskRequest runnableTaskRequest,
      int attempts) {
    String taskClass = getTaskClassName(runnableTaskRequest);
    Map<String, String> metricTags = new HashMap<>();
    metricTags.put(Constants.Metrics.Tag.CLASS, taskClass);
    metricTags.put(Constants.Metrics.Tag.STATUS, success ? "success" : "failure");
    metricTags.put(Constants.Metrics.Tag.TRIES, String.valueOf(attempts));
    metricsCollectionService.getContext(metricTags)
        .increment(Constants.Metrics.TaskWorker.CLIENT_REQUEST_COUNT, 1L);
    metricsCollectionService.getContext(metricTags)
        .gauge(Constants.Metrics.TaskWorker.CLIENT_REQUEST_LATENCY_MS,
            System.currentTimeMillis() - startTime);
  }

  private String getTaskClassName(RunnableTaskRequest runnableTaskRequest) {
    if (runnableTaskRequest.getParam() == null
        || runnableTaskRequest.getParam().getEmbeddedTaskRequest() == null) {
      return runnableTaskRequest.getClassName();
    }
    return runnableTaskRequest.getParam().getEmbeddedTaskRequest().getClassName();
  }

  @Nullable
  private String getTaskNamespace(RunnableTaskRequest runnableTaskRequest) {
    if (runnableTaskRequest.getParam() == null
        || runnableTaskRequest.getParam().getEmbeddedTaskRequest() == null) {
      return runnableTaskRequest.getNamespace();
    }
    // System app tasks carry the real namespace on the embedded request; never fall back to the
    // outer wrapper's "system" namespace if the embedded task omits a namespace.
    return runnableTaskRequest.getParam().getEmbeddedTaskRequest().getNamespace();
  }

  private ByteBuffer encodeTaskRequest(RunnableTaskRequest request) throws IOException {
    ExposedByteArrayOutputStream bos = new ExposedByteArrayOutputStream();
    try (Writer writer = new OutputStreamWriter(compression ? new GZIPOutputStream(bos) : bos,
        StandardCharsets.UTF_8)) {
      GSON.toJson(request, writer);
    }
    return bos.toByteBuffer();
  }

  /**
   * Worker pool target type for remote task execution.
   */
  public enum Type {
    SYSTEM_WORKER,
    TASK_WORKER
  }
}
