/*
 * Copyright © 2020 Cask Data, Inc.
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

package io.cdap.cdap.internal.app.runtime.monitor;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.MoreObjects;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.google.gson.JsonParseException;
import com.google.inject.Inject;
import io.cdap.cdap.api.security.AccessException;
import io.cdap.cdap.api.service.ServiceUnavailableException;
import io.cdap.cdap.app.guice.ClusterMode;
import io.cdap.cdap.common.BadRequestException;
import io.cdap.cdap.common.GoneException;
import io.cdap.cdap.common.NotFoundException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.InternalCallAuthorizer;
import io.cdap.cdap.common.security.auth.VerifiedCaller;
import io.cdap.cdap.internal.app.runtime.ProgramOptionConstants;
import io.cdap.cdap.internal.app.runtime.SystemArguments;
import io.cdap.cdap.internal.app.store.AppMetadataStore;
import io.cdap.cdap.internal.app.store.RunRecordDetail;
import io.cdap.cdap.internal.tethering.runtime.spi.provisioner.TetheringProvisioner;
import io.cdap.cdap.logging.gateway.handlers.ProgramRunRecordFetcher;
import io.cdap.cdap.proto.ProgramRunCluster;
import io.cdap.cdap.proto.ProgramRunClusterStatus;
import io.cdap.cdap.proto.ProgramRunStatus;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.proto.id.ApplicationId;
import io.cdap.cdap.proto.id.ProfileId;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.cdap.security.authorization.AuthorizationUtil;
import io.cdap.cdap.security.impersonation.SecurityUtil;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authentication.UnauthenticatedException;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import io.cdap.cdap.spi.data.transaction.TransactionRunner;
import io.cdap.cdap.spi.data.transaction.TransactionRunners;
import io.netty.handler.codec.http.HttpRequest;
import java.io.IOException;
import java.util.Collections;
import java.util.EnumSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A {@link RuntimeRequestValidator} implementation that trusts verified caller trust tiers and run
 * bindings enforced via {@link InternalCallAuthorizer} when internal auth is enabled, validates
 * {@code RUNTIME} run ownership, execution mode, and {@link RuntimeScopes}, and checks run
 * liveness against the runtime metadata table.
 */
public final class DirectRuntimeRequestValidator implements RuntimeRequestValidator {

  private static final Logger LOG = LoggerFactory.getLogger(DirectRuntimeRequestValidator.class);
  private static final Set<CallerTrustTier> ALLOWED_TIERS =
      EnumSet.of(CallerTrustTier.SYSTEM, CallerTrustTier.RUNTIME);

  private final boolean internalAuthEnabled;
  private final TransactionRunner txRunner;
  private final ProgramRunRecordFetcher runRecordFetcher;
  private final LoadingCache<ProgramRunId, RunLookupResult> programRunsCache;
  private final AccessEnforcer accessEnforcer;
  private final AuthenticationContext authenticationContext;
  private final RuntimeValidationReporter validationReporter;
  private final InternalCallAuthorizer internalCallAuthorizer;

  /**
   * Constructs a {@link DirectRuntimeRequestValidator}.
   *
   * @param cConf cluster configuration
   * @param txRunner transaction runner for reading local runtime metadata
   * @param runRecordFetcher fallback remote run-record fetcher
   * @param accessEnforcer access enforcer used when internal auth is disabled
   * @param authenticationContext authentication context used when internal auth is disabled
   * @param validationReporter reporter tracking runtime token validation failures
   * @param internalCallAuthorizer authorizer enforcing {@code SYSTEM} or {@code RUNTIME} callers
   */
  @Inject
  DirectRuntimeRequestValidator(CConfiguration cConf, TransactionRunner txRunner,
      ProgramRunRecordFetcher runRecordFetcher,
      AccessEnforcer accessEnforcer, AuthenticationContext authenticationContext,
      RuntimeValidationReporter validationReporter,
      InternalCallAuthorizer internalCallAuthorizer) {
    this.internalAuthEnabled = SecurityUtil.isInternalAuthEnabled(cConf);
    this.txRunner = Objects.requireNonNull(txRunner, "txRunner");
    this.runRecordFetcher = Objects.requireNonNull(runRecordFetcher, "runRecordFetcher");
    this.accessEnforcer = accessEnforcer;
    this.authenticationContext = authenticationContext;
    this.validationReporter = Objects.requireNonNull(validationReporter, "validationReporter");
    this.internalCallAuthorizer = Objects.requireNonNull(internalCallAuthorizer,
        "internalCallAuthorizer");

    // Configure the cache with expiry the poll time.
    // This helps reduce the actual lookup for a burst of requests within one poll interval,
    // but not to keep it too long so that data becomes stale.
    // LoadingCache single-flights concurrent cold lookups so duplicate local inserts are avoided;
    // results that must not be cached (NOT_LAUNCHED) are removed by identity right after load.
    long pollTimeMillis = cConf.getLong(Constants.RuntimeMonitor.POLL_TIME_MS);
    this.programRunsCache = CacheBuilder.newBuilder()
        .expireAfterWrite(pollTimeMillis, TimeUnit.MILLISECONDS)
        .build(new CacheLoader<ProgramRunId, RunLookupResult>() {
          @Override
          public RunLookupResult load(ProgramRunId programRunId) throws Exception {
            return loadRun(programRunId);
          }
        });
  }

  @Override
  public ValidatedRuntimeRequest validate(ProgramRunId programRunId, HttpRequest request)
      throws BadRequestException, AccessException, GoneException {
    if (!internalAuthEnabled) {
      accessEnforcer.enforce(programRunId, authenticationContext.getPrincipal(),
          StandardPermission.GET);
      RunLookupResult urlRunResult = lookupForRequest(programRunId);
      ProgramRunInfo runInfo = requireActiveForRequest(programRunId, urlRunResult);
      return ValidatedRuntimeRequest.system(runInfo);
    }

    VerifiedCaller caller = internalCallAuthorizer.requireTier(ALLOWED_TIERS);
    if (caller.getTrustTier() == CallerTrustTier.SYSTEM) {
      RunLookupResult urlRunResult = lookupForRequest(programRunId);
      ProgramRunInfo runInfo = requireActiveForRequest(programRunId, urlRunResult);
      return ValidatedRuntimeRequest.system(runInfo);
    }
    ProgramRunId boundRunId = caller.getBoundRunId().orElse(null);
    if (boundRunId == null) {
      throw new UnauthenticatedException(
          "Runtime caller is missing a verified bound program run id");
    }
    return validateVerifiedRuntimeRun(programRunId, request, boundRunId);
  }

  @Override
  public Optional<ProgramRunId> getTopLevelRun(ProgramRunId programRunId) {
    if (!RuntimeMonitors.isWellFormed(programRunId)) {
      return Optional.empty();
    }
    RunLookupResult cached = programRunsCache.getIfPresent(programRunId);
    if (cached != null
        && cached.getState() != LookupState.NOT_FOUND
        && cached.getState() != LookupState.NOT_LAUNCHED) {
      return Optional.ofNullable(cached.getTopLevelRun());
    }
    // Load directly so getTopLevelRun neither reuses a cached NOT_FOUND answer nor leaves a
    // NOT_FOUND or NOT_LAUNCHED entry in the shared cache.
    RunLookupResult loaded;
    try {
      loaded = loadRun(programRunId);
    } catch (Exception e) {
      throw new ServiceUnavailableException(Constants.Service.RUNTIME, e);
    }
    if (loaded.getState() == LookupState.NOT_FOUND) {
      return Optional.empty();
    }
    if (loaded.getState() == LookupState.NOT_LAUNCHED) {
      if (cached != null) {
        programRunsCache.asMap().remove(programRunId, cached);
      }
      return Optional.ofNullable(loaded.getTopLevelRun());
    }
    programRunsCache.put(programRunId, loaded);
    return Optional.ofNullable(loaded.getTopLevelRun());
  }

  /**
   * Validates run liveness, execution mode, URL/inner-run ownership, and persisted
   * {@link RuntimeScopes} for a cryptographically verified {@code RUNTIME} caller bound to
   * {@code tokenRunId}.
   */
  private ValidatedRuntimeRequest validateVerifiedRuntimeRun(ProgramRunId urlRunId,
      HttpRequest request, ProgramRunId tokenRunId)
      throws BadRequestException, AccessException, GoneException {
    RunLookupResult tokenRunResult = lookupForRequest(tokenRunId);
    ProgramRunInfo tokenRunInfo = requireActiveForRequest(tokenRunId, tokenRunResult);
    if (tokenRunResult.isDisallowedExecutionMode()) {
      throw new UnauthorizedException(
          "Program run " + tokenRunId + " is not permitted to use the Runtime Server");
    }

    if (!RuntimeMonitors.isWellFormed(urlRunId)) {
      throw new BadRequestException("Program run " + urlRunId + " is not valid");
    }

    ProgramRunInfo runInfo;
    if (isSameRunExceptVersion(urlRunId, tokenRunId)) {
      // Do not look up urlRunId so -SNAPSHOT URLs do not cause an extra lookup or local record.
      runInfo = tokenRunInfo;
    } else {
      ProgramType urlType = urlRunId.getType();
      boolean canBeInnerRun = tokenRunId.getType() == ProgramType.WORKFLOW
          && (urlType == ProgramType.SPARK || urlType == ProgramType.MAPREDUCE)
          && urlRunId.getParent().getParent().equals(tokenRunId.getParent().getParent());
      if (!canBeInnerRun) {
        reportUrlMismatch(urlRunId, tokenRunId, request);
      }
      RunLookupResult urlRunResult = lookupForRequest(urlRunId);
      runInfo = requireActiveForRequest(urlRunId, urlRunResult);
      if (canBeInnerRun && !tokenRunId.equals(urlRunResult.getTopLevelRun())) {
        reportUrlMismatch(urlRunId, tokenRunId, request);
      }
    }

    if (tokenRunResult.getRuntimeScopes() == null) {
      if (validationReporter.reportFailure(RuntimeValidationFailure.MISSING_SCOPES, tokenRunId,
          Constants.Service.RUNTIME, request.method().name(), stripQuery(request.uri()))) {
        throw new RuntimeTokenRefusedException(RuntimeValidationFailure.MISSING_SCOPES,
            "Program run " + tokenRunId + " has no runtime scopes");
      }
    }
    return ValidatedRuntimeRequest.runtimeToken(
        runInfo, tokenRunId, tokenRunResult.getRuntimeScopes());
  }

  private void reportUrlMismatch(ProgramRunId urlRunId, ProgramRunId tokenRunId,
      HttpRequest request) throws RuntimeTokenRefusedException {
    if (validationReporter.reportFailure(RuntimeValidationFailure.URL_MISMATCH, tokenRunId,
        Constants.Service.RUNTIME, request.method().name(), stripQuery(request.uri()))) {
      throw new RuntimeTokenRefusedException(RuntimeValidationFailure.URL_MISMATCH,
          "Program run " + urlRunId + " does not belong to token run " + tokenRunId);
    }
  }

  @VisibleForTesting
  static boolean isSameRunExceptVersion(ProgramRunId first, ProgramRunId second) {
    return first.getParent().isSameProgramExceptVersion(second.getParent())
        && first.getRun().equals(second.getRun());
  }

  private RunLookupResult lookupForRequest(ProgramRunId programRunId) throws BadRequestException {
    if (!RuntimeMonitors.isWellFormed(programRunId)) {
      throw new BadRequestException("Program run " + programRunId + " is not valid");
    }
    RunLookupResult result;
    try {
      result = programRunsCache.get(programRunId);
    } catch (Exception e) {
      throw new ServiceUnavailableException(Constants.Service.RUNTIME, e);
    }
    if (result.getState() == LookupState.NOT_LAUNCHED) {
      // Remove by object identity so a concurrently loaded cacheable entry is never evicted.
      programRunsCache.asMap().remove(programRunId, result);
    }
    return result;
  }

  private static ProgramRunInfo requireActiveForRequest(ProgramRunId programRunId,
      RunLookupResult result) throws BadRequestException, GoneException {
    switch (result.getState()) {
      case ACTIVE:
        return result.getProgramRunInfo();
      case FINISHED_LOCAL:
        ProgramRunInfo finishedInfo = result.getProgramRunInfo();
        throw new GoneException(String.format("Program run %s status is %s",
            programRunId, finishedInfo.getProgramRunStatus()));
      case NOT_FOUND:
      case NOT_LAUNCHED:
      case FINISHED_FETCHED:
      default:
        throw new BadRequestException("Program run " + programRunId + " is not valid");
    }
  }

  private RunLookupResult loadRun(ProgramRunId programRunId) throws Exception {
    if (internalAuthEnabled) {
      return AuthorizationUtil.callAsSystem(() -> doLoadRun(programRunId));
    }
    return doLoadRun(programRunId);
  }

  private RunLookupResult doLoadRun(ProgramRunId programRunId) throws Exception {
    try {
      RunRecordDetail runRecord = TransactionRunners.run(txRunner, context -> {
        return AppMetadataStore.create(context).getRun(programRunId);
      }, IOException.class);
      if (runRecord != null) {
        return classifyRunRecord(runRecord, false);
      }
      // If it is not found in the local store, which should be very rare, try to fetch the run record remotely.
      LOG.info("Remotely fetching program run details for {}", programRunId);
      runRecord = runRecordFetcher.getRunRecordMeta(programRunId);
      RunLookupResult result = classifyRunRecord(runRecord, true);
      if (result.getState() == LookupState.ACTIVE) {
        insertRunRecord(programRunId, runRecord);
      }
      return result;
    } catch (NotFoundException e) {
      return RunLookupResult.notFound();
    }
  }

  private RunLookupResult classifyRunRecord(RunRecordDetail runRecord, boolean fetched) {
    ProgramRunId topLevelRun = extractTopLevelRun(runRecord);
    Map<String, String> systemArgs = runRecord.getSystemArgs();
    boolean disallowedExecutionMode = isDisallowedRuntimeServerExecutionMode(systemArgs);
    String rawScopes = systemArgs.get(ProgramOptionConstants.RUNTIME_SCOPES);
    RuntimeScopes runtimeScopes = parseRuntimeScopes(runRecord.getProgramRunId(), rawScopes);

    ProgramRunStatus status = runRecord.getStatus();
    if (status.isEndState()) {
      LookupState state = fetched ? LookupState.FINISHED_FETCHED : LookupState.FINISHED_LOCAL;
      return new RunLookupResult(state, buildRunInfo(runRecord), topLevelRun,
          disallowedExecutionMode, runtimeScopes);
    }

    ProgramRunCluster cluster = runRecord.getCluster();
    if (status == ProgramRunStatus.PENDING
        || (cluster != null && cluster.getStatus() == ProgramRunClusterStatus.PROVISIONING)) {
      return new RunLookupResult(LookupState.NOT_LAUNCHED, null, topLevelRun,
          disallowedExecutionMode, runtimeScopes);
    }

    return new RunLookupResult(LookupState.ACTIVE, buildRunInfo(runRecord), topLevelRun,
        disallowedExecutionMode, runtimeScopes);
  }

  /**
   * Returns {@code true} if {@code systemArgs} indicates an {@code ON_PREMISE}, {@code NATIVE}, or
   * {@code TETHERING} run that must never call the Runtime Server directly.
   */
  private static boolean isDisallowedRuntimeServerExecutionMode(Map<String, String> systemArgs) {
    if (systemArgs == null || systemArgs.isEmpty()) {
      return false;
    }
    String clusterMode = systemArgs.get(ProgramOptionConstants.CLUSTER_MODE);
    if (ClusterMode.ON_PREMISE.name().equalsIgnoreCase(clusterMode)) {
      return true;
    }
    String profileName = systemArgs.get(SystemArguments.PROFILE_NAME);
    if (ProfileId.NATIVE.getScopedName().equals(profileName)) {
      return true;
    }
    return TetheringProvisioner.TETHERING_NAME.equals(
        SystemArguments.getProfileProvisioner(systemArgs));
  }

  private static ProgramRunId extractTopLevelRun(RunRecordDetail runRecord) {
    ProgramRunId runId = runRecord.getProgramRunId();
    Map<String, String> systemArgs = runRecord.getSystemArgs();
    String workflowName = systemArgs.get(ProgramOptionConstants.WORKFLOW_NAME);
    String workflowRun = systemArgs.get(ProgramOptionConstants.WORKFLOW_RUN_ID);
    if (workflowName == null || workflowRun == null) {
      return runId;
    }
    try {
      ApplicationId appId = runId.getParent().getParent();
      ProgramRunId parentWorkflowRunId =
          new ProgramRunId(appId, ProgramType.WORKFLOW, workflowName, workflowRun);
      return RuntimeMonitors.isWellFormed(parentWorkflowRunId) ? parentWorkflowRunId : runId;
    } catch (Exception e) {
      LOG.debug("Ignoring malformed parent workflow coordinates for run {}: workflow={}, run={}",
          runId, workflowName, workflowRun, e);
      return runId;
    }
  }

  @Nullable
  private static RuntimeScopes parseRuntimeScopes(ProgramRunId runId, @Nullable String rawScopes) {
    if (rawScopes == null) {
      return null;
    }
    try {
      return RuntimeScopes.fromJson(rawScopes);
    } catch (JsonParseException e) {
      LOG.warn("Failed to parse {} for program run {}",
          ProgramOptionConstants.RUNTIME_SCOPES, runId, e);
      return null;
    }
  }

  private static ProgramRunInfo buildRunInfo(RunRecordDetail runRecord) {
    ProgramRunStatus programRunStatus = runRecord.getStatus();
    if (programRunStatus != ProgramRunStatus.STOPPING) {
      return new ProgramRunInfo(programRunStatus);
    }
    // For stopping state, encode the termination timestamp in seconds
    long terminateTs = Optional.ofNullable(runRecord.getTerminateTs()).orElse(Long.MAX_VALUE);
    return new ProgramRunInfo(terminateTs);
  }

  /**
   * Inserts an active fetched {@link RunRecordDetail} for the program run into the runtime store.
   */
  private void insertRunRecord(ProgramRunId programRunId, RunRecordDetail runRecord) {
    try {
      TransactionRunners.run(txRunner, context -> {
        AppMetadataStore store = AppMetadataStore.create(context);
        // Strip off user args and trim down system args as runtime only needs the run status for validation purpose.
        // User and system args could be large and store them in local store can lead to unnecessary storage
        // and processing overhead.
        store.recordProgramProvisioning(programRunId, Collections.emptyMap(),
            RuntimeMonitors.trimSystemArgs(runRecord.getSystemArgs()),
            runRecord.getSourceId(), runRecord.getArtifactId());
        store.recordProgramProvisioned(programRunId, 1, runRecord.getSourceId());
        store.recordProgramStart(programRunId, null, runRecord.getSystemArgs(),
            runRecord.getSourceId());
        if (runRecord.getStatus() == ProgramRunStatus.STARTING) {
          return;
        }
        store.recordProgramRunning(programRunId,
            MoreObjects.firstNonNull(runRecord.getRunTs(), System.currentTimeMillis()),
            null, runRecord.getSourceId());
        switch (runRecord.getStatus()) {
          case SUSPENDED:
            store.recordProgramSuspend(programRunId, runRecord.getSourceId(),
                MoreObjects.firstNonNull(runRecord.getSuspendTs(), System.currentTimeMillis()));
            break;
          case STOPPING:
            store.recordProgramStopping(programRunId, runRecord.getSourceId(),
                MoreObjects.firstNonNull(runRecord.getStoppingTs(), System.currentTimeMillis()),
                // if terminate timestamp is null we will shut down gracefully
                MoreObjects.firstNonNull(runRecord.getTerminateTs(), Long.MAX_VALUE));
            break;
          default:
            break;
        }
      }, IOException.class);
    } catch (Exception e) {
      // Don't throw if failed to update to the store. It doesn't affect normal operation.
      LOG.warn("Failed to update runtime store for program run {} with {}", programRunId, runRecord,
          e);
    }
  }

  private static String stripQuery(@Nullable String uri) {
    if (uri == null) {
      return "";
    }
    int cut = uri.length();
    int queryIdx = uri.indexOf('?');
    if (queryIdx >= 0) {
      cut = Math.min(cut, queryIdx);
    }
    int fragmentIdx = uri.indexOf('#');
    if (fragmentIdx >= 0) {
      cut = Math.min(cut, fragmentIdx);
    }
    return uri.substring(0, cut);
  }

  private enum LookupState {
    NOT_FOUND,
    NOT_LAUNCHED,
    ACTIVE,
    FINISHED_LOCAL,
    FINISHED_FETCHED
  }

  private static final class RunLookupResult {

    private final LookupState state;
    @Nullable
    private final ProgramRunInfo programRunInfo;
    @Nullable
    private final ProgramRunId topLevelRun;
    private final boolean disallowedExecutionMode;
    @Nullable
    private final RuntimeScopes runtimeScopes;

    private RunLookupResult(LookupState state, @Nullable ProgramRunInfo programRunInfo,
        @Nullable ProgramRunId topLevelRun, boolean disallowedExecutionMode,
        @Nullable RuntimeScopes runtimeScopes) {
      this.state = state;
      this.programRunInfo = programRunInfo;
      this.topLevelRun = topLevelRun;
      this.disallowedExecutionMode = disallowedExecutionMode;
      this.runtimeScopes = runtimeScopes;
    }

    static RunLookupResult notFound() {
      return new RunLookupResult(LookupState.NOT_FOUND, null, null, false, null);
    }

    LookupState getState() {
      return state;
    }

    @Nullable
    ProgramRunInfo getProgramRunInfo() {
      return programRunInfo;
    }

    @Nullable
    ProgramRunId getTopLevelRun() {
      return topLevelRun;
    }

    boolean isDisallowedExecutionMode() {
      return disallowedExecutionMode;
    }

    @Nullable
    RuntimeScopes getRuntimeScopes() {
      return runtimeScopes;
    }
  }
}
