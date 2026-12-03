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

package io.cdap.cdap.internal.app.runtime.monitor;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Strings;
import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ListMultimap;
import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.google.gson.JsonParser;
import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.cdap.cdap.api.dataset.lib.FileSet;
import io.cdap.cdap.api.dataset.lib.FileSetProperties;
import io.cdap.cdap.api.dataset.lib.KeyValueTable;
import io.cdap.cdap.api.dataset.lib.PartitionedFileSet;
import io.cdap.cdap.api.dataset.lib.TimePartitionedFileSet;
import io.cdap.cdap.api.dataset.table.Table;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.internal.remote.RemoteClient;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.data2.dataset2.lib.external.ExternalDataset;
import io.cdap.cdap.proto.DatasetInstanceConfiguration;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramRunId;
import io.cdap.cdap.security.authorization.AuthorizationUtil;
import io.cdap.cdap.security.impersonation.SecurityUtil;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import io.cdap.common.http.HttpMethod;
import io.cdap.common.http.HttpRequest;
import io.cdap.common.http.HttpRequestConfig;
import io.cdap.common.http.HttpResponse;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.io.StringReader;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.annotation.Nullable;
import org.apache.twill.common.Threads;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Callback API allowlist for {@code RUNTIME}-token requests routed by the Runtime Service.
 *
 * <p>Loads the bundled allowlist from {@value #BUNDLED_ALLOWLIST_RESOURCE} and dynamically loads
 * extra rules from App-Fabric's internal allowlist endpoint. Malformed paths and protected
 * App-Fabric paths (on {@code appfabric} or its alias {@code secure.store.service}) are always
 * denied immediately without loading extra rules. Requests matched by a bundled rule on method and
 * path — whether allowed (including {@code DATASET_PUT} requests, whose body check cannot be
 * weakened by extra rules, and bundled rules on otherwise-forbidden services such as
 * {@code log.saver}) or denied by the bundled rule's namespace, application, scope, or
 * {@code DATASET_DELETE} checks — return immediately in every state without blocking on
 * extra-rule loads, triggering a background reload only when an already-loaded snapshot is stale.
 * Unmatched requests to forbidden internal services are also denied immediately without loading
 * extra rules. Only requests that no bundled rule matches wait on the
 * extra-rules load: until the first successful load, loading (fetch, parse, and validate) runs
 * synchronously on the calling thread at most once every 5 seconds and a failed load reports the
 * allowlist as unavailable; after the first successful load, reloads happen lazily on a single
 * background daemon thread when {@code match} observes a snapshot at least 60 seconds old,
 * returning the current snapshot immediately without blocking, or synchronously on the calling
 * thread once the snapshot is at least 120 seconds old (hard maximum age).
 * A failed reload keeps the last good rules until the next attempt 60 seconds later. Extra rules
 * must name captures after {@code namespaces} or {@code contexts} as {@code {namespace}} and after
 * {@code apps} as {@code {app}}, cannot use a literal namespace other than {@code system} after
 * {@code namespaces} or {@code contexts}, cannot skip run scoping ({@code namespaceRule=NONE} or
 * {@code applicationRule=NONE} on captured paths), must pair {@code applicationRule=RUN} with
 * {@code namespaceRule=RUN} and place {@code apps/{app}} directly after
 * {@code namespaces/{namespace}} or {@code contexts/{namespace}}, and cannot overlap any
 * restricted bundled rule for any HTTP method
 * under any alias service name or versioned user-service path form. By design, sibling endpoints
 * on non-overlapping paths, a capture in a keyword segment position followed by a literal
 * namespace on a new non-overlapping path, and the literal {@code system} namespace on a
 * non-overlapping path are treated as explicit grants.
 *
 * <p>For dataset creation ({@code DATASET_PUT}), allows {@link ExternalDataset} registrations,
 * allowlisted built-in system dataset types ({@link Table}, {@link KeyValueTable},
 * {@link FileSet}, {@link PartitionedFileSet}, {@link TimePartitionedFileSet}), and workflow-local
 * datasets ({@code <name>.<runId>}) in the run's namespace, while rejecting custom types on
 * non-local names, external/existing-location FileSet properties, and unsafe {@code base.path}
 * values.
 */
@Singleton
final class RuntimeCallbackAllowlist {

  static final String BUNDLED_ALLOWLIST_RESOURCE = "runtime-callback-allowlist.json";
  @VisibleForTesting
  static final long REFRESH_INTERVAL_MS = TimeUnit.SECONDS.toMillis(60);
  @VisibleForTesting
  static final long INITIAL_RETRY_INTERVAL_MS = TimeUnit.SECONDS.toMillis(5);
  @VisibleForTesting
  static final long HARD_MAX_AGE_MS = REFRESH_INTERVAL_MS * 2;
  @VisibleForTesting
  static final int MAX_EXTRA_RULES = 100;
  @VisibleForTesting
  static final String EXTRA_RULES_SOURCE = "app-fabric";
  private static final long REFRESH_INTERVAL_NANOS =
      TimeUnit.MILLISECONDS.toNanos(REFRESH_INTERVAL_MS);
  private static final long INITIAL_RETRY_INTERVAL_NANOS =
      TimeUnit.MILLISECONDS.toNanos(INITIAL_RETRY_INTERVAL_MS);
  private static final long HARD_MAX_AGE_NANOS =
      TimeUnit.MILLISECONDS.toNanos(HARD_MAX_AGE_MS);
  private static final String EXTRA_RULES_PATH = "runtime/allowlist/extra";
  private static final int HTTP_TIMEOUT_MS = 5_000;

  private static final Logger LOG = LoggerFactory.getLogger(RuntimeCallbackAllowlist.class);
  private static final Gson GSON = new Gson();
  private static final Set<String> ALLOWED_RULE_KEYS = ImmutableSet.of(
      "service", "methods", "pathTemplate", "namespaceRule", "applicationRule", "bodyRule",
      "scopeKind");
  private static final Set<String> SUPPORTED_METHODS = ImmutableSet.of(
      "GET", "POST", "PUT", "DELETE");
  private static final Set<String> BODY_METHODS = ImmutableSet.of("PUT", "POST");
  private static final Set<String> ALLOWED_SYSTEM_DATASET_TYPES = ImmutableSet.of(
      Table.TYPE,
      Table.class.getName(),
      KeyValueTable.TYPE,
      KeyValueTable.class.getName(),
      FileSet.TYPE,
      FileSet.class.getName(),
      PartitionedFileSet.TYPE,
      PartitionedFileSet.class.getName(),
      TimePartitionedFileSet.TYPE,
      TimePartitionedFileSet.class.getName());
  private static final List<String> FORBIDDEN_FILESET_PROPERTY_SUFFIXES = ImmutableList.of(
      FileSetProperties.DATA_EXTERNAL,
      FileSetProperties.DATA_USE_EXISTING,
      FileSetProperties.DATA_POSSESS_EXISTING);
  private static final Set<String> FORBIDDEN_EXTRA_RULE_SERVICES = ImmutableSet.of(
      Constants.Service.SYSTEM_WORKER,
      Constants.Service.TASK_WORKER,
      Constants.Service.TASK_WORKER_MANAGER,
      Constants.Service.MESSAGING_SERVICE,
      Constants.Service.INTERNAL_ROUTER,
      Constants.Service.RUNTIME,
      Constants.Service.GATEWAY,
      Constants.Service.AUTHENTICATION,
      Constants.Service.EXTERNAL_AUTHENTICATION,
      Constants.Service.PREVIEW_HTTP,
      Constants.Service.SUPPORT_BUNDLE_SERVICE,
      Constants.Service.ARTIFACT_LOCALIZER,
      Constants.Service.ARTIFACT_CACHE,
      Constants.Service.ARTIFACT_CACHE_SERVICE,
      Constants.Service.TRANSACTION,
      Constants.Service.TRANSACTION_HTTP,
      Constants.Service.DATASET_EXECUTOR,
      Constants.Service.MASTER_SERVICES,
      Constants.Service.APP_FABRIC_PROCESSOR,
      Constants.Service.METRICS,
      Constants.Service.METRICS_PROCESSOR,
      Constants.Service.SYSTEM_METRICS_EXPORTER,
      Constants.Service.LOGSAVER,
      Constants.Service.LOG_QUERY,
      Constants.Service.LOG_BUFFER_SERVICE,
      Constants.Service.REMOTE_AGENT_SERVICE);
  private static final Set<String> APP_FABRIC_ALIAS_SERVICES = ImmutableSet.of(
      Constants.Service.APP_FABRIC_HTTP,
      Constants.Service.SECURE_STORE_SERVICE);
  private static final List<List<String>> FORBIDDEN_APP_FABRIC_PREFIXES = ImmutableList.of(
      ImmutableList.of("v3Internal", "location"),
      ImmutableList.of("v1", "execute"),
      ImmutableList.of("v3Internal", "previews"));

  private final Callable<String> extraRulesFetcher;
  private final Ticker ticker;
  private final Executor refreshExecutor;
  private final Logger logger;
  private final boolean kerberosEnabled;
  private final Object refreshLock = new Object();
  private final AtomicBoolean refreshInFlight = new AtomicBoolean();
  @Nullable
  private volatile RulesSnapshot rulesSnapshot;
  @Nullable
  private volatile String lastWarnedExtraRulesJson;

  private enum NamespaceRule {
    NONE,
    RUN,
    RUN_OR_SYSTEM
  }

  private enum ApplicationRule {
    NONE,
    RUN
  }

  private enum BodyRule {
    NONE,
    DATASET_PUT,
    DATASET_DELETE
  }

  private enum ScopeKind {
    NONE(null, null),
    SECRET(RuntimeValidationFailure.SECRET, RuntimeScopeAdmission.DYNAMIC_SECRET, "name"),
    CONNECTION(RuntimeValidationFailure.CONNECTION, RuntimeScopeAdmission.WILDCARD_CONNECTION,
        "connection"),
    OAUTH(RuntimeValidationFailure.OAUTH, RuntimeScopeAdmission.WILDCARD_OAUTH,
        "provider", "credential");

    @Nullable
    private final RuntimeValidationFailure failure;
    @Nullable
    private final RuntimeScopeAdmission admission;
    private final List<String> requiredCaptures;

    ScopeKind(@Nullable RuntimeValidationFailure failure,
        @Nullable RuntimeScopeAdmission admission, String... requiredCaptures) {
      this.failure = failure;
      this.admission = admission;
      this.requiredCaptures = ImmutableList.copyOf(requiredCaptures);
    }
  }

  @Inject
  RuntimeCallbackAllowlist(CConfiguration cConf, RemoteClientFactory remoteClientFactory) {
    this(cConf, createRemoteFetcher(remoteClientFactory), Ticker.systemTicker(),
        createDefaultRefreshExecutor(), LOG);
  }

  @VisibleForTesting
  RuntimeCallbackAllowlist(CConfiguration cConf) {
    this(cConf, () -> "[]", Ticker.systemTicker(), Runnable::run, LOG);
  }

  @VisibleForTesting
  RuntimeCallbackAllowlist(CConfiguration cConf, Callable<String> extraRulesFetcher,
      Ticker ticker, Logger logger) {
    this(cConf, extraRulesFetcher, ticker, Runnable::run, logger);
  }

  @VisibleForTesting
  RuntimeCallbackAllowlist(CConfiguration cConf, Callable<String> extraRulesFetcher,
      Ticker ticker, Executor refreshExecutor, Logger logger) {
    this.extraRulesFetcher = Objects.requireNonNull(extraRulesFetcher, "extraRulesFetcher");
    this.ticker = Objects.requireNonNull(ticker, "ticker");
    this.refreshExecutor = Objects.requireNonNull(refreshExecutor, "refreshExecutor");
    this.logger = Objects.requireNonNull(logger, "logger");
    this.kerberosEnabled = SecurityUtil.isKerberosEnabled(cConf);
  }

  /**
   * Returns {@code true} if {@code service} is in the immutable forbidden-service floor that
   * extra allowlist rules may never open.
   */
  static boolean isForbiddenService(@Nullable String service) {
    return service != null
        && FORBIDDEN_EXTRA_RULE_SERVICES.contains(service.trim().toLowerCase(Locale.ROOT));
  }

  /**
   * Returns {@code true} if at least one bundled allowlist rule targets {@code service}.
   */
  boolean hasBundledService(@Nullable String service) {
    return service != null && BundledRulesHolder.SERVICES.contains(service);
  }

  /**
   * Availability of a target service for runtime callback routing.
   */
  enum ServiceAvailability {
    ALLOWED,
    DISALLOWED,
    ALLOWLIST_UNAVAILABLE
  }

  /**
   * Checks whether {@code service} is allowed by bundled rules or loaded extra rules without
   * blocking bundled services on extra-rules loading and without loading extra rules for
   * forbidden services.
   */
  ServiceAvailability checkServiceAvailability(@Nullable String service) {
    if (service == null) {
      return ServiceAvailability.DISALLOWED;
    }
    if (BundledRulesHolder.SERVICES.contains(service)) {
      triggerBackgroundRefreshIfStale();
      return ServiceAvailability.ALLOWED;
    }
    if (isForbiddenService(service)) {
      return ServiceAvailability.DISALLOWED;
    }
    RulesSnapshot snapshot = getRulesSnapshot();
    if (!snapshot.extraRulesLoaded) {
      return ServiceAvailability.ALLOWLIST_UNAVAILABLE;
    }
    return snapshot.rulesByService.containsKey(service)
        ? ServiceAvailability.ALLOWED
        : ServiceAvailability.DISALLOWED;
  }

  /**
   * Returns {@code true} if at least one bundled or extra allowlist rule targets {@code service}.
   */
  boolean hasService(@Nullable String service) {
    return checkServiceAvailability(service) == ServiceAvailability.ALLOWED;
  }

  /**
   * Validates a JSON array of extra allowlist rules using the same parser used for the bundled
   * rules and re-serializes the validated array as compact JSON, preserving member order and
   * values. Enforces the write-path limit of at most {@value #MAX_EXTRA_RULES} rules and the
   * extra-rule safety floor (forbidding privileged services, leading captures, protected
   * App-Fabric paths including alias services, misnamed namespace/app captures, literal namespaces
   * other than {@code system}, skipped run scoping, {@code applicationRule=RUN} without
   * {@code namespaceRule=RUN} scoping {@code {app}}, and any path-shape overlap with restricted
   * bundled rules for any HTTP method under alias services or versioned user-service paths).
   *
   * @param json JSON string representing an array of allowlist rules
   * @return compact JSON string of the validated rules array
   * @throws IllegalArgumentException if {@code json} is null, not valid JSON, not a JSON array,
   *     contains an invalid or disallowed rule, or exceeds {@value #MAX_EXTRA_RULES} rules
   */
  static String validateAndNormalizeRulesJson(@Nullable String json) {
    if (json == null) {
      throw new IllegalArgumentException(
          "Runtime callback allowlist (request body) must be a JSON array");
    }
    ParsedRules parsed = parseRulesAndArray(
        new StringReader(json), "request body",
        RuntimeCallbackAllowlist::validateExtraRuleSafety);
    if (parsed.rules.size() > MAX_EXTRA_RULES) {
      throw new IllegalArgumentException(String.format(
          "Runtime callback allowlist (request body) exceeds maximum of %d rules (got %d)",
          MAX_EXTRA_RULES, parsed.rules.size()));
    }
    return GSON.toJson(parsed.array);
  }

  @VisibleForTesting
  static ExecutorService createDefaultRefreshExecutor() {
    ThreadPoolExecutor executor = new ThreadPoolExecutor(
        1, 1, REFRESH_INTERVAL_MS, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>(),
        Threads.createDaemonThreadFactory("runtime-callback-allowlist-refresh-%d")) {
      @Override
      protected void beforeExecute(Thread t, Runnable r) {
        super.beforeExecute(t, r);
        SecurityRequestContext.reset();
      }

      @Override
      protected void afterExecute(Runnable r, Throwable t) {
        try {
          SecurityRequestContext.reset();
        } finally {
          super.afterExecute(r, t);
        }
      }
    };
    executor.allowCoreThreadTimeOut(true);
    return executor;
  }

  @VisibleForTesting
  static Callable<String> createRemoteFetcher(RemoteClientFactory remoteClientFactory) {
    RemoteClient remoteClient = remoteClientFactory.createRemoteClient(
        Constants.Service.APP_FABRIC_HTTP,
        new HttpRequestConfig(HTTP_TIMEOUT_MS, HTTP_TIMEOUT_MS, false),
        Constants.Gateway.INTERNAL_API_VERSION_3);
    return () -> AuthorizationUtil.callAsSystem(() -> {
      HttpRequest request = remoteClient.requestBuilder(HttpMethod.GET, EXTRA_RULES_PATH).build();
      HttpResponse response = remoteClient.execute(request);
      if (response.getResponseCode() != HttpURLConnection.HTTP_OK) {
        throw new IOException(String.format(
            "Failed to fetch extra runtime callback allowlist rules (HTTP %d): %s",
            response.getResponseCode(), response.getResponseBodyAsString()));
      }
      return response.getResponseBodyAsString();
    });
  }

  private RulesSnapshot getRulesSnapshot() {
    RulesSnapshot current = rulesSnapshot;
    long nowNanos = ticker.read();
    if (current != null && current.isFresh(nowNanos)) {
      return current;
    }
    if (current != null && current.extraRulesLoaded && !current.isPastHardMaxAge(nowNanos)) {
      triggerBackgroundRefresh();
      return current;
    }
    return refreshSynchronously();
  }

  private void triggerBackgroundRefreshIfStale() {
    RulesSnapshot current = rulesSnapshot;
    if (current != null && current.extraRulesLoaded && !current.isFresh(ticker.read())) {
      triggerBackgroundRefresh();
    }
  }

  private RulesSnapshot refreshSynchronously() {
    synchronized (refreshLock) {
      RulesSnapshot current = rulesSnapshot;
      if (current != null && current.isFresh(ticker.read())) {
        return current;
      }
      RulesSnapshot updated = refreshRules(current);
      rulesSnapshot = updated;
      return updated;
    }
  }

  private void triggerBackgroundRefresh() {
    if (!refreshInFlight.compareAndSet(false, true)) {
      return;
    }
    try {
      refreshExecutor.execute(this::refreshInBackground);
    } catch (RuntimeException e) {
      refreshInFlight.set(false);
      logger.error("Failed to schedule background reload of extra runtime callback allowlist "
          + "rules from {}", EXTRA_RULES_SOURCE, e);
    } catch (Error e) {
      refreshInFlight.set(false);
      throw e;
    }
  }

  private void refreshInBackground() {
    try {
      refreshSynchronously();
    } catch (Error e) {
      logger.error(
          "Unexpected error reloading extra runtime callback allowlist rules from {}",
          EXTRA_RULES_SOURCE, e);
      postponeRetryAfterError();
      throw e;
    } finally {
      refreshInFlight.set(false);
    }
  }

  private void postponeRetryAfterError() {
    synchronized (refreshLock) {
      RulesSnapshot current = rulesSnapshot;
      long nowNanos = ticker.read();
      if (current != null && current.extraRulesLoaded && !current.isFresh(nowNanos)) {
        rulesSnapshot = current.restampedAt(nowNanos);
      }
    }
  }

  private RulesSnapshot refreshRules(@Nullable RulesSnapshot current) {
    try {
      String extraRulesJson = extraRulesFetcher.call();
      if (extraRulesJson == null) {
        throw new IllegalArgumentException(
            "Runtime callback allowlist (" + EXTRA_RULES_SOURCE + ") must be a JSON array");
      }
      ParsedRules parsed = parseRulesAndArray(
          new StringReader(extraRulesJson), EXTRA_RULES_SOURCE,
          RuntimeCallbackAllowlist::validateExtraRuleSafety);
      List<Rule> extraRules = parsed.rules;
      ListMultimap<String, Rule> index = buildIndex(BundledRulesHolder.RULES, extraRules);
      if (!extraRules.isEmpty()) {
        String normalizedJson = GSON.toJson(parsed.array);
        if (!normalizedJson.equals(lastWarnedExtraRulesJson)) {
          logger.warn("Loaded {} extra runtime callback allowlist rule(s) from {}",
              extraRules.size(), EXTRA_RULES_SOURCE);
          lastWarnedExtraRulesJson = normalizedJson;
        }
      } else {
        lastWarnedExtraRulesJson = null;
      }
      return new RulesSnapshot(index, true, ticker.read());
    } catch (Exception e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      if (current != null && current.extraRulesLoaded) {
        logger.error("Failed to load extra runtime callback allowlist rules from {}; "
            + "keeping last good allowlist.", EXTRA_RULES_SOURCE, e);
        return current.restampedAt(ticker.read());
      }
      logger.error("Failed to load extra runtime callback allowlist rules from {}; "
          + "using bundled rules until extra rules load.", EXTRA_RULES_SOURCE, e);
      return new RulesSnapshot(BundledRulesHolder.BY_SERVICE, false, ticker.read());
    }
  }

  private static ImmutableListMultimap<String, Rule> buildIndex(
      List<Rule> bundledRules, List<Rule> extraRules) {
    ImmutableListMultimap.Builder<String, Rule> indexBuilder = ImmutableListMultimap.builder();
    for (Rule rule : bundledRules) {
      indexBuilder.put(rule.service, rule);
    }
    for (Rule rule : extraRules) {
      indexBuilder.put(rule.service, rule);
    }
    return indexBuilder.build();
  }

  /**
   * Matches an incoming {@code RUNTIME}-token service routing request against the allowlist and,
   * when {@code runtimeScopes} is non-null, enforces per-run scope checks for scoped rules.
   *
   * <p>Validates and decodes {@code servicePath}, rejects forbidden internal services and
   * protected App-Fabric paths immediately, matches path segments against configured templates, and
   * verifies namespace, application, path-only body rules (such as {@code DATASET_DELETE}), and
   * scope rules against {@code tokenRunId} and {@code runtimeScopes}. For rules with
   * {@link BodyRule#DATASET_PUT}, the caller must additionally buffer and verify the request body
   * with {@link #checkBody(MatchResult, ProgramRunId, byte[])}. Requests matched by a bundled rule
   * on method and path — whether allowed or denied — return immediately in every state without
   * waiting on extra-rules loading (triggering a background reload only if an already-loaded
   * snapshot is stale). Only requests that no bundled rule matches wait on extra-rules loading;
   * before the first successful load, those unmatched requests yield a result whose
   * {@link MatchResult#isAllowlistUnavailable()} is {@code true}, while malformed paths,
   * forbidden-service calls, protected App-Fabric paths, and bundled-rule denials remain denied.
   */
  MatchResult match(String servicePath, String service, String method,
      ProgramRunId tokenRunId, @Nullable RuntimeScopes runtimeScopes) {
    List<String> decodedSegments = parseAndValidateServicePath(servicePath);
    if (decodedSegments == null) {
      return MatchResult.denied(
          RuntimeValidationFailure.API_NOT_ALLOWED, extractLogPath(servicePath));
    }
    String normalizedService = service.trim().toLowerCase(Locale.ROOT);
    if (APP_FABRIC_ALIAS_SERVICES.contains(normalizedService)
        && isForbiddenAppFabricRequest(decodedSegments)) {
      return MatchResult.denied(
          RuntimeValidationFailure.API_NOT_ALLOWED, extractLogPath(servicePath));
    }

    String normalizedMethod = method.toUpperCase(Locale.ROOT);
    List<Rule> bundledRules = BundledRulesHolder.BY_SERVICE.get(service);
    if (!bundledRules.isEmpty()) {
      MatchResult bundledMatch = matchRules(bundledRules, decodedSegments, normalizedMethod,
          tokenRunId, runtimeScopes);
      if (bundledMatch != null) {
        // Safe for bundled denials as well as allows: validateExtraRuleSafety rejects any extra
        // rule that overlaps a restricted bundled rule (and extra rules cannot open forbidden
        // services such as log.saver).
        triggerBackgroundRefreshIfStale();
        return bundledMatch;
      }
    }
    if (FORBIDDEN_EXTRA_RULE_SERVICES.contains(normalizedService)) {
      return MatchResult.denied(
          RuntimeValidationFailure.API_NOT_ALLOWED, extractLogPath(servicePath));
    }

    RulesSnapshot snapshot = getRulesSnapshot();
    if (!snapshot.extraRulesLoaded) {
      return MatchResult.allowlistUnavailable(extractLogPath(servicePath));
    }
    MatchResult result = matchRules(snapshot.rulesByService.get(service), decodedSegments,
        normalizedMethod, tokenRunId, runtimeScopes);
    return result != null
        ? result
        : MatchResult.denied(RuntimeValidationFailure.API_NOT_ALLOWED, extractLogPath(servicePath));
  }

  @Nullable
  private MatchResult matchRules(List<Rule> serviceRules, List<String> decodedSegments,
      String normalizedMethod, ProgramRunId tokenRunId, @Nullable RuntimeScopes runtimeScopes) {
    String matchedTemplate = null;
    RuntimeValidationFailure scopeFailure = null;
    String scopeFailureTemplate = null;
    MatchResult fallbackCandidate = null;
    for (Rule rule : serviceRules) {
      if (!rule.methods.contains(normalizedMethod)) {
        continue;
      }
      Map<String, String> captures = rule.matchSegments(decodedSegments);
      if (captures == null) {
        continue;
      }
      if (matchedTemplate == null) {
        matchedTemplate = rule.pathTemplate;
      }
      if (!checkNamespace(rule.namespaceRule, captures.get("namespace"), tokenRunId)) {
        continue;
      }
      if (!checkApplication(rule.applicationRule, captures.get("app"), tokenRunId)) {
        continue;
      }
      if (rule.bodyRule == BodyRule.DATASET_DELETE
          && !isWorkflowLocalDataset(captures.get("name"), tokenRunId)) {
        continue;
      }

      RuntimeScopeAdmission admission = null;
      if (rule.scopeKind != ScopeKind.NONE) {
        if (runtimeScopes == null) {
          if (rule.scopeKind == ScopeKind.OAUTH) {
            if (scopeFailure == null) {
              scopeFailure = rule.scopeKind.failure;
              scopeFailureTemplate = rule.pathTemplate;
            }
            continue;
          }
        } else {
          RuntimeScopes.ScopeMatch scopeMatch = checkScope(rule.scopeKind, captures, runtimeScopes);
          if (scopeMatch == RuntimeScopes.ScopeMatch.DENIED) {
            if (scopeFailure == null) {
              scopeFailure = rule.scopeKind.failure;
              scopeFailureTemplate = rule.pathTemplate;
            }
            continue;
          }
          if (scopeMatch == RuntimeScopes.ScopeMatch.ALLOWED_BY_WILDCARD) {
            admission = rule.scopeKind.admission;
          }
        }
      }

      if (rule.bodyRule == BodyRule.DATASET_PUT || admission != null) {
        // Keep scanning so a later unconditional rule can allow without body checks or wildcard
        // admission.
        if (fallbackCandidate == null) {
          fallbackCandidate = MatchResult.allowed(
              rule.pathTemplate, rule.bodyRule, rule.scopeKind, captures, admission);
        }
        continue;
      }
      return MatchResult.allowed(rule.pathTemplate, rule.bodyRule, rule.scopeKind, captures, null);
    }
    if (fallbackCandidate != null) {
      return fallbackCandidate;
    }
    if (scopeFailure != null) {
      return MatchResult.denied(scopeFailure, scopeFailureTemplate);
    }
    if (matchedTemplate != null) {
      return MatchResult.denied(RuntimeValidationFailure.API_NOT_ALLOWED, matchedTemplate);
    }
    return null;
  }

  /**
   * Verifies the buffered request body for a matched rule that requires body validation.
   *
   * <p>For {@link BodyRule#DATASET_PUT}, rejects empty or invalid JSON bodies and rejects any
   * non-null owner {@code principal} when Kerberos is disabled. Allows {@link ExternalDataset}
   * registrations unconditionally; otherwise rejects null or leading-dot dataset names (which
   * {@code FileSetDataset} maps to absolute paths when {@code base.path} is omitted), requires
   * either an allowlisted built-in system dataset type ({@link Table}, {@link KeyValueTable},
   * {@link FileSet}, {@link PartitionedFileSet}, or {@link TimePartitionedFileSet}) or a
   * workflow-local dataset name ({@code <name>.<runId>}), and validates properties by rejecting
   * null keys, keys ending in {@code data.external}, {@code data.use.existing}, or
   * {@code data.possess.existing}, and any key ending in {@code base.path} whose value is not a
   * safe relative path.
   */
  boolean checkBody(MatchResult match, ProgramRunId tokenRunId, byte[] bodyBytes) {
    if (match.bodyRule != BodyRule.DATASET_PUT) {
      return true;
    }
    if (bodyBytes.length == 0) {
      return false;
    }
    DatasetInstanceConfiguration config;
    try (Reader reader = new InputStreamReader(
        new ByteArrayInputStream(bodyBytes), StandardCharsets.UTF_8)) {
      config = GSON.fromJson(reader, DatasetInstanceConfiguration.class);
    } catch (JsonParseException | IOException e) {
      return false;
    }
    if (config == null) {
      return false;
    }
    if (!kerberosEnabled && config.getOwnerPrincipal() != null) {
      return false;
    }
    String typeName = config.getTypeName();
    if (Strings.isNullOrEmpty(typeName)) {
      return false;
    }
    if (ExternalDataset.TYPE.equals(typeName)) {
      return true;
    }
    String datasetName = match.getCapture("name");
    if (datasetName == null || datasetName.startsWith(".")) {
      return false;
    }
    boolean allowedTarget = isAllowedSystemDatasetType(typeName)
        || isWorkflowLocalDataset(datasetName, tokenRunId);
    if (!allowedTarget) {
      return false;
    }
    return !hasForbiddenFileSetProperty(config.getProperties());
  }

  /**
   * Parses and validates {@code servicePath}.
   *
   * <p>Requires {@code servicePath} to be a relative URI starting with {@code "/"} with no scheme,
   * authority, fragment, empty segments, or {@code .}/{@code ..} segments (allowing a single
   * trailing slash), and decode without {@code /}, {@code \}, or ISO control characters.
   *
   * @return decoded path segments if valid, or {@code null} otherwise
   */
  @Nullable
  private static List<String> parseAndValidateServicePath(String servicePath) {
    if (servicePath.startsWith("//")) {
      return null;
    }
    URI uri;
    try {
      uri = URI.create(servicePath);
    } catch (IllegalArgumentException e) {
      return null;
    }
    if (uri.getScheme() != null || uri.getRawAuthority() != null || uri.getRawFragment() != null) {
      return null;
    }
    String rawPath = uri.getRawPath();
    if (rawPath == null || !rawPath.startsWith("/")) {
      return null;
    }
    if (rawPath.length() > 1 && rawPath.endsWith("/")) {
      rawPath = rawPath.substring(0, rawPath.length() - 1);
    }
    String[] rawSegments = rawPath.substring(1).split("/", -1);
    List<String> decodedSegments = new ArrayList<>(rawSegments.length);
    for (String rawSegment : rawSegments) {
      if (rawSegment.isEmpty() || ".".equals(rawSegment) || "..".equals(rawSegment)) {
        return null;
      }
      String decoded = decodeSegment(rawSegment);
      if (decoded == null || decoded.isEmpty() || ".".equals(decoded) || "..".equals(decoded)
          || containsDisallowedDecodedChar(decoded)) {
        return null;
      }
      decodedSegments.add(decoded);
    }
    return decodedSegments;
  }

  @Nullable
  private static String decodeSegment(String rawSegment) {
    try {
      String path = URI.create("/" + rawSegment).getPath();
      if (path == null || !path.startsWith("/")) {
        return null;
      }
      return path.substring(1);
    } catch (IllegalArgumentException e) {
      return null;
    }
  }

  private static boolean containsDisallowedDecodedChar(String decoded) {
    for (int i = 0; i < decoded.length(); i++) {
      char c = decoded.charAt(i);
      if (c == '/' || c == '\\' || Character.isISOControl(c)) {
        return true;
      }
    }
    return false;
  }

  private static boolean checkNamespace(NamespaceRule rule, @Nullable String namespace,
      ProgramRunId tokenRunId) {
    switch (rule) {
      case NONE:
        return true;
      case RUN:
        return tokenRunId.getNamespace().equals(namespace);
      case RUN_OR_SYSTEM:
        return tokenRunId.getNamespace().equals(namespace)
            || NamespaceId.SYSTEM.getNamespace().equals(namespace);
      default:
        return false;
    }
  }

  private static boolean checkApplication(ApplicationRule rule, @Nullable String app,
      ProgramRunId tokenRunId) {
    switch (rule) {
      case NONE:
        return true;
      case RUN:
        return tokenRunId.getApplication().equals(app);
      default:
        return false;
    }
  }

  private static RuntimeScopes.ScopeMatch checkScope(ScopeKind scopeKind,
      Map<String, String> captures, RuntimeScopes scopes) {
    switch (scopeKind) {
      case SECRET:
        return scopes.checkSecret(captures.get("name"));
      case CONNECTION:
        return scopes.checkConnection(captures.get("connection"));
      case OAUTH:
        return scopes.checkOauth(captures.get("provider"), captures.get("credential"));
      default:
        return RuntimeScopes.ScopeMatch.ALLOWED;
    }
  }

  private static boolean isWorkflowLocalDataset(@Nullable String datasetName,
      ProgramRunId tokenRunId) {
    if (datasetName == null || datasetName.startsWith(".")) {
      return false;
    }
    String suffix = "." + tokenRunId.getRun();
    return datasetName.length() > suffix.length() && datasetName.endsWith(suffix);
  }

  private static boolean isAllowedSystemDatasetType(String typeName) {
    return ALLOWED_SYSTEM_DATASET_TYPES.contains(typeName);
  }

  static boolean hasForbiddenFileSetProperty(Map<String, String> properties) {
    for (Map.Entry<String, String> entry : properties.entrySet()) {
      String key = entry.getKey();
      if (key == null) {
        return true;
      }
      for (String suffix : FORBIDDEN_FILESET_PROPERTY_SUFFIXES) {
        if (key.endsWith(suffix)) {
          return true;
        }
      }
      if (key.endsWith(FileSetProperties.BASE_PATH)
          && !isSafeRelativeBasePath(entry.getValue())) {
        return true;
      }
    }
    return false;
  }

  private static boolean isSafeRelativeBasePath(@Nullable String value) {
    if (value == null || value.isEmpty()) {
      return false;
    }
    if (value.startsWith("/") || value.startsWith("\\")) {
      return false;
    }
    for (int i = 0; i < value.length(); i++) {
      char c = value.charAt(i);
      if (c <= 0x20 || c == 0x7f || c == ':' || c == '\\' || c == '%' || c == '?' || c == '#') {
        return false;
      }
    }
    String[] segments = value.split("/", -1);
    for (String segment : segments) {
      if (segment.isEmpty() || ".".equals(segment) || "..".equals(segment)
          || !isAllowedBasePathSegment(segment)) {
        return false;
      }
    }
    return true;
  }

  private static boolean isAllowedBasePathSegment(String segment) {
    for (int i = 0; i < segment.length(); i++) {
      char c = segment.charAt(i);
      boolean allowed = (c >= 'A' && c <= 'Z')
          || (c >= 'a' && c <= 'z')
          || (c >= '0' && c <= '9')
          || c == '.' || c == '_' || c == '-';
      if (!allowed) {
        return false;
      }
    }
    return true;
  }

  private static String extractLogPath(String servicePath) {
    try {
      URI uri = URI.create(servicePath);
      if (uri.getScheme() == null && uri.getRawAuthority() == null && uri.getPath() != null) {
        return sanitizeForLog(uri.getPath());
      }
    } catch (IllegalArgumentException ignored) {
      // Fall back to stripping query and fragment from the raw servicePath.
    }
    return sanitizeForLog(stripQueryAndFragment(servicePath));
  }

  private static String stripQueryAndFragment(String path) {
    int end = path.length();
    int queryIdx = path.indexOf('?');
    if (queryIdx >= 0 && queryIdx < end) {
      end = queryIdx;
    }
    int fragIdx = path.indexOf('#');
    if (fragIdx >= 0 && fragIdx < end) {
      end = fragIdx;
    }
    return path.substring(0, end);
  }

  private static String sanitizeForLog(String value) {
    StringBuilder sb = null;
    for (int i = 0; i < value.length(); i++) {
      char c = value.charAt(i);
      if (Character.isISOControl(c)) {
        if (sb == null) {
          sb = new StringBuilder(value.length());
          sb.append(value, 0, i);
        }
        sb.append('?');
      } else if (sb != null) {
        sb.append(c);
      }
    }
    return sb == null ? value : sb.toString();
  }

  private static List<Rule> loadBundledRules() {
    InputStream stream = RuntimeCallbackAllowlist.class.getClassLoader()
        .getResourceAsStream(BUNDLED_ALLOWLIST_RESOURCE);
    if (stream == null) {
      throw new IllegalStateException(
          "Missing bundled runtime callback allowlist resource: " + BUNDLED_ALLOWLIST_RESOURCE);
    }
    try (Reader reader = new InputStreamReader(stream, StandardCharsets.UTF_8)) {
      return parseRulesAndArray(reader, BUNDLED_ALLOWLIST_RESOURCE).rules;
    } catch (IOException e) {
      throw new IllegalStateException(
          "Failed to read bundled runtime callback allowlist resource: "
              + BUNDLED_ALLOWLIST_RESOURCE, e);
    }
  }

  private static ParsedRules parseRulesAndArray(Reader reader, String source) {
    return parseRulesAndArray(reader, source, (rule, index, src) -> { });
  }

  private static ParsedRules parseRulesAndArray(Reader reader, String source,
      RuleValidator ruleValidator) {
    JsonElement root;
    try {
      root = JsonParser.parseReader(reader);
    } catch (JsonParseException e) {
      throw new IllegalArgumentException(
          "Invalid JSON in runtime callback allowlist (" + source + "): " + e.getMessage(), e);
    }
    if (root == null || !root.isJsonArray()) {
      throw new IllegalArgumentException(
          "Runtime callback allowlist (" + source + ") must be a JSON array");
    }
    JsonArray array = root.getAsJsonArray();
    List<Rule> rules = new ArrayList<>(array.size());
    for (int i = 0; i < array.size(); i++) {
      JsonElement element = array.get(i);
      if (element == null || !element.isJsonObject()) {
        throw new IllegalArgumentException(
            "Allowlist rule at index " + i + " (" + source + ") must be a JSON object");
      }
      Rule rule = parseRule(element.getAsJsonObject(), i, source);
      ruleValidator.validate(rule, i, source);
      rules.add(rule);
    }
    return new ParsedRules(array, rules);
  }

  private static final class ParsedRules {
    private final JsonArray array;
    private final List<Rule> rules;

    private ParsedRules(JsonArray array, List<Rule> rules) {
      this.array = array;
      this.rules = rules;
    }
  }

  private static Rule parseRule(JsonObject obj, int index, String source) {
    for (Map.Entry<String, JsonElement> entry : obj.entrySet()) {
      if (!ALLOWED_RULE_KEYS.contains(entry.getKey())) {
        throw new IllegalArgumentException(
            "Unknown field '" + entry.getKey() + "' in allowlist rule at index " + index
                + " (" + source + ")");
      }
    }
    String pathTemplate = requireString(obj, "pathTemplate", index, source);
    List<TemplateSegment> segments = parseTemplate(pathTemplate, index, source);
    Set<String> captureNames = new HashSet<>();
    for (TemplateSegment segment : segments) {
      if (segment.captureName != null) {
        captureNames.add(segment.captureName);
      }
    }

    if (captureNames.contains("namespace") && !obj.has("namespaceRule")) {
      throw new IllegalArgumentException(
          "Allowlist rule at index " + index + " (" + source + ") captures {namespace} and must "
              + "explicitly specify namespaceRule");
    }
    NamespaceRule namespaceRule = parseEnum(
        obj, "namespaceRule", NamespaceRule.class, NamespaceRule.NONE, index, source);
    if (namespaceRule != NamespaceRule.NONE && !captureNames.contains("namespace")) {
      throw new IllegalArgumentException(
          "Allowlist rule at index " + index + " (" + source + ") requires {namespace} in "
              + "pathTemplate for namespaceRule=" + namespaceRule);
    }

    if (captureNames.contains("app") && !obj.has("applicationRule")) {
      throw new IllegalArgumentException(
          "Allowlist rule at index " + index + " (" + source + ") captures {app} and must "
              + "explicitly specify applicationRule");
    }
    ApplicationRule applicationRule = parseEnum(
        obj, "applicationRule", ApplicationRule.class, ApplicationRule.NONE, index, source);
    if (applicationRule != ApplicationRule.NONE && !captureNames.contains("app")) {
      throw new IllegalArgumentException(
          "Allowlist rule at index " + index + " (" + source + ") requires {app} in "
              + "pathTemplate for applicationRule=" + applicationRule);
    }

    BodyRule bodyRule = parseEnum(
        obj, "bodyRule", BodyRule.class, BodyRule.NONE, index, source);
    if (bodyRule != BodyRule.NONE && !captureNames.contains("name")) {
      throw new IllegalArgumentException(
          "Allowlist rule at index " + index + " (" + source + ") requires {name} in "
              + "pathTemplate for bodyRule=" + bodyRule);
    }

    ScopeKind scopeKind = parseEnum(
        obj, "scopeKind", ScopeKind.class, ScopeKind.NONE, index, source);
    if (bodyRule != BodyRule.NONE && scopeKind != ScopeKind.NONE) {
      throw new IllegalArgumentException(
          "Allowlist rule at index " + index + " (" + source + ") cannot combine bodyRule="
              + bodyRule + " with scopeKind=" + scopeKind);
    }
    if (!captureNames.containsAll(scopeKind.requiredCaptures)) {
      throw new IllegalArgumentException(
          "Allowlist rule at index " + index + " (" + source + ") requires "
              + scopeKind.requiredCaptures + " in pathTemplate for scopeKind=" + scopeKind);
    }

    Set<String> methods = parseMethods(obj, index, source);
    validateBodyRuleMethods(bodyRule, methods, index, source);

    String service = requireString(obj, "service", index, source);
    return new Rule(service, methods, pathTemplate, segments, namespaceRule, applicationRule,
        bodyRule, scopeKind);
  }

  private static void validateExtraRuleSafety(Rule rule, int index, String source) {
    String normalizedService = rule.service.trim().toLowerCase(Locale.ROOT);
    if (FORBIDDEN_EXTRA_RULE_SERVICES.contains(normalizedService)) {
      throw new IllegalArgumentException(
          "Extra allowlist rule at index " + index + " (" + source + ") targets forbidden service '"
              + rule.service + "'");
    }
    if (rule.segments.get(0).captureName != null) {
      throw new IllegalArgumentException(
          "Extra allowlist rule at index " + index + " (" + source + ") pathTemplate '"
              + rule.pathTemplate + "' cannot start with a capture segment");
    }
    if (APP_FABRIC_ALIAS_SERVICES.contains(normalizedService)
        && isForbiddenAppFabricPath(rule.segments)) {
      String aliasSuffix = Constants.Service.APP_FABRIC_HTTP.equals(normalizedService)
          ? "" : " via alias service '" + rule.service + "'";
      throw new IllegalArgumentException(
          "Extra allowlist rule at index " + index + " (" + source + ") targets forbidden "
              + "appfabric path '" + rule.pathTemplate + "'" + aliasSuffix);
    }
    validateStructuralCaptures(rule, index, source);
    validateLiteralNamespaces(rule, index, source);
    if (hasCapture(rule.segments, "namespace") && rule.namespaceRule == NamespaceRule.NONE) {
      throw new IllegalArgumentException(
          "Extra allowlist rule at index " + index + " (" + source + ") captures {namespace} and "
              + "cannot use namespaceRule=NONE");
    }
    if (hasCapture(rule.segments, "app") && rule.applicationRule == ApplicationRule.NONE) {
      throw new IllegalArgumentException(
          "Extra allowlist rule at index " + index + " (" + source + ") captures {app} and "
              + "cannot use applicationRule=NONE");
    }
    if (rule.applicationRule == ApplicationRule.RUN) {
      if (rule.namespaceRule != NamespaceRule.RUN) {
        throw new IllegalArgumentException(
            "Extra allowlist rule at index " + index + " (" + source + ") uses applicationRule=RUN "
                + "and must also use namespaceRule=RUN");
      }
      if (!isAppScopedByNamespace(rule.segments)) {
        throw new IllegalArgumentException(
            "Extra allowlist rule at index " + index + " (" + source + ") pathTemplate '"
                + rule.pathTemplate + "' uses applicationRule=RUN and must place 'apps/{app}' "
                + "directly after 'namespaces/{namespace}' or 'contexts/{namespace}'");
      }
    }
    validateNoOverlapWithRestrictedBundledRules(rule, normalizedService, index, source);
  }

  private static void validateNoOverlapWithRestrictedBundledRules(Rule rule,
      String normalizedService, int index, String source) {
    List<TemplateSegment> unversionedSegments = stripUserServiceVersion(rule.segments);
    for (String targetService : equivalentServices(normalizedService)) {
      for (Rule bundled : BundledRulesHolder.BY_SERVICE.get(targetService)) {
        if (!isRestricted(bundled)) {
          continue;
        }
        if (templatesOverlap(rule.segments, bundled.segments)
            || (unversionedSegments != null
                && templatesOverlap(unversionedSegments, bundled.segments))) {
          throw new IllegalArgumentException(
              "Extra allowlist rule at index " + index + " (" + source + ") overlaps restricted "
                  + "bundled rule '" + bundled.pathTemplate + "' and is not allowed");
        }
      }
    }
  }

  private static void validateStructuralCaptures(Rule rule, int index, String source) {
    for (int i = 1; i < rule.segments.size(); i++) {
      TemplateSegment prev = rule.segments.get(i - 1);
      TemplateSegment curr = rule.segments.get(i);
      if (prev.captureName != null || curr.captureName == null) {
        continue;
      }
      if (isNamespaceKeyword(prev) && !"namespace".equals(curr.captureName)) {
        throw new IllegalArgumentException(
            "Extra allowlist rule at index " + index + " (" + source + ") pathTemplate '"
                + rule.pathTemplate + "' captures '{" + curr.captureName + "}' after '"
                + prev.literal + "' and must name it '{namespace}'");
      }
      if ("apps".equals(prev.literal) && !"app".equals(curr.captureName)) {
        throw new IllegalArgumentException(
            "Extra allowlist rule at index " + index + " (" + source + ") pathTemplate '"
                + rule.pathTemplate + "' captures '{" + curr.captureName + "}' after 'apps' "
                + "and must name it '{app}'");
      }
    }
  }

  private static void validateLiteralNamespaces(Rule rule, int index, String source) {
    for (int i = 1; i < rule.segments.size(); i++) {
      TemplateSegment prev = rule.segments.get(i - 1);
      TemplateSegment curr = rule.segments.get(i);
      if (prev.captureName != null || curr.captureName != null) {
        continue;
      }
      if (isNamespaceKeyword(prev) && !NamespaceId.SYSTEM.getNamespace().equals(curr.literal)) {
        throw new IllegalArgumentException(
            "Extra allowlist rule at index " + index + " (" + source + ") pathTemplate '"
                + rule.pathTemplate + "' uses literal '" + curr.literal + "' after '"
                + prev.literal + "' and must use '{namespace}' or 'system'");
      }
    }
  }

  private static boolean isNamespaceKeyword(TemplateSegment segment) {
    return "namespaces".equals(segment.literal) || "contexts".equals(segment.literal);
  }

  private static boolean isAppScopedByNamespace(List<TemplateSegment> segments) {
    for (int i = 3; i < segments.size(); i++) {
      if ("app".equals(segments.get(i).captureName)) {
        return "apps".equals(segments.get(i - 1).literal)
            && "namespace".equals(segments.get(i - 2).captureName)
            && isNamespaceKeyword(segments.get(i - 3));
      }
    }
    return false;
  }

  private static Set<String> equivalentServices(String normalizedService) {
    return APP_FABRIC_ALIAS_SERVICES.contains(normalizedService)
        ? APP_FABRIC_ALIAS_SERVICES
        : Collections.singleton(normalizedService);
  }

  private static boolean isRestricted(Rule rule) {
    return rule.scopeKind != ScopeKind.NONE
        || rule.bodyRule != BodyRule.NONE
        || rule.namespaceRule != NamespaceRule.NONE
        || rule.applicationRule != ApplicationRule.NONE;
  }

  @Nullable
  private static List<TemplateSegment> stripUserServiceVersion(List<TemplateSegment> segments) {
    // Versioned user-service path (AbstractServiceHttpServer):
    // /v3/namespaces/<ns>/apps/<app>/versions/<v>/<type>/<name>/methods/...
    //  0      1        2    3     4      5     6     7      8       9
    if (segments.size() < 10) {
      return null;
    }
    if (!matchesLiteralOrCapture(segments.get(0), "v3")
        || !matchesLiteralOrCapture(segments.get(1), "namespaces")
        || !matchesLiteralOrCapture(segments.get(3), "apps")
        || !matchesLiteralOrCapture(segments.get(5), "versions")
        || !matchesLiteralOrCapture(segments.get(9), "methods")) {
      return null;
    }
    List<TemplateSegment> unversioned = new ArrayList<>(segments.size() - 2);
    unversioned.addAll(segments.subList(0, 5));
    unversioned.addAll(segments.subList(7, segments.size()));
    return unversioned;
  }

  private static boolean matchesLiteralOrCapture(TemplateSegment segment, String literal) {
    return segment.captureName != null || literal.equals(segment.literal);
  }

  private static boolean hasCapture(List<TemplateSegment> segments, String captureName) {
    for (TemplateSegment segment : segments) {
      if (captureName.equals(segment.captureName)) {
        return true;
      }
    }
    return false;
  }

  private static boolean templatesOverlap(List<TemplateSegment> first,
      List<TemplateSegment> second) {
    if (first.size() != second.size()) {
      return false;
    }
    for (int i = 0; i < first.size(); i++) {
      TemplateSegment segA = first.get(i);
      TemplateSegment segB = second.get(i);
      if (segA.captureName == null && segB.captureName == null
          && !Objects.equals(segA.literal, segB.literal)) {
        return false;
      }
    }
    return true;
  }

  private static boolean isForbiddenAppFabricRequest(List<String> decodedSegments) {
    for (List<String> prefix : FORBIDDEN_APP_FABRIC_PREFIXES) {
      if (decodedSegments.size() >= prefix.size()
          && decodedSegments.subList(0, prefix.size()).equals(prefix)) {
        return true;
      }
    }
    return false;
  }

  private static boolean isForbiddenAppFabricPath(List<TemplateSegment> segments) {
    for (List<String> prefix : FORBIDDEN_APP_FABRIC_PREFIXES) {
      if (matchesPrefixOrCapture(segments, prefix)) {
        return true;
      }
    }
    return false;
  }

  private static boolean matchesPrefixOrCapture(List<TemplateSegment> segments,
      List<String> prefix) {
    if (segments.size() < prefix.size()) {
      return false;
    }
    for (int i = 0; i < prefix.size(); i++) {
      if (!matchesLiteralOrCapture(segments.get(i), prefix.get(i))) {
        return false;
      }
    }
    return true;
  }

  private static void validateBodyRuleMethods(BodyRule bodyRule, Set<String> methods, int index,
      String source) {
    if (bodyRule == BodyRule.DATASET_PUT) {
      for (String method : methods) {
        if (!BODY_METHODS.contains(method)) {
          throw new IllegalArgumentException(
              "Allowlist rule at index " + index + " (" + source + ") with bodyRule=DATASET_PUT "
                  + "cannot be paired with method '" + method + "'");
        }
      }
    } else if (bodyRule == BodyRule.DATASET_DELETE) {
      for (String method : methods) {
        if (!"DELETE".equals(method)) {
          throw new IllegalArgumentException(
              "Allowlist rule at index " + index + " (" + source + ") with bodyRule=DATASET_DELETE "
                  + "can only be paired with DELETE, found '" + method + "'");
        }
      }
    }
  }

  private static String requireString(JsonObject obj, String field, int index, String source) {
    JsonElement element = obj.get(field);
    if (element == null || !element.isJsonPrimitive() || !element.getAsJsonPrimitive().isString()) {
      throw new IllegalArgumentException(
          "Missing or non-string field '" + field + "' in allowlist rule at index " + index
              + " (" + source + ")");
    }
    String value = element.getAsString();
    if (value.isEmpty()) {
      throw new IllegalArgumentException(
          "Empty field '" + field + "' in allowlist rule at index " + index + " (" + source + ")");
    }
    return value;
  }

  private static Set<String> parseMethods(JsonObject obj, int index, String source) {
    JsonElement element = obj.get("methods");
    if (element == null || !element.isJsonArray()) {
      throw new IllegalArgumentException(
          "Missing or non-array field 'methods' in allowlist rule at index " + index
              + " (" + source + ")");
    }
    JsonArray array = element.getAsJsonArray();
    if (array.size() == 0) {
      throw new IllegalArgumentException(
          "Empty 'methods' array in allowlist rule at index " + index + " (" + source + ")");
    }
    Set<String> methods = new HashSet<>();
    for (JsonElement methodEl : array) {
      if (methodEl == null || !methodEl.isJsonPrimitive()
          || !methodEl.getAsJsonPrimitive().isString()) {
        throw new IllegalArgumentException(
            "Non-string method in allowlist rule at index " + index + " (" + source + ")");
      }
      String method = methodEl.getAsString().trim().toUpperCase(Locale.ROOT);
      if (!SUPPORTED_METHODS.contains(method)) {
        throw new IllegalArgumentException(
            "Unsupported method '" + method + "' in allowlist rule at index " + index
                + " (" + source + ")");
      }
      methods.add(method);
    }
    return Collections.unmodifiableSet(methods);
  }

  private static List<TemplateSegment> parseTemplate(String pathTemplate, int index,
      String source) {
    if (!pathTemplate.startsWith("/") || pathTemplate.length() == 1 || pathTemplate.endsWith("/")) {
      throw new IllegalArgumentException(
          "Invalid pathTemplate '" + pathTemplate + "' in allowlist rule at index " + index
              + " (" + source + ")");
    }
    String[] parts = pathTemplate.substring(1).split("/", -1);
    List<TemplateSegment> segments = new ArrayList<>(parts.length);
    Set<String> seenCaptures = new HashSet<>();
    for (String part : parts) {
      if (part.isEmpty() || ".".equals(part) || "..".equals(part)) {
        throw new IllegalArgumentException(
            "Invalid segment '" + part + "' in pathTemplate '" + pathTemplate
                + "' at index " + index + " (" + source + ")");
      }
      if (part.startsWith("{") && part.endsWith("}")) {
        String captureName = part.substring(1, part.length() - 1);
        if (captureName.isEmpty() || captureName.indexOf('{') >= 0 || captureName.indexOf('}') >= 0) {
          throw new IllegalArgumentException(
              "Invalid capture '" + part + "' in pathTemplate '" + pathTemplate
                  + "' at index " + index + " (" + source + ")");
        }
        if (!seenCaptures.add(captureName)) {
          throw new IllegalArgumentException(
              "Duplicate capture '{" + captureName + "}' in pathTemplate '" + pathTemplate
                  + "' at index " + index + " (" + source + ")");
        }
        segments.add(TemplateSegment.capture(captureName));
      } else if (part.indexOf('{') >= 0 || part.indexOf('}') >= 0) {
        throw new IllegalArgumentException(
            "Malformed brace in segment '" + part + "' of pathTemplate '" + pathTemplate
                + "' at index " + index + " (" + source + ")");
      } else {
        segments.add(TemplateSegment.literal(part));
      }
    }
    return Collections.unmodifiableList(segments);
  }

  private static <E extends Enum<E>> E parseEnum(JsonObject obj, String field, Class<E> enumType,
      E defaultValue, int index, String source) {
    JsonElement element = obj.get(field);
    if (element == null) {
      return defaultValue;
    }
    if (!element.isJsonPrimitive() || !element.getAsJsonPrimitive().isString()) {
      throw new IllegalArgumentException(
          "Non-string enum field '" + field + "' in allowlist rule at index " + index
              + " (" + source + ")");
    }
    String rawValue = element.getAsString();
    try {
      return Enum.valueOf(enumType, rawValue);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(
          "Unknown " + field + " value '" + rawValue + "' in allowlist rule at index " + index
              + " (" + source + ")", e);
    }
  }

  /** Immutable rules index plus the time of the last load attempt, successful or not. */
  private static final class RulesSnapshot {

    private final ListMultimap<String, Rule> rulesByService;
    private final boolean extraRulesLoaded;
    private final long lastAttemptNanos;

    private RulesSnapshot(ListMultimap<String, Rule> rulesByService, boolean extraRulesLoaded,
        long lastAttemptNanos) {
      this.rulesByService = rulesByService;
      this.extraRulesLoaded = extraRulesLoaded;
      this.lastAttemptNanos = lastAttemptNanos;
    }

    private boolean isFresh(long nowNanos) {
      long ttlNanos = extraRulesLoaded ? REFRESH_INTERVAL_NANOS : INITIAL_RETRY_INTERVAL_NANOS;
      return nowNanos - lastAttemptNanos < ttlNanos;
    }

    private boolean isPastHardMaxAge(long nowNanos) {
      return extraRulesLoaded && nowNanos - lastAttemptNanos >= HARD_MAX_AGE_NANOS;
    }

    private RulesSnapshot restampedAt(long nowNanos) {
      return new RulesSnapshot(rulesByService, extraRulesLoaded, nowNanos);
    }
  }

  /**
   * Result of matching an incoming callback request against the allowlist and per-run scopes.
   *
   * <p>A result is in one of three mutually exclusive states: allowed ({@link #isAllowed()}),
   * indeterminate because extra rules have not yet loaded ({@link #isAllowlistUnavailable()}),
   * or denied ({@link #getFailure()} non-null).
   */
  static final class MatchResult {

    @Nullable
    private final RuntimeValidationFailure failure;
    private final boolean allowlistUnavailable;
    @Nullable
    private final RuntimeScopeAdmission admission;
    private final String logPath;
    private final BodyRule bodyRule;
    private final ScopeKind scopeKind;
    private final Map<String, String> captures;

    private MatchResult(@Nullable RuntimeValidationFailure failure, boolean allowlistUnavailable,
        @Nullable RuntimeScopeAdmission admission, String logPath, BodyRule bodyRule,
        ScopeKind scopeKind, Map<String, String> captures) {
      this.failure = failure;
      this.allowlistUnavailable = allowlistUnavailable;
      this.admission = admission;
      this.logPath = logPath;
      this.bodyRule = bodyRule;
      this.scopeKind = scopeKind;
      this.captures = captures;
    }

    static MatchResult allowed(String pathTemplate, BodyRule bodyRule, ScopeKind scopeKind,
        Map<String, String> captures, @Nullable RuntimeScopeAdmission admission) {
      return new MatchResult(null, false, admission, pathTemplate, bodyRule, scopeKind,
          Collections.unmodifiableMap(captures));
    }

    static MatchResult denied(RuntimeValidationFailure failure, String logPath) {
      return new MatchResult(Objects.requireNonNull(failure, "failure"), false, null,
          logPath, BodyRule.NONE, ScopeKind.NONE, Collections.emptyMap());
    }

    static MatchResult allowlistUnavailable(String logPath) {
      return new MatchResult(null, true, null, logPath, BodyRule.NONE, ScopeKind.NONE,
          Collections.emptyMap());
    }

    boolean isAllowed() {
      return failure == null && !allowlistUnavailable;
    }

    boolean isAllowlistUnavailable() {
      return allowlistUnavailable;
    }

    @Nullable
    RuntimeValidationFailure getFailure() {
      return failure;
    }

    @Nullable
    RuntimeScopeAdmission getAdmission() {
      return admission;
    }

    boolean requiresBodyCheck() {
      return isAllowed() && bodyRule == BodyRule.DATASET_PUT;
    }

    /**
     * Returns {@code true} strictly when the request is both allowed and matched an
     * {@link ScopeKind#OAUTH} allowlist rule. Denied results never qualify for OAuth claim minting.
     */
    boolean isOAuthRule() {
      return isAllowed() && scopeKind == ScopeKind.OAUTH;
    }

    /**
     * Returns the captured OAuth provider when {@link #isOAuthRule()} is {@code true}.
     */
    @Nullable
    String getOAuthProvider() {
      return isOAuthRule() ? captures.get("provider") : null;
    }

    /**
     * Returns the captured OAuth credential ID when {@link #isOAuthRule()} is {@code true}.
     */
    @Nullable
    String getOAuthCredential() {
      return isOAuthRule() ? captures.get("credential") : null;
    }

    String getLogPath() {
      return logPath;
    }

    @Nullable
    String getCapture(String name) {
      return captures.get(name);
    }
  }

  private static final class BundledRulesHolder {

    private static final List<Rule> RULES = ImmutableList.copyOf(loadBundledRules());
    private static final ListMultimap<String, Rule> BY_SERVICE =
        buildIndex(RULES, Collections.emptyList());
    private static final Set<String> SERVICES = ImmutableSet.copyOf(BY_SERVICE.keySet());
  }

  @FunctionalInterface
  private interface RuleValidator {

    void validate(Rule rule, int index, String source);
  }

  private static final class Rule {

    private final String service;
    private final Set<String> methods;
    private final String pathTemplate;
    private final List<TemplateSegment> segments;
    private final NamespaceRule namespaceRule;
    private final ApplicationRule applicationRule;
    private final BodyRule bodyRule;
    private final ScopeKind scopeKind;

    private Rule(String service, Set<String> methods, String pathTemplate,
        List<TemplateSegment> segments, NamespaceRule namespaceRule,
        ApplicationRule applicationRule, BodyRule bodyRule, ScopeKind scopeKind) {
      this.service = service;
      this.methods = methods;
      this.pathTemplate = pathTemplate;
      this.segments = segments;
      this.namespaceRule = namespaceRule;
      this.applicationRule = applicationRule;
      this.bodyRule = bodyRule;
      this.scopeKind = scopeKind;
    }

    @Nullable
    private Map<String, String> matchSegments(List<String> decodedSegments) {
      if (decodedSegments.size() != segments.size()) {
        return null;
      }
      Map<String, String> captures = new HashMap<>();
      for (int i = 0; i < segments.size(); i++) {
        TemplateSegment templateSegment = segments.get(i);
        String actual = decodedSegments.get(i);
        if (templateSegment.captureName != null) {
          captures.put(templateSegment.captureName, actual);
        } else if (!templateSegment.literal.equals(actual)) {
          return null;
        }
      }
      return captures;
    }
  }

  private static final class TemplateSegment {

    @Nullable
    private final String literal;
    @Nullable
    private final String captureName;

    private TemplateSegment(@Nullable String literal, @Nullable String captureName) {
      this.literal = literal;
      this.captureName = captureName;
    }

    static TemplateSegment literal(String value) {
      return new TemplateSegment(value, null);
    }

    static TemplateSegment capture(String name) {
      return new TemplateSegment(null, name);
    }
  }
}
