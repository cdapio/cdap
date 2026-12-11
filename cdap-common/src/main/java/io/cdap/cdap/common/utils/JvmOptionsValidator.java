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

package io.cdap.cdap.common.utils;

import com.google.common.collect.ImmutableSet;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

/**
 * Validates JVM options and MasterEnvironment Spark configs supplied to CDAP program containers.
 *
 * <p>User-supplied JVM options (such as {@code system.program.jvm.opts}) are validated against
 * strict syntax rules (no whitespace/quotes/shell metacharacters/variable expansion) and an
 * immutable blocklist of dangerous JVM flags and sensitive system properties to prevent JVM flag
 * injection (e.g., {@code -XX:OnOutOfMemoryError}, {@code -javaagent}, {@code -Xmx}),
 * {@link CConfiguration} variable substitution hijacking, class-loading / native-library property
 * injection, and OS command injection. Operators may optionally restrict permitted keys or flags
 * further via {@link Constants.AppFabric#PROGRAM_USER_JVM_OPTS_ALLOWED_PROPERTIES} and
 * {@link Constants.AppFabric#PROGRAM_USER_JVM_OPTS_ALLOWED_FLAGS}.
 */
public final class JvmOptionsValidator {

  private static final String DEFAULT_OPTION_NAME = "system.program.jvm.opts";
  private static final String NON_PROXY_HOSTS_PROPERTY = "http.nonProxyHosts";

  /**
   * Strict regexes for user-supplied JVM option tokens (no whitespace, quotes, shell
   * metacharacters, or variable expansion syntax).
   */
  private static final Pattern SAFE_SYSTEM_PROPERTY_KEY = Pattern.compile("^[A-Za-z0-9_.-]+$");
  private static final Pattern SAFE_SYSTEM_PROPERTY_VALUE =
      Pattern.compile("^[A-Za-z0-9_./:@+,-]*$");
  private static final Pattern SAFE_NON_PROXY_HOSTS_VALUE =
      Pattern.compile("^[A-Za-z0-9_./:@+,|*-]*$");
  private static final Pattern SAFE_NON_PROPERTY_FLAG =
      Pattern.compile("^-[A-Za-z0-9_.:+=/-]+$");

  /**
   * System property prefixes that are always blocked even if an operator mistakenly adds them to
   * {@link Constants.AppFabric#PROGRAM_USER_JVM_OPTS_ALLOWED_PROPERTIES}.
   */
  private static final Set<String> ALWAYS_BLOCKED_PROPERTY_PREFIXES = ImmutableSet.of(
      "java.",
      "javax.",
      "jdk.",
      "sun.",
      "com.sun.",
      "org.ietf.",
      "org.omg.",
      "org.w3c.",
      "org.xml.",
      "logback.",
      "log4j",
      "org.slf4j.",
      "org.apache.logging.",
      "cdap.",
      "io.cdap.",
      "twill.",
      "org.apache.twill.",
      "hadoop.",
      "org.apache.hadoop.",
      "hive.",
      "spark.",
      "yarn.",
      "hbase.",
      "kafka.",
      "zookeeper.",
      "security.",
      "ssl.",
      "hdfs.",
      "dataset.",
      "os.",
      "jna.",
      "io.netty.",
      "org.xerial.",
      "org.sqlite.",
      "cdap_",
      "hadoop_",
      "spark_"
  );

  private static final Set<String> ALWAYS_BLOCKED_PROPERTY_KEYS = ImmutableSet.of(
      "user.dir",
      "user.home",
      "user.name",
      "root.namespace",
      "local.data.dir",
      "path.separator",
      "line.separator"
  );

  /**
   * Lowercase non-property JVM flag prefixes that are always blocked even if an operator mistakenly
   * adds them to {@link Constants.AppFabric#PROGRAM_USER_JVM_OPTS_ALLOWED_FLAGS}.
   */
  private static final Set<String> ALWAYS_BLOCKED_FLAG_PREFIXES = ImmutableSet.of(
      "-xx:on",
      "-xx:errorfile",
      "-xx:heapdumppath",
      "-xx:logfile",
      "-xx:compilecommand",
      "-xx:sharedarchivefile",
      "-xx:archiveclassesatexit",
      "-xx:flightrecorder",
      "-xx:startflightrecording",
      "-xx:jfr",
      "-xx:flags",
      "-xx:+unlock",
      "-xx:unlock",
      "-javaagent",
      "-agentpath",
      "-agentlib",
      "-xrun",
      "-xbootclasspath",
      "-xpatch",
      "--patch-module",
      "--add-opens",
      "--add-exports",
      "--upgrade-module-path",
      "--module-path",
      "--class-path",
      "-classpath",
      "-cp",
      "-splash",
      "-xlog",
      "-xmx",
      "-xms",
      "@"
  );

  private static final Set<String> ALWAYS_BLOCKED_EXACT_FLAGS = ImmutableSet.of(
      "-p",
      "-m",
      "-jar"
  );

  private static final Set<String> SPARK_JAVA_OPTIONS_KEYS = ImmutableSet.of(
      "spark.driver.extrajavaoptions",
      "spark.executor.extrajavaoptions",
      "spark.driver.defaultjavaoptions",
      "spark.executor.defaultjavaoptions",
      "spark.yarn.am.extrajavaoptions"
  );

  private static final Set<String> BLOCKED_MASTER_ENV_SPARK_PREFIXES = ImmutableSet.of(
      "spark.kubernetes.",
      "spark.executorenv.",
      "spark.driverenv.",
      "spark.yarn.appmasterenv.",
      "spark.mesos.driverenv.",
      "spark.mesos.executorenv."
  );

  private static final Set<String> BLOCKED_MASTER_ENV_SPARK_KEYS = ImmutableSet.of(
      "spark.driver.extraclasspath",
      "spark.executor.extraclasspath",
      "spark.driver.extralibrarypath",
      "spark.executor.extralibrarypath",
      "spark.driver.userclasspathfirst",
      "spark.executor.userclasspathfirst",
      "spark.plugins",
      "spark.pyspark.python",
      "spark.pyspark.driver.python"
  );

  private JvmOptionsValidator() {
  }

  /**
   * Validates user-supplied JVM options (e.g. {@code system.program.jvm.opts}) against syntax rules
   * and an immutable blocklist of dangerous properties/flags, plus optional operator allowlists
   * configured via {@link Constants.AppFabric#PROGRAM_USER_JVM_OPTS_ALLOWED_PROPERTIES} and
   * {@link Constants.AppFabric#PROGRAM_USER_JVM_OPTS_ALLOWED_FLAGS}.
   *
   * @param cConf {@link CConfiguration} providing the operator allowlist and config keys
   * @param jvmOpts raw JVM options string from user runtime arguments, preferences, or schedules
   * @throws IllegalArgumentException if any token is disallowed or malformed
   */
  public static void validateUserJvmOptions(CConfiguration cConf,
      @Nullable String jvmOpts) {
    validateUserJvmOptions(cConf, jvmOpts, DEFAULT_OPTION_NAME);
  }

  /**
   * Validates user-supplied JVM options for a specific option name (e.g.,
   * {@code system.program.jvm.opts}, scoped variants, or {@code spark.driver.extraJavaOptions}).
   *
   * <p>Every property key is checked against an immutable set of dangerous JVM/framework prefixes
   * and against {@code cConf.getRaw(key)} to prevent overriding {@code ${var}} substitutions inside
   * container {@code cConf.xml}. Non-property flags are likewise checked against an immutable set of
   * dangerous JVM flags. When {@link Constants.AppFabric#PROGRAM_USER_JVM_OPTS_ALLOWED_PROPERTIES}
   * or {@link Constants.AppFabric#PROGRAM_USER_JVM_OPTS_ALLOWED_FLAGS} is non-empty, only tokens
   * listed in the corresponding allowlist are permitted.
   *
   * @param cConf {@link CConfiguration} providing operator allowlists and config keys
   * @param jvmOpts raw JVM options string from user runtime arguments, preferences, or schedules
   * @param optionName name of the option being validated (used in error messages)
   * @throws IllegalArgumentException if any token is disallowed or malformed
   */
  public static void validateUserJvmOptions(CConfiguration cConf,
      @Nullable String jvmOpts, String optionName) {
    Objects.requireNonNull(cConf, "cConf must not be null");
    if (jvmOpts == null) {
      return;
    }
    String optLabel = (optionName == null || optionName.isEmpty())
        ? DEFAULT_OPTION_NAME : optionName;
    rejectControlChars(jvmOpts, "User JVM options (" + optLabel + ")");
    String trimmed = jvmOpts.trim();
    if (trimmed.isEmpty()) {
      return;
    }

    Set<String> allowedKeys = ImmutableSet.copyOf(cConf.getTrimmedStrings(
        Constants.AppFabric.PROGRAM_USER_JVM_OPTS_ALLOWED_PROPERTIES));
    Set<String> allowedFlags = ImmutableSet.copyOf(cConf.getTrimmedStrings(
        Constants.AppFabric.PROGRAM_USER_JVM_OPTS_ALLOWED_FLAGS));
    String[] tokens = trimmed.split("[ \t]+");
    for (String token : tokens) {
      if (token.isEmpty()) {
        continue;
      }
      if (!token.startsWith("-D")) {
        if (isAlwaysBlockedNonPropertyFlag(token)) {
          throw new IllegalArgumentException(
              String.format("JVM option '%s' is not allowed in %s.", token, optLabel));
        }
        if (!SAFE_NON_PROPERTY_FLAG.matcher(token).matches()
            || (!allowedFlags.isEmpty() && !allowedFlags.contains(token))) {
          throw new IllegalArgumentException(
              String.format(
                  "Invalid user JVM option '%s' in %s: disallowed flag or not in %s.",
                  token, optLabel, Constants.AppFabric.PROGRAM_USER_JVM_OPTS_ALLOWED_FLAGS));
        }
        continue;
      }

      if (token.length() <= 2) {
        throw new IllegalArgumentException(
            String.format(
                "Invalid user JVM option '%s' in %s: empty system property name.",
                token, optLabel));
      }

      String keyValue = token.substring(2);
      int eqIdx = keyValue.indexOf('=');
      String key = eqIdx >= 0 ? keyValue.substring(0, eqIdx) : keyValue;
      String value = eqIdx >= 0 ? keyValue.substring(eqIdx + 1) : "";

      if (!SAFE_SYSTEM_PROPERTY_KEY.matcher(key).matches()) {
        throw new IllegalArgumentException(
            String.format("Invalid system property name '%s' in %s.", key, optLabel));
      }
      if (isAlwaysBlockedPropertyKey(cConf, key)) {
        throw new IllegalArgumentException(
            String.format("System property '%s' is not allowed in %s.", key, optLabel));
      }
      if (!allowedKeys.isEmpty() && !allowedKeys.contains(key)) {
        throw new IllegalArgumentException(
            String.format(
                "System property '%s' is not in the allowed list (%s) for %s.",
                key, Constants.AppFabric.PROGRAM_USER_JVM_OPTS_ALLOWED_PROPERTIES, optLabel));
      }
      Pattern valuePattern = NON_PROXY_HOSTS_PROPERTY.equals(key)
          ? SAFE_NON_PROXY_HOSTS_VALUE : SAFE_SYSTEM_PROPERTY_VALUE;
      if (!valuePattern.matcher(value).matches()) {
        throw new IllegalArgumentException(
            String.format(
                "Invalid value for system property '%s' in %s: disallowed characters detected.",
                key, optLabel));
      }
    }
  }

  /**
   * Validates a user-supplied Spark configuration entry when submitting Spark jobs inside a
   * {@code MasterEnvironment} (such as Kubernetes pods inheriting the CDAP service account).
   *
   * <p>Blocks environment variable injection ({@code spark.kubernetes.driverEnv.*},
   * {@code spark.executorEnv.*}, etc.), Kubernetes pod/image/secret/volume/auth overrides
   * ({@code spark.kubernetes.*}), classpath/native-library/plugin/interpreter overrides, and
   * enforces {@link #validateUserJvmOptions} on Spark Java options keys.
   *
   * @param cConf {@link CConfiguration} providing operator allowlists and config keys
   * @param key Spark configuration key
   * @param value Spark configuration value
   * @throws IllegalArgumentException if the Spark configuration key or value is disallowed
   */
  public static void validateMasterEnvSparkProperty(CConfiguration cConf,
      @Nullable String key, @Nullable String value) {
    Objects.requireNonNull(cConf, "cConf must not be null");
    if (key == null) {
      return;
    }
    String lower = key.toLowerCase(Locale.ROOT);
    if (SPARK_JAVA_OPTIONS_KEYS.contains(lower)) {
      validateUserJvmOptions(cConf, value, key);
      return;
    }
    if (BLOCKED_MASTER_ENV_SPARK_KEYS.contains(lower)) {
      throw new IllegalArgumentException(
          String.format(
              "Spark configuration '%s' is not allowed when submitting to a master environment.",
              key));
    }
    for (String prefix : BLOCKED_MASTER_ENV_SPARK_PREFIXES) {
      if (lower.startsWith(prefix)) {
        throw new IllegalArgumentException(
            String.format(
                "Spark configuration '%s' is not allowed when submitting to a master environment.",
                key));
      }
    }
  }

  /**
   * Validates operator-supplied launcher JVM options (e.g. {@code app.program.jvm.opts} from
   * {@code cConf}) against control characters and line injection.
   *
   * @param jvmOpts JVM options string passed to a launcher or Twill preparer
   * @throws IllegalArgumentException if control characters (such as newlines or NUL) are present
   */
  public static void validateLauncherJvmOptions(@Nullable String jvmOpts) {
    if (jvmOpts == null) {
      return;
    }
    rejectControlChars(jvmOpts, "JVM options");
  }

  private static boolean isAlwaysBlockedPropertyKey(CConfiguration cConf, String key) {
    if (cConf.getRaw(key) != null) {
      return true;
    }
    String lower = key.toLowerCase(Locale.ROOT);
    if (ALWAYS_BLOCKED_PROPERTY_KEYS.contains(lower)) {
      return true;
    }
    for (String prefix : ALWAYS_BLOCKED_PROPERTY_PREFIXES) {
      if (lower.startsWith(prefix)) {
        return true;
      }
    }
    return false;
  }

  private static boolean isAlwaysBlockedNonPropertyFlag(String token) {
    String lower = token.toLowerCase(Locale.ROOT);
    if (ALWAYS_BLOCKED_EXACT_FLAGS.contains(lower)) {
      return true;
    }
    for (String prefix : ALWAYS_BLOCKED_FLAG_PREFIXES) {
      if (lower.startsWith(prefix)) {
        return true;
      }
    }
    return false;
  }

  private static void rejectControlChars(String value, String label) {
    for (int i = 0; i < value.length(); i++) {
      char ch = value.charAt(i);
      if (ch == '\r' || ch == '\n' || ch == '\0' || (ch < 0x20 && ch != '\t') || ch == 0x7F) {
        throw new IllegalArgumentException(
            String.format("%s contains disallowed control character (0x%02x).", label, (int) ch));
      }
    }
  }
}
