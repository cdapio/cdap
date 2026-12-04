/*
 * Copyright © 2017 Cask Data, Inc.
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

package io.cdap.cdap.messaging;

import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.internal.io.ASMDatumWriterFactory;
import io.cdap.cdap.internal.io.ASMFieldAccessorFactory;
import io.cdap.cdap.internal.io.ReflectionDatumReaderFactory;
import io.cdap.cdap.proto.id.InstanceId;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.TopicId;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.proto.security.StandardPermission;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.AccessTokenCodec;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authorization.AccessEnforcer;
import io.cdap.cdap.security.spi.authorization.NoOpAccessController;
import io.cdap.cdap.security.spi.authorization.UnauthorizedException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A util class for TMS.
 */
public final class MessagingServiceUtils {

  private static final Logger LOG = LoggerFactory.getLogger(MessagingServiceUtils.class);
  private static final String INTERNAL_ONLY_MESSAGE =
      "Only CDAP system services can access messaging endpoints.";
  private static final AccessTokenCodec ACCESS_TOKEN_CODEC = new AccessTokenCodec(
      new ReflectionDatumReaderFactory(),
      new ASMDatumWriterFactory(new ASMFieldAccessorFactory()));

  /**
   * Enforces that the current caller carries a valid signed internal service token and is not a
   * program-run ({@link Constants.Security.Authentication#RUNTIME_IDENTITY}) token.
   */
  public static void enforceInternalAuth(boolean internalAuthEnabled,
      AccessEnforcer internalAccessEnforcer,
      AuthenticationContext authenticationContext) throws UnauthorizedException {
    // Local/in-process TMS (e.g. Dataproc DefaultRuntimeJob, local preview) can inherit
    // internalAuthEnabled=true in cConf while binding NoOpAccessController.
    if (!internalAuthEnabled || internalAccessEnforcer instanceof NoOpAccessController) {
      return;
    }
    Principal caller = authenticationContext.getPrincipal();
    if (caller == null) {
      throw new UnauthorizedException(INTERNAL_ONLY_MESSAGE);
    }
    try {
      internalAccessEnforcer.enforce(InstanceId.SELF, caller, StandardPermission.GET);
      if (isProgramRunToken(caller.getFullCredential())) {
        throw new UnauthorizedException(INTERNAL_ONLY_MESSAGE);
      }
    } catch (UnauthorizedException e) {
      throw e;
    } catch (IOException | RuntimeException e) {
      throw new UnauthorizedException(INTERNAL_ONLY_MESSAGE, e);
    }
  }

  private static boolean isProgramRunToken(@Nullable Credential credential) throws IOException {
    if (credential == null || credential.getValue() == null) {
      return false;
    }
    AccessToken token = ACCESS_TOKEN_CODEC.decode(Base64.getDecoder().decode(credential.getValue()));
    return Constants.Security.Authentication.RUNTIME_IDENTITY.equals(
        token.getIdentifier().getUsername());
  }

  /**
   * Returns a set of system {@link TopicId} as configured by the {@link
   * Constants.MessagingSystem#SYSTEM_TOPICS} property.
   *
   * @param cConf the configuration to get the system topics
   * @param ignoreInvalidTopic if {@code true}, invalid topics will be ignored; otherwise
   *     exception will be raised
   * @return a set of valid system {@link TopicId}.
   * @throws IllegalArgumentException if {@code ignoreInvalidTopic} is {@code true} and there is
   *     invalid topic being configured
   */
  public static Set<TopicId> getSystemTopics(CConfiguration cConf, boolean ignoreInvalidTopic) {
    return getSystemTopics(
        cConf.getTrimmedStringCollection(Constants.MessagingSystem.SYSTEM_TOPICS),
        ignoreInvalidTopic);
  }

  /**
   * Returns a set of system {@link TopicId} parsed from the given topic specifications.
   *
   * @param topics collection of topic names or {@code prefix:count} specs
   * @param ignoreInvalidTopic if {@code true}, invalid topics will be ignored; otherwise
   *     exception will be raised
   * @return a set of valid system {@link TopicId}
   */
  public static Set<TopicId> getSystemTopics(Collection<String> topics,
      boolean ignoreInvalidTopic) {
    Set<TopicId> systemTopics = new LinkedHashSet<>();

    for (String topic : topics) {
      int idx = topic.lastIndexOf(':');
      if (idx < 0) {
        try {
          systemTopics.add(NamespaceId.SYSTEM.topic(topic));
        } catch (IllegalArgumentException e) {
          if (ignoreInvalidTopic) {
            LOG.warn("Ignore system topic '{}'. Reason: {}", topic, e.getMessage());
          } else {
            throw e;
          }
        }
        continue;
      }

      // If the current topic matches the format <common.prefix>:<total.topic.number>, expands it to
      // <total.topic.number> topics with the prefix <common.prefix> with numerical suffices
      // ranging from 0 to (<total.topic.number> - 1)
      try {
        int totalTopicCount = Integer.parseInt(topic.substring(idx + 1));
        if (totalTopicCount <= 0) {
          if (ignoreInvalidTopic) {
            LOG.warn(
                "Ignore system topic '{}' because the total topic number {} in it is not positive integer.",
                topic, totalTopicCount);
            continue;
          } else {
            throw new IllegalArgumentException(
                "Total topic number must be positive for system topic '" + topic + "'.");
          }
        }

        // Add it to a list first before adding to the result set to avoid any potential partial result.
        List<TopicId> expandedTopics = new ArrayList<>(totalTopicCount);
        String topicPrefix = topic.substring(0, idx);
        for (int i = 0; i < totalTopicCount; i++) {
          expandedTopics.add(NamespaceId.SYSTEM.topic(topicPrefix + i));
        }
        systemTopics.addAll(expandedTopics);
      } catch (NumberFormatException e) {
        if (ignoreInvalidTopic) {
          LOG.warn(
              "Ignore invalid system topic '{}' because of the invalid total topic number in it.",
              topic);
        } else {
          throw new IllegalArgumentException(
              "Total topic number must be a positive number for system topic '"
                  + topic + "'.");
        }
      } catch (IllegalArgumentException e) {
        if (ignoreInvalidTopic) {
          LOG.warn("Ignore system topic '{}'. Reason: {}", topic, e.getMessage());
        } else {
          throw e;
        }
      }
    }

    return Collections.unmodifiableSet(systemTopics);
  }


  private MessagingServiceUtils() {
    // no-op
  }
}
