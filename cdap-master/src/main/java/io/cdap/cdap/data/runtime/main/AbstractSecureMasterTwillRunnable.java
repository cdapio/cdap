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

package io.cdap.cdap.data.runtime.main;

import com.google.common.util.concurrent.Service;
import com.google.inject.Injector;
import io.cdap.cdap.common.twill.AbstractMasterTwillRunnable;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.verifier.SecurityStartupValidator;
import io.cdap.cdap.security.impersonation.SecurityUtil;
import java.util.List;
import org.apache.twill.api.TwillContext;

/**
 * Shared {@link AbstractMasterTwillRunnable} base for YARN master service runnables that validates
 * security startup invariants during initialization and registers {@link TokenManager} whenever
 * internal authentication is enabled.
 */
abstract class AbstractSecureMasterTwillRunnable extends AbstractMasterTwillRunnable {

  private Injector masterInjector;

  AbstractSecureMasterTwillRunnable(String name, String cConfName, String hConfName) {
    super(name, cConfName, hConfName);
  }

  @Override
  protected final Injector doInit(TwillContext context) {
    masterInjector = createMasterInjector(context);
    masterInjector.getInstance(SecurityStartupValidator.class)
        .validateMasterServiceStartup(true, false);
    postMasterInit(context, masterInjector);
    return masterInjector;
  }

  @Override
  protected final void addServices(List<? super Service> services) {
    if (SecurityUtil.isInternalAuthEnabled(getCConfiguration())) {
      services.add(masterInjector.getInstance(TokenManager.class));
    }
    addMasterServices(masterInjector, services);
  }

  /**
   * Prepares runnable-specific configuration and creates its Guice {@link Injector} without side
   * effects (such as starting log appenders or registering shutdown hooks) so startup security
   * validation fails fast before any side effects occur.
   */
  protected abstract Injector createMasterInjector(TwillContext context);

  /**
   * Performs runnable-specific post-validation initialization (such as initializing log appenders
   * or registering shutdown hooks) after {@link SecurityStartupValidator} succeeds.
   */
  protected void postMasterInit(TwillContext context, Injector injector) {
    // Subclasses override when post-validation initialization is needed.
  }

  /**
   * Populates runnable-specific services to start after common base services and
   * {@link TokenManager}.
   */
  protected abstract void addMasterServices(Injector injector, List<? super Service> services);
}
