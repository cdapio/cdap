/*
 * Copyright © 2016-2026 Cask Data, Inc.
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

package io.cdap.cdap.security.auth.context;

import com.google.inject.AbstractModule;
import com.google.inject.Inject;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.Module;
import com.google.inject.PrivateModule;
import com.google.inject.Provider;
import com.google.inject.Scopes;
import com.google.inject.TypeLiteral;
import com.google.inject.name.Names;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.internal.remote.DefaultInternalAuthenticator;
import io.cdap.cdap.common.internal.remote.InternalAuthenticator;
import io.cdap.cdap.common.internal.remote.NoOpInternalAuthenticator;
import io.cdap.cdap.common.internal.remote.WorkerRoleInternalAuthenticator;
import io.cdap.cdap.common.security.auth.SidecarWorkerRoleTokenSupplier;
import io.cdap.cdap.common.security.auth.WorkerRoleTokenSupplier;
import io.cdap.cdap.proto.security.Credential;
import io.cdap.cdap.proto.security.Principal;
import io.cdap.cdap.security.impersonation.SecurityUtil;
import io.cdap.cdap.security.spi.authentication.AuthenticationContext;
import io.cdap.cdap.security.spi.authentication.SecurityRequestContext;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Objects;
import javax.annotation.Nullable;
import org.apache.hadoop.security.UserGroupInformation;

/**
 * Exposes the right {@link AuthenticationContext} and scoped {@link InternalAuthenticator} bindings
 * via Guice modules based on the service or container role in which the process is running.
 */
public class AuthenticationContextModules {

  private static final Key<InternalAuthenticator> SYSTEM_AUTHENTICATOR_KEY = Key.get(
      InternalAuthenticator.class,
      Names.named(Constants.Security.Authentication.SYSTEM_INTERNAL_AUTHENTICATOR));
  private static final Key<InternalAuthenticator> WORKER_ROLE_AUTHENTICATOR_KEY = Key.get(
      InternalAuthenticator.class,
      Names.named(Constants.Security.Authentication.WORKER_ROLE_INTERNAL_AUTHENTICATOR));
  private static final Key<InternalAuthenticator> SERVICE_INTERNAL_AUTHENTICATOR_KEY = Key.get(
      InternalAuthenticator.class,
      Names.named(Constants.Security.Authentication.SERVICE_INTERNAL_AUTHENTICATOR));

  /**
   * An {@link AuthenticationContext} for HTTP requests in CDAP master/system services. Binds and
   * exposes {@code @Named("system") InternalAuthenticator} exclusively in master injectors so
   * untrusted worker pods can never resolve a {@code SYSTEM} authenticator.
   *
   * @return master authentication context module
   * @see SecurityRequestContext
   * @see SystemAuthenticationContext
   */
  public Module getMasterModule() {
    return new PrivateModule() {
      @Override
      protected void configure() {
        bind(new TypeLiteral<Class<? extends AuthenticationContext>>() {
        }).toInstance(SystemAuthenticationContext.class);
        bind(AuthenticationContext.class).toProvider(MasterAuthenticationContextProvider.class);
        bind(InternalAuthenticator.class).toProvider(InternalAuthenticatorProvider.class);
        bind(SYSTEM_AUTHENTICATOR_KEY).toProvider(SystemInternalAuthenticatorProvider.class);
        bind(SERVICE_INTERNAL_AUTHENTICATOR_KEY)
            .toProvider(SystemInternalAuthenticatorProvider.class);
        expose(AuthenticationContext.class);
        expose(InternalAuthenticator.class);
        expose(SYSTEM_AUTHENTICATOR_KEY);
        expose(SERVICE_INTERNAL_AUTHENTICATOR_KEY);
      }
    };
  }

  /**
   * Returns a Guice module that provides {@link AuthenticationContext},
   * {@link WorkerRoleTokenSupplier}, and {@code @Named("worker-role") InternalAuthenticator} for
   * untrusted worker pods ({@code TaskWorker} and {@code PreviewRunner}).
   *
   * @return worker authentication context module
   * @see WorkerAuthenticationContext
   */
  public Module getMasterWorkerModule() {
    return getMasterWorkerModule(null);
  }

  /**
   * Returns a Guice module for untrusted worker pods or child task injectors sharing an existing
   * pod-level singleton {@link WorkerRoleTokenSupplier}.
   *
   * @param sharedRoleTokenSupplier optional parent-pod singleton supplier, or {@code null} to bind
   *     a fresh singleton {@link SidecarWorkerRoleTokenSupplier}
   * @return worker authentication context module
   */
  public Module getMasterWorkerModule(@Nullable WorkerRoleTokenSupplier sharedRoleTokenSupplier) {
    return new PrivateModule() {
      @Override
      protected void configure() {
        if (sharedRoleTokenSupplier != null) {
          bind(WorkerRoleTokenSupplier.class).toInstance(sharedRoleTokenSupplier);
        } else {
          bind(WorkerRoleTokenSupplier.class)
              .to(SidecarWorkerRoleTokenSupplier.class)
              .in(Scopes.SINGLETON);
        }
        bind(new TypeLiteral<Class<? extends AuthenticationContext>>() {
        }).toInstance(WorkerAuthenticationContext.class);
        bind(AuthenticationContext.class).toProvider(MasterAuthenticationContextProvider.class);
        bind(InternalAuthenticator.class).toProvider(InternalAuthenticatorProvider.class);
        bind(WORKER_ROLE_AUTHENTICATOR_KEY)
            .toProvider(WorkerRoleInternalAuthenticatorProvider.class);
        bind(SERVICE_INTERNAL_AUTHENTICATOR_KEY)
            .toProvider(WorkerRoleInternalAuthenticatorProvider.class);
        expose(WorkerRoleTokenSupplier.class);
        expose(AuthenticationContext.class);
        expose(InternalAuthenticator.class);
        expose(WORKER_ROLE_AUTHENTICATOR_KEY);
        expose(SERVICE_INTERNAL_AUTHENTICATOR_KEY);
      }
    };
  }

  /**
   * An {@link AuthenticationContext} for use in program containers with a Kerberos principal. When
   * a run-bound runtime token is localized, the principal username is normalized to
   * {@link Constants.Security.Authentication#RUNTIME_IDENTITY}.
   *
   * @param cConf cluster configuration
   * @param principal optional Kerberos principal
   * @return program container authentication module
   */
  public Module getProgramContainerModule(CConfiguration cConf, final String principal) {
    return new AbstractModule() {
      @Override
      protected void configure() {
        Credential remoteCredentials = loadRemoteCredentials(cConf);
        String username = remoteCredentials != null
            ? Constants.Security.Authentication.RUNTIME_IDENTITY
            : getUsername();
        bind(AuthenticationContext.class)
            .toInstance(new ProgramContainerAuthenticationContext(
                new Principal(username, Principal.PrincipalType.USER, principal,
                    remoteCredentials)));
        bind(InternalAuthenticator.class).toProvider(InternalAuthenticatorProvider.class);
        bind(SERVICE_INTERNAL_AUTHENTICATOR_KEY).toProvider(InternalAuthenticatorProvider.class);
      }
    };
  }

  /**
   * An {@link AuthenticationContext} for use in program containers. When a run-bound runtime token
   * is localized, binds {@link Constants.Security.Authentication#RUNTIME_IDENTITY} as the principal
   * name so it matches the signed {@code RUNTIME} token claim.
   *
   * @param cConf cluster configuration
   * @return program container authentication module
   */
  public Module getProgramContainerModule(CConfiguration cConf) {
    return new AbstractModule() {
      @Override
      protected void configure() {
        Credential remoteCredentials = loadRemoteCredentials(cConf);
        if (remoteCredentials != null) {
          bind(AuthenticationContext.class)
              .toInstance(new ProgramContainerAuthenticationContext(new Principal(
                  Constants.Security.Authentication.RUNTIME_IDENTITY,
                  Principal.PrincipalType.USER,
                  remoteCredentials)));
        } else {
          bind(new TypeLiteral<Class<? extends AuthenticationContext>>() {
          }).toInstance(WorkerAuthenticationContext.class);
          bind(AuthenticationContext.class).toProvider(MasterAuthenticationContextProvider.class);
        }
        bind(InternalAuthenticator.class).toProvider(InternalAuthenticatorProvider.class);
        bind(SERVICE_INTERNAL_AUTHENTICATOR_KEY).toProvider(InternalAuthenticatorProvider.class);
      }
    };
  }

  private Credential loadRemoteCredentials(CConfiguration cConf) {
    Path secretFile = Paths.get(Constants.Security.Authentication.RUNTIME_TOKEN_FILE);
    if (Files.exists(secretFile)) {
      try {
        String token = new String(Files.readAllBytes(secretFile), StandardCharsets.UTF_8);
        return new Credential(token, Credential.CredentialType.INTERNAL);
      } catch (IOException e) {
        throw new IllegalStateException("Can't read runtime token file", e);
      }
    }
    String token = cConf.get(Constants.Security.Authentication.RUNTIME_TOKEN);
    return token == null ? null : new Credential(token, Credential.CredentialType.INTERNAL);
  }

  private String getUsername() {
    try {
      return UserGroupInformation.getCurrentUser().getShortUserName();
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to resolve current user short name", e);
    }
  }

  /**
   * An {@link AuthenticationContext} for use in tests that do not need authentication or
   * authorization.
   *
   * @return no-op authentication context module
   */
  public Module getNoOpModule() {
    return new AbstractModule() {
      @Override
      protected void configure() {
        bind(AuthenticationContext.class).to(AuthenticationTestContext.class);
        bind(InternalAuthenticator.class).toProvider(InternalAuthenticatorProvider.class);
        bind(SYSTEM_AUTHENTICATOR_KEY).toProvider(InternalAuthenticatorProvider.class);
        bind(WORKER_ROLE_AUTHENTICATOR_KEY).toProvider(InternalAuthenticatorProvider.class);
        bind(SERVICE_INTERNAL_AUTHENTICATOR_KEY).toProvider(InternalAuthenticatorProvider.class);
      }
    };
  }

  /**
   * {@link Provider} for {@link InternalAuthenticator} delegating to the active
   * {@link AuthenticationContext}.
   */
  private static final class InternalAuthenticatorProvider implements
      Provider<InternalAuthenticator> {

    private final CConfiguration cConf;
    private final Injector injector;

    @Inject
    InternalAuthenticatorProvider(CConfiguration cConf, Injector injector) {
      this.cConf = cConf;
      this.injector = injector;
    }

    @Override
    public InternalAuthenticator get() {
      if (SecurityUtil.isInternalAuthEnabled(cConf)
          || (cConf.getBoolean(Constants.Security.ENABLED)
              && cConf.getBoolean(Constants.Security.Authorization.ENABLED))) {
        return new DefaultInternalAuthenticator(injector.getInstance(AuthenticationContext.class));
      }
      return new NoOpInternalAuthenticator();
    }
  }

  /**
   * {@link Provider} for master-service {@code @Named("system")} {@link InternalAuthenticator}.
   */
  private static final class SystemInternalAuthenticatorProvider implements
      Provider<InternalAuthenticator> {

    private final CConfiguration cConf;
    private final Injector injector;

    @Inject
    SystemInternalAuthenticatorProvider(CConfiguration cConf, Injector injector) {
      this.cConf = cConf;
      this.injector = injector;
    }

    @Override
    public InternalAuthenticator get() {
      if (SecurityUtil.isInternalAuthEnabled(cConf)) {
        return injector.getInstance(SystemInternalAuthenticator.class);
      }
      return new NoOpInternalAuthenticator();
    }
  }

  /**
   * {@link Provider} for worker-pod {@code @Named("worker-role")} {@link InternalAuthenticator}.
   */
  private static final class WorkerRoleInternalAuthenticatorProvider implements
      Provider<InternalAuthenticator> {

    private final CConfiguration cConf;
    private final WorkerRoleTokenSupplier roleTokenSupplier;

    @Inject
    WorkerRoleInternalAuthenticatorProvider(CConfiguration cConf,
        WorkerRoleTokenSupplier roleTokenSupplier) {
      this.cConf = Objects.requireNonNull(cConf, "cConf");
      this.roleTokenSupplier = Objects.requireNonNull(roleTokenSupplier, "roleTokenSupplier");
    }

    @Override
    public InternalAuthenticator get() {
      if (SecurityUtil.isInternalAuthEnabled(cConf)) {
        return new WorkerRoleInternalAuthenticator(cConf, roleTokenSupplier);
      }
      return new NoOpInternalAuthenticator();
    }
  }

  /**
   * {@link Provider} for {@link AuthenticationContext} based on CDAP configuration for master
   * service and worker processes.
   */
  private static final class MasterAuthenticationContextProvider implements
      Provider<AuthenticationContext> {

    private final CConfiguration cConf;
    private final Injector injector;
    private final Class<? extends AuthenticationContext> internalAuthContextClass;

    @Inject
    MasterAuthenticationContextProvider(CConfiguration cConf, Injector injector,
        Class<? extends AuthenticationContext> internalAuthContextClass) {
      this.cConf = cConf;
      this.injector = injector;
      this.internalAuthContextClass = internalAuthContextClass;
    }

    @Override
    public AuthenticationContext get() {
      if (SecurityUtil.isInternalAuthEnabled(cConf)) {
        return injector.getInstance(internalAuthContextClass);
      }
      return injector.getInstance(MasterAuthenticationContext.class);
    }
  }
}
