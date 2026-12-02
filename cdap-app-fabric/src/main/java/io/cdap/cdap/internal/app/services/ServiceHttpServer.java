/*
 * Copyright © 2014-2019 Cask Data, Inc.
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

package io.cdap.cdap.internal.app.services;

import com.google.common.reflect.TypeToken;
import io.cdap.cdap.api.Transactional;
import io.cdap.cdap.api.Transactionals;
import io.cdap.cdap.api.TxCallable;
import io.cdap.cdap.api.TxRunnable;
import io.cdap.cdap.api.annotation.TransactionControl;
import io.cdap.cdap.api.artifact.ArtifactManager;
import io.cdap.cdap.api.metadata.MetadataReader;
import io.cdap.cdap.api.metrics.MetricsCollectionService;
import io.cdap.cdap.api.metrics.MetricsContext;
import io.cdap.cdap.api.security.store.SecureStore;
import io.cdap.cdap.api.security.store.SecureStoreManager;
import io.cdap.cdap.api.service.AbstractSystemService;
import io.cdap.cdap.api.service.Service;
import io.cdap.cdap.api.service.ServiceContext;
import io.cdap.cdap.api.service.ServiceSpecification;
import io.cdap.cdap.api.service.http.AbstractSystemHttpServiceHandler;
import io.cdap.cdap.api.service.http.HttpServiceContext;
import io.cdap.cdap.api.service.http.HttpServiceHandler;
import io.cdap.cdap.api.service.http.HttpServiceHandlerSpecification;
import io.cdap.cdap.app.program.Program;
import io.cdap.cdap.app.runtime.ProgramOptions;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.encryption.AeadCipher;
import io.cdap.cdap.common.http.AuthenticationChannelHandler;
import io.cdap.cdap.common.http.CommonNettyHttpServiceFactory;
import io.cdap.cdap.common.internal.remote.RemoteClientFactory;
import io.cdap.cdap.common.internal.remote.RemoteTaskExecutorFactory;
import io.cdap.cdap.common.lang.InstantiatorFactory;
import io.cdap.cdap.common.lang.PropertyFieldSetter;
import io.cdap.cdap.common.logging.LoggingContext;
import io.cdap.cdap.common.namespace.NamespaceQueryAdmin;
import io.cdap.cdap.common.security.HttpsEnabler;
import io.cdap.cdap.common.security.auth.CallerTrustTier;
import io.cdap.cdap.common.security.auth.ChannelAuthenticationMode;
import io.cdap.cdap.common.security.auth.EndpointAuthPolicyFragment;
import io.cdap.cdap.common.security.auth.EndpointAuthRule;
import io.cdap.cdap.common.security.auth.ServiceEndpointAuthPolicy;
import io.cdap.cdap.common.security.auth.WorkerScope;
import io.cdap.cdap.data2.dataset2.DatasetFramework;
import io.cdap.cdap.data2.metadata.writer.FieldLineageWriter;
import io.cdap.cdap.data2.metadata.writer.MetadataPublisher;
import io.cdap.cdap.data2.transaction.Transactions;
import io.cdap.cdap.internal.app.runtime.AppStateStoreProvider;
import io.cdap.cdap.internal.app.runtime.DataSetFieldSetter;
import io.cdap.cdap.internal.app.runtime.MetricsFieldSetter;
import io.cdap.cdap.internal.app.runtime.ThrowingRunnable;
import io.cdap.cdap.internal.app.runtime.artifact.PluginFinder;
import io.cdap.cdap.internal.app.runtime.plugin.PluginInstantiator;
import io.cdap.cdap.internal.app.runtime.service.BasicServiceContext;
import io.cdap.cdap.internal.app.runtime.service.BasicSystemServiceContext;
import io.cdap.cdap.internal.app.runtime.service.http.AbstractDelegatorContext;
import io.cdap.cdap.internal.app.runtime.service.http.AbstractServiceHttpServer;
import io.cdap.cdap.internal.app.runtime.service.http.BasicHttpServiceContext;
import io.cdap.cdap.internal.app.runtime.service.http.BasicSystemHttpServiceContext;
import io.cdap.cdap.internal.lang.Reflections;
import io.cdap.cdap.messaging.spi.MessagingService;
import io.cdap.cdap.metadata.PreferencesFetcher;
import io.cdap.cdap.proto.ProgramType;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.security.spi.authorization.ContextAccessEnforcer;
import io.cdap.cdap.spi.data.transaction.TransactionRunner;
import io.cdap.http.NettyHttpService;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import javax.annotation.Nullable;
import org.apache.tephra.TransactionSystemClient;
import org.apache.twill.api.ServiceAnnouncer;
import org.apache.twill.discovery.DiscoveryServiceClient;

/**
 * A guava Service which runs a {@link NettyHttpService} with a list of {@link
 * HttpServiceHandler}s.
 */
public class ServiceHttpServer extends AbstractServiceHttpServer<HttpServiceHandler> {

  private final ServiceSpecification serviceSpecification;
  private final BasicServiceContext serviceContext;
  private final BasicHttpServiceContext httpServiceContext;
  private final CConfiguration cConf;
  private final AtomicInteger instanceCount;
  private final BasicHttpServiceContextFactory contextFactory;
  private final NamespaceQueryAdmin namespaceQueryAdmin;
  private final CommonNettyHttpServiceFactory commonNettyHttpServiceFactory;
  private final Program program;
  private final SConfiguration sConf;

  private Service service;

  public ServiceHttpServer(String host, Program program, ProgramOptions programOptions,
      CConfiguration cConf, ServiceSpecification spec,
      int instanceId, int instanceCount, ServiceAnnouncer serviceAnnouncer,
      MetricsCollectionService metricsCollectionService, DatasetFramework datasetFramework,
      TransactionSystemClient txClient, DiscoveryServiceClient discoveryServiceClient,
      @Nullable PluginInstantiator pluginInstantiator,
      SecureStore secureStore, SecureStoreManager secureStoreManager,
      MessagingService messagingService,
      ArtifactManager artifactManager, MetadataReader metadataReader,
      MetadataPublisher metadataPublisher, NamespaceQueryAdmin namespaceQueryAdmin,
      PluginFinder pluginFinder, FieldLineageWriter fieldLineageWriter,
      TransactionRunner transactionRunner, PreferencesFetcher preferencesFetcher,
      RemoteClientFactory remoteClientFactory, ContextAccessEnforcer contextAccessEnforcer,
      CommonNettyHttpServiceFactory commonNettyHttpServiceFactory,
      AppStateStoreProvider appStateStoreProvider, SConfiguration sConf,
      RemoteTaskExecutorFactory remoteTaskExecutorFactory) {
    super(host, program, programOptions, instanceId, serviceAnnouncer, TransactionControl.IMPLICIT);

    this.cConf = cConf;
    this.sConf = sConf;
    this.serviceSpecification = spec;
    this.instanceCount = new AtomicInteger(instanceCount);
    this.commonNettyHttpServiceFactory = commonNettyHttpServiceFactory;
    this.contextFactory = createContextFactory(program, programOptions, instanceId,
        this.instanceCount,
        metricsCollectionService, datasetFramework, discoveryServiceClient,
        txClient, pluginInstantiator, secureStore, secureStoreManager,
        messagingService, artifactManager, metadataReader, metadataPublisher,
        pluginFinder, fieldLineageWriter, transactionRunner,
        preferencesFetcher, remoteClientFactory, contextAccessEnforcer,
        appStateStoreProvider, remoteTaskExecutorFactory);

    Class<?> serviceClass = null;
    try {
      serviceClass = program.getClassLoader().loadClass(serviceSpecification.getClassName());
    } catch (ClassNotFoundException e) {
      // this should not happen, the service should never be able to get deployed
    }

    if (serviceClass != null && AbstractSystemService.class.isAssignableFrom(serviceClass)) {
      this.serviceContext = new BasicSystemServiceContext(spec, program, programOptions, instanceId,
          this.instanceCount, cConf, metricsCollectionService,
          datasetFramework, txClient, pluginInstantiator,
          secureStore, secureStoreManager, messagingService,
          metadataReader, metadataPublisher, namespaceQueryAdmin,
          fieldLineageWriter, transactionRunner, remoteClientFactory,
          artifactManager, appStateStoreProvider);
    } else {
      this.serviceContext = new BasicServiceContext(spec, program, programOptions, instanceId,
          this.instanceCount,
          cConf, metricsCollectionService, datasetFramework, txClient,
          pluginInstantiator,
          secureStore, secureStoreManager, messagingService, metadataReader,
          metadataPublisher, namespaceQueryAdmin, fieldLineageWriter,
          remoteClientFactory, artifactManager, appStateStoreProvider);
    }
    this.httpServiceContext = contextFactory.create(null, null);
    this.namespaceQueryAdmin = namespaceQueryAdmin;
    this.program = program;
  }

  @Override
  protected void initializeService() throws Exception {
    super.initializeService();
    // Instantiate service instance
    Class<?> serviceClass = program.getClassLoader().loadClass(serviceSpecification.getClassName());
    @SuppressWarnings("unchecked")
    TypeToken<Service> serviceType = (TypeToken<Service>) TypeToken.of(serviceClass);
    service = new InstantiatorFactory(false).get(serviceType).create();
    // Initialize service
    // Service is always using Explicit transaction
    TransactionControl txControl = Transactions.getTransactionControl(TransactionControl.EXPLICIT,
        Service.class,
        service, "initialize", ServiceContext.class);
    serviceContext.initializeProgram(service, txControl, false);
  }

  @Override
  protected void destroyService() throws Exception {
    super.destroyService();
    if (service == null) {
      return;
    }
    // Service is always using Explicit transaction
    TransactionControl txControl = Transactions.getTransactionControl(TransactionControl.EXPLICIT,
        Service.class, service, "destroy");
    serviceContext.destroyProgram(service, txControl, false);
    serviceContext.close();
  }

  @Override
  protected List<HandlerDelegatorContext> createDelegatorContexts() throws Exception {
    // Constructs all handler delegator. It is for bridging ServiceHttpHandler and HttpHandler (in netty-http).
    List<HandlerDelegatorContext> delegatorContexts = new ArrayList<>();
    InstantiatorFactory instantiatorFactory = new InstantiatorFactory(false);

    for (HttpServiceHandlerSpecification handlerSpec : serviceSpecification.getHandlers()
        .values()) {
      Class<?> handlerClass = getProgram().getClassLoader().loadClass(handlerSpec.getClassName());
      @SuppressWarnings("unchecked")
      TypeToken<HttpServiceHandler> type = TypeToken.of((Class<HttpServiceHandler>) handlerClass);

      MetricsContext metrics = httpServiceContext.getProgramMetrics().childContext(
          BasicHttpServiceContext.createMetricsTags(handlerSpec, getInstanceId()));
      delegatorContexts.add(new HandlerDelegatorContext(type, instantiatorFactory, handlerSpec,
          contextFactory, metrics));
    }
    return delegatorContexts;

  }

  @Override
  protected String getRoutingPathName() {
    return ProgramType.SERVICE.getCategoryName();
  }

  @Override
  protected LoggingContext getLoggingContext() {
    return httpServiceContext.getLoggingContext();
  }

  /**
   * @return a service builder preconfigured with common settings. {@link
   *     AuthenticationChannelHandler} will be added if security is on in the configuration. Also
   *     {@link io.cdap.cdap.common.HttpExceptionHandler} will be installed.
   */
  @Override
  protected NettyHttpService.Builder createHttpServiceBuilder(String serviceName) {
    boolean isSystemService = NamespaceId.SYSTEM.equals(program.getId().getNamespaceId());
    ChannelAuthenticationMode authMode = isSystemService
        ? ChannelAuthenticationMode.STRICT
        : ChannelAuthenticationMode.USER_PROGRAM_SERVICE;
    NettyHttpService.Builder builder = isSystemService
        ? commonNettyHttpServiceFactory.builder(serviceName, authMode, createSystemAppPolicy())
        : commonNettyHttpServiceFactory.builder(serviceName, authMode);
    if (cConf.getBoolean(Constants.Security.SSL.INTERNAL_ENABLED)) {
      new HttpsEnabler().configureKeyStore(cConf, sConf).enable(builder);
    }
    return builder;
  }

  /**
   * Constructs a {@link ServiceEndpointAuthPolicy} scoped strictly to this
   * {@code NamespaceId.SYSTEM} service's {@code (system, appName, serviceName)} prefix for
   * connection, OAuth, dataprep config, and delta assessor state/offset endpoints invoked by
   * workers and remote runtimes.
   */
  private ServiceEndpointAuthPolicy createSystemAppPolicy() {
    String appName = program.getId().getApplication();
    String svcName = program.getId().getProgram();
    String methodsBase = String.format(
        "%s/namespaces/%s/apps/%s/services/%s/methods/",
        Constants.Gateway.API_VERSION_3, NamespaceId.SYSTEM.getNamespace(), appName, svcName);
    String methodPrefix = methodsBase + "v1/";
    EndpointAuthRule delegatedReadRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(
            CallerTrustTier.SYSTEM,
            CallerTrustTier.EXTERNAL_USER,
            CallerTrustTier.RUNTIME)
        .allowWorkerWrappedExternal(
            WorkerScope.TASK_WORKER,
            WorkerScope.PREVIEW_RUNNER)
        .allowWorkerWrappedTaskDelegation(
            WorkerScope.TASK_WORKER,
            WorkerScope.PREVIEW_RUNNER)
        .build();
    EndpointAuthRule runtimeCallbackRule = new EndpointAuthRule.Builder()
        .allowDirectTiers(
            CallerTrustTier.SYSTEM,
            CallerTrustTier.EXTERNAL_USER,
            CallerTrustTier.RUNTIME)
        .build();
    EndpointAuthPolicyFragment.Builder fragment =
        new EndpointAuthPolicyFragment.Builder("system-service-" + appName + "-" + svcName);
    Predicate<String> anchoredConnectionsPath = path -> {
      String contextsPrefix = methodPrefix + "contexts/";
      if (!path.startsWith(contextsPrefix)) {
        return false;
      }
      int nextSlash = path.indexOf('/', contextsPrefix.length());
      if (nextSlash <= contextsPrefix.length()) {
        return false;
      }
      String afterNamespace = path.substring(nextSlash);
      return "/connections".equals(afterNamespace) || afterNamespace.startsWith("/connections/");
    };
    Predicate<String> oauthReadPath = path -> path.startsWith(methodPrefix + "oauth/provider/");
    Predicate<String> dataprepConfigPath = path ->
        "dataprep".equals(appName) && "service".equals(svcName)
            && (methodsBase + "config").equals(path);
    Predicate<String> deltaAssessorStatePath = path -> {
      if (!"delta".equals(appName) || !"assessor".equals(svcName)) {
        return false;
      }
      String contextsPrefix = methodPrefix + "contexts/";
      if (!path.startsWith(contextsPrefix)) {
        return false;
      }
      return path.endsWith("/offset") || path.contains("/states/");
    };
    fragment.addDynamicRule(
        (method, path) ->
            (("GET".equalsIgnoreCase(method) || "POST".equalsIgnoreCase(method))
                && anchoredConnectionsPath.test(path))
            || ("GET".equalsIgnoreCase(method) && oauthReadPath.test(path)),
        delegatedReadRule);
    fragment.addDynamicRule(
        (method, path) ->
            ("GET".equalsIgnoreCase(method) && dataprepConfigPath.test(path))
            || (("GET".equalsIgnoreCase(method) || "PUT".equalsIgnoreCase(method))
                && deltaAssessorStatePath.test(path)),
        runtimeCallbackRule);
    return new ServiceEndpointAuthPolicy(Collections.singletonList(fragment.build()));
  }

  private BasicHttpServiceContextFactory createContextFactory(Program program,
      ProgramOptions programOptions,
      int instanceId, final AtomicInteger instanceCount,
      MetricsCollectionService metricsCollectionService,
      DatasetFramework datasetFramework,
      DiscoveryServiceClient discoveryServiceClient,
      TransactionSystemClient txClient,
      @Nullable PluginInstantiator pluginInstantiator,
      SecureStore secureStore,
      SecureStoreManager secureStoreManager,
      MessagingService messagingService,
      ArtifactManager artifactManager,
      MetadataReader metadataReader,
      MetadataPublisher metadataPublisher,
      PluginFinder pluginFinder,
      FieldLineageWriter fieldLineageWriter,
      TransactionRunner transactionRunner,
      PreferencesFetcher preferencesFetcher,
      RemoteClientFactory remoteClientFactory,
      ContextAccessEnforcer contextAccessEnforcer,
      AppStateStoreProvider appStateStoreProvider,
      RemoteTaskExecutorFactory remoteTaskExecutorFactory) {
    return (spec, handlerClass) -> {
      if (handlerClass != null && AbstractSystemHttpServiceHandler.class.isAssignableFrom(
          handlerClass)) {
        return new BasicSystemHttpServiceContext(program, programOptions, cConf, spec, instanceId,
            instanceCount,
            metricsCollectionService, datasetFramework, discoveryServiceClient,
            txClient, pluginInstantiator, secureStore, secureStoreManager,
            messagingService, artifactManager, metadataReader, metadataPublisher,
            namespaceQueryAdmin, pluginFinder, fieldLineageWriter,
            transactionRunner, preferencesFetcher, remoteClientFactory,
            contextAccessEnforcer, appStateStoreProvider, remoteTaskExecutorFactory);
      }
      return new BasicHttpServiceContext(program, programOptions, cConf, spec, instanceId,
          instanceCount,
          metricsCollectionService, datasetFramework, discoveryServiceClient,
          txClient, pluginInstantiator, secureStore, secureStoreManager,
          messagingService, artifactManager, metadataReader, metadataPublisher,
          namespaceQueryAdmin, pluginFinder, fieldLineageWriter, remoteClientFactory,
          appStateStoreProvider);
    };
  }

  /**
   * Sets the total number of instances running for this service.
   */
  public void setInstanceCount(int instanceCount) {
    this.instanceCount.set(instanceCount);
  }

  /**
   * Helper class for carrying information about each user handler instance.
   */
  private final class HandlerDelegatorContext extends AbstractDelegatorContext<HttpServiceHandler> {

    private final HttpServiceHandlerSpecification spec;
    private final BasicHttpServiceContextFactory contextFactory;

    private HandlerDelegatorContext(TypeToken<HttpServiceHandler> handlerType,
        InstantiatorFactory instantiatorFactory,
        HttpServiceHandlerSpecification spec,
        BasicHttpServiceContextFactory contextFactory,
        MetricsContext handlerMetricsContext) {
      super(handlerType, instantiatorFactory, httpServiceContext.getProgramMetrics(),
          handlerMetricsContext);
      this.spec = spec;
      this.contextFactory = contextFactory;
    }

    @Override
    protected HandlerTaskExecutor createTaskExecutor(InstantiatorFactory instantiatorFactory)
        throws Exception {
      BasicHttpServiceContext context = contextFactory.create(spec, getHandlerType().getRawType());

      HttpServiceHandler handler = instantiatorFactory.get(getHandlerType()).create();
      Reflections.visit(handler, getHandlerType().getType(),
          new MetricsFieldSetter(context.getMetrics()),
          new DataSetFieldSetter(context),
          new PropertyFieldSetter(spec.getProperties()));

      return new HandlerTaskExecutor(handler) {
        @Override
        protected void initHandler(HttpServiceHandler handler) throws Exception {
          TransactionControl txCtrl = Transactions.getTransactionControl(
              context.getDefaultTxControl(), Object.class,
              handler, "initialize",
              HttpServiceContext.class);
          context.initializeProgram(handler, txCtrl, true);
        }

        @Override
        protected void destroyHandler(HttpServiceHandler handler) {
          TransactionControl txCtrl = Transactions.getTransactionControl(
              context.getDefaultTxControl(),
              Object.class, handler, "destroy");
          context.destroyProgram(handler, txCtrl, true);
        }

        @Override
        public void execute(ThrowingRunnable runnable, boolean transactional) throws Exception {
          if (transactional) {
            Transactionals.execute(context, (TxRunnable) datasetContext -> runnable.run(),
                Exception.class);
          } else {
            context.execute(runnable);
          }
        }

        @Override
        public <T> T execute(Callable<T> callable, boolean transactional) throws Exception {
          if (transactional) {
            return Transactionals.execute(context,
                (TxCallable<T>) datasetContext -> callable.call(), Exception.class);
          }
          return context.execute(callable);
        }

        @Override
        public void releaseCallResources() {
          context.releaseCallResources();
        }

        @Override
        public Transactional getTransactional() {
          return context;
        }

        @Override
        public void close() {
          super.close();
          context.close();
        }
      };
    }
  }
}
