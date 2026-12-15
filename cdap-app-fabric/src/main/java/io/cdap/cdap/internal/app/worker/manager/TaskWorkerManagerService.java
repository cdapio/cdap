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

package io.cdap.cdap.internal.app.worker.manager;

import com.google.common.util.concurrent.AbstractIdleService;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import com.google.inject.Inject;
import com.google.inject.Singleton;
import com.google.inject.name.Named;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.discovery.ResolvingDiscoverable;
import io.cdap.cdap.common.discovery.URIScheme;
import io.cdap.cdap.common.internal.remote.ClientValidator;
import io.cdap.cdap.common.security.HttpsEnabler;
import io.cdap.cdap.security.impersonation.SecurityUtil;
import io.cdap.http.SSLHandlerFactory;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.timeout.IdleStateHandler;
import io.netty.util.concurrent.Future;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import org.apache.twill.common.Cancellable;
import org.apache.twill.discovery.DiscoveryService;
import org.apache.twill.discovery.DiscoveryServiceClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Routes task requests to task workers leased per namespace. A singleton, since it owns the
 * lease table.
 */
@Singleton
public class TaskWorkerManagerService extends AbstractIdleService {

  /** Names the {@link DiscoveryServiceClient} that resolves each task worker's address. */
  public static final String WORKER_DISCOVERY = "taskWorkerManagerWorkerDiscovery";

  private static final Logger LOG = LoggerFactory.getLogger(TaskWorkerManagerService.class);

  private final CConfiguration cConf;
  private final SConfiguration sConf;
  private final String bindAddress;
  private final int bindPort;
  private final int bossThreads;
  private final int workerThreads;
  private final boolean internalSslEnabled;
  private final TaskWorkerLeaseManager leaseManager;
  private final DiscoveryService discoveryService;
  private final DiscoveryServiceClient discoveryServiceClient;
  private final ClientValidator clientValidator;

  private EventLoopGroup bossGroup;
  private EventLoopGroup workerGroup;
  private Cancellable cancelDiscovery;

  /**
   * Creates the service with an explicit {@link ClientValidator}.
   *
   * @param cConf the configuration to read the bind address, threads and TLS setting from
   * @param sConf the security configuration for the server's keystore when TLS is enabled
   * @param discoveryService registers the manager so App Fabric can find it
   * @param discoveryServiceClient resolves each task worker's own address
   * @param clientValidator validates inbound caller tokens before lease admission
   */
  @Inject
  public TaskWorkerManagerService(CConfiguration cConf, SConfiguration sConf,
      DiscoveryService discoveryService,
      @Named(WORKER_DISCOVERY) DiscoveryServiceClient discoveryServiceClient,
      ClientValidator clientValidator) {
    this.cConf = cConf;
    this.sConf = sConf;
    this.bindAddress = cConf.get(Constants.TaskWorkerManager.ADDRESS);
    this.bindPort = cConf.getInt(Constants.TaskWorkerManager.PORT);
    this.bossThreads = cConf.getInt(Constants.TaskWorkerManager.BOSS_THREADS);
    this.workerThreads = cConf.getInt(Constants.TaskWorkerManager.WORKER_THREADS);
    this.internalSslEnabled = cConf.getBoolean(Constants.Security.SSL.INTERNAL_ENABLED);
    this.leaseManager = new TaskWorkerLeaseManager(cConf, System::nanoTime);
    this.discoveryService = discoveryService;
    this.discoveryServiceClient = discoveryServiceClient;
    this.clientValidator = Objects.requireNonNull(clientValidator,
        "clientValidator cannot be null");
  }

  @Override
  protected void startUp() throws Exception {
    LOG.debug("Starting TaskWorkerManagerService on {}:{} (internalSslEnabled={})",
        bindAddress, bindPort, internalSslEnabled);

    if (SecurityUtil.isInternalAuthEnabled(cConf) && clientValidator == ClientValidator.NO_OP) {
      throw new IllegalStateException(
          "A real ClientValidator is required when internal authentication is enabled");
    }
    final ClientValidator requestClientValidator = clientValidator;

    // Warm the discovery cache so the first request doesn't see an empty worker list.
    discoveryServiceClient.discover(Constants.Service.TASK_WORKER);

    // Same keystore setup as TaskWorkerService: when ssl.internal.cert.path is unset in the manager
    // worker, HttpsEnabler generates a self-signed certificate in memory.
    final SSLHandlerFactory sslHandlerFactory = internalSslEnabled
        ? new HttpsEnabler().configureKeyStore(cConf, sConf).createSSLHandlerFactory()
        : null;

    bossGroup = new NioEventLoopGroup(bossThreads,
        new ThreadFactoryBuilder().setDaemon(true)
            .setNameFormat("task-worker-manager-boss-%d").build());
    workerGroup = new NioEventLoopGroup(workerThreads,
        new ThreadFactoryBuilder().setDaemon(true)
            .setNameFormat("task-worker-manager-worker-%d").build());

    try {
      ServerBootstrap bootstrap = new ServerBootstrap();
      bootstrap.group(bossGroup, workerGroup)
          .channel(NioServerSocketChannel.class)
          .childOption(ChannelOption.SO_KEEPALIVE, true)
          .childHandler(new ChannelInitializer<SocketChannel>() {
            @Override
            protected void initChannel(SocketChannel ch) {
              ChannelPipeline pipeline = ch.pipeline();
              if (sslHandlerFactory != null) {
                pipeline.addLast("ssl", sslHandlerFactory.create(ch.alloc()));
              }
              pipeline.addLast(new IdleStateHandler(30, 0, 0));
              pipeline.addLast(new HttpServerCodec());
              // No HttpObjectAggregator: stream task bodies chunk-by-chunk instead of buffering.
              pipeline.addLast(new TaskWorkerManagerFrontendHandler(
                  leaseManager, discoveryServiceClient, internalSslEnabled,
                  requestClientValidator));
            }
          });

      Channel serverChannel = bootstrap.bind(bindAddress, bindPort).sync().channel();

      // Register only once listening, using the bound address so port 0 works.
      InetSocketAddress boundAddress = (InetSocketAddress) serverChannel.localAddress();
      URIScheme uriScheme = internalSslEnabled ? URIScheme.HTTPS : URIScheme.HTTP;
      cancelDiscovery = discoveryService.register(ResolvingDiscoverable.of(
          uriScheme.createDiscoverable(Constants.Service.TASK_WORKER_MANAGER, boundAddress)));

      LOG.info("Task worker manager started on {} ({})", boundAddress, uriScheme);
    } catch (Throwable t) {
      shutDown();
      throw t;
    }
  }

  @Override
  protected void shutDown() throws Exception {
    LOG.debug("Stopping TaskWorkerManagerService");

    // Deregister first so App Fabric stops resolving this worker, then shut down the event loops, which
    // also closes the server socket.
    if (cancelDiscovery != null) {
      cancelDiscovery.cancel();
    }

    List<Future<?>> futures = new ArrayList<>();
    if (bossGroup != null) {
      futures.add(bossGroup.shutdownGracefully(0, 5, TimeUnit.SECONDS));
    }
    if (workerGroup != null) {
      futures.add(workerGroup.shutdownGracefully(0, 5, TimeUnit.SECONDS));
    }

    for (Future<?> future : futures) {
      future.awaitUninterruptibly();
    }

    LOG.debug("Stopping TaskWorkerManagerService has completed");
  }
}
