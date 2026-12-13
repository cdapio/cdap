/*
 * Copyright © 2016-2021 Cask Data, Inc.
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

package io.cdap.cdap.gateway.router;

import com.google.common.base.Strings;
import com.google.common.base.Throwables;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.util.concurrent.AbstractIdleService;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import com.google.gson.JsonArray;
import com.google.gson.JsonPrimitive;
import com.google.inject.Inject;
import com.google.inject.name.Named;
import io.cdap.cdap.common.ServiceBindException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.conf.SConfiguration;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.security.HttpsEnabler;
import io.cdap.cdap.common.security.KeyStores;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.gateway.router.handlers.AuditLogHandler;
import io.cdap.cdap.gateway.router.handlers.AuthenticationHandler;
import io.cdap.cdap.gateway.router.handlers.ConfigBasedRequestBlockingHandler;
import io.cdap.cdap.gateway.router.handlers.HttpRequestRouter;
import io.cdap.cdap.gateway.router.handlers.HttpStatusRequestHandler;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.AuthenticationMode;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.auth.TokenValidator;
import io.cdap.cdap.security.auth.UserIdentityExtractor;
import io.cdap.cdap.security.auth.verifier.SecurityStartupValidator;
import io.cdap.cdap.security.impersonation.SecurityUtil;
import io.cdap.cdap.security.server.GrantAccessToken;
import io.cdap.http.SSLConfig;
import io.cdap.http.SSLHandlerFactory;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.group.ChannelGroup;
import io.netty.channel.group.DefaultChannelGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.HttpServerExpectContinueHandler;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.ImmediateEventExecutor;
import java.io.File;
import java.net.BindException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.Paths;
import java.security.KeyStore;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import javax.annotation.Nullable;
import org.apache.twill.common.Cancellable;
import org.apache.twill.common.Threads;
import org.apache.twill.discovery.Discoverable;
import org.apache.twill.discovery.DiscoveryServiceClient;
import org.apache.twill.discovery.ServiceDiscovered;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Proxies request to a set of servers.
 */
public class NettyRouter extends AbstractIdleService {

  private static final Logger LOG = LoggerFactory.getLogger(NettyRouter.class);

  private final CConfiguration cConf;
  private final SConfiguration sConf;
  private final int serverBossThreadPoolSize;
  private final int serverWorkerThreadPoolSize;
  private final int serverConnectionBacklog;
  private final InetAddress hostname;
  private final int port;
  private final RouterServiceLookup serviceLookup;
  private final boolean securityEnabled;
  private final TokenValidator tokenValidator;
  private final UserIdentityExtractor userIdentityExtractor;
  private final boolean sslEnabled;
  private final DiscoveryServiceClient discoveryServiceClient;
  private final CredentialCipherService credentialCipherService;

  @Nullable
  private final TokenManager tokenManager;
  @Nullable
  private final Codec<AccessToken> accessTokenCodec;

  private InetSocketAddress boundAddress;
  private Cancellable serverCancellable;

  private ScheduledExecutorService scheduledExecutorService;

  /**
   * Constructs a {@link NettyRouter}.
   *
   * @param cConf cluster configuration
   * @param sConf secure configuration
   * @param hostname bind address
   * @param serviceLookup router path-to-service lookup
   * @param tokenValidator token validator service
   * @param userIdentityExtractor configured edge user identity extractor
   * @param discoveryServiceClient discovery client for backend services
   * @param credentialCipherService unified AEAD credential cipher service
   * @param tokenManager cluster token manager for minting short-lived external tokens in
   *     bearer-less {@code PROXY} mode
   * @param accessTokenCodec exposed access token codec
   */
  @Inject
  public NettyRouter(CConfiguration cConf, SConfiguration sConf,
      @Named(Constants.Router.ADDRESS) InetAddress hostname,
      RouterServiceLookup serviceLookup, TokenValidator tokenValidator,
      UserIdentityExtractor userIdentityExtractor,
      DiscoveryServiceClient discoveryServiceClient,
      CredentialCipherService credentialCipherService,
      @Nullable TokenManager tokenManager,
      @Nullable Codec<AccessToken> accessTokenCodec) {
    this.cConf = cConf;
    this.sConf = sConf;
    this.serverBossThreadPoolSize = cConf.getInt(Constants.Router.SERVER_BOSS_THREADS);
    this.serverWorkerThreadPoolSize = cConf.getInt(Constants.Router.SERVER_WORKER_THREADS);
    this.serverConnectionBacklog = cConf.getInt(Constants.Router.BACKLOG_CONNECTIONS);
    this.hostname = hostname;
    this.serviceLookup = serviceLookup;
    this.securityEnabled = cConf.getBoolean(Constants.Security.ENABLED, false);
    this.tokenValidator = tokenValidator;
    this.userIdentityExtractor = userIdentityExtractor;
    this.discoveryServiceClient = discoveryServiceClient;
    this.sslEnabled = cConf.getBoolean(Constants.Security.SSL.EXTERNAL_ENABLED);
    this.port = sslEnabled
        ? cConf.getInt(Constants.Router.ROUTER_SSL_PORT)
        : cConf.getInt(Constants.Router.ROUTER_PORT);
    this.credentialCipherService = credentialCipherService;
    this.tokenManager = tokenManager;
    this.accessTokenCodec = accessTokenCodec;
  }

  /**
   * Returns an {@link Optional} {@link InetSocketAddress} that this router is bound to. If the
   * router is not running, an empty {@link Optional} will be returned.
   */
  public Optional<InetSocketAddress> getBoundAddress() {
    return Optional.ofNullable(boundAddress);
  }

  @Override
  protected void startUp() throws Exception {
    new SecurityStartupValidator(cConf, credentialCipherService).validateProxyUserIdHeader();

    // If internal authorization enforcement is enabled, we avoid re-initialization of the token manager.
    if (SecurityUtil.isManagedSecurity(cConf) && !SecurityUtil.isInternalAuthEnabled(cConf)) {
      Services.startAndWait(tokenValidator);
    }
    ChannelGroup channelGroup = new DefaultChannelGroup(ImmediateEventExecutor.INSTANCE);
    serverCancellable = startServer(createServerBootstrap(channelGroup), channelGroup);
    scheduleConfigReloadThread();
  }

  @Override
  protected void shutDown() {
    stopConfigReloadThread();
    boundAddress = null;
    LOG.info("Stopping Netty Router...");

    if (serverCancellable != null) {
      serverCancellable.cancel();
    }
    // If internal authorization enforcement is enabled, we avoid duplicate cleanup of the token manager.
    if (SecurityUtil.isManagedSecurity(cConf) && !SecurityUtil.isInternalAuthEnabled(cConf)) {
      Services.stopAndWait(tokenValidator);
    }

    LOG.info("Stopped Netty Router.");
  }

  @Override
  protected Executor executor() {
    final AtomicInteger id = new AtomicInteger();
    return runnable -> {
      Thread t = new Thread(runnable, String.format("NettyRouter-%d", id.incrementAndGet()));
      t.start();
    };
  }

  private EventLoopGroup createEventLoopGroup(int size, String nameFormat) {
    ThreadFactory threadFactory = new ThreadFactoryBuilder().setDaemon(true)
        .setNameFormat(nameFormat).build();
    return new NioEventLoopGroup(size, threadFactory);
  }

  private ServerBootstrap createServerBootstrap(final ChannelGroup channelGroup) {
    EventLoopGroup bossGroup = createEventLoopGroup(serverBossThreadPoolSize,
        "router-server-boss-thread-%d");
    EventLoopGroup workerGroup = createEventLoopGroup(serverWorkerThreadPoolSize,
        "router-server-worker-thread-%d");

    SSLHandlerFactory sslHandlerFactory = null;
    if (sslEnabled) {
      // We support both JKS keystore format and PEM cert file.
      String keyStorePath = sConf.get(Constants.Security.Router.SSL_KEYSTORE_PATH);
      String certFilePath = cConf.get(Constants.Security.Router.SSL_CERT_PATH);

      if (!Strings.isNullOrEmpty(keyStorePath)) {
        SSLConfig sslConfig = SSLConfig
            .builder(new File(keyStorePath),
                sConf.get(Constants.Security.Router.SSL_KEYSTORE_PASSWORD))
            .setCertificatePassword(sConf.get(Constants.Security.Router.SSL_KEYPASSWORD))
            .build();
        sslHandlerFactory = new SSLHandlerFactory(sslConfig);
      } else if (!Strings.isNullOrEmpty(certFilePath)) {
        String password = sConf.get(Constants.Security.Router.SSL_CERT_PASSWORD, "");
        KeyStore keyStore = KeyStores.createKeyStore(Paths.get(certFilePath), password);
        sslHandlerFactory = new HttpsEnabler().setKeyStore(keyStore, password::toCharArray)
            .createSSLHandlerFactory();
      }

      if (sslHandlerFactory == null) {
        throw new RuntimeException(
            "SSL is enabled but there is no keystore file nor certificate file being "
                + "configured. Please ensure either '" + Constants.Security.Router.SSL_KEYSTORE_PATH
                + "' is set in cdap-security.xml or '" + Constants.Security.Router.SSL_CERT_PATH
                + "' is set in cdap-site.xml file.");
      }
    }

    AuthenticationMode authenticationMode = cConf.getEnum(Constants.Security.Authentication.MODE,
        AuthenticationMode.MANAGED);
    Supplier<JsonArray> authUrlSupplier =
        (securityEnabled && authenticationMode == AuthenticationMode.MANAGED)
            ? createNonBlockingAuthUrlSupplier()
            : JsonArray::new;
    Cache<String, String> proxyMintedTokenCache =
        (securityEnabled && authenticationMode == AuthenticationMode.PROXY)
            ? CacheBuilder.newBuilder()
                .maximumSize(AuthenticationHandler.PROXY_MINTED_EXTERNAL_TOKEN_CACHE_MAX_SIZE)
                .expireAfterWrite(AuthenticationHandler.PROXY_MINTED_EXTERNAL_TOKEN_CACHE_TTL_MS,
                    TimeUnit.MILLISECONDS)
                .build()
            : null;
    Pattern bypassPattern = securityEnabled ? createBypassPattern(cConf) : null;

    SSLHandlerFactory finalSSLHandlerFactory = sslHandlerFactory;
    return new ServerBootstrap()
        .group(bossGroup, workerGroup)
        .channel(NioServerSocketChannel.class)
        .option(ChannelOption.SO_BACKLOG, serverConnectionBacklog)
        .childHandler(new ChannelInitializer<SocketChannel>() {
          @Override
          protected void initChannel(SocketChannel ch) {
            channelGroup.add(ch);
            ChannelPipeline pipeline = ch.pipeline();
            if (finalSSLHandlerFactory != null) {
              pipeline.addLast("ssl", finalSSLHandlerFactory.create(ch.alloc()));
            }
            pipeline.addLast("http-codec", new HttpServerCodec());
            pipeline.addLast("http-status-request-handler", new HttpStatusRequestHandler());
            if (securityEnabled) {
              pipeline.addLast("access-token-authenticator",
                  new AuthenticationHandler(cConf, userIdentityExtractor, credentialCipherService,
                      tokenManager, accessTokenCodec, authUrlSupplier, proxyMintedTokenCache,
                      bypassPattern));
            }
            if (cConf.getBoolean(Constants.Router.ROUTER_AUDIT_LOG_ENABLED)) {
              pipeline.addLast("audit-log", new AuditLogHandler());
            }
            // Will block inbound requests if config for blocking the requests is enabled
            pipeline.addLast("config-based-request-blocking-handler",
                new ConfigBasedRequestBlockingHandler(cConf));
            // Always let the client to continue sending the request body after the authentication passed
            pipeline.addLast("expect-continue", new HttpServerExpectContinueHandler());
            // for now there's only one hardcoded rule, but if there will be more,
            // we may want it generic and configurable
            pipeline.addLast("http-request-handler", new HttpRequestRouter(cConf, serviceLookup));
          }
        });
  }

  private Cancellable startServer(final ServerBootstrap serverBootstrap,
      final ChannelGroup channelGroup) throws Exception {
    // Start listening on ports.
    InetSocketAddress bindAddress = new InetSocketAddress(hostname, port);
    LOG.info("Starting Netty Router on address {}...", bindAddress);

    try {
      Channel channel = serverBootstrap.bind(bindAddress).sync().channel();
      channelGroup.add(channel);
      boundAddress = (InetSocketAddress) channel.localAddress();
      LOG.info("Started Netty Router on address {}.", boundAddress);
    } catch (Exception e) {
      if ((Throwables.getRootCause(e) instanceof BindException)) {
        throw new ServiceBindException("Router", hostname.getCanonicalHostName(), port, e);
      }

      throw e;
    }

    return () -> {
      List<Future<?>> futures = new ArrayList<>();
      futures.add(channelGroup.close());
      futures.add(serverBootstrap.config().group().shutdownGracefully(0, 5, TimeUnit.SECONDS));
      futures.add(serverBootstrap.config().childGroup().shutdownGracefully(0, 5, TimeUnit.SECONDS));

      for (Future<?> future : futures) {
        future.awaitUninterruptibly();
      }
    };
  }

  /**
   * A daemon thread to reload {@link #cConf} periodically
   */
  private void scheduleConfigReloadThread() {
    if (scheduledExecutorService == null || scheduledExecutorService.isShutdown()) {
      long cConfReloadIntervalSeconds = cConf.getLong(
          Constants.Router.CCONF_RELOAD_INTERVAL_SECONDS);
      if (cConfReloadIntervalSeconds > 0) { // Schedule only if a positive interval is provided
        scheduledExecutorService =
            Executors.newSingleThreadScheduledExecutor(
                Threads.createDaemonThreadFactory("router-config-reload"));
        LOG.debug("Starting CConfiguration-reload thread with period of {} seconds",
            cConfReloadIntervalSeconds);
        scheduledExecutorService.scheduleAtFixedRate(
            () -> {
              cConf.reloadConfiguration();
              LOG.trace("CConfiguration reloaded");
            }, cConfReloadIntervalSeconds, cConfReloadIntervalSeconds, TimeUnit.SECONDS);
      }
    }
  }

  private void stopConfigReloadThread() {
    if (scheduledExecutorService != null) {
      LOG.debug("Stopping CConfiguration-reload thread");
      scheduledExecutorService.shutdownNow();
    }
  }

  /**
   * Builds a shared non-blocking supplier of external authentication server URLs backed by a single
   * live discovery subscription so Netty event-loop threads never block on service discovery.
   */
  private Supplier<JsonArray> createNonBlockingAuthUrlSupplier() {
    List<String> configuredUrls = new ArrayList<>();
    for (String url : cConf.getTrimmedStrings(Constants.Security.AUTH_SERVER_ANNOUNCE_URLS)) {
      if (!url.isEmpty()) {
        configuredUrls.add(url + "/" + GrantAccessToken.Paths.GET_TOKEN);
      }
    }
    if (!configuredUrls.isEmpty()) {
      return () -> {
        JsonArray result = new JsonArray();
        for (String url : configuredUrls) {
          result.add(new JsonPrimitive(url));
        }
        return result;
      };
    }

    String protocol = cConf.getBoolean(Constants.Security.SSL.EXTERNAL_ENABLED) ? "https" : "http";
    int port = cConf.getBoolean(Constants.Security.SSL.EXTERNAL_ENABLED)
        ? cConf.getInt(Constants.Security.AuthenticationServer.SSL_PORT)
        : cConf.getInt(Constants.Security.AUTH_SERVER_BIND_PORT);
    ServiceDiscovered serviceDiscovered =
        discoveryServiceClient.discover(Constants.Service.EXTERNAL_AUTHENTICATION);
    return () -> {
      JsonArray result = new JsonArray();
      for (Discoverable discoverable : serviceDiscovered) {
        String url = String.format("%s://%s:%d/%s", protocol,
            discoverable.getSocketAddress().getHostString(), port,
            GrantAccessToken.Paths.GET_TOKEN);
        result.add(new JsonPrimitive(url));
      }
      return result;
    };
  }

  /**
   * Compiles the optional {@code router.bypass.auth.regex} pattern once at Router startup. The
   * pattern is evaluated against the canonical decoded request path without query string.
   */
  @Nullable
  private static Pattern createBypassPattern(CConfiguration cConf) {
    String pattern = cConf.getTrimmed(Constants.Security.Router.BYPASS_AUTHENTICATION_REGEX);
    if (pattern == null || pattern.isEmpty()) {
      return null;
    }
    if (pattern.indexOf('?') >= 0 || pattern.indexOf('%') >= 0) {
      LOG.warn("Configuration {}='{}' contains '?' or '%'; bypass matching is evaluated strictly "
              + "against the canonical decoded path without query string",
          Constants.Security.Router.BYPASS_AUTHENTICATION_REGEX, pattern);
    }
    try {
      return Pattern.compile(pattern);
    } catch (PatternSyntaxException e) {
      throw new IllegalArgumentException(
          "Invalid regular expression " + pattern + " for configuration "
              + Constants.Security.Router.BYPASS_AUTHENTICATION_REGEX, e);
    }
  }
}
