package io.relaygate.gateway.netty;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.*;
import io.netty.channel.epoll.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.util.concurrent.EventExecutor;
import io.netty.util.concurrent.SingleThreadEventExecutor;
import io.relaygate.gateway.auth.JwtTokenService;
import io.relaygate.gateway.buffer.RingBufferService;
import io.relaygate.gateway.config.GatewayProperties;
import io.relaygate.gateway.config.WsProperties;
import io.relaygate.gateway.core.*;
import io.relaygate.gateway.metrics.GatewayMetrics;
import io.relaygate.protocol.WSEnvelopeCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;

/** Spring-managed Netty WS server with graceful stop (close listener -> RECONNECT & Drain -> shutdown groups). */
public class NettyWebSocketServer implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(NettyWebSocketServer.class);

    private final GatewayProperties properties;
    private final ConnectionRegistry connectionRegistry;
    private final SubscriptionSessionService sessionService;
    private final RingBufferService ringBufferService;
    private final AckTracker ackTracker;
    private final MessageBus messageBus;
    private final ChannelAffinityExecutor lifecycleExecutor;
    private final WSEnvelopeCodec codec;
    private final JwtTokenService jwtTokenService;
    private final GatewayMetrics metrics;

    private EventLoopGroup bossGroup, workerGroup;
    private Channel serverChannel;
    private volatile int boundPort = -1;
    private volatile String transportName = "nio";
    private volatile boolean running;

    public NettyWebSocketServer(GatewayProperties properties, ConnectionRegistry connectionRegistry,
                                SubscriptionSessionService sessionService, RingBufferService ringBufferService,
                                AckTracker ackTracker, MessageBus messageBus, ChannelAffinityExecutor lifecycleExecutor,
                                WSEnvelopeCodec codec, JwtTokenService jwtTokenService, GatewayMetrics metrics) {
        this.properties = properties;
        this.connectionRegistry = connectionRegistry;
        this.sessionService = sessionService;
        this.ringBufferService = ringBufferService;
        this.ackTracker = ackTracker;
        this.messageBus = messageBus;
        this.lifecycleExecutor = lifecycleExecutor;
        this.codec = codec;
        this.jwtTokenService = jwtTokenService;
        this.metrics = metrics;
    }

    @Override public boolean isAutoStartup() { return properties.getWs().isAutoStart(); }

    @Override
    public void start() {
        if (running) return;
        WsProperties ws = properties.getWs();
        boolean epoll = Epoll.isAvailable();
        bossGroup = epoll ? new EpollEventLoopGroup(1) : new NioEventLoopGroup(1);
        workerGroup = epoll ? new EpollEventLoopGroup() : new NioEventLoopGroup();
        transportName = epoll ? "epoll" : "nio";
        try {
            serverChannel = new ServerBootstrap()
                    .group(bossGroup, workerGroup)
                    .channel(epoll ? EpollServerSocketChannel.class : NioServerSocketChannel.class)
                    .option(ChannelOption.SO_BACKLOG, 1024)
                    .childOption(ChannelOption.TCP_NODELAY, true)
                    .childOption(ChannelOption.SO_KEEPALIVE, true)
                    .childHandler(new GatewayWebSocketChannelInitializer(ws, connectionRegistry, sessionService,
                            ackTracker, messageBus, lifecycleExecutor, codec, jwtTokenService, metrics,
                            properties.getAuth().isRequired()))
                    .bind(ws.getPort()).sync().channel();
            boundPort = ((InetSocketAddress) serverChannel.localAddress()).getPort();
            running = true;
            log.info("RelayGate Netty WS started port={} path={} transport={} busMode={} ringBuffer={}",
                    boundPort, ws.getPath(), transportName, properties.getBusMode(), ringBufferService.storageType());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            shutdownGroups();
            throw new IllegalStateException("interrupted while starting Netty WebSocket server", e);
        } catch (RuntimeException e) {
            shutdownGroups();
            throw e;
        }
    }

    @Override
    public void stop() {
        if (!running) return;
        running = false;
        WsProperties ws = properties.getWs();
        if (serverChannel != null) {
            try { serverChannel.close().sync(); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            finally { serverChannel = null; }
        }
        connectionRegistry.requestReconnectAndCloseAll("server_shutdown", codec,
                ws.getShutdownDrainMillis(), ws.getShutdownChannelCloseMillis());
        shutdownGroups();
        lifecycleExecutor.close();
        log.info("RelayGate Netty WebSocket server stopped cleanly");
    }

    @Override public boolean isRunning() { return running; }
    public int boundPort() { return boundPort; }
    public String transportName() { return transportName; }

    public long workerEventLoopPendingTasks() {
        EventLoopGroup group = workerGroup;
        if (group == null) return 0L;
        long total = 0L;
        for (EventExecutor ex : group) {
            if (ex instanceof SingleThreadEventExecutor single) total += single.pendingTasks();
        }
        return total;
    }

    private void shutdownGroups() {
        WsProperties ws = properties.getWs();
        for (EventLoopGroup g : new EventLoopGroup[]{bossGroup, workerGroup}) {
            if (g != null) g.shutdownGracefully(ws.getShutdownQuietPeriodMillis(), ws.getShutdownTimeoutMillis(), TimeUnit.MILLISECONDS).syncUninterruptibly();
        }
        bossGroup = null;
        workerGroup = null;
    }
}
