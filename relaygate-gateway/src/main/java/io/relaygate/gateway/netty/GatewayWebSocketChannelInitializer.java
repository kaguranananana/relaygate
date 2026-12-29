package io.relaygate.gateway.netty;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.channel.socket.SocketChannel;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.websocketx.WebSocketFrameAggregator;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolConfig;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolHandler;
import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.handler.timeout.IdleStateHandler;
import io.relaygate.gateway.auth.JwtTokenService;
import io.relaygate.gateway.config.WsProperties;
import io.relaygate.gateway.core.AckTracker;
import io.relaygate.gateway.core.ChannelAffinityExecutor;
import io.relaygate.gateway.core.MessageBus;
import io.relaygate.gateway.core.SubscriptionSessionService;
import io.relaygate.gateway.metrics.GatewayMetrics;
import io.relaygate.protocol.WSEnvelopeCodec;

import java.util.concurrent.TimeUnit;

/**
 * Configures the Netty pipeline per socket channel:
 * write buffer watermark -> HTTP codec/aggregator -> HTTP idle guard -> WS protocol upgrade
 * -> WS frame aggregator -> WS reader idle guard -> {@link GatewayWebSocketFrameHandler}.
 */
public class GatewayWebSocketChannelInitializer extends ChannelInitializer<SocketChannel> {

    static final String HTTP_IDLE_HANDLER = "httpIdleGuard";

    private final WsProperties wsConfig;
    private final ConnectionRegistry connectionRegistry;
    private final SubscriptionSessionService sessionService;
    private final AckTracker ackTracker;
    private final MessageBus messageBus;
    private final ChannelAffinityExecutor lifecycleExecutor;
    private final WSEnvelopeCodec codec;
    private final JwtTokenService jwtTokenService;
    private final GatewayMetrics metrics;
    private final boolean authRequired;

    public GatewayWebSocketChannelInitializer(WsProperties wsConfig,
                                              ConnectionRegistry connectionRegistry,
                                              SubscriptionSessionService sessionService,
                                              AckTracker ackTracker,
                                              MessageBus messageBus,
                                              ChannelAffinityExecutor lifecycleExecutor,
                                              WSEnvelopeCodec codec,
                                              JwtTokenService jwtTokenService,
                                              GatewayMetrics metrics,
                                              boolean authRequired) {
        this.wsConfig = wsConfig;
        this.connectionRegistry = connectionRegistry;
        this.sessionService = sessionService;
        this.ackTracker = ackTracker;
        this.messageBus = messageBus;
        this.lifecycleExecutor = lifecycleExecutor;
        this.codec = codec;
        this.jwtTokenService = jwtTokenService;
        this.metrics = metrics;
        this.authRequired = authRequired;
    }

    @Override
    protected void initChannel(SocketChannel ch) {
        ch.config().setWriteBufferWaterMark(new WriteBufferWaterMark(
                wsConfig.getWriteBufferLowWaterMark(),
                wsConfig.getWriteBufferHighWaterMark()));

        ChannelPipeline p = ch.pipeline();
        p.addLast("httpCodec", new HttpServerCodec());
        p.addLast("httpAggregator", new HttpObjectAggregator(65_536));
        p.addLast(HTTP_IDLE_HANDLER, new IdleStateHandler(wsConfig.getHttpIdleTimeoutSeconds(), 0, 0, TimeUnit.SECONDS));
        p.addLast("httpIdleClose", new ChannelInboundHandlerAdapter() {
            @Override
            public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
                if (evt instanceof IdleStateEvent idle && idle.state() == IdleState.READER_IDLE
                        && ctx.pipeline().get(HTTP_IDLE_HANDLER) != null) {
                    ctx.close();
                    return;
                }
                super.userEventTriggered(ctx, evt);
            }
        });

        WebSocketServerProtocolConfig protocolConfig = WebSocketServerProtocolConfig.newBuilder()
                .websocketPath(wsConfig.getPath())
                .checkStartsWith(true)
                .maxFramePayloadLength(wsConfig.getMaxFrameBytes())
                .allowExtensions(true)
                .build();
        p.addLast("wsProtocol", new WebSocketServerProtocolHandler(protocolConfig));
        p.addLast("wsFrameAggregator", new WebSocketFrameAggregator(wsConfig.getMaxMessageBytes()));
        p.addLast("wsReaderIdle", new IdleStateHandler(wsConfig.getReaderIdleSeconds(), 0, 0, TimeUnit.SECONDS));
        p.addLast("frameHandler", new GatewayWebSocketFrameHandler(
                connectionRegistry,
                sessionService,
                ackTracker,
                messageBus,
                lifecycleExecutor,
                codec,
                jwtTokenService,
                metrics,
                authRequired,
                wsConfig.getMaxMissedHeartbeats(),
                wsConfig.getInboundRateLimitPerSecond(),
                wsConfig.getInboundRateLimitBurst()
        ));
    }
}
