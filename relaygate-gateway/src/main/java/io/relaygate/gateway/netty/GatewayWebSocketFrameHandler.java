package io.relaygate.gateway.netty;

import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.http.QueryStringDecoder;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolHandler;
import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.util.AttributeKey;
import io.relaygate.gateway.auth.ChannelAccessAuthorizer;
import io.relaygate.gateway.auth.JwtTokenService;
import io.relaygate.gateway.core.*;
import io.relaygate.gateway.metrics.GatewayMetrics;
import io.relaygate.protocol.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/** Non-blocking per-connection Netty frame handler delegating IO lifecycle tasks to a per-connector affinity stripe. */
public class GatewayWebSocketFrameHandler extends SimpleChannelInboundHandler<TextWebSocketFrame> {

    private static final Logger log = LoggerFactory.getLogger(GatewayWebSocketFrameHandler.class);
    private static final long REPLAY_TOTAL_BUDGET_MILLIS = 3_000L;

    static final AttributeKey<String> CONNECTOR_ID = AttributeKey.valueOf("rgConnectorId");
    static final AttributeKey<String> USER_ID = AttributeKey.valueOf("rgUserId");
    static final AttributeKey<String> USER_ROLE = AttributeKey.valueOf("rgUserRole");
    static final AttributeKey<Boolean> AUTHENTICATED = AttributeKey.valueOf("rgAuthenticated");
    static final AttributeKey<Integer> MISSED_HEARTBEATS = AttributeKey.valueOf("rgMissedHeartbeats");
    static final AttributeKey<AtomicInteger> PENDING_DATA_TASKS = AttributeKey.valueOf("rgPendingDataTasks");
    static final AttributeKey<ConnectionTokenBucket> RATE_LIMITER = AttributeKey.valueOf("rgRateLimiter");

    private final ConnectionRegistry connectionRegistry;
    private final SubscriptionSessionService sessionService;
    private final AckTracker ackTracker;
    private final MessageBus messageBus;
    private final ChannelAffinityExecutor lifecycleExecutor;
    private final WSEnvelopeCodec codec;
    private final JwtTokenService jwtTokenService;
    private final GatewayMetrics metrics;
    private final boolean authRequired;
    private final int maxMissedHeartbeats;
    private final double inboundRateLimitPerSecond;
    private final int inboundRateLimitBurst;

    public GatewayWebSocketFrameHandler(ConnectionRegistry connectionRegistry, SubscriptionSessionService sessionService,
                                        AckTracker ackTracker, MessageBus messageBus, ChannelAffinityExecutor lifecycleExecutor,
                                        WSEnvelopeCodec codec, JwtTokenService jwtTokenService, GatewayMetrics metrics,
                                        boolean authRequired, int maxMissedHeartbeats) {
        this(connectionRegistry, sessionService, ackTracker, messageBus, lifecycleExecutor,
                codec, jwtTokenService, metrics, authRequired, maxMissedHeartbeats, 0.0, 0);
    }

    public GatewayWebSocketFrameHandler(ConnectionRegistry connectionRegistry, SubscriptionSessionService sessionService,
                                        AckTracker ackTracker, MessageBus messageBus, ChannelAffinityExecutor lifecycleExecutor,
                                        WSEnvelopeCodec codec, JwtTokenService jwtTokenService, GatewayMetrics metrics,
                                        boolean authRequired, int maxMissedHeartbeats,
                                        double inboundRateLimitPerSecond, int inboundRateLimitBurst) {
        this.connectionRegistry = connectionRegistry;
        this.sessionService = sessionService;
        this.ackTracker = ackTracker;
        this.messageBus = messageBus;
        this.lifecycleExecutor = lifecycleExecutor;
        this.codec = codec;
        this.jwtTokenService = jwtTokenService;
        this.metrics = metrics;
        this.authRequired = authRequired;
        this.maxMissedHeartbeats = maxMissedHeartbeats;
        this.inboundRateLimitPerSecond = inboundRateLimitPerSecond;
        this.inboundRateLimitBurst = inboundRateLimitBurst;
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
        if (evt instanceof WebSocketServerProtocolHandler.HandshakeComplete hs) {
            onHandshakeComplete(ctx.channel(), hs);
        } else if (evt instanceof IdleStateEvent idle && idle.state() == IdleState.READER_IDLE) {
            onReaderIdle(ctx.channel());
        } else {
            super.userEventTriggered(ctx, evt);
        }
    }

    private void onHandshakeComplete(Channel channel, WebSocketServerProtocolHandler.HandshakeComplete hs) {
        if (channel.pipeline().get(GatewayWebSocketChannelInitializer.HTTP_IDLE_HANDLER) != null) {
            channel.pipeline().remove(GatewayWebSocketChannelInitializer.HTTP_IDLE_HANDLER);
        }
        String connectorId = "conn-" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        channel.attr(CONNECTOR_ID).set(connectorId);
        channel.attr(MISSED_HEARTBEATS).set(0);
        channel.attr(PENDING_DATA_TASKS).set(new AtomicInteger(0));
        if (inboundRateLimitPerSecond > 0.0 && inboundRateLimitBurst > 0) {
            channel.attr(RATE_LIMITER).set(new ConnectionTokenBucket(inboundRateLimitPerSecond, inboundRateLimitBurst));
        }
        String queryToken = extractQueryToken(hs.requestUri());
        if (queryToken != null) {
            try {
                JwtTokenService.Principal p = jwtTokenService.verify(queryToken);
                markAuthenticated(channel, connectorId, p.userId(), p.role());
            } catch (GatewayTransportException e) {
                sendError(channel, e.errorCode(), e.getMessage(), null, null);
                channel.close();
            }
        } else if (!authRequired) {
            markAuthenticated(channel, connectorId, "anonymous", "client");
        } else {
            channel.attr(AUTHENTICATED).set(false);
            connectionRegistry.addChannel(channel);
        }
    }

    private void markAuthenticated(Channel ch, String connId, String userId, String role) {
        ch.attr(USER_ID).set(userId);
        ch.attr(USER_ROLE).set(role);
        ch.attr(AUTHENTICATED).set(true);
        connectionRegistry.addChannel(ch);
        connectionRegistry.register(connId, ch);
    }

    private void onReaderIdle(Channel ch) {
        int next = (ch.attr(MISSED_HEARTBEATS).get() == null ? 0 : ch.attr(MISSED_HEARTBEATS).get()) + 1;
        if (next >= maxMissedHeartbeats) {
            log.info("heartbeat timeout, closing channel connectorId={} missed={}", ch.attr(CONNECTOR_ID).get(), next);
            ch.close();
            return;
        }
        ch.attr(MISSED_HEARTBEATS).set(next);
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, TextWebSocketFrame frame) {
        Channel ch = ctx.channel();
        ch.attr(MISSED_HEARTBEATS).set(0);
        metrics.recordInboundFrameSize(frame.content().readableBytes());
        WSEnvelope env;
        try {
            env = codec.decode(frame.text());
        } catch (GatewayTransportException e) {
            sendError(ch, e.errorCode(), e.getMessage(), null, null);
            return;
        }
        if (env.getFrameType() == WSFrameType.AUTH) { handleAuth(ch, env); return; }
        if (!Boolean.TRUE.equals(ch.attr(AUTHENTICATED).get())) {
            sendError(ch, TransportErrorCode.UNAUTHORIZED, "authentication required before sending frames", null, null);
            return;
        }
        if (env.getFrameType() == WSFrameType.DATA || env.getFrameType() == WSFrameType.SUBSCRIBE || env.getFrameType() == WSFrameType.UNSUBSCRIBE) {
            ConnectionTokenBucket bucket = ch.attr(RATE_LIMITER).get();
            if (bucket != null && !bucket.tryAcquire()) {
                metrics.incrementInboundRateLimited();
                sendError(ch, TransportErrorCode.RATE_LIMITED, "inbound frame rate limit exceeded", env.getChannel(), env.getId());
                return;
            }
        }
        try {
            switch (env.getFrameType()) {
                case PING -> sendEnvelope(ch, WSEnvelope.builder(WSFrameType.PONG).serverTimestamp(System.currentTimeMillis()).build(), "pong");
                case SUBSCRIBE -> dispatchLifecycle(ch, env.getChannel(), () -> handleSubscribe(ch, env));
                case UNSUBSCRIBE -> dispatchLifecycle(ch, env.getChannel(), () -> handleUnsubscribe(ch, env));
                case DATA -> handleData(ch, env);
                case ACK -> {
                    if (env.getAckId() == null || env.getAckId().isBlank()) throw GatewayTransportException.invalidFrame("ACK frame requires ackId");
                    ackTracker.acknowledge(env.getAckId(), ch.attr(CONNECTOR_ID).get());
                }
                default -> sendError(ch, TransportErrorCode.INVALID_FRAME, "unsupported inbound frameType: " + env.getFrameType(), env.getChannel(), null);
            }
        } catch (GatewayTransportException e) {
            sendError(ch, e.errorCode(), e.getMessage(), e.channel() != null ? e.channel() : env.getChannel(), null);
        } catch (Exception e) {
            log.error("unexpected error handling frame connectorId={} frameType={}", ch.attr(CONNECTOR_ID).get(), env.getFrameType(), e);
            sendError(ch, TransportErrorCode.INTERNAL_ERROR, "internal gateway error", env.getChannel(), null);
        }
    }

    private void dispatchLifecycle(Channel ch, String targetChannel, Runnable action) {
        String connId = ch.attr(CONNECTOR_ID).get();
        lifecycleExecutor.execute(connId, () -> {
            try { action.run(); }
            catch (GatewayTransportException e) { sendError(ch, e.errorCode(), e.getMessage(), e.channel() != null ? e.channel() : targetChannel, null); }
            catch (Exception e) {
                log.error("lifecycle task failed connectorId={} channel={}", connId, targetChannel, e);
                sendError(ch, TransportErrorCode.INTERNAL_ERROR, "internal gateway error", targetChannel, null);
            }
        });
    }

    private void handleAuth(Channel ch, WSEnvelope env) {
        String token = (env.getPayload() instanceof Map<?, ?> m && m.get("token") != null) ? String.valueOf(m.get("token")) : null;
        try {
            JwtTokenService.Principal p = jwtTokenService.verify(token);
            String connId = ch.attr(CONNECTOR_ID).get();
            markAuthenticated(ch, connId, p.userId(), p.role());
            sendEnvelope(ch, WSEnvelope.builder(WSFrameType.AUTH_OK).serverTimestamp(System.currentTimeMillis())
                    .payload(Map.of("connectorId", connId, "userId", p.userId(), "role", p.role())).build(), "auth_ok");
        } catch (GatewayTransportException e) {
            sendError(ch, e.errorCode(), e.getMessage(), null, null);
            ch.close();
        }
    }

    private void handleSubscribe(Channel ch, WSEnvelope env) {
        ChannelName name = ChannelName.parse(env.getChannel());
        long latestSeq = sessionService.subscribe(ch.attr(CONNECTOR_ID).get(), ch.attr(USER_ID).get(), ch.attr(USER_ROLE).get(), name);
        sendEnvelope(ch, WSEnvelope.builder(WSFrameType.SUBSCRIBED).channel(name).seq(latestSeq).serverTimestamp(System.currentTimeMillis()).build(), "subscribed");
        Long lastSeq = env.getLastSeq();
        if (lastSeq != null && lastSeq >= 0L) {
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(REPLAY_TOTAL_BUDGET_MILLIS);
            for (WSEnvelope frame : sessionService.buildReplayFrames(name, lastSeq)) {
                String purpose = frame.getFrameType() == WSFrameType.CAUGHT_UP ? "caught_up" : "replay";
                if (!ChannelWriteSupport.writeWithBackpressureDeadline(ch, codec.encode(frame), purpose, deadline)) {
                    log.warn("aborting stalled replay and closing channel connectorId={} channel={}", ch.attr(CONNECTOR_ID).get(), name.value());
                    ch.close();
                    return;
                }
            }
        }
    }

    private void handleUnsubscribe(Channel ch, WSEnvelope env) {
        ChannelName name = ChannelName.parse(env.getChannel());
        sessionService.unsubscribe(ch.attr(CONNECTOR_ID).get(), name);
        sendEnvelope(ch, WSEnvelope.builder(WSFrameType.UNSUBSCRIBED).channel(name).serverTimestamp(System.currentTimeMillis()).build(), "unsubscribed");
    }

    private void handleData(Channel ch, WSEnvelope env) {
        ChannelName name = ChannelName.parse(env.getChannel());
        if (env.getId() == null || env.getId().isBlank()) env.setId("msg-" + UUID.randomUUID());
        String userId = ch.attr(USER_ID).get(), role = ch.attr(USER_ROLE).get();
        env.setSenderId(ch.attr(CONNECTOR_ID).get());
        env.setServerTimestamp(System.currentTimeMillis());
        AtomicInteger pending = ch.attr(PENDING_DATA_TASKS).get();
        if (pending.get() == 0) {
            ChannelAccessAuthorizer.LocalDecision local = sessionService.checkPublishAuthLocally(userId, role, name);
            if (local == ChannelAccessAuthorizer.LocalDecision.ALLOWED) { publishWithFeedback(ch, env); return; }
            if (local == ChannelAccessAuthorizer.LocalDecision.DENIED) throw GatewayTransportException.unauthorized("access denied for channel " + name.value());
        }
        pending.incrementAndGet();
        try {
            dispatchLifecycle(ch, name.value(), () -> {
                try { sessionService.authorizePublish(userId, role, name); publishWithFeedback(ch, env); }
                finally { pending.decrementAndGet(); }
            });
        } catch (RuntimeException rejected) {
            pending.decrementAndGet();
            throw rejected;
        }
    }

    private void publishWithFeedback(Channel ch, WSEnvelope env) {
        CompletableFuture<Void> future = messageBus.publish(env);
        if (future == null) return;
        future.whenComplete((ignored, ex) -> {
            if (ex != null) {
                Throwable cause = (ex instanceof CompletionException && ex.getCause() != null) ? ex.getCause() : ex;
                TransportErrorCode code = cause instanceof GatewayTransportException gte ? gte.errorCode()
                        : (cause instanceof RejectedExecutionException ? TransportErrorCode.RATE_LIMITED : TransportErrorCode.INTERNAL_ERROR);
                String msg = cause instanceof GatewayTransportException ? cause.getMessage()
                        : (cause instanceof RejectedExecutionException ? "gateway publish queue saturated" : "failed to publish frame to message bus");
                sendError(ch, code, msg, env.getChannel(), env.getId());
                return;
            }
            if (env.isAckRequired() && env.getId() != null) {
                sendEnvelope(ch, WSEnvelope.builder(WSFrameType.ACK).ackId(env.getId()).channel(env.getChannel())
                        .serverTimestamp(System.currentTimeMillis()).build(), "publish_ack");
            }
        });
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        String connId = ctx.channel().attr(CONNECTOR_ID).get();
        if (connId != null) lifecycleExecutor.execute(connId, () -> sessionService.onDisconnect(connId));
        super.channelInactive(ctx);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.warn("ws pipeline exception connectorId={} cause={}", ctx.channel().attr(CONNECTOR_ID).get(), cause.getMessage());
        ctx.close();
    }

    private void sendEnvelope(Channel ch, WSEnvelope env, String purpose) {
        ChannelWriteSupport.writeIfWritable(ch, codec.encode(env), purpose);
    }

    private void sendError(Channel ch, TransportErrorCode code, String msg, String targetCh, String ackId) {
        sendEnvelope(ch, WSEnvelope.builder(WSFrameType.ERROR).ackId(ackId).channel(targetCh)
                .serverTimestamp(System.currentTimeMillis()).payload(Map.of("code", code.code(), "message", msg)).build(), "error");
    }

    private static String extractQueryToken(String uri) {
        if (uri == null || !uri.contains("?")) return null;
        List<String> values = new QueryStringDecoder(uri).parameters().get("token");
        return (values == null || values.isEmpty() || values.get(0) == null || values.get(0).isBlank()) ? null : values.get(0);
    }
}
