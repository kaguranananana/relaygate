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
import io.relaygate.gateway.core.AckTracker;
import io.relaygate.gateway.core.ChannelAffinityExecutor;
import io.relaygate.gateway.core.MessageBus;
import io.relaygate.gateway.core.SubscriptionSessionService;
import io.relaygate.gateway.metrics.GatewayMetrics;
import io.relaygate.protocol.ChannelName;
import io.relaygate.protocol.GatewayTransportException;
import io.relaygate.protocol.TransportErrorCode;
import io.relaygate.protocol.WSEnvelope;
import io.relaygate.protocol.WSEnvelopeCodec;
import io.relaygate.protocol.WSFrameType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Per-connection Netty frame handler delegating IO-bound lifecycle work onto a per-connector
 * affinity executor so Netty EventLoops remain non-blocking while preserving strict per-connection FIFO order.
 */
public class GatewayWebSocketFrameHandler extends SimpleChannelInboundHandler<TextWebSocketFrame> {

    private static final Logger log = LoggerFactory.getLogger(GatewayWebSocketFrameHandler.class);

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

    public GatewayWebSocketFrameHandler(ConnectionRegistry connectionRegistry,
                                        SubscriptionSessionService sessionService,
                                        AckTracker ackTracker,
                                        MessageBus messageBus,
                                        ChannelAffinityExecutor lifecycleExecutor,
                                        WSEnvelopeCodec codec,
                                        JwtTokenService jwtTokenService,
                                        GatewayMetrics metrics,
                                        boolean authRequired,
                                        int maxMissedHeartbeats) {
        this(connectionRegistry, sessionService, ackTracker, messageBus, lifecycleExecutor,
                codec, jwtTokenService, metrics, authRequired, maxMissedHeartbeats, 0.0, 0);
    }

    public GatewayWebSocketFrameHandler(ConnectionRegistry connectionRegistry,
                                        SubscriptionSessionService sessionService,
                                        AckTracker ackTracker,
                                        MessageBus messageBus,
                                        ChannelAffinityExecutor lifecycleExecutor,
                                        WSEnvelopeCodec codec,
                                        JwtTokenService jwtTokenService,
                                        GatewayMetrics metrics,
                                        boolean authRequired,
                                        int maxMissedHeartbeats,
                                        double inboundRateLimitPerSecond,
                                        int inboundRateLimitBurst) {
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
        if (evt instanceof WebSocketServerProtocolHandler.HandshakeComplete handshake) {
            onHandshakeComplete(ctx.channel(), handshake);
            return;
        }
        if (evt instanceof IdleStateEvent idle && idle.state() == IdleState.READER_IDLE) {
            onReaderIdle(ctx.channel());
            return;
        }
        super.userEventTriggered(ctx, evt);
    }

    private void onHandshakeComplete(Channel channel, WebSocketServerProtocolHandler.HandshakeComplete handshake) {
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

        String queryToken = extractQueryToken(handshake.requestUri());
        if (queryToken != null) {
            try {
                JwtTokenService.Principal principal = jwtTokenService.verify(queryToken);
                markAuthenticated(channel, connectorId, principal.userId(), principal.role());
            } catch (GatewayTransportException e) {
                sendError(channel, e.errorCode(), e.getMessage(), null);
                channel.close();
                return;
            }
        } else if (!authRequired) {
            markAuthenticated(channel, connectorId, "anonymous", "client");
        } else {
            channel.attr(AUTHENTICATED).set(false);
            connectionRegistry.addChannel(channel);
        }
    }

    private void markAuthenticated(Channel channel, String connectorId, String userId, String role) {
        channel.attr(USER_ID).set(userId);
        channel.attr(USER_ROLE).set(role);
        channel.attr(AUTHENTICATED).set(true);
        connectionRegistry.addChannel(channel);
        connectionRegistry.register(connectorId, channel);
    }

    private void onReaderIdle(Channel channel) {
        int next = (channel.attr(MISSED_HEARTBEATS).get() == null ? 0 : channel.attr(MISSED_HEARTBEATS).get()) + 1;
        if (next >= maxMissedHeartbeats) {
            log.info("heartbeat timeout, closing channel connectorId={} missed={}",
                    channel.attr(CONNECTOR_ID).get(), next);
            channel.close();
            return;
        }
        channel.attr(MISSED_HEARTBEATS).set(next);
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, TextWebSocketFrame frame) {
        Channel channel = ctx.channel();
        channel.attr(MISSED_HEARTBEATS).set(0);
        metrics.recordInboundFrameSize(frame.content().readableBytes());

        WSEnvelope envelope;
        try {
            envelope = codec.decode(frame.text());
        } catch (GatewayTransportException e) {
            sendError(channel, e.errorCode(), e.getMessage(), null);
            return;
        }
        if (envelope.getFrameType() == WSFrameType.AUTH) {
            handleAuth(channel, envelope);
            return;
        }
        if (!Boolean.TRUE.equals(channel.attr(AUTHENTICATED).get())) {
            sendError(channel, TransportErrorCode.UNAUTHORIZED, "authentication required before sending frames", null);
            return;
        }
        if (isRateLimitedFrameType(envelope.getFrameType())) {
            ConnectionTokenBucket bucket = channel.attr(RATE_LIMITER).get();
            if (bucket != null && !bucket.tryAcquire()) {
                metrics.incrementInboundRateLimited();
                sendError(channel, TransportErrorCode.RATE_LIMITED,
                        "inbound frame rate limit exceeded", envelope.getChannel(), envelope.getId());
                return;
            }
        }

        try {
            switch (envelope.getFrameType()) {
                case PING -> sendEnvelope(channel, WSEnvelope.builder(WSFrameType.PONG)
                        .serverTimestamp(System.currentTimeMillis()).build(), "pong");
                case SUBSCRIBE -> dispatchLifecycle(channel, envelope.getChannel(), () -> handleSubscribe(channel, envelope));
                case UNSUBSCRIBE -> dispatchLifecycle(channel, envelope.getChannel(), () -> handleUnsubscribe(channel, envelope));
                case DATA -> handleData(channel, envelope);
                case ACK -> handleAck(channel, envelope);
                default -> sendError(channel, TransportErrorCode.INVALID_FRAME,
                        "unsupported inbound frameType: " + envelope.getFrameType(), envelope.getChannel());
            }
        } catch (GatewayTransportException e) {
            sendError(channel, e.errorCode(), e.getMessage(), e.channel() != null ? e.channel() : envelope.getChannel());
        } catch (Exception e) {
            log.error("unexpected error handling frame connectorId={} frameType={}",
                    channel.attr(CONNECTOR_ID).get(), envelope.getFrameType(), e);
            sendError(channel, TransportErrorCode.INTERNAL_ERROR, "internal gateway error", envelope.getChannel());
        }
    }

    private void dispatchLifecycle(Channel channel, String targetChannel, Runnable action) {
        String connectorId = channel.attr(CONNECTOR_ID).get();
        lifecycleExecutor.execute(connectorId, () -> {
            try {
                action.run();
            } catch (GatewayTransportException e) {
                sendError(channel, e.errorCode(), e.getMessage(), e.channel() != null ? e.channel() : targetChannel);
            } catch (Exception e) {
                log.error("lifecycle task failed connectorId={} channel={}", connectorId, targetChannel, e);
                sendError(channel, TransportErrorCode.INTERNAL_ERROR, "internal gateway error", targetChannel);
            }
        });
    }

    private void handleAuth(Channel channel, WSEnvelope envelope) {
        String token = (envelope.getPayload() instanceof Map<?, ?> map && map.get("token") != null)
                ? String.valueOf(map.get("token")) : null;
        try {
            JwtTokenService.Principal principal = jwtTokenService.verify(token);
            String connectorId = channel.attr(CONNECTOR_ID).get();
            markAuthenticated(channel, connectorId, principal.userId(), principal.role());
            sendEnvelope(channel, WSEnvelope.builder(WSFrameType.AUTH_OK)
                    .serverTimestamp(System.currentTimeMillis())
                    .payload(Map.of("connectorId", connectorId, "userId", principal.userId(), "role", principal.role()))
                    .build(), "auth_ok");
        } catch (GatewayTransportException e) {
            sendError(channel, e.errorCode(), e.getMessage(), null);
            channel.close();
        }
    }

    private static final long REPLAY_TOTAL_BUDGET_MILLIS = 3_000L;

    private void handleSubscribe(Channel channel, WSEnvelope envelope) {
        ChannelName channelName = ChannelName.parse(envelope.getChannel());
        long latestSeq = sessionService.subscribe(channel.attr(CONNECTOR_ID).get(),
                channel.attr(USER_ID).get(), channel.attr(USER_ROLE).get(), channelName);
        sendEnvelope(channel, WSEnvelope.builder(WSFrameType.SUBSCRIBED)
                .channel(channelName).seq(latestSeq).serverTimestamp(System.currentTimeMillis()).build(), "subscribed");

        Long lastSeq = envelope.getLastSeq();
        if (lastSeq != null && lastSeq >= 0L) {
            long replayDeadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(REPLAY_TOTAL_BUDGET_MILLIS);
            for (WSEnvelope frame : sessionService.buildReplayFrames(channelName, lastSeq)) {
                String purpose = frame.getFrameType() == WSFrameType.CAUGHT_UP ? "caught_up" : "replay";
                if (!ChannelWriteSupport.writeWithBackpressureDeadline(
                        channel, new TextWebSocketFrame(codec.encode(frame)), purpose, replayDeadlineNanos)) {
                    log.warn("aborting stalled replay and closing channel connectorId={} channel={}",
                            channel.attr(CONNECTOR_ID).get(), channelName.value());
                    channel.close();
                    return;
                }
            }
        }
    }

    private void handleUnsubscribe(Channel channel, WSEnvelope envelope) {
        ChannelName channelName = ChannelName.parse(envelope.getChannel());
        sessionService.unsubscribe(channel.attr(CONNECTOR_ID).get(), channelName);
        sendEnvelope(channel, WSEnvelope.builder(WSFrameType.UNSUBSCRIBED)
                .channel(channelName).serverTimestamp(System.currentTimeMillis()).build(), "unsubscribed");
    }

    private void handleData(Channel channel, WSEnvelope envelope) {
        ChannelName channelName = ChannelName.parse(envelope.getChannel());
        if (envelope.getId() == null || envelope.getId().isBlank()) {
            envelope.setId("msg-" + UUID.randomUUID());
        }
        String connectorId = channel.attr(CONNECTOR_ID).get();
        String userId = channel.attr(USER_ID).get();
        String role = channel.attr(USER_ROLE).get();
        envelope.setSenderId(connectorId);
        envelope.setServerTimestamp(System.currentTimeMillis());

        AtomicInteger pending = channel.attr(PENDING_DATA_TASKS).get();
        if (pending.get() == 0) {
            ChannelAccessAuthorizer.LocalDecision local = sessionService.checkPublishAuthLocally(userId, role, channelName);
            if (local == ChannelAccessAuthorizer.LocalDecision.ALLOWED) {
                publishWithFeedback(channel, envelope);
                return;
            }
            if (local == ChannelAccessAuthorizer.LocalDecision.DENIED) {
                throw GatewayTransportException.unauthorized("access denied for channel " + channelName.value());
            }
        }
        // Cold ACL miss OR earlier frame still queued on lifecycle stripe -> preserve strict FIFO order off EventLoop.
        pending.incrementAndGet();
        try {
            dispatchLifecycle(channel, channelName.value(), () -> {
                try {
                    sessionService.authorizePublish(userId, role, channelName);
                    publishWithFeedback(channel, envelope);
                } finally {
                    pending.decrementAndGet();
                }
            });
        } catch (RuntimeException rejected) {
            pending.decrementAndGet();
            throw rejected;
        }
    }

    private void publishWithFeedback(Channel channel, WSEnvelope envelope) {
        CompletableFuture<Void> future = messageBus.publish(envelope);
        if (future == null) {
            return;
        }
        future.whenComplete((ignored, ex) -> {
            if (ex != null) {
                Throwable cause = (ex instanceof CompletionException && ex.getCause() != null) ? ex.getCause() : ex;
                TransportErrorCode code;
                String message;
                if (cause instanceof GatewayTransportException gte) {
                    code = gte.errorCode();
                    message = gte.getMessage();
                } else if (cause instanceof RejectedExecutionException) {
                    code = TransportErrorCode.RATE_LIMITED;
                    message = "gateway publish queue saturated";
                } else {
                    code = TransportErrorCode.INTERNAL_ERROR;
                    message = "failed to publish frame to message bus";
                }
                sendError(channel, code, message, envelope.getChannel(), envelope.getId());
                return;
            }
            if (envelope.isAckRequired() && envelope.getId() != null) {
                sendEnvelope(channel, WSEnvelope.builder(WSFrameType.ACK)
                        .ackId(envelope.getId())
                        .channel(envelope.getChannel())
                        .serverTimestamp(System.currentTimeMillis())
                        .build(), "publish_ack");
            }
        });
    }

    private void handleAck(Channel channel, WSEnvelope envelope) {
        if (envelope.getAckId() == null || envelope.getAckId().isBlank()) {
            throw GatewayTransportException.invalidFrame("ACK frame requires ackId");
        }
        ackTracker.acknowledge(envelope.getAckId(), channel.attr(CONNECTOR_ID).get());
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        String connectorId = ctx.channel().attr(CONNECTOR_ID).get();
        if (connectorId != null) {
            lifecycleExecutor.execute(connectorId, () -> sessionService.onDisconnect(connectorId));
        }
        super.channelInactive(ctx);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.warn("ws pipeline exception connectorId={} cause={}",
                ctx.channel().attr(CONNECTOR_ID).get(), cause.getMessage());
        ctx.close();
    }

    private void sendEnvelope(Channel channel, WSEnvelope envelope, String purpose) {
        ChannelWriteSupport.writeIfWritable(channel, new TextWebSocketFrame(codec.encode(envelope)), purpose);
    }

    private void sendError(Channel channel, TransportErrorCode code, String message, String targetChannel) {
        sendError(channel, code, message, targetChannel, null);
    }

    private void sendError(Channel channel, TransportErrorCode code, String message, String targetChannel, String ackId) {
        sendEnvelope(channel, WSEnvelope.builder(WSFrameType.ERROR)
                .ackId(ackId)
                .channel(targetChannel)
                .serverTimestamp(System.currentTimeMillis())
                .payload(Map.of("code", code.code(), "message", message))
                .build(), "error");
    }

    private static boolean isRateLimitedFrameType(WSFrameType type) {
        return type == WSFrameType.DATA || type == WSFrameType.SUBSCRIBE || type == WSFrameType.UNSUBSCRIBE;
    }

    private static String extractQueryToken(String uri) {
        if (uri == null || !uri.contains("?")) {
            return null;
        }
        List<String> values = new QueryStringDecoder(uri).parameters().get("token");
        if (values == null || values.isEmpty()) {
            return null;
        }
        String token = values.get(0);
        return token == null || token.isBlank() ? null : token;
    }
}
