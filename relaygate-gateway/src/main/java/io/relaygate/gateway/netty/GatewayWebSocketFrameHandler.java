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
import io.relaygate.gateway.auth.JwtTokenService;
import io.relaygate.gateway.buffer.RingBufferRecord;
import io.relaygate.gateway.buffer.RingBufferService;
import io.relaygate.gateway.core.AckTracker;
import io.relaygate.gateway.core.MessageBus;
import io.relaygate.gateway.core.SubscriptionRegistry;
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

/**
 * Per-connection Netty frame handler managing authentication, heartbeat liveness,
 * channel subscription + RingBuffer replay, upstream DATA publishing, and ACK handling.
 */
public class GatewayWebSocketFrameHandler extends SimpleChannelInboundHandler<TextWebSocketFrame> {

    private static final Logger log = LoggerFactory.getLogger(GatewayWebSocketFrameHandler.class);

    static final AttributeKey<String> CONNECTOR_ID = AttributeKey.valueOf("rgConnectorId");
    static final AttributeKey<String> USER_ID = AttributeKey.valueOf("rgUserId");
    static final AttributeKey<Boolean> AUTHENTICATED = AttributeKey.valueOf("rgAuthenticated");
    static final AttributeKey<Integer> MISSED_HEARTBEATS = AttributeKey.valueOf("rgMissedHeartbeats");

    private final ConnectionRegistry connectionRegistry;
    private final SubscriptionRegistry subscriptionRegistry;
    private final RingBufferService ringBufferService;
    private final AckTracker ackTracker;
    private final MessageBus messageBus;
    private final WSEnvelopeCodec codec;
    private final JwtTokenService jwtTokenService;
    private final boolean authRequired;
    private final int maxMissedHeartbeats;

    public GatewayWebSocketFrameHandler(ConnectionRegistry connectionRegistry,
                                        SubscriptionRegistry subscriptionRegistry,
                                        RingBufferService ringBufferService,
                                        AckTracker ackTracker,
                                        MessageBus messageBus,
                                        WSEnvelopeCodec codec,
                                        JwtTokenService jwtTokenService,
                                        boolean authRequired,
                                        int maxMissedHeartbeats) {
        this.connectionRegistry = connectionRegistry;
        this.subscriptionRegistry = subscriptionRegistry;
        this.ringBufferService = ringBufferService;
        this.ackTracker = ackTracker;
        this.messageBus = messageBus;
        this.codec = codec;
        this.jwtTokenService = jwtTokenService;
        this.authRequired = authRequired;
        this.maxMissedHeartbeats = maxMissedHeartbeats;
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
        // Remove HTTP-stage idle guard once upgraded to WebSocket
        if (channel.pipeline().get(GatewayWebSocketChannelInitializer.HTTP_IDLE_HANDLER) != null) {
            channel.pipeline().remove(GatewayWebSocketChannelInitializer.HTTP_IDLE_HANDLER);
        }
        String connectorId = "conn-" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        channel.attr(CONNECTOR_ID).set(connectorId);
        channel.attr(MISSED_HEARTBEATS).set(0);

        String queryToken = extractQueryToken(handshake.requestUri());
        if (queryToken != null) {
            try {
                JwtTokenService.Principal principal = jwtTokenService.verify(queryToken);
                markAuthenticated(channel, connectorId, principal.userId());
            } catch (GatewayTransportException e) {
                sendError(channel, e.errorCode(), e.getMessage(), null);
                channel.close();
                return;
            }
        } else if (!authRequired) {
            markAuthenticated(channel, connectorId, "anonymous");
        } else {
            channel.attr(AUTHENTICATED).set(false);
            connectionRegistry.addChannel(channel);
        }
        log.debug("ws handshake complete connectorId={} remote={}", connectorId, channel.remoteAddress());
    }

    private void markAuthenticated(Channel channel, String connectorId, String userId) {
        channel.attr(USER_ID).set(userId);
        channel.attr(AUTHENTICATED).set(true);
        connectionRegistry.addChannel(channel);
        connectionRegistry.register(connectorId, channel);
    }

    private void onReaderIdle(Channel channel) {
        Integer missed = channel.attr(MISSED_HEARTBEATS).get();
        int next = (missed == null ? 0 : missed) + 1;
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

        try {
            switch (envelope.getFrameType()) {
                case PING -> handlePing(channel);
                case SUBSCRIBE -> handleSubscribe(channel, envelope);
                case UNSUBSCRIBE -> handleUnsubscribe(channel, envelope);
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

    @SuppressWarnings("unchecked")
    private void handleAuth(Channel channel, WSEnvelope envelope) {
        String token = null;
        if (envelope.getPayload() instanceof Map<?, ?> map) {
            Object raw = map.get("token");
            token = raw == null ? null : String.valueOf(raw);
        }
        try {
            JwtTokenService.Principal principal = jwtTokenService.verify(token);
            String connectorId = channel.attr(CONNECTOR_ID).get();
            markAuthenticated(channel, connectorId, principal.userId());
            sendEnvelope(channel, WSEnvelope.builder(WSFrameType.AUTH_OK)
                    .serverTimestamp(System.currentTimeMillis())
                    .payload(Map.of(
                            "connectorId", connectorId,
                            "userId", principal.userId(),
                            "role", principal.role()))
                    .build(), "auth_ok");
        } catch (GatewayTransportException e) {
            sendError(channel, e.errorCode(), e.getMessage(), null);
            channel.close();
        }
    }

    private void handlePing(Channel channel) {
        sendEnvelope(channel, WSEnvelope.builder(WSFrameType.PONG)
                .serverTimestamp(System.currentTimeMillis())
                .build(), "pong");
    }

    private void handleSubscribe(Channel channel, WSEnvelope envelope) {
        ChannelName channelName = ChannelName.parse(envelope.getChannel());
        String connectorId = channel.attr(CONNECTOR_ID).get();

        subscriptionRegistry.subscribe(connectorId, channelName.value());
        long latestSeq = ringBufferService.latestSeq(channelName);

        sendEnvelope(channel, WSEnvelope.builder(WSFrameType.SUBSCRIBED)
                .channel(channelName)
                .seq(latestSeq)
                .serverTimestamp(System.currentTimeMillis())
                .build(), "subscribed");

        Long lastSeq = envelope.getLastSeq();
        if (lastSeq != null && lastSeq >= 0L) {
            List<RingBufferRecord> missed = ringBufferService.replay(channelName, lastSeq);
            long fromSeq = 0L;
            long toSeq = lastSeq;
            for (RingBufferRecord record : missed) {
                if (fromSeq == 0L) {
                    fromSeq = record.seq();
                }
                toSeq = record.seq();
                sendEnvelope(channel, WSEnvelope.builder(WSFrameType.DATA)
                        .id(record.messageId())
                        .channel(record.channel())
                        .seq(record.seq())
                        .serverTimestamp(record.serverTimestamp())
                        .ackRequired(record.ackRequired())
                        .payload(record.payload())
                        .build(), "replay");
            }
            sendEnvelope(channel, WSEnvelope.builder(WSFrameType.CAUGHT_UP)
                    .channel(channelName)
                    .serverTimestamp(System.currentTimeMillis())
                    .payload(Map.of("fromSeq", fromSeq, "toSeq", toSeq, "count", missed.size()))
                    .build(), "caught_up");
        }
    }

    private void handleUnsubscribe(Channel channel, WSEnvelope envelope) {
        ChannelName channelName = ChannelName.parse(envelope.getChannel());
        String connectorId = channel.attr(CONNECTOR_ID).get();
        subscriptionRegistry.unsubscribe(connectorId, channelName.value());
        sendEnvelope(channel, WSEnvelope.builder(WSFrameType.UNSUBSCRIBED)
                .channel(channelName)
                .serverTimestamp(System.currentTimeMillis())
                .build(), "unsubscribed");
    }

    private void handleData(Channel channel, WSEnvelope envelope) {
        ChannelName.parse(envelope.getChannel());
        if (envelope.getId() == null || envelope.getId().isBlank()) {
            envelope.setId("msg-" + UUID.randomUUID());
        }
        String connectorId = channel.attr(CONNECTOR_ID).get();
        envelope.setSenderId(connectorId);
        messageBus.publish(envelope);
    }

    private void handleAck(Channel channel, WSEnvelope envelope) {
        if (envelope.getAckId() == null || envelope.getAckId().isBlank()) {
            throw GatewayTransportException.invalidFrame("ACK frame requires ackId");
        }
        String connectorId = channel.attr(CONNECTOR_ID).get();
        ackTracker.acknowledge(envelope.getAckId(), connectorId);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        String connectorId = ctx.channel().attr(CONNECTOR_ID).get();
        if (connectorId != null) {
            subscriptionRegistry.unsubscribeAll(connectorId);
            ackTracker.removeByConnector(connectorId);
            connectionRegistry.unregister(connectorId);
            log.debug("ws disconnected connectorId={}", connectorId);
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
        String json = codec.encode(envelope);
        ChannelWriteSupport.writeIfWritable(channel, new TextWebSocketFrame(json), purpose);
    }

    private void sendError(Channel channel, TransportErrorCode code, String message, String targetChannel) {
        sendEnvelope(channel, WSEnvelope.builder(WSFrameType.ERROR)
                .channel(targetChannel)
                .serverTimestamp(System.currentTimeMillis())
                .payload(Map.of("code", code.code(), "message", message))
                .build(), "error");
    }

    private static String extractQueryToken(String uri) {
        if (uri == null || !uri.contains("?")) {
            return null;
        }
        QueryStringDecoder decoder = new QueryStringDecoder(uri);
        List<String> values = decoder.parameters().get("token");
        if (values == null || values.isEmpty()) {
            return null;
        }
        String token = values.get(0);
        return token == null || token.isBlank() ? null : token;
    }
}
