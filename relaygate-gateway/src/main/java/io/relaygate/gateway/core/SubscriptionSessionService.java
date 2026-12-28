package io.relaygate.gateway.core;

import io.relaygate.gateway.auth.ChannelAccessAuthorizer;
import io.relaygate.gateway.buffer.RingBufferRecord;
import io.relaygate.gateway.buffer.RingBufferService;
import io.relaygate.gateway.metrics.GatewayMetrics;
import io.relaygate.gateway.netty.ConnectionRegistry;
import io.relaygate.gateway.routing.ChannelRouteRegistry;
import io.relaygate.protocol.ChannelName;
import io.relaygate.protocol.GatewayTransportException;
import io.relaygate.protocol.TransportErrorCode;
import io.relaygate.protocol.WSEnvelope;
import io.relaygate.protocol.WSFrameType;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Coordinates connection subscription lifecycle across ACL checks, distributed route registry,
 * local subscription index, RingBuffer replay, and disconnect cleanup in strict safety order.
 */
public class SubscriptionSessionService {

    private final ConnectionRegistry connectionRegistry;
    private final SubscriptionRegistry subscriptionRegistry;
    private final ChannelRouteRegistry routeRegistry;
    private final RingBufferService ringBufferService;
    private final AckTracker ackTracker;
    private final ChannelAccessAuthorizer authorizer;
    private final GatewayMetrics metrics;

    public SubscriptionSessionService(ConnectionRegistry connectionRegistry,
                                      SubscriptionRegistry subscriptionRegistry,
                                      ChannelRouteRegistry routeRegistry,
                                      RingBufferService ringBufferService,
                                      AckTracker ackTracker,
                                      ChannelAccessAuthorizer authorizer,
                                      GatewayMetrics metrics) {
        this.connectionRegistry = connectionRegistry;
        this.subscriptionRegistry = subscriptionRegistry;
        this.routeRegistry = routeRegistry;
        this.ringBufferService = ringBufferService;
        this.ackTracker = ackTracker;
        this.authorizer = authorizer;
        this.metrics = metrics;
    }

    /**
     * Strict ordering: ACL check -> distributed route registration (fail-fast on error)
     * -> local subscription index -> read latestSeq.
     */
    public long subscribe(String connectorId, String userId, String role, ChannelName channel) {
        authorizer.assertAllowed(userId, role, channel);
        routeRegistry.register(connectorId, channel);
        subscriptionRegistry.subscribe(connectorId, channel.value());
        return ringBufferService.latestSeq(channel);
    }

    public List<WSEnvelope> buildReplayFrames(ChannelName channel, long lastSeq) {
        metrics.incrementReplayTotal();
        List<RingBufferRecord> missed;
        try {
            missed = ringBufferService.replay(channel, lastSeq);
        } catch (GatewayTransportException e) {
            if (e.errorCode() == TransportErrorCode.CURSOR_EXPIRED) {
                metrics.incrementReplayCursorExpired();
            }
            throw e;
        }
        metrics.incrementReplayFrames(missed.size());
        List<WSEnvelope> frames = new ArrayList<>(missed.size() + 1);
        long fromSeq = 0L;
        long toSeq = lastSeq;
        for (RingBufferRecord record : missed) {
            if (fromSeq == 0L) {
                fromSeq = record.seq();
            }
            toSeq = record.seq();
            frames.add(WSEnvelope.builder(WSFrameType.DATA)
                    .id(record.messageId()).channel(record.channel()).seq(record.seq())
                    .serverTimestamp(record.serverTimestamp()).ackRequired(record.ackRequired())
                    .payload(record.payload()).build());
        }
        frames.add(WSEnvelope.builder(WSFrameType.CAUGHT_UP)
                .channel(channel).serverTimestamp(System.currentTimeMillis())
                .payload(Map.of("fromSeq", fromSeq, "toSeq", toSeq, "count", missed.size()))
                .build());
        return frames;
    }

    public ChannelAccessAuthorizer.LocalDecision checkPublishAuthLocally(String userId, String role, ChannelName channel) {
        return authorizer.checkLocalCache(userId, role, channel);
    }

    public void authorizePublish(String userId, String role, ChannelName channel) {
        authorizer.assertAllowed(userId, role, channel);
    }

    public void unsubscribe(String connectorId, ChannelName channel) {
        routeRegistry.deregister(connectorId, channel);
        subscriptionRegistry.unsubscribe(connectorId, channel.value());
    }

    /**
     * Strict ordering: read subscribed channels & deregister distributed routes BEFORE
     * clearing the local reverse index, then clean up ACK state and connection registry.
     */
    public void onDisconnect(String connectorId) {
        Set<String> channels = subscriptionRegistry.findChannels(connectorId);
        if (!channels.isEmpty()) {
            routeRegistry.deregisterConnector(connectorId, channels);
        }
        subscriptionRegistry.unsubscribeAll(connectorId);
        ackTracker.removeByConnector(connectorId);
        connectionRegistry.unregister(connectorId);
    }
}
