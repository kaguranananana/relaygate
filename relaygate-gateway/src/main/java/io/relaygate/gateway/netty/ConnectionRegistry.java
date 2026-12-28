package io.relaygate.gateway.netty;

import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.group.ChannelGroup;
import io.netty.channel.group.ChannelGroupFuture;
import io.netty.channel.group.DefaultChannelGroup;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.netty.util.AttributeKey;
import io.netty.util.concurrent.GlobalEventExecutor;
import io.relaygate.protocol.WSEnvelope;
import io.relaygate.protocol.WSEnvelopeCodec;
import io.relaygate.protocol.WSFrameType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;

/**
 * Maintains active Netty channels and orchestrates graceful shutdown with RECONNECT + Drain window.
 */
public class ConnectionRegistry {

    private static final Logger log = LoggerFactory.getLogger(ConnectionRegistry.class);
    static final AttributeKey<Boolean> SHUTDOWN_DRAINING = AttributeKey.valueOf("rgShutdownDraining");

    private final ChannelGroup allChannels = new DefaultChannelGroup(GlobalEventExecutor.INSTANCE);
    private final ConcurrentMap<String, Channel> byConnectorId = new ConcurrentHashMap<>();

    public void addChannel(Channel channel) {
        allChannels.add(channel);
    }

    public void register(String connectorId, Channel channel) {
        byConnectorId.put(connectorId, channel);
    }

    public void unregister(String connectorId) {
        if (connectorId != null) {
            byConnectorId.remove(connectorId);
        }
    }

    public Optional<Channel> findChannel(String connectorId) {
        return Optional.ofNullable(byConnectorId.get(connectorId));
    }

    public int activeConnectionCount() {
        return allChannels.size();
    }

    public boolean isShutdownDraining(Channel channel) {
        return channel != null && Boolean.TRUE.equals(channel.attr(SHUTDOWN_DRAINING).get());
    }

    /**
     * Broadcasts a RECONNECT control frame to all active channels, waits for flush completion,
     * then schedules channel close after {@code drainMillis} so in-flight upstream frames can drain cleanly.
     */
    public void requestReconnectAndCloseAll(String reason,
                                            WSEnvelopeCodec codec,
                                            long drainMillis,
                                            long closeWaitMillis) {
        String rawPayload = codec.encode(WSEnvelope.builder(WSFrameType.RECONNECT)
                .serverTimestamp(System.currentTimeMillis())
                .payload(Map.of("reason", reason))
                .build());

        for (Channel channel : allChannels) {
            if (!channel.isActive()) {
                channel.close();
                continue;
            }
            channel.attr(SHUTDOWN_DRAINING).set(true);
            ChannelFuture writeFuture = ChannelWriteSupport.writeIfWritableWithFuture(
                    channel, new TextWebSocketFrame(rawPayload), "shutdown_reconnect");
            if (writeFuture == null) {
                channel.close();
                continue;
            }
            if (drainMillis <= 0) {
                writeFuture.addListener(ChannelFutureListener.CLOSE);
            } else {
                writeFuture.addListener(future ->
                        channel.eventLoop().schedule(() -> channel.close(), drainMillis, TimeUnit.MILLISECONDS));
            }
        }

        long totalWait = Math.max(drainMillis, 0L) + Math.max(closeWaitMillis, 0L);
        if (totalWait <= 0L) {
            return;
        }
        try {
            ChannelGroupFuture closeFuture = allChannels.newCloseFuture();
            if (!closeFuture.await(totalWait, TimeUnit.MILLISECONDS)) {
                log.warn("graceful drain timed out after {}ms remainingChannels={}", totalWait, allChannels.size());
                allChannels.close().awaitUninterruptibly(2, TimeUnit.SECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("interrupted while awaiting channel close during graceful shutdown");
        }
    }
}
