package io.relaygate.gateway.netty;

import io.netty.channel.Channel;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.relaygate.gateway.core.MessageDeliveryService;
import io.relaygate.protocol.WSEnvelope;
import io.relaygate.protocol.WSEnvelopeCodec;

import java.util.List;
import java.util.Optional;

/**
 * Netty implementation of {@link MessageDeliveryService} encoding once per fan-out and writing
 * independent {@link TextWebSocketFrame} instances through {@link ChannelWriteSupport}.
 */
public class NettyMessageDeliveryService implements MessageDeliveryService {

    private final ConnectionRegistry connectionRegistry;
    private final WSEnvelopeCodec codec;

    public NettyMessageDeliveryService(ConnectionRegistry connectionRegistry, WSEnvelopeCodec codec) {
        this.connectionRegistry = connectionRegistry;
        this.codec = codec;
    }

    @Override
    public int deliver(WSEnvelope envelope, List<String> connectorIds) {
        if (connectorIds == null || connectorIds.isEmpty()) {
            return 0;
        }
        String encoded = codec.encode(envelope);
        int delivered = 0;
        for (String connectorId : connectorIds) {
            Optional<Channel> channelOpt = connectionRegistry.findChannel(connectorId);
            if (channelOpt.isEmpty()) {
                continue;
            }
            if (ChannelWriteSupport.writeIfWritable(channelOpt.get(), new TextWebSocketFrame(encoded), "delivery")) {
                delivered++;
            }
        }
        return delivered;
    }
}
