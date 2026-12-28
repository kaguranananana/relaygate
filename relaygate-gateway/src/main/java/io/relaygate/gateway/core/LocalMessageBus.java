package io.relaygate.gateway.core;

import io.relaygate.protocol.WSEnvelope;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Single-node MessageBus dispatching directly onto the per-channel affinity executor.
 */
public class LocalMessageBus implements MessageBus {

    private static final Logger log = LoggerFactory.getLogger(LocalMessageBus.class);

    private final ChannelAffinityExecutor affinityExecutor;
    private final MessageRouter messageRouter;

    public LocalMessageBus(ChannelAffinityExecutor affinityExecutor, MessageRouter messageRouter) {
        this.affinityExecutor = affinityExecutor;
        this.messageRouter = messageRouter;
    }

    @Override
    public void publish(WSEnvelope envelope) {
        affinityExecutor.execute(envelope.getChannel(), () -> {
            try {
                messageRouter.route(envelope);
            } catch (Exception e) {
                log.error("local message route failed channel={} messageId={}",
                        envelope.getChannel(), envelope.getId(), e);
            }
        });
    }
}
