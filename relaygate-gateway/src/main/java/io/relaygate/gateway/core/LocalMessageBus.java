package io.relaygate.gateway.core;

import io.relaygate.protocol.WSEnvelope;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CompletableFuture;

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
    public CompletableFuture<Void> publish(WSEnvelope envelope) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        try {
            affinityExecutor.execute(envelope.getChannel(), () -> {
                try {
                    messageRouter.route(envelope);
                    future.complete(null);
                } catch (Exception e) {
                    log.error("local message route failed channel={} messageId={}",
                            envelope.getChannel(), envelope.getId(), e);
                    future.completeExceptionally(e);
                }
            });
        } catch (RuntimeException rejected) {
            future.completeExceptionally(rejected);
        }
        return future;
    }
}
