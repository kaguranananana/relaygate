package io.relaygate.gateway.kafka;

import io.relaygate.protocol.WSEnvelope;

import java.util.concurrent.CompletableFuture;

/**
 * Publishes routed envelopes to a specific gateway instance topic (Hop 1 -> Hop 2).
 */
@FunctionalInterface
public interface InstanceTopicPublisher {

    CompletableFuture<Void> send(String instanceTopic, WSEnvelope envelope);
}
