package io.relaygate.gateway.core;

import io.relaygate.protocol.WSEnvelope;

import java.util.concurrent.CompletableFuture;

/**
 * Strategy boundary for publishing validated DATA frames into the gateway routing pipeline.
 *
 * <ul>
 *   <li>{@code local}: directly dispatches onto the local channel-affinity executor (single-node self-hosting).</li>
 *   <li>{@code kafka} (M2): publishes to bus topic for two-hop cross-instance routing without blocking Netty EventLoops.</li>
 * </ul>
 */
public interface MessageBus {

    CompletableFuture<Void> publish(WSEnvelope envelope);
}
