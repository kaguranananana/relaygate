package io.relaygate.gateway.core;

import io.relaygate.protocol.WSEnvelope;

/**
 * Strategy boundary for publishing validated DATA frames into the gateway routing pipeline.
 *
 * <ul>
 *   <li>{@code local}: directly dispatches onto the local channel-affinity executor (single-node self-hosting).</li>
 *   <li>{@code kafka} (M2): publishes to bus topic for two-hop cross-instance routing.</li>
 * </ul>
 */
public interface MessageBus {

    void publish(WSEnvelope envelope);
}
