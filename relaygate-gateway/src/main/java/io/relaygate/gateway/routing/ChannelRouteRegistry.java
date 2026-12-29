package io.relaygate.gateway.routing;

import io.relaygate.protocol.ChannelName;

import java.util.Collections;
import java.util.Set;

/**
 * Distributed channel-to-instance-topic route registry abstraction.
 * In single-node {@code local} or {@code kafka-broadcast} mode, a no-op implementation is used.
 */
public interface ChannelRouteRegistry {

    boolean routingEnabled();

    void register(String connectorId, ChannelName channel);

    void deregister(String connectorId, ChannelName channel);

    void deregisterConnector(String connectorId, Set<String> subscribedChannels);

    Set<String> resolveTopics(ChannelName channel);

    /** Prunes replica members belonging to dead/expired instance owners on this topic via dual-key Lua. */
    default int pruneStaleMembers(ChannelName channel) {
        return 0;
    }

    /** Sweeps all tracked channels on the newly claimed topic to clean up crashed predecessors. */
    default int sweepStaleRoutesForClaimedTopic() {
        return 0;
    }

    /**
     * Periodically sweeps all topics in the configured pool to remove zombie route references left
     * behind by permanently terminated nodes whose slot leases have already expired.
     */
    default int sweepStaleRoutesAcrossPool() {
        return 0;
    }

    static ChannelRouteRegistry noOp() {
        return new ChannelRouteRegistry() {
            @Override
            public boolean routingEnabled() {
                return false;
            }

            @Override
            public void register(String connectorId, ChannelName channel) {
            }

            @Override
            public void deregister(String connectorId, ChannelName channel) {
            }

            @Override
            public void deregisterConnector(String connectorId, Set<String> subscribedChannels) {
            }

            @Override
            public Set<String> resolveTopics(ChannelName channel) {
                return Collections.emptySet();
            }
        };
    }
}
