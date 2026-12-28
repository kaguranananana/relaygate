package io.relaygate.gateway.core;

import java.util.Collections;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Thread-safe bidirectional subscription index:
 * <ul>
 *   <li>{@code channel -> Set<connectorId>} for O(1) fan-out lookup</li>
 *   <li>{@code connectorId -> Set<channel>} for O(K) cleanup on disconnect</li>
 * </ul>
 */
public class SubscriptionRegistry {

    private final ConcurrentMap<String, Set<String>> channelToConnectors = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, Set<String>> connectorToChannels = new ConcurrentHashMap<>();

    public void subscribe(String connectorId, String channel) {
        channelToConnectors.compute(channel, (k, set) -> {
            Set<String> target = (set != null) ? set : ConcurrentHashMap.newKeySet();
            target.add(connectorId);
            return target;
        });
        connectorToChannels.compute(connectorId, (k, set) -> {
            Set<String> target = (set != null) ? set : ConcurrentHashMap.newKeySet();
            target.add(channel);
            return target;
        });
    }

    public void unsubscribe(String connectorId, String channel) {
        channelToConnectors.computeIfPresent(channel, (k, set) -> {
            set.remove(connectorId);
            return set.isEmpty() ? null : set;
        });
        connectorToChannels.computeIfPresent(connectorId, (k, set) -> {
            set.remove(channel);
            return set.isEmpty() ? null : set;
        });
    }

    public Set<String> unsubscribeAll(String connectorId) {
        Set<String> channels = connectorToChannels.remove(connectorId);
        if (channels == null || channels.isEmpty()) {
            return Collections.emptySet();
        }
        for (String channel : channels) {
            channelToConnectors.computeIfPresent(channel, (k, set) -> {
                set.remove(connectorId);
                return set.isEmpty() ? null : set;
            });
        }
        return Set.copyOf(channels);
    }

    public Set<String> findSubscribers(String channel) {
        Set<String> subscribers = channelToConnectors.get(channel);
        return subscribers == null ? Collections.emptySet() : Set.copyOf(subscribers);
    }

    public Set<String> findChannels(String connectorId) {
        Set<String> channels = connectorToChannels.get(connectorId);
        return channels == null ? Collections.emptySet() : Set.copyOf(channels);
    }

    public int activeChannelCount() {
        return channelToConnectors.size();
    }
}
