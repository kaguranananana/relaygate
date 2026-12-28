package io.relaygate.gateway.routing;

import io.relaygate.gateway.core.SubscriptionRegistry;
import io.relaygate.protocol.ChannelName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.Set;

/**
 * Benchmark-only naive baseline ("check local SubscriptionRegistry, then SREM main route key")
 * used strictly under {@code --spring.profiles.active=bench-naive-routing} to reproduce the
 * concurrent subscribe/unsubscribe race against {@link ChannelInstanceRoutingService}.
 *
 * <p>NEVER enable in production: concurrent unsubscribe by connA and subscribe by connB on the
 * same node can observe stale local state and SREM the shared instance topic from Redis.</p>
 */
public class NaiveChannelRoutingService implements ChannelRouteRegistry {

    private static final Logger log = LoggerFactory.getLogger(NaiveChannelRoutingService.class);

    private final RoutingRedisStore redisStore;
    private final TopicSlotClaimer slotClaimer;
    private final SubscriptionRegistry subscriptionRegistry;
    private final String routeKeyPrefix;

    public NaiveChannelRoutingService(RoutingRedisStore redisStore,
                                      TopicSlotClaimer slotClaimer,
                                      SubscriptionRegistry subscriptionRegistry,
                                      String routeKeyPrefix) {
        this.redisStore = redisStore;
        this.slotClaimer = slotClaimer;
        this.subscriptionRegistry = subscriptionRegistry;
        this.routeKeyPrefix = (routeKeyPrefix == null || routeKeyPrefix.isBlank())
                ? "rg:route:" : routeKeyPrefix;
        log.warn("BENCHMARK BASELINE ONLY: NaiveChannelRoutingService (check-local-then-SREM) enabled; DO NOT use in production");
    }

    @Override
    public boolean routingEnabled() {
        return slotClaimer.claimedTopic() != null;
    }

    @Override
    public void register(String connectorId, ChannelName channel) {
        String instanceTopic = slotClaimer.claimedTopic();
        if (instanceTopic == null) {
            return;
        }
        redisStore.sadd(routeKey(channel), instanceTopic);
    }

    @Override
    public void deregister(String connectorId, ChannelName channel) {
        String instanceTopic = slotClaimer.claimedTopic();
        if (instanceTopic == null) {
            return;
        }
        Set<String> localSubs = subscriptionRegistry.findSubscribers(channel.value());
        boolean hasOtherLocalSubscriber = localSubs.stream().anyMatch(id -> !id.equals(connectorId));
        if (!hasOtherLocalSubscriber) {
            redisStore.srem(routeKey(channel), instanceTopic);
        }
    }

    @Override
    public void deregisterConnector(String connectorId, Set<String> subscribedChannels) {
        if (!routingEnabled() || subscribedChannels == null || subscribedChannels.isEmpty()) {
            return;
        }
        for (String rawChannel : subscribedChannels) {
            deregister(connectorId, ChannelName.parse(rawChannel));
        }
    }

    @Override
    public Set<String> resolveTopics(ChannelName channel) {
        Set<String> topics = redisStore.smembers(routeKey(channel));
        return topics == null || topics.isEmpty() ? Collections.emptySet() : topics;
    }

    private String routeKey(ChannelName channel) {
        return channel.hashTaggedKey(routeKeyPrefix);
    }
}
