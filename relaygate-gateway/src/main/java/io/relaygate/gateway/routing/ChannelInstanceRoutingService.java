package io.relaygate.gateway.routing;

import io.relaygate.protocol.ChannelName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.Set;

/** Distributed {@code channel -> Set<instanceTopic>} routing table backed by Redis dual-key Lua. */
public class ChannelInstanceRoutingService implements ChannelRouteRegistry {

    private static final Logger log = LoggerFactory.getLogger(ChannelInstanceRoutingService.class);

    private final RoutingRedisStore redisStore;
    private final TopicSlotClaimer slotClaimer;
    private final String routeKeyPrefix;

    public ChannelInstanceRoutingService(RoutingRedisStore redisStore, TopicSlotClaimer slotClaimer, String routeKeyPrefix) {
        this.redisStore = redisStore;
        this.slotClaimer = slotClaimer;
        this.routeKeyPrefix = (routeKeyPrefix == null || routeKeyPrefix.isBlank()) ? "rg:route:" : routeKeyPrefix;
    }

    @Override public boolean routingEnabled() { return slotClaimer.claimedTopic() != null; }

    @Override
    public void register(String connectorId, ChannelName channel) {
        String topic = slotClaimer.claimedTopic();
        if (topic == null) return;
        String rk = routeKey(channel), repKey = replicaKey(channel, topic), member = slotClaimer.claimedRouteMember(connectorId);
        boolean added = false;
        try {
            added = redisStore.sadd(repKey, member);
            redisStore.sadd(rk, topic);
            redisStore.sadd(topicChannelsKey(topic), channel.value());
        } catch (RuntimeException e) {
            if (added) {
                try { redisStore.srem(repKey, member); }
                catch (Exception rb) { log.warn("route register rollback failed connectorId={} channel={}", connectorId, channel.value(), rb); }
            }
            log.error("route register failed connectorId={} channel={} topic={}", connectorId, channel.value(), topic, e);
            throw e;
        }
    }

    @Override
    public void deregister(String connectorId, ChannelName channel) {
        String topic = slotClaimer.claimedTopic();
        if (topic == null) return;
        try {
            if (redisStore.releaseRouteReference(replicaKey(channel, topic), routeKey(channel), topic, slotClaimer.claimedRouteMember(connectorId)) == 2L) {
                redisStore.srem(topicChannelsKey(topic), channel.value());
            }
        } catch (Exception e) {
            log.warn("route deregister failed connectorId={} channel={} topic={}", connectorId, channel.value(), topic, e);
        }
    }

    @Override
    public void deregisterConnector(String connectorId, Set<String> subscribedChannels) {
        if (!routingEnabled() || subscribedChannels == null || subscribedChannels.isEmpty()) return;
        for (String raw : subscribedChannels) deregister(connectorId, ChannelName.parse(raw));
    }

    @Override
    public Set<String> resolveTopics(ChannelName channel) {
        Set<String> topics = redisStore.smembers(routeKey(channel));
        return (topics == null || topics.isEmpty()) ? Collections.emptySet() : topics;
    }

    @Override
    public int pruneStaleMembers(ChannelName channel) {
        String topic = slotClaimer.claimedTopic();
        return topic == null ? 0 : pruneForTopic(channel, topic, slotClaimer.activeOwnersForTopic(topic));
    }

    private int pruneForTopic(ChannelName channel, String targetTopic, Set<String> activeOwners) {
        String repKey = replicaKey(channel, targetTopic), rk = routeKey(channel);
        Set<String> members = redisStore.smembers(repKey);
        if (members.isEmpty()) {
            if (activeOwners.isEmpty() || targetTopic.equals(slotClaimer.claimedTopic())) {
                redisStore.srem(topicChannelsKey(targetTopic), channel.value());
            }
            return 0;
        }
        int pruned = 0;
        boolean emptied = false;
        for (String member : members) {
            int sep = member.indexOf("::");
            String owner = sep > 0 ? member.substring(0, sep) : "";
            if (!owner.equals(slotClaimer.instanceId()) && !activeOwners.contains(owner)) {
                long res = redisStore.releaseRouteReference(repKey, rk, targetTopic, member);
                if (res > 0) { pruned++; if (res == 2L) emptied = true; }
            }
        }
        if (pruned > 0) {
            log.info("pruned stale route members channel={} topic={} pruned={}", channel.value(), targetTopic, pruned);
            if (emptied || redisStore.smembers(repKey).isEmpty()) redisStore.srem(topicChannelsKey(targetTopic), channel.value());
        }
        return pruned;
    }

    @Override
    public int sweepStaleRoutesForClaimedTopic() {
        String topic = slotClaimer.claimedTopic();
        return topic == null ? 0 : sweepTopic(topic, slotClaimer.activeOwnersForTopic(topic));
    }

    @Override
    public int sweepStaleRoutesAcrossPool() {
        String own = slotClaimer.claimedTopic();
        int total = 0;
        for (String topic : slotClaimer.instanceTopicPool()) {
            Set<String> owners = slotClaimer.activeOwnersForTopic(topic);
            if (!owners.isEmpty() || topic.equals(own)) continue;
            total += sweepTopic(topic, owners);
        }
        return total;
    }

    private int sweepTopic(String targetTopic, Set<String> activeOwners) {
        int total = 0;
        for (String raw : redisStore.smembers(topicChannelsKey(targetTopic))) {
            try { total += pruneForTopic(ChannelName.parse(raw), targetTopic, activeOwners); }
            catch (Exception e) { log.warn("stale route sweep skipped channel={} topic={}", raw, targetTopic, e); }
        }
        return total;
    }

    String routeKey(ChannelName channel) { return channel.hashTaggedKey(routeKeyPrefix); }
    String replicaKey(ChannelName channel, String topic) { return routeKey(channel) + ":topic-replicas:" + topic; }
    String topicChannelsKey(String topic) { return routeKeyPrefix + "topic-channels:" + topic; }
}
