package io.relaygate.gateway.routing;

import io.relaygate.protocol.ChannelName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.Set;

/**
 * Distributed {@code channel -> Set<instanceTopic>} routing table backed by Redis dual-key Lua.
 *
 * <p>Crash-recovery self-healing: tracks channels touched by each physical topic in
 * {@code rg:route:topic-channels:{topic}} and prunes stale {@code deadInstanceId::connId} members
 * whose owner no longer holds an active slot lease via the same atomic dual-key Lua script.</p>
 */
public class ChannelInstanceRoutingService implements ChannelRouteRegistry {

    private static final Logger log = LoggerFactory.getLogger(ChannelInstanceRoutingService.class);
    private static final String REPLICA_KEY_SEGMENT = ":topic-replicas:";
    private static final String TOPIC_CHANNELS_SEGMENT = "topic-channels:";

    private final RoutingRedisStore redisStore;
    private final TopicSlotClaimer slotClaimer;
    private final String routeKeyPrefix;

    public ChannelInstanceRoutingService(RoutingRedisStore redisStore,
                                         TopicSlotClaimer slotClaimer,
                                         String routeKeyPrefix) {
        this.redisStore = redisStore;
        this.slotClaimer = slotClaimer;
        this.routeKeyPrefix = (routeKeyPrefix == null || routeKeyPrefix.isBlank())
                ? "rg:route:" : routeKeyPrefix;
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
        String routeKey = routeKey(channel);
        String replicaKey = replicaKey(channel, instanceTopic);
        String member = slotClaimer.claimedRouteMember(connectorId);

        boolean replicaAdded = false;
        try {
            // Strict ordering: SADD replica member BEFORE SADD main route topic.
            replicaAdded = redisStore.sadd(replicaKey, member);
            redisStore.sadd(routeKey, instanceTopic);
            redisStore.sadd(topicChannelsKey(instanceTopic), channel.value());
        } catch (RuntimeException e) {
            if (replicaAdded) {
                try {
                    redisStore.srem(replicaKey, member);
                } catch (Exception rollbackError) {
                    log.warn("route register rollback failed connectorId={} channel={} topic={}",
                            connectorId, channel.value(), instanceTopic, rollbackError);
                }
            }
            log.error("route register failed connectorId={} channel={} topic={}",
                    connectorId, channel.value(), instanceTopic, e);
            throw e;
        }
    }

    @Override
    public void deregister(String connectorId, ChannelName channel) {
        String instanceTopic = slotClaimer.claimedTopic();
        if (instanceTopic == null) {
            return;
        }
        try {
            long removed = redisStore.releaseRouteReference(
                    replicaKey(channel, instanceTopic),
                    routeKey(channel),
                    instanceTopic,
                    slotClaimer.claimedRouteMember(connectorId));
            if (removed == 2L) {
                redisStore.srem(topicChannelsKey(instanceTopic), channel.value());
            }
        } catch (Exception e) {
            log.warn("route deregister failed connectorId={} channel={} topic={}",
                    connectorId, channel.value(), instanceTopic, e);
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

    @Override
    public int pruneStaleMembers(ChannelName channel) {
        String instanceTopic = slotClaimer.claimedTopic();
        if (instanceTopic == null) {
            return 0;
        }
        return pruneStaleMembersForTopic(channel, instanceTopic, slotClaimer.activeOwnersForTopic(instanceTopic));
    }

    private int pruneStaleMembersForTopic(ChannelName channel, String targetTopic, Set<String> activeOwners) {
        String replicaKey = replicaKey(channel, targetTopic);
        String routeKey = routeKey(channel);
        Set<String> members = redisStore.smembers(replicaKey);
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
            String ownerId = sep > 0 ? member.substring(0, sep) : "";
            if (!ownerId.equals(slotClaimer.instanceId()) && !activeOwners.contains(ownerId)) {
                long result = redisStore.releaseRouteReference(replicaKey, routeKey, targetTopic, member);
                if (result > 0) {
                    pruned++;
                    if (result == 2L) {
                        emptied = true;
                    }
                }
            }
        }
        if (pruned > 0) {
            log.info("pruned stale route members channel={} topic={} pruned={}", channel.value(), targetTopic, pruned);
            if (emptied || redisStore.smembers(replicaKey).isEmpty()) {
                redisStore.srem(topicChannelsKey(targetTopic), channel.value());
            }
        }
        return pruned;
    }

    @Override
    public int sweepStaleRoutesForClaimedTopic() {
        String instanceTopic = slotClaimer.claimedTopic();
        if (instanceTopic == null) {
            return 0;
        }
        return sweepStaleRoutesForTopic(instanceTopic, slotClaimer.activeOwnersForTopic(instanceTopic));
    }

    @Override
    public int sweepStaleRoutesAcrossPool() {
        String ownTopic = slotClaimer.claimedTopic();
        int totalPruned = 0;
        for (String topic : slotClaimer.instanceTopicPool()) {
            Set<String> activeOwners = slotClaimer.activeOwnersForTopic(topic);
            // Live peers sweep their own claimed topic on startup and lazily on Hop-2;
            // cross-pool sweeping only needs to scan abandoned topics with zero active slot owners.
            if (!activeOwners.isEmpty() || topic.equals(ownTopic)) {
                continue;
            }
            totalPruned += sweepStaleRoutesForTopic(topic, activeOwners);
        }
        return totalPruned;
    }

    private int sweepStaleRoutesForTopic(String targetTopic, Set<String> activeOwners) {
        Set<String> trackedChannels = redisStore.smembers(topicChannelsKey(targetTopic));
        int totalPruned = 0;
        for (String rawChannel : trackedChannels) {
            try {
                totalPruned += pruneStaleMembersForTopic(ChannelName.parse(rawChannel), targetTopic, activeOwners);
            } catch (Exception e) {
                log.warn("stale route sweep skipped channel={} topic={}", rawChannel, targetTopic, e);
            }
        }
        return totalPruned;
    }

    String routeKey(ChannelName channel) {
        return channel.hashTaggedKey(routeKeyPrefix);
    }

    String replicaKey(ChannelName channel, String instanceTopic) {
        return routeKey(channel) + REPLICA_KEY_SEGMENT + instanceTopic;
    }

    String topicChannelsKey(String instanceTopic) {
        return routeKeyPrefix + TOPIC_CHANNELS_SEGMENT + instanceTopic;
    }
}
