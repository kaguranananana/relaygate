package io.relaygate.gateway.routing;

import io.relaygate.gateway.config.KafkaRoutingProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Claims an exclusive {@code (instanceTopic, replicaIndex)} slot from Redis using {@code SET NX PX}
 * and maintains ownership via background Lua owner-verified heartbeat renewal.
 *
 * <p>If lease ownership is lost (e.g., long GC pause or network partition) and cannot be reclaimed,
 * this claimer fences the instance by clearing {@code claimedTopic} and firing registered
 * {@code leaseLostListeners} so Hop-2 Kafka consumers stop immediately instead of splitting partitions.</p>
 */
public class TopicSlotClaimer implements SmartLifecycle, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(TopicSlotClaimer.class);
    /** Stop AFTER NettyWebSocketServer (MAX_VALUE) and Kafka containers (MAX_VALUE - 100), while Redis is still live. */
    private static final int LIFECYCLE_PHASE = Integer.MAX_VALUE - 200;

    private final RoutingRedisStore redisStore;
    private final KafkaRoutingProperties properties;
    private final String instanceId;
    private final boolean routingEnabled;
    private final AtomicBoolean leaseHealthy = new AtomicBoolean(false);
    private final List<Runnable> leaseLostListeners = new CopyOnWriteArrayList<>();

    private volatile String claimedTopic;
    private volatile int claimedReplicaIndex = -1;
    private ScheduledExecutorService renewScheduler;

    public TopicSlotClaimer(RoutingRedisStore redisStore,
                            KafkaRoutingProperties properties,
                            String instanceId,
                            boolean routingEnabled) {
        this.redisStore = redisStore;
        this.properties = properties;
        this.instanceId = instanceId;
        this.routingEnabled = routingEnabled;
    }

    public void addLeaseLostListener(Runnable listener) {
        if (listener != null) {
            leaseLostListeners.add(listener);
        }
    }

    public synchronized void claim() {
        if (!routingEnabled || claimedTopic != null) {
            return;
        }
        List<String> pool = properties.getInstanceTopicPool();
        if (pool == null || pool.isEmpty()) {
            throw new IllegalStateException("relaygate.kafka.instance-topic-pool must not be empty in kafka mode");
        }
        int replicasPerTopic = Math.max(1, properties.getReplicasPerTopic());
        long leaseMillis = properties.getSlotLeaseMillis();
        if (leaseMillis <= properties.getSlotRenewIntervalMillis()) {
            throw new IllegalStateException("slot-lease-millis must be greater than slot-renew-interval-millis");
        }

        for (int replica = 0; replica < replicasPerTopic; replica++) {
            for (String topic : pool) {
                if (redisStore.claimSlotIfAbsent(ownerKey(topic, replica), instanceId, leaseMillis)) {
                    this.claimedTopic = topic;
                    this.claimedReplicaIndex = replica;
                    this.leaseHealthy.set(true);
                    startLeaseRenewer();
                    log.info("claimed instance topic slot topic={} replicaIndex={} instanceId={} leaseMs={}",
                            topic, replica, instanceId, leaseMillis);
                    return;
                }
            }
        }
        throw new IllegalStateException(String.format(
                "instance topic slot pool exhausted (%d topics x %d replicas)", pool.size(), replicasPerTopic));
    }

    public String claimedTopic() {
        return claimedTopic;
    }

    public int claimedReplicaIndex() {
        return claimedReplicaIndex;
    }

    public String instanceId() {
        return instanceId;
    }

    public boolean isRoutingEnabled() {
        return routingEnabled;
    }

    public boolean isLeaseHealthy() {
        return leaseHealthy.get();
    }

    public String claimedRouteMember(String connectorId) {
        return instanceId + "::" + connectorId;
    }

    /** Returns live instanceIds currently holding any replica slot of {@code topic}. */
    public Set<String> activeOwnersForTopic(String topic) {
        Set<String> owners = new LinkedHashSet<>();
        int replicasPerTopic = Math.max(1, properties.getReplicasPerTopic());
        for (int replica = 0; replica < replicasPerTopic; replica++) {
            String owner = redisStore.getSlotOwner(ownerKey(topic, replica));
            if (owner != null && !owner.isBlank()) {
                owners.add(owner);
            }
        }
        return owners;
    }

    public Set<String> claimedTopics() {
        Set<String> active = new LinkedHashSet<>();
        for (String topic : properties.getInstanceTopicPool()) {
            if (!activeOwnersForTopic(topic).isEmpty()) {
                active.add(topic);
            }
        }
        return active;
    }

    public List<String> instanceTopicPool() {
        List<String> pool = properties.getInstanceTopicPool();
        return pool == null ? List.of() : List.copyOf(pool);
    }

    void renewOnce() {
        String topic = claimedTopic;
        int replica = claimedReplicaIndex;
        if (topic == null || replica < 0) {
            return;
        }
        String key = ownerKey(topic, replica);
        try {
            boolean renewed = redisStore.renewSlotIfOwner(key, instanceId, properties.getSlotLeaseMillis());
            if (!renewed) {
                boolean reclaimed = redisStore.claimSlotIfAbsent(key, instanceId, properties.getSlotLeaseMillis());
                if (!reclaimed) {
                    fenceOnLeaseLoss(key);
                    return;
                }
                log.warn("slot lease expired transiently and was reclaimed key={} instanceId={}", key, instanceId);
            }
            leaseHealthy.set(true);
        } catch (Exception e) {
            leaseHealthy.set(false);
            log.warn("slot lease renewal failed key={} instanceId={}", key, instanceId, e);
        }
    }

    private synchronized void fenceOnLeaseLoss(String key) {
        log.error("slot lease lost permanently, fencing instance key={} instanceId={}", key, instanceId);
        leaseHealthy.set(false);
        claimedTopic = null;
        claimedReplicaIndex = -1;
        if (renewScheduler != null) {
            renewScheduler.shutdownNow();
            renewScheduler = null;
        }
        for (Runnable listener : leaseLostListeners) {
            try {
                listener.run();
            } catch (Exception e) {
                log.error("lease-lost fencing listener failed", e);
            }
        }
    }

    @Override
    public int getPhase() {
        return LIFECYCLE_PHASE;
    }

    @Override
    public boolean isAutoStartup() {
        return false;
    }

    @Override
    public void start() {
        claim();
    }

    @Override
    public void stop() {
        close();
    }

    @Override
    public boolean isRunning() {
        return claimedTopic != null;
    }

    @Override
    public synchronized void close() {
        if (renewScheduler != null) {
            renewScheduler.shutdownNow();
            renewScheduler = null;
        }
        String topic = claimedTopic;
        int replica = claimedReplicaIndex;
        if (topic == null || replica < 0) {
            return;
        }
        String key = ownerKey(topic, replica);
        try {
            boolean released = redisStore.releaseSlotIfOwner(key, instanceId);
            log.info("released instance topic slot key={} instanceId={} released={}", key, instanceId, released);
        } catch (Exception e) {
            log.warn("slot release failed key={} instanceId={} (will expire via TTL)", key, instanceId, e);
        } finally {
            leaseHealthy.set(false);
            claimedTopic = null;
            claimedReplicaIndex = -1;
        }
    }

    private void startLeaseRenewer() {
        long intervalMs = properties.getSlotRenewIntervalMillis();
        renewScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "relaygate-slot-renewer");
            t.setDaemon(true);
            return t;
        });
        renewScheduler.scheduleWithFixedDelay(this::renewOnce, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    String ownerKey(String topic, int replicaIndex) {
        String base = properties.getSlotKeyPrefix() + topic;
        return replicaIndex == 0 ? base : base + ":replica:" + replicaIndex;
    }
}
