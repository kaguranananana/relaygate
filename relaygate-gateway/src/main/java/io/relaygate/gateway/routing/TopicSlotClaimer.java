package io.relaygate.gateway.routing;

import io.relaygate.gateway.config.KafkaRoutingProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/** Claims an exclusive {@code (instanceTopic, replicaIndex)} slot in Redis with Lua renewal and lease-loss fencing. */
public class TopicSlotClaimer implements SmartLifecycle, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(TopicSlotClaimer.class);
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

    public TopicSlotClaimer(RoutingRedisStore redisStore, KafkaRoutingProperties properties,
                            String instanceId, boolean routingEnabled) {
        this.redisStore = redisStore;
        this.properties = properties;
        this.instanceId = instanceId;
        this.routingEnabled = routingEnabled;
    }

    public void addLeaseLostListener(Runnable listener) { if (listener != null) leaseLostListeners.add(listener); }

    public synchronized void claim() {
        if (!routingEnabled || claimedTopic != null) return;
        List<String> pool = properties.getInstanceTopicPool();
        if (pool == null || pool.isEmpty()) throw new IllegalStateException("instance-topic-pool must not be empty in kafka mode");
        long leaseMs = properties.getSlotLeaseMillis();
        if (leaseMs <= properties.getSlotRenewIntervalMillis()) throw new IllegalStateException("slot-lease-millis must exceed slot-renew-interval-millis");
        int replicas = Math.max(1, properties.getReplicasPerTopic());
        for (int replica = 0; replica < replicas; replica++) {
            for (String topic : pool) {
                if (redisStore.claimSlotIfAbsent(ownerKey(topic, replica), instanceId, leaseMs)) {
                    this.claimedTopic = topic;
                    this.claimedReplicaIndex = replica;
                    this.leaseHealthy.set(true);
                    startLeaseRenewer();
                    log.info("claimed slot topic={} replica={} instanceId={} leaseMs={}", topic, replica, instanceId, leaseMs);
                    return;
                }
            }
        }
        throw new IllegalStateException("instance topic slot pool exhausted (" + pool.size() + " x " + replicas + ")");
    }

    public String claimedTopic() { return claimedTopic; }
    public int claimedReplicaIndex() { return claimedReplicaIndex; }
    public String instanceId() { return instanceId; }
    public boolean isRoutingEnabled() { return routingEnabled; }
    public boolean isLeaseHealthy() { return leaseHealthy.get(); }
    public String claimedRouteMember(String connectorId) { return instanceId + "::" + connectorId; }
    public List<String> instanceTopicPool() {
        List<String> pool = properties.getInstanceTopicPool();
        return pool == null ? List.of() : List.copyOf(pool);
    }

    public Set<String> activeOwnersForTopic(String topic) {
        Set<String> owners = new LinkedHashSet<>();
        int replicas = Math.max(1, properties.getReplicasPerTopic());
        for (int r = 0; r < replicas; r++) {
            String owner = redisStore.getSlotOwner(ownerKey(topic, r));
            if (owner != null && !owner.isBlank()) owners.add(owner);
        }
        return owners;
    }

    public Set<String> claimedTopics() {
        Set<String> active = new LinkedHashSet<>();
        for (String topic : properties.getInstanceTopicPool()) {
            if (!activeOwnersForTopic(topic).isEmpty()) active.add(topic);
        }
        return active;
    }

    void renewOnce() {
        String topic = claimedTopic;
        int replica = claimedReplicaIndex;
        if (topic == null || replica < 0) return;
        String key = ownerKey(topic, replica);
        try {
            if (!redisStore.renewSlotIfOwner(key, instanceId, properties.getSlotLeaseMillis())) {
                if (!redisStore.claimSlotIfAbsent(key, instanceId, properties.getSlotLeaseMillis())) {
                    fenceOnLeaseLoss(key);
                    return;
                }
                log.warn("slot lease reclaimed after transient expiry key={} instanceId={}", key, instanceId);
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
        stopRenewer();
        for (Runnable l : leaseLostListeners) {
            try { l.run(); } catch (Exception e) { log.error("lease-lost fencing listener failed", e); }
        }
    }

    @Override public int getPhase() { return LIFECYCLE_PHASE; }
    @Override public boolean isAutoStartup() { return false; }
    @Override public void start() { claim(); }
    @Override public void stop() { close(); }
    @Override public boolean isRunning() { return claimedTopic != null; }

    @Override
    public synchronized void close() {
        stopRenewer();
        String topic = claimedTopic;
        int replica = claimedReplicaIndex;
        if (topic == null || replica < 0) return;
        String key = ownerKey(topic, replica);
        try {
            log.info("released slot key={} instanceId={} released={}", key, instanceId, redisStore.releaseSlotIfOwner(key, instanceId));
        } catch (Exception e) {
            log.warn("slot release failed key={} instanceId={} (expires via TTL)", key, instanceId, e);
        } finally {
            leaseHealthy.set(false);
            claimedTopic = null;
            claimedReplicaIndex = -1;
        }
    }

    private void startLeaseRenewer() {
        long ms = properties.getSlotRenewIntervalMillis();
        renewScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "relaygate-slot-renewer");
            t.setDaemon(true);
            return t;
        });
        renewScheduler.scheduleWithFixedDelay(this::renewOnce, ms, ms, TimeUnit.MILLISECONDS);
    }

    private void stopRenewer() {
        if (renewScheduler != null) { renewScheduler.shutdownNow(); renewScheduler = null; }
    }

    String ownerKey(String topic, int replicaIndex) {
        String base = properties.getSlotKeyPrefix() + topic;
        return replicaIndex == 0 ? base : base + ":replica:" + replicaIndex;
    }
}
