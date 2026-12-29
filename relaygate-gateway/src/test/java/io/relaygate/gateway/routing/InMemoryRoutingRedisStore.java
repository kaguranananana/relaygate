package io.relaygate.gateway.routing;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Thread-safe in-memory {@link RoutingRedisStore} faithfully modeling Redis single-threaded
 * atomic SET NX PX, TTL expiry, owner-verified Lua scripts, and dual-key Lua route release.
 */
public class InMemoryRoutingRedisStore implements RoutingRedisStore {

    private record SlotEntry(String owner, long expiresAtMs) {
    }

    private final AtomicLong clockMs = new AtomicLong(1_000_000L);
    private final Map<String, SlotEntry> slots = new HashMap<>();
    private final Map<String, Set<String>> sets = new HashMap<>();

    public void advanceClockMillis(long deltaMs) {
        clockMs.addAndGet(deltaMs);
    }

    @Override
    public synchronized boolean claimSlotIfAbsent(String key, String owner, long leaseMillis) {
        purgeIfExpired(key);
        if (slots.containsKey(key)) {
            return false;
        }
        slots.put(key, new SlotEntry(owner, clockMs.get() + leaseMillis));
        return true;
    }

    @Override
    public synchronized boolean renewSlotIfOwner(String key, String owner, long leaseMillis) {
        purgeIfExpired(key);
        SlotEntry entry = slots.get(key);
        if (entry == null || !entry.owner().equals(owner)) {
            return false;
        }
        slots.put(key, new SlotEntry(owner, clockMs.get() + leaseMillis));
        return true;
    }

    @Override
    public synchronized boolean releaseSlotIfOwner(String key, String owner) {
        purgeIfExpired(key);
        SlotEntry entry = slots.get(key);
        if (entry == null || !entry.owner().equals(owner)) {
            return false;
        }
        slots.remove(key);
        return true;
    }

    @Override
    public synchronized String getSlotOwner(String key) {
        purgeIfExpired(key);
        SlotEntry entry = slots.get(key);
        return entry == null ? null : entry.owner();
    }

    @Override
    public synchronized boolean sadd(String key, String member) {
        return sets.computeIfAbsent(key, k -> new HashSet<>()).add(member);
    }

    @Override
    public synchronized boolean srem(String key, String member) {
        Set<String> set = sets.get(key);
        if (set == null) {
            return false;
        }
        boolean removed = set.remove(member);
        if (set.isEmpty()) {
            sets.remove(key);
        }
        return removed;
    }

    @Override
    public synchronized Set<String> smembers(String key) {
        Set<String> set = sets.get(key);
        return set == null ? Set.of() : Set.copyOf(set);
    }

    @Override
    public synchronized long releaseRouteReference(String replicaKey, String routeKey, String topic, String member) {
        Set<String> replicaSet = sets.get(replicaKey);
        if (replicaSet == null || !replicaSet.remove(member)) {
            return 0L;
        }
        if (replicaSet.isEmpty()) {
            sets.remove(replicaKey);
            srem(routeKey, topic);
            return 2L;
        }
        return 1L;
    }

    private void purgeIfExpired(String key) {
        SlotEntry entry = slots.get(key);
        if (entry != null && entry.expiresAtMs() <= clockMs.get()) {
            slots.remove(key);
        }
    }
}
