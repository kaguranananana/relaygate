package io.relaygate.gateway.routing;

import java.util.Set;

/**
 * Minimal Redis storage contract for slot leases and dual-key atomic channel routing.
 */
public interface RoutingRedisStore {

    /** Atomically claims a slot key with TTL ({@code SET key owner NX PX leaseMillis}). */
    boolean claimSlotIfAbsent(String key, String owner, long leaseMillis);

    /** Atomically renews TTL only if the current value still equals {@code owner}. */
    boolean renewSlotIfOwner(String key, String owner, long leaseMillis);

    /** Atomically deletes the slot key only if the current value still equals {@code owner}. */
    boolean releaseSlotIfOwner(String key, String owner);

    String getSlotOwner(String key);

    boolean sadd(String key, String member);

    boolean srem(String key, String member);

    Set<String> smembers(String key);

    /**
     * Atomically executes: {@code SREM replicaKey member -> if removed && SCARD(replicaKey)==0 then SREM routeKey topic}.
     * Both keys MUST share the same {@code {channel}} hash tag.
     */
    long releaseRouteReference(String replicaKey, String routeKey, String topic, String member);
}
