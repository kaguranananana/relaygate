package io.relaygate.gateway.core;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Generates strictly monotonically increasing per-channel sequence numbers:
 * {@code max(lastSeq + 1, epochMillis * 1000)}.
 */
public class PerChannelSeqGenerator {

    private final ConcurrentMap<String, AtomicLong> counters = new ConcurrentHashMap<>();

    public long next(String channel) {
        AtomicLong counter = counters.computeIfAbsent(channel, k -> new AtomicLong(0L));
        return counter.updateAndGet(prev -> {
            long candidate = System.currentTimeMillis() * 1_000L;
            return Math.max(prev + 1L, candidate);
        });
    }
}
