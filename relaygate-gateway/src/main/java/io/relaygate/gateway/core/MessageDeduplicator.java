package io.relaygate.gateway.core;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import java.time.Duration;

/**
 * Local sliding-window message deduplicator backed by Caffeine.
 * Supports atomic claim-before-route and rollback on failure so failed deliveries can be retried.
 */
public class MessageDeduplicator {

    private final Cache<String, Boolean> processed;

    public MessageDeduplicator() {
        this(200_000, Duration.ofMinutes(10));
    }

    public MessageDeduplicator(long maxEntries, Duration expireAfterWrite) {
        this.processed = Caffeine.newBuilder()
                .maximumSize(maxEntries)
                .expireAfterWrite(expireAfterWrite)
                .build();
    }

    /**
     * Atomically marks {@code (channel, messageId)} as processed if absent.
     *
     * @return {@code true} if newly claimed; {@code false} if duplicate.
     */
    public boolean tryClaim(String channel, String messageId) {
        String key = dedupKey(channel, messageId);
        return processed.asMap().putIfAbsent(key, Boolean.TRUE) == null;
    }

    /**
     * Rolls back claim when routing throws an exception so retry/redelivery is not suppressed.
     */
    public void release(String channel, String messageId) {
        processed.invalidate(dedupKey(channel, messageId));
    }

    private static String dedupKey(String channel, String messageId) {
        return channel + "::" + messageId;
    }
}
