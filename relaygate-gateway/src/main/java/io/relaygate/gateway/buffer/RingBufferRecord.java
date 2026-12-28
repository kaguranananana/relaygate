package io.relaygate.gateway.buffer;

/**
 * Immutable record stored in per-channel Ring Buffer for disconnect replay.
 */
public record RingBufferRecord(
        String channel,
        long seq,
        String messageId,
        Object payload,
        long serverTimestamp,
        boolean ackRequired,
        String senderId
) {
}
