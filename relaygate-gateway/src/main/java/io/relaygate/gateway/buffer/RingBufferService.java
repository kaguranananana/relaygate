package io.relaygate.gateway.buffer;

import io.relaygate.protocol.ChannelName;

import java.util.List;

/**
 * Per-channel bounded Ring Buffer providing idempotent append and {@code lastSeq} disconnect replay.
 */
public interface RingBufferService {

    /**
     * Appends the record if {@code messageId} has not been recorded for {@code channel}.
     *
     * @return the persisted sequence number (existing seq if duplicate, newly assigned seq otherwise)
     */
    long append(ChannelName channel, RingBufferRecord record);

    /**
     * Replays all buffered records with {@code seq > lastSeq} in strictly ascending seq order.
     *
     * @throws io.relaygate.protocol.GatewayTransportException with {@code CURSOR_EXPIRED}
     *         if {@code lastSeq > 0} and {@code lastSeq < earliestBufferedSeq}
     */
    List<RingBufferRecord> replay(ChannelName channel, long lastSeq);

    long latestSeq(ChannelName channel);

    String storageType();
}
