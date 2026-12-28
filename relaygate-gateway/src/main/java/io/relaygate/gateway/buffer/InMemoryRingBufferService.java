package io.relaygate.gateway.buffer;

import io.relaygate.protocol.ChannelName;
import io.relaygate.protocol.GatewayTransportException;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Thread-safe in-memory Ring Buffer for local standalone mode and zero-dependency unit tests.
 */
public class InMemoryRingBufferService implements RingBufferService {

    private final int maxRecordsPerChannel;
    private final ConcurrentMap<String, ChannelBuffer> buffers = new ConcurrentHashMap<>();

    public InMemoryRingBufferService(int maxRecordsPerChannel) {
        if (maxRecordsPerChannel <= 0) {
            throw new IllegalArgumentException("maxRecordsPerChannel must be positive");
        }
        this.maxRecordsPerChannel = maxRecordsPerChannel;
    }

    @Override
    public long append(ChannelName channel, RingBufferRecord record) {
        ChannelBuffer buf = buffers.computeIfAbsent(channel.value(), k -> new ChannelBuffer(maxRecordsPerChannel));
        return buf.append(record);
    }

    @Override
    public List<RingBufferRecord> replay(ChannelName channel, long lastSeq) {
        ChannelBuffer buf = buffers.get(channel.value());
        if (buf == null) {
            return Collections.emptyList();
        }
        return buf.replay(channel.value(), lastSeq);
    }

    @Override
    public long latestSeq(ChannelName channel) {
        ChannelBuffer buf = buffers.get(channel.value());
        return buf == null ? 0L : buf.latestSeq();
    }

    @Override
    public String storageType() {
        return "in-memory";
    }

    private static final class ChannelBuffer {
        private final int maxRecords;
        private final Map<String, RingBufferRecord> byMessageId = new LinkedHashMap<>();

        private ChannelBuffer(int maxRecords) {
            this.maxRecords = maxRecords;
        }

        synchronized long append(RingBufferRecord record) {
            RingBufferRecord existing = byMessageId.get(record.messageId());
            if (existing != null) {
                return existing.seq();
            }
            byMessageId.put(record.messageId(), record);
            while (byMessageId.size() > maxRecords) {
                String oldestKey = byMessageId.keySet().iterator().next();
                byMessageId.remove(oldestKey);
            }
            return record.seq();
        }

        synchronized List<RingBufferRecord> replay(String channel, long lastSeq) {
            if (byMessageId.isEmpty()) {
                return Collections.emptyList();
            }
            RingBufferRecord earliest = byMessageId.values().iterator().next();
            if (lastSeq > 0 && lastSeq < earliest.seq()) {
                throw GatewayTransportException.cursorExpired(channel, lastSeq, earliest.seq());
            }
            List<RingBufferRecord> result = new ArrayList<>();
            for (RingBufferRecord record : byMessageId.values()) {
                if (record.seq() > lastSeq) {
                    result.add(record);
                }
            }
            return result;
        }

        synchronized long latestSeq() {
            long latest = 0L;
            for (RingBufferRecord record : byMessageId.values()) {
                latest = record.seq();
            }
            return latest;
        }
    }
}
