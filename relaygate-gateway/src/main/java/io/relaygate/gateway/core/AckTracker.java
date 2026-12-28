package io.relaygate.gateway.core;

import io.relaygate.protocol.WSEnvelope;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Tracks outbound frames marked {@code ackRequired=true} and retries delivery upon timeout.
 */
public class AckTracker {

    private static final Logger log = LoggerFactory.getLogger(AckTracker.class);

    public record PendingAck(
            String messageId,
            String channel,
            String connectorId,
            WSEnvelope envelope,
            Instant lastSentAt,
            int retryCount
    ) {
    }

    public record ScanSummary(int timedOut, int retried, int givenUp) {
    }

    private final ConcurrentMap<String, PendingAck> pending = new ConcurrentHashMap<>();
    private final Duration ackTimeout;
    private final int maxRetries;

    public AckTracker(Duration ackTimeout, int maxRetries) {
        this.ackTimeout = ackTimeout;
        this.maxRetries = maxRetries;
    }

    public void track(String connectorId, WSEnvelope envelope) {
        String key = ackKey(envelope.getId(), connectorId);
        pending.put(key, new PendingAck(
                envelope.getId(), envelope.getChannel(), connectorId, envelope, Instant.now(), 0));
    }

    public boolean acknowledge(String messageId, String connectorId) {
        return pending.remove(ackKey(messageId, connectorId)) != null;
    }

    public void removeByConnector(String connectorId) {
        pending.entrySet().removeIf(e -> e.getValue().connectorId().equals(connectorId));
    }

    public int pendingCount() {
        return pending.size();
    }

    public ScanSummary scanAndRetry(MessageDeliveryService deliveryService) {
        Instant now = Instant.now();
        int timedOut = 0;
        int retried = 0;
        int givenUp = 0;

        for (PendingAck entry : List.copyOf(pending.values())) {
            if (Duration.between(entry.lastSentAt(), now).compareTo(ackTimeout) < 0) {
                continue;
            }
            timedOut++;
            String key = ackKey(entry.messageId(), entry.connectorId());
            if (entry.retryCount() >= maxRetries) {
                pending.remove(key);
                givenUp++;
                log.warn("ack timeout give up messageId={} channel={} connectorId={} retries={}",
                        entry.messageId(), entry.channel(), entry.connectorId(), entry.retryCount());
                continue;
            }
            PendingAck next = new PendingAck(
                    entry.messageId(), entry.channel(), entry.connectorId(),
                    entry.envelope(), now, entry.retryCount() + 1);
            pending.put(key, next);
            deliveryService.deliver(entry.envelope(), List.of(entry.connectorId()));
            retried++;
            log.debug("ack timeout retry messageId={} channel={} connectorId={} retryCount={}",
                    entry.messageId(), entry.channel(), entry.connectorId(), next.retryCount());
        }
        return new ScanSummary(timedOut, retried, givenUp);
    }

    private static String ackKey(String messageId, String connectorId) {
        return messageId + "::" + connectorId;
    }
}
