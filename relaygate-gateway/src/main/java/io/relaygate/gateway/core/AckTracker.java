package io.relaygate.gateway.core;

import io.netty.util.HashedWheelTimer;
import io.netty.util.Timeout;
import io.relaygate.protocol.WSEnvelope;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/** Tracks outbound {@code ackRequired=true} frames with bounded map and Netty {@link HashedWheelTimer}. */
public class AckTracker implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(AckTracker.class);

    public record PendingAck(String messageId, String channel, String connectorId,
                             WSEnvelope envelope, Instant lastSentAt, int retryCount) {}
    public record ScanSummary(int timedOut, int retried, int givenUp) {}

    private static final class TrackedEntry {
        final PendingAck ack;
        volatile Timeout timeout;
        TrackedEntry(PendingAck ack) { this.ack = ack; }
        void cancelTimeout() { Timeout t = timeout; if (t != null) t.cancel(); }
    }

    private final ConcurrentMap<String, TrackedEntry> pending = new ConcurrentHashMap<>();
    private final Duration ackTimeout;
    private final int maxRetries, maxPending;
    private final MessageDeliveryService wheelDeliveryService;
    private final HashedWheelTimer wheelTimer;
    private final AtomicLong overflowDropped = new AtomicLong(), wheelRetried = new AtomicLong(), wheelGivenUp = new AtomicLong();

    public AckTracker(Duration ackTimeout, int maxRetries) {
        this(ackTimeout, maxRetries, 50_000, null, 100L);
    }

    public AckTracker(Duration ackTimeout, int maxRetries, int maxPending, MessageDeliveryService deliveryService) {
        this(ackTimeout, maxRetries, maxPending, deliveryService, 100L);
    }

    public AckTracker(Duration ackTimeout, int maxRetries, int maxPending, MessageDeliveryService deliveryService, long wheelTickMillis) {
        this.ackTimeout = ackTimeout;
        this.maxRetries = Math.max(0, maxRetries);
        this.maxPending = Math.max(1, maxPending);
        this.wheelDeliveryService = deliveryService;
        this.wheelTimer = deliveryService == null ? null : new HashedWheelTimer(
                r -> { Thread t = new Thread(r, "relaygate-ack-wheel"); t.setDaemon(true); return t; },
                Math.max(10L, wheelTickMillis), TimeUnit.MILLISECONDS, 512);
    }

    public boolean track(String connectorId, WSEnvelope envelope) {
        String key = ackKey(envelope.getId(), connectorId);
        if (!pending.containsKey(key) && pending.size() >= maxPending) {
            long dropped = overflowDropped.incrementAndGet();
            if ((dropped & 1023L) == 1L) log.warn("ack tracker full ({}), dropping messageId={} total={}", maxPending, envelope.getId(), dropped);
            return false;
        }
        TrackedEntry entry = new TrackedEntry(new PendingAck(envelope.getId(), envelope.getChannel(), connectorId, envelope, Instant.now(), 0));
        TrackedEntry prev = pending.put(key, entry);
        if (prev != null) prev.cancelTimeout();
        scheduleWheel(key, entry);
        return true;
    }

    public boolean acknowledge(String messageId, String connectorId) {
        TrackedEntry removed = pending.remove(ackKey(messageId, connectorId));
        if (removed != null) { removed.cancelTimeout(); return true; }
        return false;
    }

    public void removeByConnector(String connectorId) {
        pending.entrySet().removeIf(e -> {
            if (!e.getValue().ack.connectorId().equals(connectorId)) return false;
            e.getValue().cancelTimeout();
            return true;
        });
    }

    public int pendingCount() { return pending.size(); }
    public long overflowDroppedTotal() { return overflowDropped.get(); }
    public long wheelRetriedTotal() { return wheelRetried.get(); }
    public long wheelGivenUpTotal() { return wheelGivenUp.get(); }

    public ScanSummary scanAndRetry(MessageDeliveryService deliveryService) {
        Instant now = Instant.now();
        int timedOut = 0, retried = 0, givenUp = 0;
        for (TrackedEntry current : List.copyOf(pending.values())) {
            PendingAck ack = current.ack;
            if (Duration.between(ack.lastSentAt(), now).compareTo(ackTimeout) < 0) continue;
            timedOut++;
            int outcome = retryOrGiveUp(ackKey(ack.messageId(), ack.connectorId()), current, now, deliveryService, false);
            if (outcome == 1) retried++;
            else if (outcome == -1) givenUp++;
        }
        return new ScanSummary(timedOut, retried, givenUp);
    }

    private int retryOrGiveUp(String key, TrackedEntry expected, Instant now, MessageDeliveryService delivery, boolean fromWheel) {
        PendingAck ack = expected.ack;
        if (ack.retryCount() >= maxRetries) {
            if (pending.remove(key, expected)) {
                expected.cancelTimeout();
                if (fromWheel) wheelGivenUp.incrementAndGet();
                log.warn("ack timeout give up messageId={} channel={} connectorId={} retries={}",
                        ack.messageId(), ack.channel(), ack.connectorId(), ack.retryCount());
                return -1;
            }
            return 0;
        }
        TrackedEntry next = new TrackedEntry(new PendingAck(ack.messageId(), ack.channel(), ack.connectorId(),
                ack.envelope(), now, ack.retryCount() + 1));
        if (!pending.replace(key, expected, next)) return 0;
        expected.cancelTimeout();
        if (fromWheel) wheelRetried.incrementAndGet();
        try {
            delivery.deliver(ack.envelope(), List.of(ack.connectorId()));
        } catch (Exception e) {
            log.warn("ack retry delivery failed messageId={} connectorId={}", ack.messageId(), ack.connectorId(), e);
        }
        scheduleWheel(key, next);
        return 1;
    }

    private void scheduleWheel(String key, TrackedEntry entry) {
        if (wheelTimer == null || wheelDeliveryService == null) return;
        try {
            entry.timeout = wheelTimer.newTimeout(t -> {
                if (pending.get(key) == entry) retryOrGiveUp(key, entry, Instant.now(), wheelDeliveryService, true);
            }, Math.max(1L, ackTimeout.toMillis()), TimeUnit.MILLISECONDS);
        } catch (IllegalStateException ignored) {}
    }

    @Override public void close() { if (wheelTimer != null) wheelTimer.stop(); pending.clear(); }
    private static String ackKey(String msgId, String connId) { return msgId + "::" + connId; }
}
