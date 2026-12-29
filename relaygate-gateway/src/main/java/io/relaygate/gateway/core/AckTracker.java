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

/**
 * Tracks outbound frames marked {@code ackRequired=true} and retries delivery upon timeout.
 *
 * <p>Uses a bounded pending map plus Netty's {@link HashedWheelTimer} for O(1) timeout scheduling
 * and cancellation when a {@link MessageDeliveryService} is attached, avoiding O(N) full-table
 * snapshot copies under high concurrency. Retains {@link #scanAndRetry(MessageDeliveryService)}
 * for deterministic unit testing without wall-clock wheel delays.</p>
 */
public class AckTracker implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(AckTracker.class);
    private static final int DEFAULT_MAX_PENDING = 50_000;
    private static final long DEFAULT_WHEEL_TICK_MS = 100L;
    private static final int DEFAULT_WHEEL_TICKS = 512;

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

    private static final class TrackedEntry {
        final PendingAck ack;
        volatile Timeout timeout;

        TrackedEntry(PendingAck ack) {
            this.ack = ack;
        }

        void cancelTimeout() {
            Timeout t = this.timeout;
            if (t != null) {
                t.cancel();
            }
        }
    }

    private final ConcurrentMap<String, TrackedEntry> pending = new ConcurrentHashMap<>();
    private final Duration ackTimeout;
    private final int maxRetries;
    private final int maxPending;
    private final MessageDeliveryService wheelDeliveryService;
    private final HashedWheelTimer wheelTimer;
    private final AtomicLong overflowDropped = new AtomicLong();
    private final AtomicLong wheelRetried = new AtomicLong();
    private final AtomicLong wheelGivenUp = new AtomicLong();

    public AckTracker(Duration ackTimeout, int maxRetries) {
        this(ackTimeout, maxRetries, DEFAULT_MAX_PENDING, null, DEFAULT_WHEEL_TICK_MS);
    }

    public AckTracker(Duration ackTimeout,
                      int maxRetries,
                      int maxPending,
                      MessageDeliveryService deliveryService) {
        this(ackTimeout, maxRetries, maxPending, deliveryService, DEFAULT_WHEEL_TICK_MS);
    }

    public AckTracker(Duration ackTimeout,
                      int maxRetries,
                      int maxPending,
                      MessageDeliveryService deliveryService,
                      long wheelTickMillis) {
        this.ackTimeout = ackTimeout;
        this.maxRetries = Math.max(0, maxRetries);
        this.maxPending = Math.max(1, maxPending);
        this.wheelDeliveryService = deliveryService;
        if (deliveryService != null) {
            long tickMs = Math.max(10L, wheelTickMillis);
            this.wheelTimer = new HashedWheelTimer(
                    r -> {
                        Thread t = new Thread(r, "relaygate-ack-wheel");
                        t.setDaemon(true);
                        return t;
                    },
                    tickMs,
                    TimeUnit.MILLISECONDS,
                    DEFAULT_WHEEL_TICKS);
        } else {
            this.wheelTimer = null;
        }
    }

    public boolean track(String connectorId, WSEnvelope envelope) {
        String key = ackKey(envelope.getId(), connectorId);
        if (!pending.containsKey(key) && pending.size() >= maxPending) {
            long dropped = overflowDropped.incrementAndGet();
            if ((dropped & 1023L) == 1L) {
                log.warn("ack tracker capacity reached ({}), dropping tracking for channel={} messageId={} totalDropped={}",
                        maxPending, envelope.getChannel(), envelope.getId(), dropped);
            }
            return false;
        }
        TrackedEntry entry = new TrackedEntry(new PendingAck(
                envelope.getId(), envelope.getChannel(), connectorId, envelope, Instant.now(), 0));
        TrackedEntry previous = pending.put(key, entry);
        if (previous != null) {
            previous.cancelTimeout();
        }
        scheduleWheelTimeout(key, entry);
        return true;
    }

    public boolean acknowledge(String messageId, String connectorId) {
        TrackedEntry removed = pending.remove(ackKey(messageId, connectorId));
        if (removed != null) {
            removed.cancelTimeout();
            return true;
        }
        return false;
    }

    public void removeByConnector(String connectorId) {
        pending.entrySet().removeIf(e -> {
            if (e.getValue().ack.connectorId().equals(connectorId)) {
                e.getValue().cancelTimeout();
                return true;
            }
            return false;
        });
    }

    public int pendingCount() {
        return pending.size();
    }

    public long overflowDroppedTotal() {
        return overflowDropped.get();
    }

    public long wheelRetriedTotal() {
        return wheelRetried.get();
    }

    public long wheelGivenUpTotal() {
        return wheelGivenUp.get();
    }

    public ScanSummary scanAndRetry(MessageDeliveryService deliveryService) {
        Instant now = Instant.now();
        int timedOut = 0;
        int retried = 0;
        int givenUp = 0;

        for (TrackedEntry current : List.copyOf(pending.values())) {
            PendingAck entry = current.ack;
            if (Duration.between(entry.lastSentAt(), now).compareTo(ackTimeout) < 0) {
                continue;
            }
            timedOut++;
            String key = ackKey(entry.messageId(), entry.connectorId());
            if (entry.retryCount() >= maxRetries) {
                if (pending.remove(key, current)) {
                    current.cancelTimeout();
                    givenUp++;
                    log.warn("ack timeout give up messageId={} channel={} connectorId={} retries={}",
                            entry.messageId(), entry.channel(), entry.connectorId(), entry.retryCount());
                }
                continue;
            }
            TrackedEntry next = new TrackedEntry(new PendingAck(
                    entry.messageId(), entry.channel(), entry.connectorId(),
                    entry.envelope(), now, entry.retryCount() + 1));
            if (pending.replace(key, current, next)) {
                current.cancelTimeout();
                deliveryService.deliver(entry.envelope(), List.of(entry.connectorId()));
                scheduleWheelTimeout(key, next);
                retried++;
                log.debug("ack timeout retry messageId={} channel={} connectorId={} retryCount={}",
                        entry.messageId(), entry.channel(), entry.connectorId(), next.ack.retryCount());
            }
        }
        return new ScanSummary(timedOut, retried, givenUp);
    }

    private void scheduleWheelTimeout(String key, TrackedEntry entry) {
        if (wheelTimer == null || wheelDeliveryService == null) {
            return;
        }
        long delayMs = Math.max(1L, ackTimeout.toMillis());
        try {
            entry.timeout = wheelTimer.newTimeout(timeout -> onWheelTimeout(key, entry), delayMs, TimeUnit.MILLISECONDS);
        } catch (IllegalStateException stopped) {
            // Timer already stopped during shutdown
        }
    }

    private void onWheelTimeout(String key, TrackedEntry expected) {
        if (pending.get(key) != expected) {
            return;
        }
        PendingAck ack = expected.ack;
        if (ack.retryCount() >= maxRetries) {
            if (pending.remove(key, expected)) {
                wheelGivenUp.incrementAndGet();
                log.warn("ack wheel timeout give up messageId={} channel={} connectorId={} retries={}",
                        ack.messageId(), ack.channel(), ack.connectorId(), ack.retryCount());
            }
            return;
        }
        TrackedEntry next = new TrackedEntry(new PendingAck(
                ack.messageId(), ack.channel(), ack.connectorId(),
                ack.envelope(), Instant.now(), ack.retryCount() + 1));
        if (pending.replace(key, expected, next)) {
            wheelRetried.incrementAndGet();
            try {
                wheelDeliveryService.deliver(ack.envelope(), List.of(ack.connectorId()));
            } catch (Exception e) {
                log.warn("ack wheel retry delivery failed messageId={} connectorId={}",
                        ack.messageId(), ack.connectorId(), e);
            }
            scheduleWheelTimeout(key, next);
            log.debug("ack wheel retry messageId={} channel={} connectorId={} retryCount={}",
                    ack.messageId(), ack.channel(), ack.connectorId(), next.ack.retryCount());
        }
    }

    @Override
    public void close() {
        if (wheelTimer != null) {
            wheelTimer.stop();
        }
        pending.clear();
    }

    private static String ackKey(String messageId, String connectorId) {
        return messageId + "::" + connectorId;
    }
}
