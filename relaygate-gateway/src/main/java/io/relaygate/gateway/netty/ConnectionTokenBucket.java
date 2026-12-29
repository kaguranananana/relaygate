package io.relaygate.gateway.netty;

import java.util.function.LongSupplier;

/**
 * Lightweight, allocation-free per-connection token bucket rate limiter.
 *
 * <p>Intended to be owned and invoked exclusively on a channel's single Netty EventLoop thread,
 * preventing abusive or runaway sockets from saturating shared {@code ChannelAffinityExecutor}
 * stripes without introducing cross-thread lock contention.</p>
 */
public final class ConnectionTokenBucket {

    private final double tokensPerNano;
    private final double capacity;
    private final LongSupplier nanoClock;
    private double tokens;
    private long lastRefillNanos;

    public ConnectionTokenBucket(double permitsPerSecond, int burstCapacity) {
        this(permitsPerSecond, burstCapacity, System::nanoTime);
    }

    ConnectionTokenBucket(double permitsPerSecond, int burstCapacity, LongSupplier nanoClock) {
        if (permitsPerSecond <= 0.0) {
            throw new IllegalArgumentException("permitsPerSecond must be positive");
        }
        if (burstCapacity <= 0) {
            throw new IllegalArgumentException("burstCapacity must be positive");
        }
        this.tokensPerNano = permitsPerSecond / 1_000_000_000.0;
        this.capacity = burstCapacity;
        this.nanoClock = nanoClock;
        this.tokens = burstCapacity;
        this.lastRefillNanos = nanoClock.getAsLong();
    }

    public boolean tryAcquire() {
        long now = nanoClock.getAsLong();
        long elapsed = now - lastRefillNanos;
        if (elapsed > 0L) {
            tokens = Math.min(capacity, tokens + elapsed * tokensPerNano);
            lastRefillNanos = now;
        }
        if (tokens >= 1.0) {
            tokens -= 1.0;
            return true;
        }
        return false;
    }
}
