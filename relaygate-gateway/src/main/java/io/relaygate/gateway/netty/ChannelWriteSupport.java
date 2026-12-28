package io.relaygate.gateway.netty;

import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

/**
 * Backpressure-aware outbound writer protecting Netty's Direct Memory from slow consumers.
 *
 * <p>Always checks {@link Channel#isActive()} and {@link Channel#isWritable()} before writing.
 * When dropped, explicitly invokes {@link TextWebSocketFrame#release()} to prevent ByteBuf leaks
 * and throttles warning logs (1 per 1024 drops) to avoid log storms under saturation.</p>
 */
public final class ChannelWriteSupport {

    private static final Logger log = LoggerFactory.getLogger(ChannelWriteSupport.class);
    private static final long LOG_THROTTLE_MASK = 0x3FFL;
    private static final long WRITABLE_POLL_NANOS = TimeUnit.MILLISECONDS.toNanos(5L);

    private static final AtomicLong BACKPRESSURE_DROPPED = new AtomicLong();
    private static final AtomicLong INACTIVE_DROPPED = new AtomicLong();
    private static final AtomicLong ACCEPTED_TOTAL = new AtomicLong();

    private ChannelWriteSupport() {
    }

    public static boolean writeIfWritable(Channel channel, TextWebSocketFrame frame, String purpose) {
        return writeIfWritableWithFuture(channel, frame, purpose) != null;
    }

    /**
     * Off-EventLoop paced write for RingBuffer replays bounded by a single shared batch deadline:
     * waits briefly for Netty's EventLoop to flush TCP and restore writability, then delegates to
     * {@link #writeIfWritable} (which releases {@code frame} cleanly if the peer remains stalled).
     */
    public static boolean writeWithBackpressureDeadline(Channel channel,
                                                        TextWebSocketFrame frame,
                                                        String purpose,
                                                        long deadlineNanos) {
        if (channel != null && channel.isActive() && !channel.isWritable()
                && !channel.eventLoop().inEventLoop()) {
            while (channel.isActive() && !channel.isWritable() && System.nanoTime() < deadlineNanos) {
                LockSupport.parkNanos(WRITABLE_POLL_NANOS);
                if (Thread.currentThread().isInterrupted()) {
                    Thread.currentThread().interrupt();
                    frame.release();
                    return false;
                }
            }
        }
        return writeIfWritable(channel, frame, purpose);
    }

    public static ChannelFuture writeIfWritableWithFuture(Channel channel, TextWebSocketFrame frame, String purpose) {
        if (channel == null || !channel.isActive()) {
            long total = INACTIVE_DROPPED.incrementAndGet();
            if ((total & LOG_THROTTLE_MASK) == 1L) {
                log.debug("outbound frame skipped (channel inactive) purpose={} channel={} totalInactive={}",
                        purpose, channel == null ? "null" : channel.id().asShortText(), total);
            }
            frame.release();
            return null;
        }
        if (!channel.isWritable()) {
            long total = BACKPRESSURE_DROPPED.incrementAndGet();
            if ((total & LOG_THROTTLE_MASK) == 1L) {
                log.warn("outbound frame dropped by backpressure purpose={} channel={} remote={} totalDropped={}",
                        purpose, channel.id().asShortText(), channel.remoteAddress(), total);
            }
            frame.release();
            return null;
        }
        ACCEPTED_TOTAL.incrementAndGet();
        return channel.writeAndFlush(frame);
    }

    public static long backpressureDroppedTotal() {
        return BACKPRESSURE_DROPPED.get();
    }

    public static long inactiveDroppedTotal() {
        return INACTIVE_DROPPED.get();
    }

    public static long acceptedTotal() {
        return ACCEPTED_TOTAL.get();
    }

    public static void resetCountersForTest() {
        BACKPRESSURE_DROPPED.set(0L);
        INACTIVE_DROPPED.set(0L);
        ACCEPTED_TOTAL.set(0L);
    }
}
