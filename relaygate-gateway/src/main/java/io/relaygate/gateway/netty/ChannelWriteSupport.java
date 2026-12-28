package io.relaygate.gateway.netty;

import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicLong;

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

    private static final AtomicLong BACKPRESSURE_DROPPED = new AtomicLong();
    private static final AtomicLong INACTIVE_DROPPED = new AtomicLong();
    private static final AtomicLong ACCEPTED_TOTAL = new AtomicLong();

    private ChannelWriteSupport() {
    }

    public static boolean writeIfWritable(Channel channel, TextWebSocketFrame frame, String purpose) {
        return writeIfWritableWithFuture(channel, frame, purpose) != null;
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
