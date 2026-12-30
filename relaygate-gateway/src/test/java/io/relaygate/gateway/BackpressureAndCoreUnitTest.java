package io.relaygate.gateway;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.relaygate.gateway.buffer.InMemoryRingBufferService;
import io.relaygate.gateway.core.AckTracker;
import io.relaygate.gateway.core.ChannelAffinityExecutor;
import io.relaygate.gateway.core.MessageDeliveryService;
import io.relaygate.gateway.netty.ChannelWriteSupport;
import io.relaygate.protocol.ChannelName;
import io.relaygate.protocol.GatewayTransportException;
import io.relaygate.protocol.TransportErrorCode;
import io.relaygate.protocol.WSEnvelope;
import io.relaygate.protocol.WSFrameType;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BackpressureAndCoreUnitTest {

    @Test
    void rejectsStalledAndClosedChannelsAndResumesAfterFlush() {
        ChannelWriteSupport.resetCountersForTest();
        EmbeddedChannel channel = new EmbeddedChannel();
        channel.config().setWriteBufferWaterMark(new WriteBufferWaterMark(2, 4));
        try {
            ByteBuf marker = Unpooled.wrappedBuffer(new byte[32]);
            channel.write(marker);
            assertThat(channel.isWritable()).isFalse();

            EmbeddedChannel closed = new EmbeddedChannel();
            closed.close().syncUninterruptibly();
            assertThat(ChannelWriteSupport.writeIfWritable(channel, "overflow", "delivery")).isFalse();
            assertThat(ChannelWriteSupport.writeWithBackpressureDeadline(
                    channel, "stalled", "replay", System.nanoTime())).isFalse();
            assertThat(ChannelWriteSupport.writeIfWritable(closed, "offline", "delivery")).isFalse();
            assertThat(ChannelWriteSupport.backpressureDroppedTotal()).isEqualTo(2L);
            assertThat(ChannelWriteSupport.inactiveDroppedTotal()).isOne();
            assertThat(ChannelWriteSupport.acceptedTotal()).isZero();

            channel.flush();
            assertThat(channel.isWritable()).isTrue();
            assertThat(ChannelWriteSupport.writeIfWritable(channel, "恢复推送", "delivery")).isTrue();
            assertThat(ChannelWriteSupport.acceptedTotal()).isOne();
            assertThat(channel.outboundMessages()).hasSize(2);
            assertThat(channel.outboundMessages()).first().isSameAs(marker);
            assertThat(channel.outboundMessages()).last().isInstanceOfSatisfying(
                    TextWebSocketFrame.class, frame -> assertThat(frame.text()).isEqualTo("恢复推送"));
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void channelAffinityExecutorGuaranteesStrictFifoPerChannel() throws Exception {
        int total = 500;
        List<Integer> observed = Collections.synchronizedList(new ArrayList<>(total));
        CountDownLatch latch = new CountDownLatch(total);

        try (ChannelAffinityExecutor executor = new ChannelAffinityExecutor("test-affinity", 8, 1024)) {
            for (int i = 0; i < total; i++) {
                int seq = i;
                executor.execute("session:strict-order", () -> {
                    observed.add(seq);
                    latch.countDown();
                });
            }
            assertThat(latch.await(5, TimeUnit.SECONDS)).isTrue();
        }

        assertThat(observed).hasSize(total);
        for (int i = 0; i < total; i++) {
            assertThat(observed.get(i)).isEqualTo(i);
        }
    }

    @Test
    void ringBufferReplaysMissedAndThrowsCursorExpiredWhenEvicted() {
        InMemoryRingBufferService ringBuffer = new InMemoryRingBufferService(3);
        ChannelName ch = ChannelName.parse("session:s-replay");

        for (int i = 1; i <= 5; i++) {
            ringBuffer.append(ch, new io.relaygate.gateway.buffer.RingBufferRecord(
                    ch.value(), i * 10L, "m-" + i, "chunk-" + i, System.currentTimeMillis(), false, "daemon-1"));
        }
        // Only seq 30, 40, 50 remain
        assertThat(ringBuffer.latestSeq(ch)).isEqualTo(50L);
        assertThat(ringBuffer.replay(ch, 30L))
                .extracting(io.relaygate.gateway.buffer.RingBufferRecord::seq)
                .containsExactly(40L, 50L);

        assertThatThrownBy(() -> ringBuffer.replay(ch, 10L))
                .isInstanceOf(GatewayTransportException.class)
                .extracting(e -> ((GatewayTransportException) e).errorCode())
                .isEqualTo(TransportErrorCode.CURSOR_EXPIRED);
    }

    @Test
    void ackTrackerRetriesUntilMaxAndGivesUp() throws Exception {
        AckTracker tracker = new AckTracker(Duration.ofMillis(20), 2);
        AtomicInteger redeliveries = new AtomicInteger();
        MessageDeliveryService delivery = (env, targets) -> {
            redeliveries.incrementAndGet();
            return targets.size();
        };
        WSEnvelope cmd = WSEnvelope.builder(WSFrameType.DATA)
                .id("cmd-1")
                .channel("daemon:mac-01")
                .ackRequired(true)
                .payload("stop")
                .build();

        tracker.track("conn-daemon", cmd);
        Thread.sleep(30);
        AckTracker.ScanSummary first = tracker.scanAndRetry(delivery);
        assertThat(first.retried()).isEqualTo(1);

        Thread.sleep(30);
        AckTracker.ScanSummary second = tracker.scanAndRetry(delivery);
        assertThat(second.retried()).isEqualTo(1);

        Thread.sleep(30);
        AckTracker.ScanSummary third = tracker.scanAndRetry(delivery);
        assertThat(third.givenUp()).isEqualTo(1);
        assertThat(tracker.pendingCount()).isZero();
        assertThat(redeliveries.get()).isEqualTo(2);
    }
}
