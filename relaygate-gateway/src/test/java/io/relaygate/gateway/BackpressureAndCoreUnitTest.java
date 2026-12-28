package io.relaygate.gateway;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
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
    void backpressureDropsFrameAndReleasesByteBufWithoutLeak() {
        ChannelWriteSupport.resetCountersForTest();
        EmbeddedChannel channel = new EmbeddedChannel();
        // Force channel into unwritable state by setting low/high watermark and queuing outbound bytes
        channel.config().setWriteBufferWaterMark(new WriteBufferWaterMark(2, 4));
        channel.write(Unpooled.wrappedBuffer(new byte[32])); // pending outbound bytes > high watermark
        assertThat(channel.isWritable()).isFalse();

        TextWebSocketFrame dropped = new TextWebSocketFrame("overflow-payload");
        assertThat(dropped.refCnt()).isEqualTo(1);

        boolean accepted = ChannelWriteSupport.writeIfWritable(channel, dropped, "test_backpressure");
        assertThat(accepted).isFalse();
        assertThat(dropped.refCnt()).isEqualTo(0);
        assertThat(ChannelWriteSupport.backpressureDroppedTotal()).isEqualTo(1L);

        // Paced replay write also releases cleanly if peer stays unwritable beyond shared deadline
        TextWebSocketFrame stalledReplay = new TextWebSocketFrame("stalled-replay");
        long expiredDeadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(10);
        assertThat(ChannelWriteSupport.writeWithBackpressureDeadline(channel, stalledReplay, "replay", expiredDeadline)).isFalse();
        assertThat(stalledReplay.refCnt()).isEqualTo(0);
        channel.finishAndReleaseAll();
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
