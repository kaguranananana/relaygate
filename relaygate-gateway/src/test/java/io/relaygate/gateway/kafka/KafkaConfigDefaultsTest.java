package io.relaygate.gateway.kafka;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.relaygate.gateway.config.KafkaRoutingProperties;
import io.relaygate.gateway.metrics.GatewayMetrics;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

/** Guards Kafka watermark batch commit defaults and container wiring. */
class KafkaConfigDefaultsTest {

    @Test
    void defaultsEnableWatermarkBatchCommits() {
        KafkaRoutingProperties props = new KafkaRoutingProperties();
        assertThat(props.getWatermarkCommitIntervalMillis()).isEqualTo(100L);
        assertThat(props.getWatermarkCommitBatchSize()).isEqualTo(500);
        assertThat(props.getWatermarkMaxInFlightPerPartition()).isEqualTo(500);
        assertThat(props.getWatermarkResumeInFlightPerPartition()).isEqualTo(200);
        assertThat(props.getWatermarkRevokeDrainMillis()).isEqualTo(500L);
        assertThat(props.isEarlyAck()).isFalse();
        assertThat(props.getPollTimeoutWhilePausedMillis()).isEqualTo(5L);
    }

    @Test
    void watermarkContainerUsesManualWithoutAsyncAcks() {
        KafkaRoutingProperties props = new KafkaRoutingProperties();
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        GatewayMetrics metrics = new GatewayMetrics(registry);
        PartitionOffsetWatermarkTracker tracker = new PartitionOffsetWatermarkTracker(100, 500, 2000, 500);
        WatermarkCommitCoordinator coordinator = new WatermarkCommitCoordinator("test", tracker, 500, metrics);

        ConcurrentMessageListenerContainer<String, String> wm = KafkaGatewayConfig.buildWatermarkContainer(
                props, "rg.bus", "rg-test", (records, consumer) -> { }, coordinator, registry);
        ContainerProperties wmProps = wm.getContainerProperties();
        assertThat(wmProps.getAckMode()).isEqualTo(ContainerProperties.AckMode.MANUAL);
        assertThat(wmProps.isAsyncAcks()).isFalse();
        assertThat(wmProps.isSyncCommits()).isTrue();
        assertThat(wmProps.getIdleEventInterval()).isEqualTo(50L);
        assertThat(wmProps.getPollTimeout()).isEqualTo(50L);
        assertThat(wmProps.getPollTimeoutWhilePaused()).isEqualTo(Duration.ofMillis(5));
        assertThat(wmProps.getConsumerRebalanceListener()).isSameAs(coordinator);
    }
}
