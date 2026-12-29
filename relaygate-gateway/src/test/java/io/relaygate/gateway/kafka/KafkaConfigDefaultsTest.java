package io.relaygate.gateway.kafka;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.relaygate.gateway.config.KafkaRoutingProperties;
import io.relaygate.gateway.metrics.GatewayMetrics;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Guards Kafka commit strategy defaults and container wiring for both {@code watermark} (default)
 * and {@code spring-async} (rollback/baseline) modes.
 */
class KafkaConfigDefaultsTest {

    @Test
    void defaultsEnableWatermarkBatchCommitsAndPreserveSpringAsyncRollbackSettings() {
        KafkaRoutingProperties props = new KafkaRoutingProperties();
        assertThat(props.getCommitStrategy()).isEqualTo("watermark");
        assertThat(props.getWatermarkCommitIntervalMillis()).isEqualTo(100L);
        assertThat(props.getWatermarkCommitBatchSize()).isEqualTo(500);
        assertThat(props.getWatermarkMaxInFlightPerPartition()).isEqualTo(2000);
        assertThat(props.getWatermarkResumeInFlightPerPartition()).isEqualTo(500);
        assertThat(props.getWatermarkRevokeDrainMillis()).isEqualTo(500L);

        // Rollback baseline (spring-async) settings stay intact
        assertThat(props.isEarlyAck()).isFalse();
        assertThat(props.isAsyncAcks()).isTrue();
        assertThat(props.isSyncCommits()).isTrue();
        assertThat(props.getAckMode()).isEqualTo("MANUAL");
        assertThat(props.getPollTimeoutWhilePausedMillis()).isEqualTo(5L);
    }

    @Test
    void commitStrategyParserAcceptsSupportedModesAndRejectsUnknown() {
        assertThat(KafkaCommitStrategy.parse(null)).isEqualTo(KafkaCommitStrategy.WATERMARK);
        assertThat(KafkaCommitStrategy.parse("  ")).isEqualTo(KafkaCommitStrategy.WATERMARK);
        assertThat(KafkaCommitStrategy.parse("watermark")).isEqualTo(KafkaCommitStrategy.WATERMARK);
        assertThat(KafkaCommitStrategy.parse("SPRING-ASYNC")).isEqualTo(KafkaCommitStrategy.SPRING_ASYNC);
        assertThat(KafkaCommitStrategy.parse("spring_async")).isEqualTo(KafkaCommitStrategy.SPRING_ASYNC);
        assertThatThrownBy(() -> KafkaCommitStrategy.parse("auto"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void watermarkContainerUsesManualWithoutAsyncAcksAndSpringAsyncPreservesLegacySettings() {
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

        ConcurrentMessageListenerContainer<String, String> sa = KafkaGatewayConfig.buildSpringAsyncContainer(
                props, "rg.bus", "rg-test-async", (record, ack) -> { }, registry);
        ContainerProperties saProps = sa.getContainerProperties();
        assertThat(saProps.getAckMode()).isEqualTo(ContainerProperties.AckMode.MANUAL);
        assertThat(saProps.isAsyncAcks()).isTrue();
        assertThat(saProps.isSyncCommits()).isTrue();
        assertThat(saProps.getPollTimeoutWhilePaused()).isEqualTo(Duration.ofMillis(5));
        assertThat(saProps.getIdleEventInterval()).isNull();
    }
}
