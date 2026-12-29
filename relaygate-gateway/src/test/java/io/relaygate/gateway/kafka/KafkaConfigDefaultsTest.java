package io.relaygate.gateway.kafka;

import io.relaygate.gateway.config.KafkaRoutingProperties;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Guards the latency-optimized yet strictly reliable Kafka consumer defaults promoted in Agent Infra Phase 1.
 */
class KafkaConfigDefaultsTest {

    @Test
    void defaultsPreserveOrderedManualAckWhileAvoiding100msAsyncPauseStall() {
        KafkaRoutingProperties props = new KafkaRoutingProperties();
        assertThat(props.isEarlyAck()).isFalse();
        assertThat(props.isAsyncAcks()).isTrue();
        assertThat(props.isSyncCommits()).isTrue();
        assertThat(props.getAckMode()).isEqualTo("MANUAL");
        assertThat(props.getPollTimeoutWhilePausedMillis()).isEqualTo(5L);
    }
}
