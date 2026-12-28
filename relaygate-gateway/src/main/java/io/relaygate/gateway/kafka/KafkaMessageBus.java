package io.relaygate.gateway.kafka;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.relaygate.gateway.core.MessageBus;
import io.relaygate.protocol.WSEnvelope;
import io.relaygate.protocol.WSEnvelopeCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.concurrent.CompletableFuture;

/**
 * Kafka-backed {@link MessageBus} and {@link InstanceTopicPublisher}.
 * Always keys Kafka records by {@code envelope.getChannel()} to preserve per-channel partition ordering.
 */
public class KafkaMessageBus implements MessageBus, InstanceTopicPublisher {

    private static final Logger log = LoggerFactory.getLogger(KafkaMessageBus.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final WSEnvelopeCodec codec;
    private final String busTopic;
    private final Counter publishedCounter;
    private final Counter failedCounter;

    public KafkaMessageBus(KafkaTemplate<String, String> kafkaTemplate,
                           WSEnvelopeCodec codec,
                           String busTopic,
                           MeterRegistry meterRegistry) {
        this.kafkaTemplate = kafkaTemplate;
        this.codec = codec;
        this.busTopic = busTopic;
        this.publishedCounter = meterRegistry.counter("relaygate.kafka.publish.total");
        this.failedCounter = meterRegistry.counter("relaygate.kafka.publish.failed");
    }

    @Override
    public void publish(WSEnvelope envelope) {
        send(busTopic, envelope);
    }

    @Override
    public CompletableFuture<Void> send(String topic, WSEnvelope envelope) {
        String key = envelope.getChannel();
        String json = codec.encode(envelope);
        return kafkaTemplate.send(topic, key, json).whenComplete((result, ex) -> {
            if (ex != null) {
                failedCounter.increment();
                log.error("kafka send failed topic={} channel={} id={}", topic, key, envelope.getId(), ex);
            } else {
                publishedCounter.increment();
            }
        }).thenApply(ignored -> null);
    }
}
