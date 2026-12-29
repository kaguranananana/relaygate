package io.relaygate.gateway.kafka;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.relaygate.gateway.core.ChannelAffinityExecutor;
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
 *
 * <p>When configured with a bounded {@link ChannelAffinityExecutor}, inbound {@link #publish(WSEnvelope)}
 * calls are isolated off Netty EventLoop threads so Kafka metadata waits or {@code buffer.memory}
 * pressure can never stall healthy WebSocket connections while preserving strict per-channel FIFO order.
 * Authoritative cross-node sequencing remains exclusively in Hop-1 ({@link BusRouterConsumer}) after
 * Kafka partition serialization to prevent cross-node {@code seq} inversions.</p>
 */
public class KafkaMessageBus implements MessageBus, InstanceTopicPublisher {

    private static final Logger log = LoggerFactory.getLogger(KafkaMessageBus.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final WSEnvelopeCodec codec;
    private final String busTopic;
    private final ChannelAffinityExecutor publishAffinityExecutor;
    private final Counter publishedCounter;
    private final Counter failedCounter;

    public KafkaMessageBus(KafkaTemplate<String, String> kafkaTemplate,
                           WSEnvelopeCodec codec,
                           String busTopic,
                           MeterRegistry meterRegistry) {
        this(kafkaTemplate, codec, busTopic, null, meterRegistry);
    }

    public KafkaMessageBus(KafkaTemplate<String, String> kafkaTemplate,
                           WSEnvelopeCodec codec,
                           String busTopic,
                           ChannelAffinityExecutor publishAffinityExecutor,
                           MeterRegistry meterRegistry) {
        this.kafkaTemplate = kafkaTemplate;
        this.codec = codec;
        this.busTopic = busTopic;
        this.publishAffinityExecutor = publishAffinityExecutor;
        this.publishedCounter = meterRegistry.counter("relaygate.kafka.publish.total");
        this.failedCounter = meterRegistry.counter("relaygate.kafka.publish.failed");
    }

    @Override
    public CompletableFuture<Void> publish(WSEnvelope envelope) {
        if (publishAffinityExecutor == null) {
            return prepareAndSendSafely(busTopic, envelope);
        }
        CompletableFuture<Void> result = new CompletableFuture<>();
        try {
            publishAffinityExecutor.execute(envelope.getChannel(), () ->
                    prepareAndSendSafely(busTopic, envelope).whenComplete((ignored, ex) -> {
                        if (ex != null) {
                            result.completeExceptionally(ex);
                        } else {
                            result.complete(null);
                        }
                    }));
        } catch (RuntimeException rejected) {
            failedCounter.increment();
            log.warn("kafka publish queue saturated channel={} id={} cause={}",
                    envelope.getChannel(), envelope.getId(), rejected.getMessage());
            result.completeExceptionally(rejected);
        }
        return result;
    }

    private CompletableFuture<Void> prepareAndSendSafely(String topic, WSEnvelope envelope) {
        try {
            if (envelope.getServerTimestamp() == null) {
                envelope.setServerTimestamp(System.currentTimeMillis());
            }
            return send(topic, envelope);
        } catch (RuntimeException syncFailure) {
            failedCounter.increment();
            log.error("kafka send failed synchronously topic={} channel={} id={}",
                    topic, envelope.getChannel(), envelope.getId(), syncFailure);
            return CompletableFuture.failedFuture(syncFailure);
        }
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
