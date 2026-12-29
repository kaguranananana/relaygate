package io.relaygate.gateway.kafka;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.relaygate.gateway.core.ChannelAffinityExecutor;
import io.relaygate.gateway.core.MessageRouter;
import io.relaygate.gateway.metrics.GatewayMetrics;
import io.relaygate.protocol.GatewayTransportException;
import io.relaygate.protocol.WSEnvelope;
import io.relaygate.protocol.WSEnvelopeCodec;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.listener.AcknowledgingMessageListener;
import org.springframework.kafka.listener.BatchConsumerAwareMessageListener;
import org.springframework.kafka.support.Acknowledgment;

import java.util.List;
import java.util.Map;

/**
 * Broadcast baseline consumer ({@code bus-mode=kafka-broadcast}):
 * every gateway instance uses its own consumer group on {@code rg.bus} and filters locally.
 */
public class BroadcastBusConsumer implements AcknowledgingMessageListener<String, String> {

    private static final Logger log = LoggerFactory.getLogger(BroadcastBusConsumer.class);

    private final MessageRouter messageRouter;
    private final ChannelAffinityExecutor deliveryAffinityExecutor;
    private final WSEnvelopeCodec codec;
    private final boolean earlyAck;
    private final GatewayMetrics metrics;
    private final Counter consumedCounter;
    private final Counter failedCounter;

    public BroadcastBusConsumer(MessageRouter messageRouter,
                                ChannelAffinityExecutor deliveryAffinityExecutor,
                                WSEnvelopeCodec codec,
                                boolean earlyAck,
                                MeterRegistry meterRegistry) {
        this(messageRouter, deliveryAffinityExecutor, codec, earlyAck, meterRegistry, new GatewayMetrics(meterRegistry));
    }

    public BroadcastBusConsumer(MessageRouter messageRouter,
                                ChannelAffinityExecutor deliveryAffinityExecutor,
                                WSEnvelopeCodec codec,
                                boolean earlyAck,
                                MeterRegistry meterRegistry,
                                GatewayMetrics metrics) {
        this.messageRouter = messageRouter;
        this.deliveryAffinityExecutor = deliveryAffinityExecutor;
        this.codec = codec;
        this.earlyAck = earlyAck;
        this.metrics = metrics;
        this.consumedCounter = meterRegistry.counter("relaygate.kafka.broadcast.consumed");
        this.failedCounter = meterRegistry.counter("relaygate.kafka.broadcast.failed");
    }

    @Override
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment ack) {
        dispatchRecord(record, ok -> {
            if (ok) {
                ackSafely(ack);
            }
        });
    }

    /**
     * Returns a batch listener for {@code commitStrategy=watermark}, enabling apples-to-apples
     * broadcast vs two-hop benchmarks.
     */
    public BatchConsumerAwareMessageListener<String, String> asWatermarkBatchListener(
            WatermarkCommitCoordinator coordinator) {
        return (List<ConsumerRecord<String, String>> records, Consumer<?, ?> consumer) -> {
            if (records != null && !records.isEmpty()) {
                Map<TopicPartition, Long> epochs = coordinator.registerBatch(records);
                for (ConsumerRecord<String, String> record : records) {
                    TopicPartition tp = new TopicPartition(record.topic(), record.partition());
                    long epoch = epochs.get(tp);
                    long offset = record.offset();
                    dispatchRecord(record, ok -> {
                        if (ok) {
                            coordinator.markDone(tp, epoch, offset);
                        } else {
                            coordinator.markFailed(tp, epoch, offset);
                        }
                    });
                }
            }
            coordinator.afterPollBatch(consumer);
        };
    }

    private void dispatchRecord(ConsumerRecord<String, String> record,
                                java.util.function.Consumer<Boolean> onComplete) {
        long startNanos = System.nanoTime();
        long onMessageMs = System.currentTimeMillis();
        if (record.timestamp() > 0L) {
            metrics.recordBroadcastConsumeWaitMillis(onMessageMs - record.timestamp());
        }
        WSEnvelope envelope;
        try {
            envelope = codec.decode(record.value());
        } catch (Exception e) {
            failedCounter.increment();
            log.error("broadcast decode failed (poison frame acked) topic={} offset={}", record.topic(), record.offset(), e);
            onComplete.accept(Boolean.TRUE);
            return;
        }
        if (envelope.getServerTimestamp() == null && record.timestamp() > 0L) {
            envelope.setServerTimestamp(record.timestamp());
        }
        java.util.function.Consumer<Boolean> downstreamCompletion = earlyAck ? ignored -> { } : onComplete;
        if (earlyAck) {
            onComplete.accept(Boolean.TRUE);
        }
        String affinityKey = envelope.getChannel() != null ? envelope.getChannel() : String.valueOf(record.partition());
        try {
            deliveryAffinityExecutor.execute(affinityKey, () -> {
                try {
                    messageRouter.route(envelope);
                    consumedCounter.increment();
                    metrics.recordBroadcastLatencyNanos(System.nanoTime() - startNanos);
                    if (!earlyAck) {
                        downstreamCompletion.accept(Boolean.TRUE);
                    }
                } catch (GatewayTransportException nonRetryable) {
                    failedCounter.increment();
                    log.warn("broadcast non-retryable frame error (acked) channel={} id={}",
                            envelope.getChannel(), envelope.getId());
                    if (!earlyAck) {
                        downstreamCompletion.accept(Boolean.TRUE);
                    }
                } catch (Exception e) {
                    failedCounter.increment();
                    log.error("broadcast route failed (offset NOT committed) channel={} id={}",
                            envelope.getChannel(), envelope.getId(), e);
                    if (!earlyAck) {
                        downstreamCompletion.accept(Boolean.FALSE);
                    }
                }
            });
        } catch (RuntimeException rejected) {
            failedCounter.increment();
            log.error("broadcast affinity dispatch rejected (offset NOT committed) topic={} offset={} channel={}",
                    record.topic(), record.offset(), envelope.getChannel(), rejected);
            downstreamCompletion.accept(Boolean.FALSE);
        }
    }

    private void ackSafely(Acknowledgment ack) {
        if (ack != null) {
            ack.acknowledge();
        }
    }
}
