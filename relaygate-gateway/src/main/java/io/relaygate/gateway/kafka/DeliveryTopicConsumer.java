package io.relaygate.gateway.kafka;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.relaygate.gateway.core.ChannelAffinityExecutor;
import io.relaygate.gateway.core.MessageRouter;
import io.relaygate.gateway.core.SubscriptionRegistry;
import io.relaygate.gateway.metrics.GatewayMetrics;
import io.relaygate.gateway.routing.ChannelRouteRegistry;
import io.relaygate.protocol.ChannelName;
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
 * Second-hop Kafka delivery consumer subscribed to this instance's claimed topic ({@code rg.inst.*}).
 *
 * <p>Uses {@code asyncAcks=true}: commits offset ONLY after {@link MessageRouter#route} succeeds.
 * Lazily prunes stale crashed-node route members whenever a routed channel has zero local subscribers.</p>
 */
public class DeliveryTopicConsumer implements AcknowledgingMessageListener<String, String> {

    private static final Logger log = LoggerFactory.getLogger(DeliveryTopicConsumer.class);

    private final MessageRouter messageRouter;
    private final SubscriptionRegistry subscriptionRegistry;
    private final ChannelRouteRegistry routeRegistry;
    private final ChannelAffinityExecutor deliveryAffinityExecutor;
    private final WSEnvelopeCodec codec;
    private final boolean earlyAck;
    private final GatewayMetrics metrics;
    private final Counter deliveredCounter;
    private final Counter failedCounter;

    public DeliveryTopicConsumer(MessageRouter messageRouter,
                                 SubscriptionRegistry subscriptionRegistry,
                                 ChannelRouteRegistry routeRegistry,
                                 ChannelAffinityExecutor deliveryAffinityExecutor,
                                 WSEnvelopeCodec codec,
                                 boolean earlyAck,
                                 MeterRegistry meterRegistry,
                                 GatewayMetrics metrics) {
        this.messageRouter = messageRouter;
        this.subscriptionRegistry = subscriptionRegistry;
        this.routeRegistry = routeRegistry;
        this.deliveryAffinityExecutor = deliveryAffinityExecutor;
        this.codec = codec;
        this.earlyAck = earlyAck;
        this.metrics = metrics;
        this.deliveredCounter = meterRegistry.counter("relaygate.kafka.hop2.delivered");
        this.failedCounter = meterRegistry.counter("relaygate.kafka.hop2.failed");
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
     * Returns a batch listener for {@code commitStrategy=watermark}. Registers all polled offsets
     * in strict poll order before dispatching to {@link ChannelAffinityExecutor}, then flushes
     * ready contiguous watermarks and manages pause/resume backpressure on the poll thread.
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
            metrics.recordHop2ConsumeWaitMillis(onMessageMs - record.timestamp());
        }
        WSEnvelope envelope;
        try {
            envelope = codec.decode(record.value());
        } catch (Exception e) {
            failedCounter.increment();
            log.error("hop2 decode failed (poison frame acked) topic={} offset={}", record.topic(), record.offset(), e);
            onComplete.accept(Boolean.TRUE);
            return;
        }
        java.util.function.Consumer<Boolean> downstreamCompletion = earlyAck ? ignored -> { } : onComplete;
        if (earlyAck) {
            onComplete.accept(Boolean.TRUE);
        }
        String affinityKey = envelope.getChannel() != null ? envelope.getChannel() : String.valueOf(record.partition());
        try {
            deliveryAffinityExecutor.execute(affinityKey, () -> {
                metrics.recordHop2QueueWaitNanos(System.nanoTime() - startNanos);
                deliver(envelope, downstreamCompletion, startNanos);
            });
        } catch (RuntimeException rejected) {
            failedCounter.increment();
            log.error("hop2 affinity dispatch rejected (offset NOT committed) topic={} offset={} channel={}",
                    record.topic(), record.offset(), envelope.getChannel(), rejected);
            downstreamCompletion.accept(Boolean.FALSE);
        }
    }

    void deliver(WSEnvelope envelope, Acknowledgment ack) {
        deliver(envelope, ack, System.nanoTime());
    }

    void deliver(WSEnvelope envelope, Acknowledgment ack, long startNanos) {
        deliver(envelope, ok -> {
            if (ok) {
                ackSafely(ack);
            }
        }, startNanos);
    }

    void deliver(WSEnvelope envelope,
                 java.util.function.Consumer<Boolean> onComplete,
                 long startNanos) {
        try {
            messageRouter.route(envelope);
            deliveredCounter.increment();
            metrics.recordHop2LatencyNanos(System.nanoTime() - startNanos);
            pruneIfOrphanedRoute(envelope.getChannel());
            if (!earlyAck) {
                onComplete.accept(Boolean.TRUE);
            }
        } catch (GatewayTransportException nonRetryable) {
            failedCounter.increment();
            log.warn("hop2 non-retryable frame error (acked) channel={} id={} code={}",
                    envelope.getChannel(), envelope.getId(), nonRetryable.errorCode());
            if (!earlyAck) {
                onComplete.accept(Boolean.TRUE);
            }
        } catch (Exception e) {
            failedCounter.increment();
            // Do NOT ack on transient Redis/routing failure so offset does not skip failed record.
            log.error("hop2 route failed (offset NOT committed) channel={} id={}",
                    envelope.getChannel(), envelope.getId(), e);
            if (!earlyAck) {
                onComplete.accept(Boolean.FALSE);
            }
        }
    }

    private void pruneIfOrphanedRoute(String rawChannel) {
        if (rawChannel == null || !routeRegistry.routingEnabled()) {
            return;
        }
        if (subscriptionRegistry.findSubscribers(rawChannel).isEmpty()) {
            try {
                routeRegistry.pruneStaleMembers(ChannelName.parse(rawChannel));
            } catch (Exception e) {
                log.debug("lazy stale route prune skipped channel={}", rawChannel, e);
            }
        }
    }

    private void ackSafely(Acknowledgment ack) {
        if (ack != null) {
            ack.acknowledge();
        }
    }
}
