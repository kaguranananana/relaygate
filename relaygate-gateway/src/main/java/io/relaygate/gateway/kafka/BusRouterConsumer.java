package io.relaygate.gateway.kafka;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.relaygate.gateway.core.ChannelAffinityExecutor;
import io.relaygate.gateway.core.PerChannelSeqGenerator;
import io.relaygate.gateway.metrics.GatewayMetrics;
import io.relaygate.gateway.routing.ChannelRouteRegistry;
import io.relaygate.gateway.routing.TopicSlotClaimer;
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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/**
 * First-hop Kafka router ({@code rg.bus}, shared consumer group across all gateway nodes).
 *
 * <p>Relies on Spring Kafka {@code asyncAcks=true} so off-thread acknowledgments advance
 * partition offsets strictly in order. Uses non-blocking {@code whenComplete} callbacks so
 * channel-affinity stripes never stall on Kafka producer {@code linger.ms}/RTT while still
 * preserving per-channel FIFO send order and refusing to commit offsets on forwarding failure.</p>
 */
public class BusRouterConsumer implements AcknowledgingMessageListener<String, String> {

    private static final Logger log = LoggerFactory.getLogger(BusRouterConsumer.class);

    private final ChannelRouteRegistry routeRegistry;
    private final TopicSlotClaimer slotClaimer;
    private final InstanceTopicPublisher instanceTopicPublisher;
    private final PerChannelSeqGenerator seqGenerator;
    private final ChannelAffinityExecutor routeAffinityExecutor;
    private final WSEnvelopeCodec codec;
    private final boolean earlyAck;
    private final GatewayMetrics metrics;
    private final Counter forwardedCounter;
    private final Counter selfFallbackCounter;
    private final Counter lookupFailedCounter;

    public BusRouterConsumer(ChannelRouteRegistry routeRegistry,
                             TopicSlotClaimer slotClaimer,
                             InstanceTopicPublisher instanceTopicPublisher,
                             PerChannelSeqGenerator seqGenerator,
                             ChannelAffinityExecutor routeAffinityExecutor,
                             WSEnvelopeCodec codec,
                             boolean earlyAck,
                             MeterRegistry meterRegistry,
                             GatewayMetrics metrics) {
        this.routeRegistry = routeRegistry;
        this.slotClaimer = slotClaimer;
        this.instanceTopicPublisher = instanceTopicPublisher;
        this.seqGenerator = seqGenerator;
        this.routeAffinityExecutor = routeAffinityExecutor;
        this.codec = codec;
        this.earlyAck = earlyAck;
        this.metrics = metrics;
        this.forwardedCounter = meterRegistry.counter("relaygate.kafka.hop1.forwarded");
        this.selfFallbackCounter = meterRegistry.counter("relaygate.kafka.hop1.self_fallback");
        this.lookupFailedCounter = meterRegistry.counter("relaygate.kafka.hop1.route_lookup_failed");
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
            metrics.recordHop1ConsumeWaitMillis(onMessageMs - record.timestamp());
        }
        WSEnvelope envelope;
        try {
            envelope = codec.decode(record.value());
        } catch (Exception e) {
            log.error("hop1 decode failed (poison frame acked) topic={} offset={}", record.topic(), record.offset(), e);
            onComplete.accept(Boolean.TRUE);
            return;
        }
        metrics.incrementHop1Consumed();
        java.util.function.Consumer<Boolean> downstreamCompletion = earlyAck ? ignored -> { } : onComplete;
        if (earlyAck) {
            onComplete.accept(Boolean.TRUE);
        }
        String affinityKey = envelope.getChannel() != null ? envelope.getChannel() : String.valueOf(record.partition());
        try {
            routeAffinityExecutor.execute(affinityKey, () -> {
                metrics.recordHop1QueueWaitNanos(System.nanoTime() - startNanos);
                processEnvelope(envelope, downstreamCompletion, startNanos);
            });
        } catch (RuntimeException rejected) {
            log.error("hop1 affinity dispatch rejected (offset NOT committed) topic={} offset={} channel={}",
                    record.topic(), record.offset(), envelope.getChannel(), rejected);
            downstreamCompletion.accept(Boolean.FALSE);
        }
    }

    void processEnvelope(WSEnvelope envelope, Acknowledgment ack) {
        processEnvelope(envelope, ack, System.nanoTime());
    }

    void processEnvelope(WSEnvelope envelope, Acknowledgment ack, long startNanos) {
        processEnvelope(envelope, ok -> {
            if (ok) {
                ackSafely(ack);
            }
        }, startNanos);
    }

    void processEnvelope(WSEnvelope envelope,
                         java.util.function.Consumer<Boolean> onComplete,
                         long startNanos) {
        ChannelName channel;
        try {
            channel = ChannelName.parse(envelope.getChannel());
        } catch (GatewayTransportException invalidChannel) {
            log.warn("hop1 invalid channel (dropped & acked) channel={} id={}", envelope.getChannel(), envelope.getId());
            if (!earlyAck) {
                onComplete.accept(Boolean.TRUE);
            }
            return;
        }

        try {
            if (envelope.getSeq() == null) {
                long seqStart = System.nanoTime();
                envelope.setSeq(seqGenerator.next(channel.value()));
                metrics.recordHop1SeqGenNanos(System.nanoTime() - seqStart);
            }
            if (envelope.getServerTimestamp() == null) {
                envelope.setServerTimestamp(System.currentTimeMillis());
            }

            long lookupStart = System.nanoTime();
            Set<String> targetTopics = resolveTopicsSafely(channel, envelope.getId());
            metrics.recordHop1RouteLookupNanos(System.nanoTime() - lookupStart);
            List<CompletableFuture<Void>> pendingSends = new ArrayList<>();
            long forwardStart = System.nanoTime();
            if (targetTopics.isEmpty()) {
                if (envelope.resolvePersist(channel) && routeRegistry.routingEnabled()) {
                    String selfTopic = slotClaimer.claimedTopic();
                    if (selfTopic == null) {
                        throw new IllegalStateException("no active claimed slot for persist self-fallback");
                    }
                    pendingSends.add(instanceTopicPublisher.send(selfTopic, envelope));
                    selfFallbackCounter.increment();
                }
            } else {
                for (String targetTopic : targetTopics) {
                    pendingSends.add(instanceTopicPublisher.send(targetTopic, envelope));
                    forwardedCounter.increment();
                }
            }

            if (pendingSends.isEmpty()) {
                metrics.recordHop1LatencyNanos(System.nanoTime() - startNanos);
                if (!earlyAck) {
                    onComplete.accept(Boolean.TRUE);
                }
                return;
            }

            CompletableFuture.allOf(pendingSends.toArray(new CompletableFuture[0]))
                    .whenComplete((ignored, ex) -> {
                        if (ex != null) {
                            // Do NOT ack on transient forwarding failure so offset never advances past lost frames.
                            log.error("hop1 routing failed (offset NOT committed) channel={} id={}",
                                    envelope.getChannel(), envelope.getId(), ex);
                            if (!earlyAck) {
                                onComplete.accept(Boolean.FALSE);
                            }
                            return;
                        }
                        long now = System.nanoTime();
                        metrics.recordHop1ForwardWaitNanos(now - forwardStart);
                        metrics.recordHop1LatencyNanos(now - startNanos);
                        if (!earlyAck) {
                            onComplete.accept(Boolean.TRUE);
                        }
                    });
        } catch (Exception e) {
            log.error("hop1 routing failed (offset NOT committed) channel={} id={}",
                    envelope.getChannel(), envelope.getId(), e);
            if (!earlyAck) {
                onComplete.accept(Boolean.FALSE);
            }
        }
    }

    private Set<String> resolveTopicsSafely(ChannelName channel, String messageId) {
        try {
            return routeRegistry.resolveTopics(channel);
        } catch (Exception e) {
            lookupFailedCounter.increment();
            log.warn("hop1 route lookup failed, falling back to self-persist channel={} id={}",
                    channel.value(), messageId, e);
            return Collections.emptySet();
        }
    }

    private void ackSafely(Acknowledgment ack) {
        if (ack != null) {
            ack.acknowledge();
        }
    }
}
