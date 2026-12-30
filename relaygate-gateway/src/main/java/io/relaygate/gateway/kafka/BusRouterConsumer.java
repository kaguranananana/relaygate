package io.relaygate.gateway.kafka;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.relaygate.gateway.core.ChannelAffinityExecutor;
import io.relaygate.gateway.core.PerChannelSeqGenerator;
import io.relaygate.gateway.metrics.GatewayMetrics;
import io.relaygate.gateway.routing.ChannelRouteRegistry;
import io.relaygate.gateway.routing.TopicSlotClaimer;
import io.relaygate.protocol.*;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.listener.BatchConsumerAwareMessageListener;
import org.springframework.kafka.support.Acknowledgment;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

/** First-hop Kafka router ({@code rg.bus} -> route lookup -> {@code rg.inst.*}). */
public class BusRouterConsumer {

    private static final Logger log = LoggerFactory.getLogger(BusRouterConsumer.class);

    private final ChannelRouteRegistry routeRegistry;
    private final TopicSlotClaimer slotClaimer;
    private final InstanceTopicPublisher instanceTopicPublisher;
    private final PerChannelSeqGenerator seqGenerator;
    private final ChannelAffinityExecutor routeAffinityExecutor;
    private final WSEnvelopeCodec codec;
    private final boolean earlyAck;
    private final GatewayMetrics metrics;
    private final Counter forwardedCounter, selfFallbackCounter, lookupFailedCounter;

    public BusRouterConsumer(ChannelRouteRegistry routeRegistry, TopicSlotClaimer slotClaimer,
                             InstanceTopicPublisher instanceTopicPublisher, PerChannelSeqGenerator seqGenerator,
                             ChannelAffinityExecutor routeAffinityExecutor, WSEnvelopeCodec codec,
                             boolean earlyAck, MeterRegistry meterRegistry, GatewayMetrics metrics) {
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

    public BatchConsumerAwareMessageListener<String, String> asWatermarkBatchListener(WatermarkCommitCoordinator coordinator) {
        return coordinator.bindBatchListener(this::dispatchRecord);
    }

    private void dispatchRecord(ConsumerRecord<String, String> record, Consumer<Boolean> onComplete) {
        long startNanos = System.nanoTime();
        if (record.timestamp() > 0L) metrics.recordHop1ConsumeWaitMillis(System.currentTimeMillis() - record.timestamp());
        WSEnvelope envelope;
        try {
            envelope = codec.decode(record.value());
        } catch (Exception e) {
            log.error("hop1 decode failed (poison frame acked) topic={} offset={}", record.topic(), record.offset(), e);
            onComplete.accept(Boolean.TRUE);
            return;
        }
        metrics.incrementHop1Consumed();
        Consumer<Boolean> downstream = earlyAck ? ignored -> {} : onComplete;
        if (earlyAck) onComplete.accept(Boolean.TRUE);
        String key = envelope.getChannel() != null ? envelope.getChannel() : String.valueOf(record.partition());
        try {
            routeAffinityExecutor.execute(key, () -> {
                metrics.recordHop1QueueWaitNanos(System.nanoTime() - startNanos);
                processEnvelope(envelope, downstream, startNanos);
            });
        } catch (RuntimeException rejected) {
            log.error("hop1 affinity dispatch rejected (offset NOT committed) topic={} offset={} channel={}",
                    record.topic(), record.offset(), envelope.getChannel(), rejected);
            downstream.accept(Boolean.FALSE);
        }
    }

    void processEnvelope(WSEnvelope envelope, Acknowledgment ack) {
        processEnvelope(envelope, ok -> { if (Boolean.TRUE.equals(ok) && ack != null) ack.acknowledge(); }, System.nanoTime());
    }

    void processEnvelope(WSEnvelope envelope, Consumer<Boolean> onComplete, long startNanos) {
        ChannelName channel;
        try {
            channel = ChannelName.parse(envelope.getChannel());
        } catch (GatewayTransportException e) {
            log.warn("hop1 invalid channel (dropped & acked) channel={} id={}", envelope.getChannel(), envelope.getId());
            if (!earlyAck) onComplete.accept(Boolean.TRUE);
            return;
        }
        try {
            if (envelope.getSeq() == null) {
                long t = System.nanoTime();
                envelope.setSeq(seqGenerator.next(channel.value()));
                metrics.recordHop1SeqGenNanos(System.nanoTime() - t);
            }
            if (envelope.getServerTimestamp() == null) envelope.setServerTimestamp(System.currentTimeMillis());

            long lookupStart = System.nanoTime();
            Set<String> targets = resolveTopicsSafely(channel, envelope.getId());
            metrics.recordHop1RouteLookupNanos(System.nanoTime() - lookupStart);

            List<CompletableFuture<Void>> sends = new ArrayList<>();
            long forwardStart = System.nanoTime();
            if (targets.isEmpty()) {
                if (envelope.resolvePersist(channel) && routeRegistry.routingEnabled()) {
                    String selfTopic = slotClaimer.claimedTopic();
                    if (selfTopic == null) throw new IllegalStateException("no active claimed slot for persist self-fallback");
                    sends.add(instanceTopicPublisher.send(selfTopic, envelope));
                    selfFallbackCounter.increment();
                }
            } else {
                for (String t : targets) {
                    sends.add(instanceTopicPublisher.send(t, envelope));
                    forwardedCounter.increment();
                }
            }
            if (sends.isEmpty()) {
                metrics.recordHop1LatencyNanos(System.nanoTime() - startNanos);
                if (!earlyAck) onComplete.accept(Boolean.TRUE);
                return;
            }
            CompletableFuture.allOf(sends.toArray(new CompletableFuture[0])).whenComplete((ignored, ex) -> {
                if (ex != null) {
                    log.error("hop1 routing failed (offset NOT committed) channel={} id={}", envelope.getChannel(), envelope.getId(), ex);
                    if (!earlyAck) onComplete.accept(Boolean.FALSE);
                    return;
                }
                long now = System.nanoTime();
                metrics.recordHop1ForwardWaitNanos(now - forwardStart);
                metrics.recordHop1LatencyNanos(now - startNanos);
                if (!earlyAck) onComplete.accept(Boolean.TRUE);
            });
        } catch (Exception e) {
            log.error("hop1 routing failed (offset NOT committed) channel={} id={}", envelope.getChannel(), envelope.getId(), e);
            if (!earlyAck) onComplete.accept(Boolean.FALSE);
        }
    }

    private Set<String> resolveTopicsSafely(ChannelName channel, String messageId) {
        try {
            return routeRegistry.resolveTopics(channel);
        } catch (Exception e) {
            lookupFailedCounter.increment();
            log.warn("hop1 route lookup failed, falling back to self-persist channel={} id={}", channel.value(), messageId, e);
            return Collections.emptySet();
        }
    }
}
