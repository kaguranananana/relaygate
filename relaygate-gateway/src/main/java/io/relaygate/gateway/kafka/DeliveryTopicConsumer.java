package io.relaygate.gateway.kafka;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.relaygate.gateway.core.ChannelAffinityExecutor;
import io.relaygate.gateway.core.MessageRouter;
import io.relaygate.gateway.core.SubscriptionRegistry;
import io.relaygate.gateway.metrics.GatewayMetrics;
import io.relaygate.gateway.routing.ChannelRouteRegistry;
import io.relaygate.protocol.*;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.listener.BatchConsumerAwareMessageListener;
import org.springframework.kafka.support.Acknowledgment;

import java.util.function.Consumer;

/** Second-hop Kafka delivery consumer subscribed to this instance's claimed topic ({@code rg.inst.*}). */
public class DeliveryTopicConsumer {

    private static final Logger log = LoggerFactory.getLogger(DeliveryTopicConsumer.class);

    private final MessageRouter messageRouter;
    private final SubscriptionRegistry subscriptionRegistry;
    private final ChannelRouteRegistry routeRegistry;
    private final ChannelAffinityExecutor deliveryAffinityExecutor;
    private final WSEnvelopeCodec codec;
    private final boolean earlyAck;
    private final GatewayMetrics metrics;
    private final Counter deliveredCounter, failedCounter;

    public DeliveryTopicConsumer(MessageRouter messageRouter, SubscriptionRegistry subscriptionRegistry,
                                 ChannelRouteRegistry routeRegistry, ChannelAffinityExecutor deliveryAffinityExecutor,
                                 WSEnvelopeCodec codec, boolean earlyAck, MeterRegistry meterRegistry, GatewayMetrics metrics) {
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

    public BatchConsumerAwareMessageListener<String, String> asWatermarkBatchListener(WatermarkCommitCoordinator coordinator) {
        return coordinator.bindBatchListener(this::dispatchRecord);
    }

    private void dispatchRecord(ConsumerRecord<String, String> record, Consumer<Boolean> onComplete) {
        long startNanos = System.nanoTime();
        if (record.timestamp() > 0L) metrics.recordHop2ConsumeWaitMillis(System.currentTimeMillis() - record.timestamp());
        WSEnvelope envelope;
        try {
            envelope = codec.decode(record.value());
        } catch (Exception e) {
            failedCounter.increment();
            log.error("hop2 decode failed (poison frame acked) topic={} offset={}", record.topic(), record.offset(), e);
            onComplete.accept(Boolean.TRUE);
            return;
        }
        Consumer<Boolean> downstream = earlyAck ? ignored -> {} : onComplete;
        if (earlyAck) onComplete.accept(Boolean.TRUE);
        String key = envelope.getChannel() != null ? envelope.getChannel() : String.valueOf(record.partition());
        try {
            deliveryAffinityExecutor.execute(key, () -> {
                metrics.recordHop2QueueWaitNanos(System.nanoTime() - startNanos);
                deliver(envelope, downstream, startNanos);
            });
        } catch (RuntimeException rejected) {
            failedCounter.increment();
            log.error("hop2 affinity dispatch rejected (offset NOT committed) topic={} offset={} channel={}",
                    record.topic(), record.offset(), envelope.getChannel(), rejected);
            downstream.accept(Boolean.FALSE);
        }
    }

    void deliver(WSEnvelope envelope, Acknowledgment ack) {
        deliver(envelope, ok -> { if (Boolean.TRUE.equals(ok) && ack != null) ack.acknowledge(); }, System.nanoTime());
    }

    void deliver(WSEnvelope envelope, Consumer<Boolean> onComplete, long startNanos) {
        try {
            messageRouter.route(envelope);
            deliveredCounter.increment();
            metrics.recordHop2LatencyNanos(System.nanoTime() - startNanos);
            pruneIfOrphanedRoute(envelope.getChannel());
            if (!earlyAck) onComplete.accept(Boolean.TRUE);
        } catch (GatewayTransportException nonRetryable) {
            failedCounter.increment();
            log.warn("hop2 non-retryable frame error (acked) channel={} id={} code={}",
                    envelope.getChannel(), envelope.getId(), nonRetryable.errorCode());
            if (!earlyAck) onComplete.accept(Boolean.TRUE);
        } catch (Exception e) {
            failedCounter.increment();
            log.error("hop2 route failed (offset NOT committed) channel={} id={}", envelope.getChannel(), envelope.getId(), e);
            if (!earlyAck) onComplete.accept(Boolean.FALSE);
        }
    }

    private void pruneIfOrphanedRoute(String rawChannel) {
        if (rawChannel == null || !routeRegistry.routingEnabled()) return;
        if (subscriptionRegistry.findSubscribers(rawChannel).isEmpty()) {
            try { routeRegistry.pruneStaleMembers(ChannelName.parse(rawChannel)); }
            catch (Exception e) { log.debug("lazy stale route prune skipped channel={}", rawChannel, e); }
        }
    }
}
