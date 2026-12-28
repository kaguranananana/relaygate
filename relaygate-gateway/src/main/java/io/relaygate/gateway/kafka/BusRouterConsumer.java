package io.relaygate.gateway.kafka;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.relaygate.gateway.core.ChannelAffinityExecutor;
import io.relaygate.gateway.core.PerChannelSeqGenerator;
import io.relaygate.gateway.routing.ChannelRouteRegistry;
import io.relaygate.gateway.routing.TopicSlotClaimer;
import io.relaygate.protocol.ChannelName;
import io.relaygate.protocol.GatewayTransportException;
import io.relaygate.protocol.WSEnvelope;
import io.relaygate.protocol.WSEnvelopeCodec;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.listener.AcknowledgingMessageListener;
import org.springframework.kafka.support.Acknowledgment;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * First-hop Kafka router ({@code rg.bus}, shared consumer group across all gateway nodes).
 *
 * <p>Relies on Spring Kafka {@code asyncAcks=true} so off-thread acknowledgments advance
 * partition offsets strictly in order. Never commits offset when Hop-2 forwarding fails.</p>
 */
public class BusRouterConsumer implements AcknowledgingMessageListener<String, String> {

    private static final Logger log = LoggerFactory.getLogger(BusRouterConsumer.class);
    private static final long SEND_TIMEOUT_SECONDS = 5L;

    private final ChannelRouteRegistry routeRegistry;
    private final TopicSlotClaimer slotClaimer;
    private final InstanceTopicPublisher instanceTopicPublisher;
    private final PerChannelSeqGenerator seqGenerator;
    private final ChannelAffinityExecutor routeAffinityExecutor;
    private final WSEnvelopeCodec codec;
    private final boolean earlyAck;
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
                             MeterRegistry meterRegistry) {
        this.routeRegistry = routeRegistry;
        this.slotClaimer = slotClaimer;
        this.instanceTopicPublisher = instanceTopicPublisher;
        this.seqGenerator = seqGenerator;
        this.routeAffinityExecutor = routeAffinityExecutor;
        this.codec = codec;
        this.earlyAck = earlyAck;
        this.forwardedCounter = meterRegistry.counter("relaygate.kafka.hop1.forwarded");
        this.selfFallbackCounter = meterRegistry.counter("relaygate.kafka.hop1.self_fallback");
        this.lookupFailedCounter = meterRegistry.counter("relaygate.kafka.hop1.route_lookup_failed");
    }

    @Override
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment ack) {
        WSEnvelope envelope;
        try {
            envelope = codec.decode(record.value());
        } catch (Exception e) {
            log.error("hop1 decode failed (poison frame acked) topic={} offset={}", record.topic(), record.offset(), e);
            ackSafely(ack);
            return;
        }
        if (earlyAck) {
            ackSafely(ack);
        }
        String affinityKey = envelope.getChannel() != null ? envelope.getChannel() : String.valueOf(record.partition());
        routeAffinityExecutor.execute(affinityKey, () -> processEnvelope(envelope, ack));
    }

    void processEnvelope(WSEnvelope envelope, Acknowledgment ack) {
        ChannelName channel;
        try {
            channel = ChannelName.parse(envelope.getChannel());
        } catch (GatewayTransportException invalidChannel) {
            log.warn("hop1 invalid channel (dropped & acked) channel={} id={}", envelope.getChannel(), envelope.getId());
            if (!earlyAck) {
                ackSafely(ack);
            }
            return;
        }

        try {
            if (envelope.getSeq() == null) {
                envelope.setSeq(seqGenerator.next(channel.value()));
            }
            if (envelope.getServerTimestamp() == null) {
                envelope.setServerTimestamp(System.currentTimeMillis());
            }

            Set<String> targetTopics = resolveTopicsSafely(channel, envelope.getId());
            List<CompletableFuture<Void>> pendingSends = new ArrayList<>();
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

            if (!pendingSends.isEmpty()) {
                CompletableFuture.allOf(pendingSends.toArray(new CompletableFuture[0]))
                        .get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            }
            if (!earlyAck) {
                ackSafely(ack);
            }
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            // Do NOT ack on transient forwarding failure so offset never advances past lost frames.
            log.error("hop1 routing failed (offset NOT committed) channel={} id={}",
                    envelope.getChannel(), envelope.getId(), e);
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
