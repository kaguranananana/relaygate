package io.relaygate.gateway.kafka;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.relaygate.gateway.core.ChannelAffinityExecutor;
import io.relaygate.gateway.core.MessageRouter;
import io.relaygate.protocol.GatewayTransportException;
import io.relaygate.protocol.WSEnvelope;
import io.relaygate.protocol.WSEnvelopeCodec;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.listener.AcknowledgingMessageListener;
import org.springframework.kafka.support.Acknowledgment;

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
    private final Counter consumedCounter;

    public BroadcastBusConsumer(MessageRouter messageRouter,
                                ChannelAffinityExecutor deliveryAffinityExecutor,
                                WSEnvelopeCodec codec,
                                boolean earlyAck,
                                MeterRegistry meterRegistry) {
        this.messageRouter = messageRouter;
        this.deliveryAffinityExecutor = deliveryAffinityExecutor;
        this.codec = codec;
        this.earlyAck = earlyAck;
        this.consumedCounter = meterRegistry.counter("relaygate.kafka.broadcast.consumed");
    }

    @Override
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment ack) {
        WSEnvelope envelope;
        try {
            envelope = codec.decode(record.value());
        } catch (Exception e) {
            log.error("broadcast decode failed (poison frame acked) topic={} offset={}", record.topic(), record.offset(), e);
            ackSafely(ack);
            return;
        }
        if (earlyAck) {
            ackSafely(ack);
        }
        String affinityKey = envelope.getChannel() != null ? envelope.getChannel() : String.valueOf(record.partition());
        deliveryAffinityExecutor.execute(affinityKey, () -> {
            try {
                messageRouter.route(envelope);
                consumedCounter.increment();
                if (!earlyAck) {
                    ackSafely(ack);
                }
            } catch (GatewayTransportException nonRetryable) {
                log.warn("broadcast non-retryable frame error (acked) channel={} id={}",
                        envelope.getChannel(), envelope.getId());
                if (!earlyAck) {
                    ackSafely(ack);
                }
            } catch (Exception e) {
                log.error("broadcast route failed (offset NOT committed) channel={} id={}",
                        envelope.getChannel(), envelope.getId(), e);
            }
        });
    }

    private void ackSafely(Acknowledgment ack) {
        if (ack != null) {
            ack.acknowledge();
        }
    }
}
