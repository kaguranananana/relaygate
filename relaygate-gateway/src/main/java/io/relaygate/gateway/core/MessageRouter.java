package io.relaygate.gateway.core;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.relaygate.gateway.buffer.RingBufferRecord;
import io.relaygate.gateway.buffer.RingBufferService;
import io.relaygate.gateway.metrics.GatewayMetrics;
import io.relaygate.protocol.ChannelName;
import io.relaygate.protocol.GatewayTransportException;
import io.relaygate.protocol.WSEnvelope;
import io.relaygate.protocol.WSFrameType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Set;

/**
 * Single source of truth for DATA frame routing:
 * deduplication -> per-channel seq -> Ring Buffer append -> subscriber fan-out -> ACK tracking.
 */
public class MessageRouter {

    private static final Logger log = LoggerFactory.getLogger(MessageRouter.class);

    private final RingBufferService ringBufferService;
    private final SubscriptionRegistry subscriptionRegistry;
    private final MessageDeliveryService deliveryService;
    private final MessageDeduplicator deduplicator;
    private final PerChannelSeqGenerator seqGenerator;
    private final AckTracker ackTracker;
    private final GatewayMetrics metrics;
    private final Counter routedCounter;
    private final Counter duplicateCounter;

    public MessageRouter(RingBufferService ringBufferService,
                         SubscriptionRegistry subscriptionRegistry,
                         MessageDeliveryService deliveryService,
                         MessageDeduplicator deduplicator,
                         PerChannelSeqGenerator seqGenerator,
                         AckTracker ackTracker,
                         MeterRegistry meterRegistry,
                         GatewayMetrics metrics) {
        this.ringBufferService = ringBufferService;
        this.subscriptionRegistry = subscriptionRegistry;
        this.deliveryService = deliveryService;
        this.deduplicator = deduplicator;
        this.seqGenerator = seqGenerator;
        this.ackTracker = ackTracker;
        this.metrics = metrics;
        this.routedCounter = meterRegistry.counter("relaygate.route.total");
        this.duplicateCounter = meterRegistry.counter("relaygate.route.duplicate");
    }

    public void route(WSEnvelope envelope) {
        validate(envelope);
        ChannelName channel = ChannelName.parse(envelope.getChannel());

        if (!deduplicator.tryClaim(channel.value(), envelope.getId())) {
            duplicateCounter.increment();
            log.debug("duplicate message ignored channel={} id={}", channel.value(), envelope.getId());
            return;
        }

        try {
            long seq = envelope.getSeq() != null ? envelope.getSeq() : seqGenerator.next(channel.value());
            long serverTs = envelope.getServerTimestamp() != null
                    ? envelope.getServerTimestamp()
                    : System.currentTimeMillis();
            envelope.setSeq(seq);
            envelope.setServerTimestamp(serverTs);

            boolean persist = envelope.resolvePersist(channel);
            if (persist) {
                long persistedSeq = ringBufferService.append(channel, new RingBufferRecord(
                        channel.value(), seq, envelope.getId(), envelope.getPayload(),
                        serverTs, envelope.isAckRequired(), envelope.getSenderId()));
                envelope.setSeq(persistedSeq);
            }

            Set<String> subscribers = subscriptionRegistry.findSubscribers(channel.value());
            List<String> targets = subscribers.isEmpty()
                    ? List.of()
                    : subscribers.stream().filter(id -> !id.equals(envelope.getSenderId())).toList();
            if (targets.isEmpty()) {
                metrics.incrementNoLocalSubscriber();
                routedCounter.increment();
                return;
            }

            int delivered = deliveryService.deliver(envelope, targets);
            if (delivered > 0) {
                metrics.incrementDeliveredFrames(delivered);
                metrics.recordDeliveryLatencyMillis(System.currentTimeMillis() - serverTs);
            }
            if (envelope.isAckRequired()) {
                for (String connectorId : targets) {
                    ackTracker.track(connectorId, envelope);
                }
            }
            routedCounter.increment();
        } catch (RuntimeException e) {
            deduplicator.release(channel.value(), envelope.getId());
            throw e;
        }
    }

    private void validate(WSEnvelope envelope) {
        if (envelope == null || envelope.getFrameType() != WSFrameType.DATA) {
            throw GatewayTransportException.invalidFrame("only DATA frames can be routed");
        }
        if (envelope.getId() == null || envelope.getId().isBlank()) {
            throw GatewayTransportException.invalidFrame("DATA frame requires non-blank id");
        }
        if (envelope.getChannel() == null || envelope.getChannel().isBlank()) {
            throw GatewayTransportException.invalidChannel("DATA frame requires channel");
        }
    }
}
