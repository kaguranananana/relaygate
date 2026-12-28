package io.relaygate.gateway.kafka;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.relaygate.gateway.buffer.InMemoryRingBufferService;
import io.relaygate.gateway.buffer.RingBufferRecord;
import io.relaygate.gateway.buffer.RingBufferService;
import io.relaygate.gateway.config.KafkaRoutingProperties;
import io.relaygate.gateway.core.AckTracker;
import io.relaygate.gateway.core.ChannelAffinityExecutor;
import io.relaygate.gateway.core.MessageDeduplicator;
import io.relaygate.gateway.core.MessageRouter;
import io.relaygate.gateway.core.PerChannelSeqGenerator;
import io.relaygate.gateway.core.SubscriptionRegistry;
import io.relaygate.gateway.metrics.GatewayMetrics;
import io.relaygate.gateway.routing.ChannelInstanceRoutingService;
import io.relaygate.gateway.routing.ChannelRouteRegistry;
import io.relaygate.gateway.routing.InMemoryRoutingRedisStore;
import io.relaygate.gateway.routing.TopicSlotClaimer;
import io.relaygate.protocol.ChannelName;
import io.relaygate.protocol.WSEnvelope;
import io.relaygate.protocol.WSEnvelopeCodec;
import io.relaygate.protocol.WSFrameType;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.Acknowledgment;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies two-hop routing invariants including manual offset commit safety:
 * 1) Hop 1 routes to subscribed instance topics and commits offset only after send future completes.
 * 2) Empty route table OR Redis exception falls back to self-topic for persist=true.
 * 3) Transient Hop-1 send failure or Hop-2 RingBuffer failure does NOT acknowledge Kafka offset.
 */
class TwoHopRoutingPipelineTest {

    private final WSEnvelopeCodec codec = new WSEnvelopeCodec();

    @Test
    void hop1RoutesPreciselyAndFallsBackToSelfForPersistOnEmptyOrRedisError() {
        InMemoryRoutingRedisStore store = new InMemoryRoutingRedisStore();
        KafkaRoutingProperties config = new KafkaRoutingProperties();
        config.setInstanceTopicPool(List.of("rg.inst.0", "rg.inst.1"));

        try (TopicSlotClaimer node0 = new TopicSlotClaimer(store, config, "gw-0", true);
             TopicSlotClaimer node1 = new TopicSlotClaimer(store, config, "gw-1", true);
             ChannelAffinityExecutor routeExec = new ChannelAffinityExecutor("test-route", 2, 64);
             ChannelAffinityExecutor deliveryExec = new ChannelAffinityExecutor("test-delivery", 2, 64)) {

            node0.claim();
            node1.claim();
            ChannelInstanceRoutingService routing0 = new ChannelInstanceRoutingService(store, node0, "rg:route:");
            ChannelInstanceRoutingService routing1 = new ChannelInstanceRoutingService(store, node1, "rg:route:");

            ChannelName sessionCh = ChannelName.parse("session:s-1");
            routing1.register("conn-mobile-1", sessionCh);

            SimpleMeterRegistry meters = new SimpleMeterRegistry();
            GatewayMetrics metrics = new GatewayMetrics(meters);
            List<String> forwardedTopics = new CopyOnWriteArrayList<>();
            List<WSEnvelope> hop2Inbound = new CopyOnWriteArrayList<>();

            InMemoryRingBufferService sharedRingBuffer = new InMemoryRingBufferService(100);
            SubscriptionRegistry localSubsNode0 = new SubscriptionRegistry();
            List<String> deliveredTo = new ArrayList<>();
            MessageRouter node0Router = new MessageRouter(
                    sharedRingBuffer, localSubsNode0,
                    (env, targets) -> {
                        deliveredTo.addAll(targets);
                        return targets.size();
                    },
                    new MessageDeduplicator(), new PerChannelSeqGenerator(),
                    new AckTracker(Duration.ofSeconds(30), 3), meters, metrics);

            DeliveryTopicConsumer hop2OnNode0 = new DeliveryTopicConsumer(
                    node0Router, localSubsNode0, routing0, deliveryExec, codec, false, meters, metrics);

            InstanceTopicPublisher publisher = (topic, env) -> {
                forwardedTopics.add(topic);
                hop2Inbound.add(env);
                if (topic.equals(node0.claimedTopic())) {
                    hop2OnNode0.deliver(env, null);
                }
                return CompletableFuture.completedFuture(null);
            };

            BusRouterConsumer hop1OnNode0 = new BusRouterConsumer(
                    routing0, node0, publisher, new PerChannelSeqGenerator(), routeExec, codec, false, meters, metrics);

            AtomicInteger ackCount = new AtomicInteger();
            Acknowledgment countingAck = ackCount::incrementAndGet;

            // 1) Subscribed on node1 -> forwarded ONLY to rg.inst.1 and acked
            WSEnvelope liveMsg = WSEnvelope.builder(WSFrameType.DATA)
                    .id("m-1").channel(sessionCh).payload(Map.of("delta", "hello")).build();
            hop1OnNode0.processEnvelope(liveMsg, countingAck);
            assertThat(forwardedTopics).containsExactly("rg.inst.1");
            assertThat(hop2Inbound.get(0).getSeq()).isNotNull().isPositive();
            assertThat(ackCount.get()).isEqualTo(1);

            // 2) Unsubscribed persist=true channel -> self-fallback to node0 -> appended to RingBuffer
            ChannelName offlineCh = ChannelName.parse("session:offline-1");
            WSEnvelope offlineMsg = WSEnvelope.builder(WSFrameType.DATA)
                    .id("m-offline").channel(offlineCh).payload(Map.of("delta", "saved")).build();
            hop1OnNode0.processEnvelope(offlineMsg, countingAck);
            assertThat(forwardedTopics).containsExactly("rg.inst.1", "rg.inst.0");
            assertThat(sharedRingBuffer.replay(offlineCh, 0L))
                    .extracting(RingBufferRecord::messageId)
                    .containsExactly("m-offline");
            assertThat(deliveredTo).isEmpty();
            assertThat(ackCount.get()).isEqualTo(2);

            // 3) Unsubscribed ephemeral persist=false frame -> dropped without self-fallback
            WSEnvelope ephemeral = WSEnvelope.builder(WSFrameType.DATA)
                    .id("m-ephemeral").channel(offlineCh).persist(false).payload(Map.of("ping", 1)).build();
            hop1OnNode0.processEnvelope(ephemeral, countingAck);
            assertThat(forwardedTopics).hasSize(2);
            assertThat(ackCount.get()).isEqualTo(3);

            // 4) Redis lookup throws -> persist=true STILL self-routes to node0 and lands in RingBuffer
            ChannelRouteRegistry brokenRegistry = new ChannelRouteRegistry() {
                @Override
                public boolean routingEnabled() {
                    return true;
                }

                @Override
                public void register(String connectorId, ChannelName channel) {
                }

                @Override
                public void deregister(String connectorId, ChannelName channel) {
                }

                @Override
                public void deregisterConnector(String connectorId, Set<String> subscribedChannels) {
                }

                @Override
                public Set<String> resolveTopics(ChannelName channel) {
                    throw new RuntimeException("redis timeout");
                }
            };
            BusRouterConsumer hop1BrokenRedis = new BusRouterConsumer(
                    brokenRegistry, node0, publisher, new PerChannelSeqGenerator(), routeExec, codec, false, meters, metrics);
            WSEnvelope redisErrMsg = WSEnvelope.builder(WSFrameType.DATA)
                    .id("m-redis-err").channel(offlineCh).payload(Map.of("delta", "recovered")).build();
            hop1BrokenRedis.processEnvelope(redisErrMsg, countingAck);

            assertThat(sharedRingBuffer.replay(offlineCh, 0L))
                    .extracting(RingBufferRecord::messageId)
                    .containsExactly("m-offline", "m-redis-err");
            assertThat(meters.counter("relaygate.kafka.hop1.route_lookup_failed").count()).isEqualTo(1.0);
        }
    }

    @Test
    void failedHop1SendOrHop2TransientErrorDoesNotCommitOffset() {
        InMemoryRoutingRedisStore store = new InMemoryRoutingRedisStore();
        KafkaRoutingProperties config = new KafkaRoutingProperties();
        config.setInstanceTopicPool(List.of("rg.inst.0"));

        try (TopicSlotClaimer node0 = new TopicSlotClaimer(store, config, "gw-0", true);
             ChannelAffinityExecutor routeExec = new ChannelAffinityExecutor("test-route-err", 1, 16);
             ChannelAffinityExecutor deliveryExec = new ChannelAffinityExecutor("test-del-err", 1, 16)) {

            node0.claim();
            ChannelInstanceRoutingService routing0 = new ChannelInstanceRoutingService(store, node0, "rg:route:");
            ChannelName ch = ChannelName.parse("session:err-ack");
            routing0.register("c-1", ch);

            SimpleMeterRegistry meters = new SimpleMeterRegistry();
            GatewayMetrics metrics = new GatewayMetrics(meters);
            InstanceTopicPublisher failingPublisher = (topic, env) ->
                    CompletableFuture.failedFuture(new RuntimeException("kafka broker down"));
            BusRouterConsumer hop1 = new BusRouterConsumer(
                    routing0, node0, failingPublisher, new PerChannelSeqGenerator(), routeExec, codec, false, meters, metrics);

            AtomicInteger hop1Acks = new AtomicInteger();
            hop1.processEnvelope(WSEnvelope.builder(WSFrameType.DATA).id("f-1").channel(ch).build(),
                    hop1Acks::incrementAndGet);
            assertThat(hop1Acks.get()).isZero();

            RingBufferService failingRingBuffer = new RingBufferService() {
                @Override
                public long append(ChannelName channel, RingBufferRecord record) {
                    throw new RuntimeException("redis write timeout");
                }

                @Override
                public List<RingBufferRecord> replay(ChannelName channel, long lastSeq) {
                    return List.of();
                }

                @Override
                public long latestSeq(ChannelName channel) {
                    return 0;
                }

                @Override
                public String storageType() {
                    return "failing";
                }
            };
            SubscriptionRegistry subs = new SubscriptionRegistry();
            MessageRouter failingRouter = new MessageRouter(
                    failingRingBuffer, subs, (e, t) -> 0,
                    new MessageDeduplicator(), new PerChannelSeqGenerator(),
                    new AckTracker(Duration.ofSeconds(30), 3), meters, metrics);
            DeliveryTopicConsumer hop2 = new DeliveryTopicConsumer(
                    failingRouter, subs, routing0, deliveryExec, codec, false, meters, metrics);

            AtomicInteger hop2Acks = new AtomicInteger();
            hop2.deliver(WSEnvelope.builder(WSFrameType.DATA).id("f-2").channel(ch).build(),
                    hop2Acks::incrementAndGet);
            assertThat(hop2Acks.get()).isZero();
        }
    }
}
