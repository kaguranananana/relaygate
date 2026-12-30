package io.relaygate.gateway.kafka;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.relaygate.gateway.config.GatewayProperties;
import io.relaygate.gateway.config.KafkaRoutingProperties;
import io.relaygate.gateway.core.*;
import io.relaygate.gateway.metrics.GatewayMetrics;
import io.relaygate.gateway.routing.*;
import io.relaygate.protocol.WSEnvelopeCodec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.*;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.*;
import java.util.function.Function;

/** Wires Kafka two-hop producer/consumers, watermark commit strategy, Redis TTL slot claimer, and dual-key Lua route registry. */
@Configuration
@ConditionalOnProperty(prefix = "relaygate", name = "bus-mode", havingValue = "kafka")
public class KafkaGatewayConfig {

    @Bean
    public WatermarkIdleEventDispatcher watermarkIdleEventDispatcher() {
        return new WatermarkIdleEventDispatcher();
    }

    @Bean
    public KafkaTemplate<String, String> relayGateKafkaTemplate(GatewayProperties properties) {
        KafkaRoutingProperties k = properties.getKafka();
        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, k.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.ACKS_CONFIG, "all",
                ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true,
                ProducerConfig.LINGER_MS_CONFIG, k.getProducerLingerMs(),
                ProducerConfig.MAX_BLOCK_MS_CONFIG, k.getProducerMaxBlockMs(),
                ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, k.getProducerRequestTimeoutMs(),
                ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, Math.max(k.getProducerDeliveryTimeoutMs(), k.getProducerRequestTimeoutMs() + k.getProducerLingerMs()))));
    }

    @Bean(destroyMethod = "close")
    public ChannelAffinityExecutor publishAffinityExecutor(GatewayProperties p, MeterRegistry r) {
        return affinityExecutor("rg-publish", p.getExecutor().getPublishStripes(), p.getExecutor().getStripeQueueCapacity(), "relaygate.executor.publish.queued", r);
    }

    @Bean(destroyMethod = "close")
    public ChannelAffinityExecutor routeAffinityExecutor(GatewayProperties p, MeterRegistry r) {
        return affinityExecutor("rg-route", p.getExecutor().getRouteStripes(), p.getExecutor().getStripeQueueCapacity(), "relaygate.executor.route.queued", r);
    }

    private static ChannelAffinityExecutor affinityExecutor(String name, int stripes, int cap, String metric, MeterRegistry r) {
        ChannelAffinityExecutor ex = new ChannelAffinityExecutor(name, stripes, cap);
        Gauge.builder(metric, ex, ChannelAffinityExecutor::totalQueuedTasks).register(r);
        return ex;
    }

    @Bean
    public KafkaMessageBus kafkaMessageBus(KafkaTemplate<String, String> kafkaTemplate, WSEnvelopeCodec codec,
                                           GatewayProperties p, @Qualifier("publishAffinityExecutor") ChannelAffinityExecutor ex,
                                           MeterRegistry r) {
        return new KafkaMessageBus(kafkaTemplate, codec, p.getKafka().getBusTopic(), ex, r);
    }

    @Bean
    public RoutingRedisStore routingRedisStore(StringRedisTemplate redisTemplate) {
        return new SpringRedisRoutingStore(redisTemplate);
    }

    @Bean(destroyMethod = "close")
    public TopicSlotClaimer topicSlotClaimer(RoutingRedisStore redisStore, GatewayProperties p, MeterRegistry r) {
        TopicSlotClaimer claimer = new TopicSlotClaimer(redisStore, p.getKafka(), p.getInstanceId(), true);
        claimer.claim();
        Gauge.builder("relaygate.slot.lease.healthy", claimer, c -> c.isLeaseHealthy() ? 1.0 : 0.0).register(r);
        return claimer;
    }

    @Bean
    @ConditionalOnMissingBean(ChannelRouteRegistry.class)
    public ChannelRouteRegistry channelRouteRegistry(RoutingRedisStore store, TopicSlotClaimer claimer, GatewayProperties p) {
        ChannelInstanceRoutingService routing = new ChannelInstanceRoutingService(store, claimer, p.getKafka().getRouteKeyPrefix());
        routing.sweepStaleRoutesForClaimedTopic();
        return routing;
    }

    @Bean(destroyMethod = "close")
    public AutoCloseable staleRoutePoolSweeper(ChannelRouteRegistry routeRegistry, GatewayProperties p) {
        long intervalMs = p.getKafka().getStaleRouteSweepIntervalMillis();
        if (intervalMs <= 0L) return () -> {};
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "relaygate-stale-route-sweeper");
            t.setDaemon(true);
            return t;
        });
        scheduler.scheduleWithFixedDelay(() -> {
            try { routeRegistry.sweepStaleRoutesAcrossPool(); } catch (Exception ignored) {}
        }, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
        return scheduler::shutdownNow;
    }

    @Bean
    public ConcurrentMessageListenerContainer<String, String> hop1RouterContainer(
            GatewayProperties p, ChannelRouteRegistry routeRegistry, TopicSlotClaimer slotClaimer,
            KafkaMessageBus publisher, PerChannelSeqGenerator seqGen,
            @Qualifier("routeAffinityExecutor") ChannelAffinityExecutor exec, WSEnvelopeCodec codec,
            MeterRegistry r, GatewayMetrics metrics, WatermarkIdleEventDispatcher dispatcher) {
        KafkaRoutingProperties k = p.getKafka();
        BusRouterConsumer listener = new BusRouterConsumer(routeRegistry, slotClaimer, publisher, seqGen, exec, codec, k.isEarlyAck(), r, metrics);
        ConcurrentMessageListenerContainer<String, String> c = createWatermarkContainer(
                "hop1-router", k, k.getBusTopic(), k.getBusRouterGroup(), listener::asWatermarkBatchListener, r, metrics, dispatcher);
        slotClaimer.addLeaseLostListener(c::stop);
        return c;
    }

    @Bean
    public ConcurrentMessageListenerContainer<String, String> hop2DeliveryContainer(
            GatewayProperties p, TopicSlotClaimer slotClaimer, MessageRouter router,
            SubscriptionRegistry subs, ChannelRouteRegistry routeRegistry,
            @Qualifier("deliveryAffinityExecutor") ChannelAffinityExecutor exec, WSEnvelopeCodec codec,
            MeterRegistry r, GatewayMetrics metrics, WatermarkIdleEventDispatcher dispatcher) {
        KafkaRoutingProperties k = p.getKafka();
        String topic = slotClaimer.claimedTopic();
        String groupId = k.getDeliveryGroupPrefix() + topic + "-replica-" + slotClaimer.claimedReplicaIndex();
        DeliveryTopicConsumer listener = new DeliveryTopicConsumer(router, subs, routeRegistry, exec, codec, k.isEarlyAck(), r, metrics);
        ConcurrentMessageListenerContainer<String, String> c = createWatermarkContainer(
                "hop2-delivery", k, topic, groupId, listener::asWatermarkBatchListener, r, metrics, dispatcher);
        slotClaimer.addLeaseLostListener(c::stop);
        return c;
    }

    private ConcurrentMessageListenerContainer<String, String> createWatermarkContainer(
            String role, KafkaRoutingProperties k, String topic, String groupId,
            Function<WatermarkCommitCoordinator, BatchConsumerAwareMessageListener<String, String>> listenerFactory,
            MeterRegistry r, GatewayMetrics metrics, WatermarkIdleEventDispatcher dispatcher) {
        PartitionOffsetWatermarkTracker tracker = new PartitionOffsetWatermarkTracker(
                k.getWatermarkCommitIntervalMillis(), k.getWatermarkCommitBatchSize(),
                k.getWatermarkMaxInFlightPerPartition(), k.getWatermarkResumeInFlightPerPartition());
        metrics.registerWatermarkTracker(tracker);
        WatermarkCommitCoordinator coordinator = new WatermarkCommitCoordinator(role, tracker, k.getWatermarkRevokeDrainMillis(), metrics);
        ConcurrentMessageListenerContainer<String, String> container = buildWatermarkContainer(
                k, topic, groupId, listenerFactory.apply(coordinator), coordinator, r);
        dispatcher.register(container, coordinator);
        return container;
    }

    static ConcurrentMessageListenerContainer<String, String> buildWatermarkContainer(
            KafkaRoutingProperties k, String topic, String groupId,
            BatchConsumerAwareMessageListener<String, String> listener,
            WatermarkCommitCoordinator coordinator, MeterRegistry r) {
        Map<String, Object> props = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, k.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, groupId,
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.MAX_POLL_RECORDS_CONFIG, k.getConsumerMaxPollRecords(),
                ConsumerConfig.FETCH_MIN_BYTES_CONFIG, k.getConsumerFetchMinBytes(),
                ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, k.getConsumerFetchMaxWaitMs());
        ContainerProperties cp = new ContainerProperties(topic);
        cp.setAckMode(ContainerProperties.AckMode.MANUAL);
        cp.setAsyncAcks(false);
        cp.setSyncCommits(true);
        cp.setPollTimeout(Math.min(k.getPollTimeoutMillis(), Math.max(10L, k.getWatermarkCommitIntervalMillis() / 2L)));
        cp.setPollTimeoutWhilePaused(Duration.ofMillis(k.getPollTimeoutWhilePausedMillis()));
        cp.setIdleEventInterval(Math.min(k.getWatermarkCommitIntervalMillis(), 50L));
        cp.setConsumerRebalanceListener(coordinator);
        cp.setMessageListener(listener);
        DefaultKafkaConsumerFactory<String, String> factory = new DefaultKafkaConsumerFactory<>(props);
        factory.addListener(new MicrometerConsumerListener<>(r));
        ConcurrentMessageListenerContainer<String, String> container = new ConcurrentMessageListenerContainer<>(factory, cp);
        container.setConcurrency(k.getConsumerConcurrency());
        container.setAutoStartup(true);
        return container;
    }
}
