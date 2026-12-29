package io.relaygate.gateway.kafka;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.relaygate.gateway.config.GatewayProperties;
import io.relaygate.gateway.config.KafkaRoutingProperties;
import io.relaygate.gateway.core.ChannelAffinityExecutor;
import io.relaygate.gateway.core.MessageRouter;
import io.relaygate.gateway.core.PerChannelSeqGenerator;
import io.relaygate.gateway.core.SubscriptionRegistry;
import io.relaygate.gateway.metrics.GatewayMetrics;
import io.relaygate.gateway.routing.ChannelInstanceRoutingService;
import io.relaygate.gateway.routing.ChannelRouteRegistry;
import io.relaygate.gateway.routing.NaiveChannelRoutingService;
import io.relaygate.gateway.routing.RoutingRedisStore;
import io.relaygate.gateway.routing.SpringRedisRoutingStore;
import io.relaygate.gateway.routing.TopicSlotClaimer;
import io.relaygate.protocol.WSEnvelopeCodec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.MicrometerConsumerListener;
import org.springframework.kafka.listener.AcknowledgingMessageListener;
import org.springframework.kafka.listener.BatchConsumerAwareMessageListener;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Wires Kafka producer/consumers, Redis TTL slot claimer with lease-loss consumer fencing,
 * and dual-key Lua route registry.
 *
 * <p>Supports {@code commitStrategy=watermark} (default batch listener with contiguous per-partition
 * sliding offset watermark commits and high/low-watermark pause/resume backpressure) and
 * {@code commitStrategy=spring-async} (legacy {@code AcknowledgingMessageListener} with
 * {@code asyncAcks=true} for zero-code-change rollback and benchmark baselines).</p>
 */
@Configuration
@ConditionalOnExpression("'${relaygate.bus-mode:local}'.toLowerCase().startsWith('kafka')")
public class KafkaGatewayConfig {

    @Bean
    public WatermarkIdleEventDispatcher watermarkIdleEventDispatcher() {
        return new WatermarkIdleEventDispatcher();
    }

    @Bean
    public KafkaTemplate<String, String> relayGateKafkaTemplate(GatewayProperties properties) {
        KafkaRoutingProperties kafka = properties.getKafka();
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.LINGER_MS_CONFIG, kafka.getProducerLingerMs());
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, kafka.getProducerMaxBlockMs());
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, kafka.getProducerRequestTimeoutMs());
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG,
                Math.max(kafka.getProducerDeliveryTimeoutMs(), kafka.getProducerRequestTimeoutMs() + kafka.getProducerLingerMs()));
        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(config));
    }

    @Bean(destroyMethod = "close")
    public ChannelAffinityExecutor publishAffinityExecutor(GatewayProperties properties, MeterRegistry meterRegistry) {
        ChannelAffinityExecutor executor = new ChannelAffinityExecutor(
                "rg-publish",
                properties.getExecutor().getPublishStripes(),
                properties.getExecutor().getStripeQueueCapacity());
        Gauge.builder("relaygate.executor.publish.queued", executor, ChannelAffinityExecutor::totalQueuedTasks)
                .register(meterRegistry);
        return executor;
    }

    @Bean
    public KafkaMessageBus kafkaMessageBus(KafkaTemplate<String, String> kafkaTemplate,
                                           WSEnvelopeCodec codec,
                                           GatewayProperties properties,
                                           @Qualifier("publishAffinityExecutor") ChannelAffinityExecutor publishAffinityExecutor,
                                           MeterRegistry meterRegistry) {
        return new KafkaMessageBus(
                kafkaTemplate, codec, properties.getKafka().getBusTopic(), publishAffinityExecutor, meterRegistry);
    }

    @Bean(destroyMethod = "close")
    @ConditionalOnProperty(prefix = "relaygate", name = "bus-mode", havingValue = "kafka")
    public ChannelAffinityExecutor routeAffinityExecutor(GatewayProperties properties, MeterRegistry meterRegistry) {
        ChannelAffinityExecutor executor = new ChannelAffinityExecutor(
                "rg-route",
                properties.getExecutor().getRouteStripes(),
                properties.getExecutor().getStripeQueueCapacity());
        Gauge.builder("relaygate.executor.route.queued", executor, ChannelAffinityExecutor::totalQueuedTasks)
                .register(meterRegistry);
        return executor;
    }

    @Bean
    @ConditionalOnProperty(prefix = "relaygate", name = "bus-mode", havingValue = "kafka")
    public RoutingRedisStore routingRedisStore(StringRedisTemplate redisTemplate) {
        return new SpringRedisRoutingStore(redisTemplate);
    }

    @Bean(destroyMethod = "close")
    @ConditionalOnProperty(prefix = "relaygate", name = "bus-mode", havingValue = "kafka")
    public TopicSlotClaimer topicSlotClaimer(RoutingRedisStore redisStore,
                                             GatewayProperties properties,
                                             MeterRegistry meterRegistry) {
        TopicSlotClaimer claimer = new TopicSlotClaimer(
                redisStore, properties.getKafka(), properties.getInstanceId(), true);
        claimer.claim();
        Gauge.builder("relaygate.slot.lease.healthy", claimer, c -> c.isLeaseHealthy() ? 1.0 : 0.0)
                .register(meterRegistry);
        return claimer;
    }

    @Bean
    @Profile("bench-naive-routing")
    @ConditionalOnExpression("'${relaygate.bus-mode:local}'.equalsIgnoreCase('kafka') && '${relaygate.bench.allow-naive-routing:false}'.equalsIgnoreCase('true')")
    public ChannelRouteRegistry naiveBenchmarkRouteRegistry(RoutingRedisStore redisStore,
                                                            TopicSlotClaimer slotClaimer,
                                                            SubscriptionRegistry subscriptionRegistry,
                                                            GatewayProperties properties) {
        return new NaiveChannelRoutingService(
                redisStore, slotClaimer, subscriptionRegistry, properties.getKafka().getRouteKeyPrefix());
    }

    @Bean
    @ConditionalOnMissingBean(ChannelRouteRegistry.class)
    @ConditionalOnProperty(prefix = "relaygate", name = "bus-mode", havingValue = "kafka")
    public ChannelRouteRegistry channelRouteRegistry(RoutingRedisStore redisStore,
                                                     TopicSlotClaimer slotClaimer,
                                                     GatewayProperties properties) {
        ChannelInstanceRoutingService routing = new ChannelInstanceRoutingService(
                redisStore, slotClaimer, properties.getKafka().getRouteKeyPrefix());
        // Sweep stale route members left behind by any crashed predecessor on the newly claimed topic.
        routing.sweepStaleRoutesForClaimedTopic();
        return routing;
    }

    @Bean(destroyMethod = "close")
    @ConditionalOnProperty(prefix = "relaygate", name = "bus-mode", havingValue = "kafka")
    public AutoCloseable staleRoutePoolSweeper(ChannelRouteRegistry routeRegistry, GatewayProperties properties) {
        long intervalMs = properties.getKafka().getStaleRouteSweepIntervalMillis();
        if (intervalMs <= 0L) {
            return () -> { };
        }
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "relaygate-stale-route-sweeper");
            t.setDaemon(true);
            return t;
        });
        scheduler.scheduleWithFixedDelay(() -> {
            try {
                routeRegistry.sweepStaleRoutesAcrossPool();
            } catch (Exception ignored) {
                // Best-effort background cleanup; individual channel errors are logged inside routing service.
            }
        }, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
        return scheduler::shutdownNow;
    }

    @Bean
    @ConditionalOnProperty(prefix = "relaygate", name = "bus-mode", havingValue = "kafka")
    public ConcurrentMessageListenerContainer<String, String> hop1RouterContainer(
            GatewayProperties properties,
            ChannelRouteRegistry routeRegistry,
            TopicSlotClaimer slotClaimer,
            KafkaMessageBus instanceTopicPublisher,
            PerChannelSeqGenerator seqGenerator,
            @Qualifier("routeAffinityExecutor") ChannelAffinityExecutor routeAffinityExecutor,
            WSEnvelopeCodec codec,
            MeterRegistry meterRegistry,
            GatewayMetrics metrics,
            WatermarkIdleEventDispatcher idleEventDispatcher) {
        KafkaRoutingProperties kafka = properties.getKafka();
        BusRouterConsumer listener = new BusRouterConsumer(
                routeRegistry, slotClaimer, instanceTopicPublisher, seqGenerator,
                routeAffinityExecutor, codec, kafka.isEarlyAck(), meterRegistry, metrics);
        ConcurrentMessageListenerContainer<String, String> container = createConsumerContainer(
                "hop1-router", kafka, kafka.getBusTopic(), kafka.getBusRouterGroup(),
                listener, listener::asWatermarkBatchListener, meterRegistry, metrics, idleEventDispatcher);
        slotClaimer.addLeaseLostListener(container::stop);
        return container;
    }

    @Bean
    @ConditionalOnProperty(prefix = "relaygate", name = "bus-mode", havingValue = "kafka")
    public ConcurrentMessageListenerContainer<String, String> hop2DeliveryContainer(
            GatewayProperties properties,
            TopicSlotClaimer slotClaimer,
            MessageRouter messageRouter,
            SubscriptionRegistry subscriptionRegistry,
            ChannelRouteRegistry routeRegistry,
            @Qualifier("deliveryAffinityExecutor") ChannelAffinityExecutor deliveryAffinityExecutor,
            WSEnvelopeCodec codec,
            MeterRegistry meterRegistry,
            GatewayMetrics metrics,
            WatermarkIdleEventDispatcher idleEventDispatcher) {
        KafkaRoutingProperties kafka = properties.getKafka();
        String topic = slotClaimer.claimedTopic();
        String groupId = kafka.getDeliveryGroupPrefix() + topic + "-replica-" + slotClaimer.claimedReplicaIndex();
        DeliveryTopicConsumer listener = new DeliveryTopicConsumer(
                messageRouter, subscriptionRegistry, routeRegistry,
                deliveryAffinityExecutor, codec, kafka.isEarlyAck(), meterRegistry, metrics);
        ConcurrentMessageListenerContainer<String, String> container = createConsumerContainer(
                "hop2-delivery", kafka, topic, groupId,
                listener, listener::asWatermarkBatchListener, meterRegistry, metrics, idleEventDispatcher);
        // Fence Hop-2 immediately upon permanent slot lease loss so replacement node owns all partitions.
        slotClaimer.addLeaseLostListener(container::stop);
        return container;
    }

    @Bean
    @ConditionalOnProperty(prefix = "relaygate", name = "bus-mode", havingValue = "kafka-broadcast")
    public ConcurrentMessageListenerContainer<String, String> broadcastBusContainer(
            GatewayProperties properties,
            MessageRouter messageRouter,
            @Qualifier("deliveryAffinityExecutor") ChannelAffinityExecutor deliveryAffinityExecutor,
            WSEnvelopeCodec codec,
            MeterRegistry meterRegistry,
            GatewayMetrics metrics,
            WatermarkIdleEventDispatcher idleEventDispatcher) {
        KafkaRoutingProperties kafka = properties.getKafka();
        String groupId = kafka.getBroadcastGroupPrefix() + properties.getInstanceId();
        BroadcastBusConsumer listener = new BroadcastBusConsumer(
                messageRouter, deliveryAffinityExecutor, codec, kafka.isEarlyAck(), meterRegistry, metrics);
        return createConsumerContainer(
                "broadcast-bus", kafka, kafka.getBusTopic(), groupId,
                listener, listener::asWatermarkBatchListener, meterRegistry, metrics, idleEventDispatcher);
    }

    private ConcurrentMessageListenerContainer<String, String> createConsumerContainer(
            String roleName,
            KafkaRoutingProperties kafka,
            String topic,
            String groupId,
            AcknowledgingMessageListener<String, String> springAsyncListener,
            java.util.function.Function<WatermarkCommitCoordinator, BatchConsumerAwareMessageListener<String, String>> watermarkFactory,
            MeterRegistry meterRegistry,
            GatewayMetrics metrics,
            WatermarkIdleEventDispatcher idleEventDispatcher) {
        KafkaCommitStrategy strategy = KafkaCommitStrategy.parse(kafka.getCommitStrategy());
        if (strategy.isWatermark()) {
            PartitionOffsetWatermarkTracker tracker = new PartitionOffsetWatermarkTracker(
                    kafka.getWatermarkCommitIntervalMillis(),
                    kafka.getWatermarkCommitBatchSize(),
                    kafka.getWatermarkMaxInFlightPerPartition(),
                    kafka.getWatermarkResumeInFlightPerPartition());
            metrics.registerWatermarkTracker(tracker);
            WatermarkCommitCoordinator coordinator = new WatermarkCommitCoordinator(
                    roleName, tracker, kafka.getWatermarkRevokeDrainMillis(), metrics);
            ConcurrentMessageListenerContainer<String, String> container = buildWatermarkContainer(
                    kafka, topic, groupId, watermarkFactory.apply(coordinator), coordinator, meterRegistry);
            idleEventDispatcher.register(container, coordinator);
            return container;
        }
        return buildSpringAsyncContainer(kafka, topic, groupId, springAsyncListener, meterRegistry);
    }

    static ConcurrentMessageListenerContainer<String, String> buildWatermarkContainer(
            KafkaRoutingProperties kafka,
            String topic,
            String groupId,
            BatchConsumerAwareMessageListener<String, String> listener,
            WatermarkCommitCoordinator coordinator,
            MeterRegistry meterRegistry) {
        Map<String, Object> props = baseConsumerProps(kafka, groupId);

        ContainerProperties containerProps = new ContainerProperties(topic);
        // AckMode.MANUAL with asyncAcks=false disables Spring's pausedForAsyncAcks sleep loop
        // and prevents Spring from issuing any automatic or per-record commitSync calls.
        containerProps.setAckMode(ContainerProperties.AckMode.MANUAL);
        containerProps.setAsyncAcks(false);
        containerProps.setSyncCommits(true);
        long pollTimeoutMs = Math.min(
                kafka.getPollTimeoutMillis(),
                Math.max(10L, kafka.getWatermarkCommitIntervalMillis() / 2L));
        long idleEventMs = Math.min(kafka.getWatermarkCommitIntervalMillis(), 50L);
        containerProps.setPollTimeout(pollTimeoutMs);
        containerProps.setPollTimeoutWhilePaused(Duration.ofMillis(kafka.getPollTimeoutWhilePausedMillis()));
        containerProps.setIdleEventInterval(idleEventMs);
        containerProps.setConsumerRebalanceListener(coordinator);
        containerProps.setMessageListener(listener);

        DefaultKafkaConsumerFactory<String, String> factory = new DefaultKafkaConsumerFactory<>(props);
        factory.addListener(new MicrometerConsumerListener<>(meterRegistry));
        ConcurrentMessageListenerContainer<String, String> container =
                new ConcurrentMessageListenerContainer<>(factory, containerProps);
        container.setConcurrency(kafka.getConsumerConcurrency());
        container.setAutoStartup(true);
        return container;
    }

    static ConcurrentMessageListenerContainer<String, String> buildSpringAsyncContainer(
            KafkaRoutingProperties kafka,
            String topic,
            String groupId,
            AcknowledgingMessageListener<String, String> listener,
            MeterRegistry meterRegistry) {
        Map<String, Object> props = baseConsumerProps(kafka, groupId);

        ContainerProperties containerProps = new ContainerProperties(topic);
        ContainerProperties.AckMode ackMode = ContainerProperties.AckMode.valueOf(kafka.getAckMode().toUpperCase());
        containerProps.setAckMode(ackMode);
        containerProps.setAsyncAcks(kafka.isAsyncAcks());
        containerProps.setAckCount(kafka.getAckCount());
        containerProps.setAckTime(kafka.getAckTimeMillis());
        containerProps.setSyncCommits(kafka.isSyncCommits());
        containerProps.setPollTimeout(kafka.getPollTimeoutMillis());
        containerProps.setPollTimeoutWhilePaused(Duration.ofMillis(kafka.getPollTimeoutWhilePausedMillis()));
        containerProps.setMessageListener(listener);

        DefaultKafkaConsumerFactory<String, String> factory = new DefaultKafkaConsumerFactory<>(props);
        factory.addListener(new MicrometerConsumerListener<>(meterRegistry));
        ConcurrentMessageListenerContainer<String, String> container =
                new ConcurrentMessageListenerContainer<>(factory, containerProps);
        container.setConcurrency(kafka.getConsumerConcurrency());
        container.setAutoStartup(true);
        return container;
    }

    private static Map<String, Object> baseConsumerProps(KafkaRoutingProperties kafka, String groupId) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, kafka.getConsumerMaxPollRecords());
        props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, kafka.getConsumerFetchMinBytes());
        props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, kafka.getConsumerFetchMaxWaitMs());
        return props;
    }
}
