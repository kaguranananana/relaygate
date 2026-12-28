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
import org.springframework.kafka.listener.AcknowledgingMessageListener;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;

import java.util.HashMap;
import java.util.Map;

/**
 * Wires Kafka producer/consumers (with {@code asyncAcks=true} for in-order off-thread manual ACK),
 * Redis TTL slot claimer with lease-loss consumer fencing, and dual-key Lua route registry.
 */
@Configuration
@ConditionalOnExpression("'${relaygate.bus-mode:local}'.toLowerCase().startsWith('kafka')")
public class KafkaGatewayConfig {

    @Bean
    public KafkaTemplate<String, String> relayGateKafkaTemplate(GatewayProperties properties) {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, properties.getKafka().getBootstrapServers());
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.LINGER_MS_CONFIG, 2);
        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(config));
    }

    @Bean
    public KafkaMessageBus kafkaMessageBus(KafkaTemplate<String, String> kafkaTemplate,
                                           WSEnvelopeCodec codec,
                                           GatewayProperties properties,
                                           MeterRegistry meterRegistry) {
        return new KafkaMessageBus(kafkaTemplate, codec, properties.getKafka().getBusTopic(), meterRegistry);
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
            GatewayMetrics metrics) {
        KafkaRoutingProperties kafka = properties.getKafka();
        BusRouterConsumer listener = new BusRouterConsumer(
                routeRegistry, slotClaimer, instanceTopicPublisher, seqGenerator,
                routeAffinityExecutor, codec, kafka.isEarlyAck(), meterRegistry, metrics);
        ConcurrentMessageListenerContainer<String, String> container =
                buildContainer(kafka.getBootstrapServers(), kafka.getBusTopic(), kafka.getBusRouterGroup(), listener);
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
            GatewayMetrics metrics) {
        KafkaRoutingProperties kafka = properties.getKafka();
        String topic = slotClaimer.claimedTopic();
        String groupId = kafka.getDeliveryGroupPrefix() + topic + "-replica-" + slotClaimer.claimedReplicaIndex();
        DeliveryTopicConsumer listener = new DeliveryTopicConsumer(
                messageRouter, subscriptionRegistry, routeRegistry,
                deliveryAffinityExecutor, codec, kafka.isEarlyAck(), meterRegistry, metrics);
        ConcurrentMessageListenerContainer<String, String> container =
                buildContainer(kafka.getBootstrapServers(), topic, groupId, listener);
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
            MeterRegistry meterRegistry) {
        KafkaRoutingProperties kafka = properties.getKafka();
        String groupId = kafka.getBroadcastGroupPrefix() + properties.getInstanceId();
        BroadcastBusConsumer listener = new BroadcastBusConsumer(
                messageRouter, deliveryAffinityExecutor, codec, kafka.isEarlyAck(), meterRegistry);
        return buildContainer(kafka.getBootstrapServers(), kafka.getBusTopic(), groupId, listener);
    }

    private ConcurrentMessageListenerContainer<String, String> buildContainer(
            String bootstrapServers,
            String topic,
            String groupId,
            AcknowledgingMessageListener<String, String> listener) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        ContainerProperties containerProps = new ContainerProperties(topic);
        containerProps.setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        containerProps.setAsyncAcks(true);
        containerProps.setMessageListener(listener);

        ConcurrentMessageListenerContainer<String, String> container =
                new ConcurrentMessageListenerContainer<>(new DefaultKafkaConsumerFactory<>(props), containerProps);
        container.setConcurrency(1);
        container.setAutoStartup(true);
        return container;
    }
}
