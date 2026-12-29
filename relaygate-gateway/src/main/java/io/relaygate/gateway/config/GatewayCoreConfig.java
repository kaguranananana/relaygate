package io.relaygate.gateway.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.relaygate.gateway.auth.ChannelAccessAuthorizer;
import io.relaygate.gateway.auth.JwtTokenService;
import io.relaygate.gateway.auth.RedisBackedChannelAccessAuthorizer;
import io.relaygate.gateway.buffer.InMemoryRingBufferService;
import io.relaygate.gateway.buffer.RedisRingBufferService;
import io.relaygate.gateway.buffer.RingBufferService;
import io.relaygate.gateway.core.AckTracker;
import io.relaygate.gateway.core.ChannelAffinityExecutor;
import io.relaygate.gateway.core.LocalMessageBus;
import io.relaygate.gateway.core.MessageBus;
import io.relaygate.gateway.core.MessageDeduplicator;
import io.relaygate.gateway.core.MessageDeliveryService;
import io.relaygate.gateway.core.MessageRouter;
import io.relaygate.gateway.core.PerChannelSeqGenerator;
import io.relaygate.gateway.core.RedisPerChannelSeqGenerator;
import io.relaygate.gateway.core.SubscriptionRegistry;
import io.relaygate.gateway.core.SubscriptionSessionService;
import io.relaygate.gateway.kafka.BusMode;
import io.relaygate.gateway.metrics.GatewayMetrics;
import io.relaygate.gateway.netty.ChannelWriteSupport;
import io.relaygate.gateway.netty.ConnectionRegistry;
import io.relaygate.gateway.netty.NettyMessageDeliveryService;
import io.relaygate.gateway.netty.NettyWebSocketServer;
import io.relaygate.gateway.routing.ChannelRouteRegistry;
import io.relaygate.protocol.WSEnvelopeCodec;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

import java.time.Duration;

@Configuration
@EnableScheduling
@EnableConfigurationProperties(GatewayProperties.class)
public class GatewayCoreConfig {

    @Bean
    public BusMode busMode(GatewayProperties properties) {
        return BusMode.parse(properties.getBusMode());
    }

    @Bean
    public WSEnvelopeCodec wsEnvelopeCodec(ObjectMapper objectMapper) {
        return new WSEnvelopeCodec(objectMapper);
    }

    @Bean
    public GatewayMetrics gatewayMetrics(MeterRegistry meterRegistry) {
        return new GatewayMetrics(meterRegistry);
    }

    @Bean
    public JwtTokenService jwtTokenService(GatewayProperties properties) {
        return new JwtTokenService(properties.getAuth());
    }

    @Bean
    public ConnectionRegistry connectionRegistry(MeterRegistry meterRegistry) {
        ConnectionRegistry registry = new ConnectionRegistry();
        Gauge.builder("relaygate.connections.active", registry, ConnectionRegistry::activeConnectionCount)
                .register(meterRegistry);
        Gauge.builder("relaygate.outbound.accepted", ChannelWriteSupport::acceptedTotal)
                .register(meterRegistry);
        Gauge.builder("relaygate.outbound.backpressure.dropped", ChannelWriteSupport::backpressureDroppedTotal)
                .register(meterRegistry);
        Gauge.builder("relaygate.outbound.inactive.dropped", ChannelWriteSupport::inactiveDroppedTotal)
                .register(meterRegistry);
        return registry;
    }

    @Bean
    public SubscriptionRegistry subscriptionRegistry(MeterRegistry meterRegistry) {
        SubscriptionRegistry registry = new SubscriptionRegistry();
        Gauge.builder("relaygate.channels.active", registry, SubscriptionRegistry::activeChannelCount)
                .register(meterRegistry);
        return registry;
    }

    @Bean
    public PerChannelSeqGenerator perChannelSeqGenerator(GatewayProperties properties,
                                                         ObjectProvider<StringRedisTemplate> redisTemplateProvider) {
        if ("redis".equalsIgnoreCase(properties.getRingBuffer().getStorage())) {
            StringRedisTemplate redisTemplate = redisTemplateProvider.getIfAvailable();
            if (redisTemplate != null) {
                return new RedisPerChannelSeqGenerator(
                        redisTemplate,
                        properties.getKafka().getSeqKeyPrefix(),
                        properties.getRingBuffer().getKeyTtlMinutes());
            }
        }
        return new PerChannelSeqGenerator();
    }

    @Bean
    public MessageDeduplicator messageDeduplicator() {
        return new MessageDeduplicator();
    }

    @Bean
    public AckTracker ackTracker(GatewayProperties properties, MeterRegistry meterRegistry) {
        AckTracker tracker = new AckTracker(
                Duration.ofMillis(properties.getAck().getTimeoutMillis()),
                properties.getAck().getMaxRetries());
        Gauge.builder("relaygate.ack.pending", tracker, AckTracker::pendingCount)
                .register(meterRegistry);
        return tracker;
    }

    @Bean(destroyMethod = "close")
    public ChannelAffinityExecutor deliveryAffinityExecutor(GatewayProperties properties, MeterRegistry meterRegistry) {
        ChannelAffinityExecutor executor = new ChannelAffinityExecutor(
                "rg-delivery",
                properties.getExecutor().getDeliveryStripes(),
                properties.getExecutor().getStripeQueueCapacity());
        Gauge.builder("relaygate.executor.delivery.queued", executor, ChannelAffinityExecutor::totalQueuedTasks)
                .register(meterRegistry);
        return executor;
    }

    @Bean(destroyMethod = "close")
    public ChannelAffinityExecutor lifecycleAffinityExecutor(GatewayProperties properties, MeterRegistry meterRegistry) {
        ChannelAffinityExecutor executor = new ChannelAffinityExecutor(
                "rg-lifecycle",
                properties.getExecutor().getDeliveryStripes(),
                properties.getExecutor().getStripeQueueCapacity());
        Gauge.builder("relaygate.executor.lifecycle.queued", executor, ChannelAffinityExecutor::totalQueuedTasks)
                .register(meterRegistry);
        return executor;
    }

    @Bean
    public RingBufferService ringBufferService(GatewayProperties properties,
                                               ObjectProvider<StringRedisTemplate> redisTemplateProvider,
                                               ObjectMapper objectMapper,
                                               GatewayMetrics metrics) {
        if ("redis".equalsIgnoreCase(properties.getRingBuffer().getStorage())) {
            StringRedisTemplate redisTemplate = redisTemplateProvider.getIfAvailable();
            if (redisTemplate == null) {
                throw new IllegalStateException("relaygate.ring-buffer.storage=redis requires StringRedisTemplate");
            }
            return new RedisRingBufferService(redisTemplate, objectMapper, properties.getRingBuffer(), metrics);
        }
        return new InMemoryRingBufferService(properties.getRingBuffer().getMaxRecordsPerChannel());
    }

    @Bean
    public ChannelAccessAuthorizer channelAccessAuthorizer(GatewayProperties properties,
                                                           ObjectProvider<StringRedisTemplate> redisTemplateProvider,
                                                           ObjectMapper objectMapper) {
        if (!properties.getControl().isAclEnforced()) {
            return ChannelAccessAuthorizer.allowAll();
        }
        return new RedisBackedChannelAccessAuthorizer(
                redisTemplateProvider.getIfAvailable(), properties.getControl(), objectMapper);
    }

    @Bean
    @ConditionalOnExpression("!'${relaygate.bus-mode:local}'.equalsIgnoreCase('kafka')")
    public ChannelRouteRegistry noOpChannelRouteRegistry() {
        return ChannelRouteRegistry.noOp();
    }

    @Bean
    public SubscriptionSessionService subscriptionSessionService(ConnectionRegistry connectionRegistry,
                                                                 SubscriptionRegistry subscriptionRegistry,
                                                                 ChannelRouteRegistry routeRegistry,
                                                                 RingBufferService ringBufferService,
                                                                 AckTracker ackTracker,
                                                                 ChannelAccessAuthorizer authorizer,
                                                                 GatewayMetrics metrics) {
        return new SubscriptionSessionService(
                connectionRegistry, subscriptionRegistry, routeRegistry, ringBufferService, ackTracker, authorizer, metrics);
    }

    @Bean
    public MessageDeliveryService messageDeliveryService(ConnectionRegistry connectionRegistry,
                                                         WSEnvelopeCodec codec,
                                                         GatewayMetrics metrics) {
        return new NettyMessageDeliveryService(connectionRegistry, codec, metrics);
    }

    @Bean
    public MessageRouter messageRouter(RingBufferService ringBufferService,
                                       SubscriptionRegistry subscriptionRegistry,
                                       MessageDeliveryService deliveryService,
                                       MessageDeduplicator deduplicator,
                                       PerChannelSeqGenerator seqGenerator,
                                       AckTracker ackTracker,
                                       MeterRegistry meterRegistry,
                                       GatewayMetrics metrics) {
        return new MessageRouter(ringBufferService, subscriptionRegistry, deliveryService,
                deduplicator, seqGenerator, ackTracker, meterRegistry, metrics);
    }

    @Bean
    @ConditionalOnProperty(prefix = "relaygate", name = "bus-mode", havingValue = "local", matchIfMissing = true)
    public MessageBus localMessageBus(@Qualifier("deliveryAffinityExecutor") ChannelAffinityExecutor deliveryAffinityExecutor,
                                      MessageRouter messageRouter) {
        return new LocalMessageBus(deliveryAffinityExecutor, messageRouter);
    }

    @Bean
    public NettyWebSocketServer nettyWebSocketServer(
            GatewayProperties properties,
            ConnectionRegistry connectionRegistry,
            SubscriptionSessionService sessionService,
            RingBufferService ringBufferService,
            AckTracker ackTracker,
            MessageBus messageBus,
            @Qualifier("lifecycleAffinityExecutor") ChannelAffinityExecutor lifecycleAffinityExecutor,
            WSEnvelopeCodec codec,
            JwtTokenService jwtTokenService,
            GatewayMetrics metrics,
            MeterRegistry meterRegistry) {
        NettyWebSocketServer server = new NettyWebSocketServer(properties, connectionRegistry, sessionService,
                ringBufferService, ackTracker, messageBus, lifecycleAffinityExecutor, codec, jwtTokenService, metrics);
        Gauge.builder("relaygate.netty.eventloop.pending_tasks", server, NettyWebSocketServer::workerEventLoopPendingTasks)
                .register(meterRegistry);
        return server;
    }

    @Bean
    public AckRetryScheduler ackRetryScheduler(AckTracker ackTracker, MessageDeliveryService deliveryService) {
        return new AckRetryScheduler(ackTracker, deliveryService);
    }

    public static class AckRetryScheduler {
        private final AckTracker ackTracker;
        private final MessageDeliveryService deliveryService;

        public AckRetryScheduler(AckTracker ackTracker, MessageDeliveryService deliveryService) {
            this.ackTracker = ackTracker;
            this.deliveryService = deliveryService;
        }

        @Scheduled(fixedDelayString = "${relaygate.ack.scan-interval-millis:5000}")
        public void scan() {
            ackTracker.scanAndRetry(deliveryService);
        }
    }
}
