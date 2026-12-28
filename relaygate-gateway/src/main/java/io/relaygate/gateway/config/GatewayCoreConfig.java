package io.relaygate.gateway.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.relaygate.gateway.auth.JwtTokenService;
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
import io.relaygate.gateway.core.SubscriptionRegistry;
import io.relaygate.gateway.netty.ChannelWriteSupport;
import io.relaygate.gateway.netty.ConnectionRegistry;
import io.relaygate.gateway.netty.NettyMessageDeliveryService;
import io.relaygate.gateway.netty.NettyWebSocketServer;
import io.relaygate.protocol.WSEnvelopeCodec;
import org.springframework.beans.factory.ObjectProvider;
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
    public WSEnvelopeCodec wsEnvelopeCodec(ObjectMapper objectMapper) {
        return new WSEnvelopeCodec(objectMapper);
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
        Gauge.builder("relaygate.outbound.backpressure.dropped", ChannelWriteSupport::backpressureDroppedTotal)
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
    public PerChannelSeqGenerator perChannelSeqGenerator() {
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

    @Bean
    public RingBufferService ringBufferService(GatewayProperties properties,
                                               ObjectProvider<StringRedisTemplate> redisTemplateProvider,
                                               ObjectMapper objectMapper) {
        if ("redis".equalsIgnoreCase(properties.getRingBuffer().getStorage())) {
            StringRedisTemplate redisTemplate = redisTemplateProvider.getIfAvailable();
            if (redisTemplate == null) {
                throw new IllegalStateException("relaygate.ring-buffer.storage=redis requires StringRedisTemplate");
            }
            return new RedisRingBufferService(redisTemplate, objectMapper, properties.getRingBuffer());
        }
        return new InMemoryRingBufferService(properties.getRingBuffer().getMaxRecordsPerChannel());
    }

    @Bean
    public MessageDeliveryService messageDeliveryService(ConnectionRegistry connectionRegistry,
                                                         WSEnvelopeCodec codec) {
        return new NettyMessageDeliveryService(connectionRegistry, codec);
    }

    @Bean
    public MessageRouter messageRouter(RingBufferService ringBufferService,
                                       SubscriptionRegistry subscriptionRegistry,
                                       MessageDeliveryService deliveryService,
                                       MessageDeduplicator deduplicator,
                                       PerChannelSeqGenerator seqGenerator,
                                       AckTracker ackTracker,
                                       MeterRegistry meterRegistry) {
        return new MessageRouter(ringBufferService, subscriptionRegistry, deliveryService,
                deduplicator, seqGenerator, ackTracker, meterRegistry);
    }

    @Bean
    public MessageBus messageBus(ChannelAffinityExecutor deliveryAffinityExecutor, MessageRouter messageRouter) {
        return new LocalMessageBus(deliveryAffinityExecutor, messageRouter);
    }

    @Bean
    public NettyWebSocketServer nettyWebSocketServer(GatewayProperties properties,
                                                     ConnectionRegistry connectionRegistry,
                                                     SubscriptionRegistry subscriptionRegistry,
                                                     RingBufferService ringBufferService,
                                                     AckTracker ackTracker,
                                                     MessageBus messageBus,
                                                     WSEnvelopeCodec codec,
                                                     JwtTokenService jwtTokenService) {
        return new NettyWebSocketServer(properties, connectionRegistry, subscriptionRegistry,
                ringBufferService, ackTracker, messageBus, codec, jwtTokenService);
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
