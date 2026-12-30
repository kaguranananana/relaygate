package io.relaygate.gateway.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.relaygate.gateway.auth.*;
import io.relaygate.gateway.buffer.*;
import io.relaygate.gateway.core.*;
import io.relaygate.gateway.kafka.BusMode;
import io.relaygate.gateway.metrics.GatewayMetrics;
import io.relaygate.gateway.netty.*;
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

import java.time.Duration;

@Configuration
@EnableScheduling
@EnableConfigurationProperties(GatewayProperties.class)
public class GatewayCoreConfig {

    @Bean public BusMode busMode(GatewayProperties p) { return BusMode.parse(p.getBusMode()); }
    @Bean public WSEnvelopeCodec wsEnvelopeCodec(ObjectMapper mapper) { return new WSEnvelopeCodec(mapper); }
    @Bean public GatewayMetrics gatewayMetrics(MeterRegistry r) { return new GatewayMetrics(r); }
    @Bean public JwtTokenService jwtTokenService(GatewayProperties p) { return new JwtTokenService(p.getAuth()); }
    @Bean public MessageDeduplicator messageDeduplicator() { return new MessageDeduplicator(); }

    @Bean
    public ConnectionRegistry connectionRegistry(MeterRegistry r) {
        ConnectionRegistry reg = new ConnectionRegistry();
        Gauge.builder("relaygate.connections.active", reg, ConnectionRegistry::activeConnectionCount).register(r);
        Gauge.builder("relaygate.outbound.accepted", ChannelWriteSupport::acceptedTotal).register(r);
        Gauge.builder("relaygate.outbound.backpressure.dropped", ChannelWriteSupport::backpressureDroppedTotal).register(r);
        Gauge.builder("relaygate.outbound.inactive.dropped", ChannelWriteSupport::inactiveDroppedTotal).register(r);
        return reg;
    }

    @Bean
    public SubscriptionRegistry subscriptionRegistry(MeterRegistry r) {
        SubscriptionRegistry reg = new SubscriptionRegistry();
        Gauge.builder("relaygate.channels.active", reg, SubscriptionRegistry::activeChannelCount).register(r);
        return reg;
    }

    @Bean
    public PerChannelSeqGenerator perChannelSeqGenerator(GatewayProperties p, ObjectProvider<StringRedisTemplate> redisProvider) {
        if ("redis".equalsIgnoreCase(p.getRingBuffer().getStorage())) {
            StringRedisTemplate redis = redisProvider.getIfAvailable();
            if (redis != null) return new RedisPerChannelSeqGenerator(redis, p.getKafka().getSeqKeyPrefix(), p.getRingBuffer().getKeyTtlMinutes());
        }
        return new PerChannelSeqGenerator();
    }

    @Bean(destroyMethod = "close")
    public AckTracker ackTracker(GatewayProperties p, MessageDeliveryService delivery, MeterRegistry r) {
        AckTracker t = new AckTracker(Duration.ofMillis(p.getAck().getTimeoutMillis()),
                p.getAck().getMaxRetries(), p.getAck().getMaxPending(), delivery);
        Gauge.builder("relaygate.ack.pending", t, AckTracker::pendingCount).register(r);
        Gauge.builder("relaygate.ack.overflow.dropped", t, AckTracker::overflowDroppedTotal).register(r);
        return t;
    }

    @Bean(destroyMethod = "close")
    public ChannelAffinityExecutor deliveryAffinityExecutor(GatewayProperties p, MeterRegistry r) {
        return affinityExecutor("rg-delivery", p.getExecutor().getDeliveryStripes(), p.getExecutor().getStripeQueueCapacity(), "relaygate.executor.delivery.queued", r);
    }

    @Bean(destroyMethod = "close")
    public ChannelAffinityExecutor lifecycleAffinityExecutor(GatewayProperties p, MeterRegistry r) {
        return affinityExecutor("rg-lifecycle", p.getExecutor().getDeliveryStripes(), p.getExecutor().getStripeQueueCapacity(), "relaygate.executor.lifecycle.queued", r);
    }

    private static ChannelAffinityExecutor affinityExecutor(String name, int stripes, int cap, String metric, MeterRegistry r) {
        ChannelAffinityExecutor ex = new ChannelAffinityExecutor(name, stripes, cap);
        Gauge.builder(metric, ex, ChannelAffinityExecutor::totalQueuedTasks).register(r);
        return ex;
    }

    @Bean
    public RingBufferService ringBufferService(GatewayProperties p, ObjectProvider<StringRedisTemplate> redisProvider,
                                               ObjectMapper mapper, GatewayMetrics metrics) {
        if ("redis".equalsIgnoreCase(p.getRingBuffer().getStorage())) {
            StringRedisTemplate redis = redisProvider.getIfAvailable();
            if (redis == null) throw new IllegalStateException("relaygate.ring-buffer.storage=redis requires StringRedisTemplate");
            return new RedisRingBufferService(redis, mapper, p.getRingBuffer(), metrics);
        }
        return new InMemoryRingBufferService(p.getRingBuffer().getMaxRecordsPerChannel());
    }

    @Bean
    public ChannelAccessAuthorizer channelAccessAuthorizer(GatewayProperties p, ObjectProvider<StringRedisTemplate> redisProvider, ObjectMapper mapper) {
        return p.getControl().isAclEnforced()
                ? new RedisBackedChannelAccessAuthorizer(redisProvider.getIfAvailable(), p.getControl(), mapper)
                : ChannelAccessAuthorizer.allowAll();
    }

    @Bean
    @ConditionalOnExpression("!'${relaygate.bus-mode:local}'.equalsIgnoreCase('kafka')")
    public ChannelRouteRegistry noOpChannelRouteRegistry() { return ChannelRouteRegistry.noOp(); }

    @Bean
    public SubscriptionSessionService subscriptionSessionService(ConnectionRegistry conn, SubscriptionRegistry subs,
                                                                 ChannelRouteRegistry route, RingBufferService rb,
                                                                 AckTracker ack, ChannelAccessAuthorizer auth, GatewayMetrics metrics) {
        return new SubscriptionSessionService(conn, subs, route, rb, ack, auth, metrics);
    }

    @Bean
    public MessageDeliveryService messageDeliveryService(ConnectionRegistry conn, WSEnvelopeCodec codec, GatewayMetrics metrics) {
        return new NettyMessageDeliveryService(conn, codec, metrics);
    }

    @Bean
    public MessageRouter messageRouter(RingBufferService rb, SubscriptionRegistry subs, MessageDeliveryService delivery,
                                       MessageDeduplicator dedup, PerChannelSeqGenerator seq, AckTracker ack,
                                       MeterRegistry r, GatewayMetrics metrics) {
        return new MessageRouter(rb, subs, delivery, dedup, seq, ack, r, metrics);
    }

    @Bean
    @ConditionalOnProperty(prefix = "relaygate", name = "bus-mode", havingValue = "local", matchIfMissing = true)
    public MessageBus localMessageBus(@Qualifier("deliveryAffinityExecutor") ChannelAffinityExecutor exec, MessageRouter router) {
        return new LocalMessageBus(exec, router);
    }

    @Bean
    public NettyWebSocketServer nettyWebSocketServer(GatewayProperties p, ConnectionRegistry conn, SubscriptionSessionService session,
                                                     RingBufferService rb, AckTracker ack, MessageBus bus,
                                                     @Qualifier("lifecycleAffinityExecutor") ChannelAffinityExecutor lifecycle,
                                                     WSEnvelopeCodec codec, JwtTokenService jwt, GatewayMetrics metrics, MeterRegistry r) {
        NettyWebSocketServer server = new NettyWebSocketServer(p, conn, session, rb, ack, bus, lifecycle, codec, jwt, metrics);
        Gauge.builder("relaygate.netty.eventloop.pending_tasks", server, NettyWebSocketServer::workerEventLoopPendingTasks).register(r);
        return server;
    }
}
