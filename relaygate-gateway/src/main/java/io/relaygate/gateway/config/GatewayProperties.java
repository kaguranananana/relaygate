package io.relaygate.gateway.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.UUID;

@ConfigurationProperties(prefix = "relaygate")
public class GatewayProperties {

    private String instanceId = "gw-" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    private String busMode = "local";
    private final WsProperties ws = new WsProperties();
    private final RingBufferProperties ringBuffer = new RingBufferProperties();
    private final KafkaRoutingProperties kafka = new KafkaRoutingProperties();
    private final ControlPlaneProperties control = new ControlPlaneProperties();
    private final Ack ack = new Ack();
    private final Auth auth = new Auth();
    private final Executor executor = new Executor();

    public String getInstanceId() { return instanceId; }
    public void setInstanceId(String v) { if (v != null && !v.isBlank()) this.instanceId = v.trim(); }
    public String getBusMode() { return busMode; }
    public void setBusMode(String v) { this.busMode = v; }
    public WsProperties getWs() { return ws; }
    public RingBufferProperties getRingBuffer() { return ringBuffer; }
    public KafkaRoutingProperties getKafka() { return kafka; }
    public ControlPlaneProperties getControl() { return control; }
    public Ack getAck() { return ack; }
    public Auth getAuth() { return auth; }
    public Executor getExecutor() { return executor; }

    public static class Ack {
        private long timeoutMillis = 30_000;
        private int maxRetries = 3;
        private long scanIntervalMillis = 5_000;
        private int maxPending = 50_000;
        public long getTimeoutMillis() { return timeoutMillis; }
        public void setTimeoutMillis(long v) { this.timeoutMillis = v; }
        public int getMaxRetries() { return maxRetries; }
        public void setMaxRetries(int v) { this.maxRetries = v; }
        public long getScanIntervalMillis() { return scanIntervalMillis; }
        public void setScanIntervalMillis(long v) { this.scanIntervalMillis = v; }
        public int getMaxPending() { return maxPending; }
        public void setMaxPending(int v) { this.maxPending = Math.max(1, v); }
    }

    public static class Auth {
        private boolean required = false;
        private String jwtSecret = "relaygate-dev-secret-key-change-me-in-production-32bytes";
        private long tokenTtlSeconds = 86_400;
        public boolean isRequired() { return required; }
        public void setRequired(boolean v) { this.required = v; }
        public String getJwtSecret() { return jwtSecret; }
        public void setJwtSecret(String v) { this.jwtSecret = v; }
        public long getTokenTtlSeconds() { return tokenTtlSeconds; }
        public void setTokenTtlSeconds(long v) { this.tokenTtlSeconds = v; }
    }

    public static class Executor {
        private int publishStripes = 16;
        private int routeStripes = 16;
        private int deliveryStripes = 16;
        private int stripeQueueCapacity = 4_096;
        public int getPublishStripes() { return publishStripes; }
        public void setPublishStripes(int v) { this.publishStripes = v; }
        public int getRouteStripes() { return routeStripes; }
        public void setRouteStripes(int v) { this.routeStripes = v; }
        public int getDeliveryStripes() { return deliveryStripes; }
        public void setDeliveryStripes(int v) { this.deliveryStripes = v; }
        public int getStripeQueueCapacity() { return stripeQueueCapacity; }
        public void setStripeQueueCapacity(int v) { this.stripeQueueCapacity = v; }
    }
}
