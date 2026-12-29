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

    public String getInstanceId() {
        return instanceId;
    }

    public void setInstanceId(String instanceId) {
        if (instanceId != null && !instanceId.isBlank()) {
            this.instanceId = instanceId.trim();
        }
    }

    public String getBusMode() {
        return busMode;
    }

    public void setBusMode(String busMode) {
        this.busMode = busMode;
    }

    public WsProperties getWs() {
        return ws;
    }

    public RingBufferProperties getRingBuffer() {
        return ringBuffer;
    }

    public KafkaRoutingProperties getKafka() {
        return kafka;
    }

    public ControlPlaneProperties getControl() {
        return control;
    }

    public Ack getAck() {
        return ack;
    }

    public Auth getAuth() {
        return auth;
    }

    public Executor getExecutor() {
        return executor;
    }

    public static class Ack {
        private long timeoutMillis = 30_000;
        private int maxRetries = 3;
        private long scanIntervalMillis = 5_000;
        private int maxPending = 50_000;

        public long getTimeoutMillis() {
            return timeoutMillis;
        }

        public void setTimeoutMillis(long timeoutMillis) {
            this.timeoutMillis = timeoutMillis;
        }

        public int getMaxRetries() {
            return maxRetries;
        }

        public void setMaxRetries(int maxRetries) {
            this.maxRetries = maxRetries;
        }

        public long getScanIntervalMillis() {
            return scanIntervalMillis;
        }

        public void setScanIntervalMillis(long scanIntervalMillis) {
            this.scanIntervalMillis = scanIntervalMillis;
        }

        public int getMaxPending() {
            return maxPending;
        }

        public void setMaxPending(int maxPending) {
            this.maxPending = Math.max(1, maxPending);
        }
    }

    public static class Auth {
        private boolean required = false;
        private String jwtSecret = "relaygate-dev-secret-key-change-me-in-production-32bytes";
        private long tokenTtlSeconds = 86_400;

        public boolean isRequired() {
            return required;
        }

        public void setRequired(boolean required) {
            this.required = required;
        }

        public String getJwtSecret() {
            return jwtSecret;
        }

        public void setJwtSecret(String jwtSecret) {
            this.jwtSecret = jwtSecret;
        }

        public long getTokenTtlSeconds() {
            return tokenTtlSeconds;
        }

        public void setTokenTtlSeconds(long tokenTtlSeconds) {
            this.tokenTtlSeconds = tokenTtlSeconds;
        }
    }

    public static class Executor {
        private int publishStripes = 16;
        private int routeStripes = 16;
        private int deliveryStripes = 16;
        private int stripeQueueCapacity = 4_096;

        public int getPublishStripes() {
            return publishStripes;
        }

        public void setPublishStripes(int publishStripes) {
            this.publishStripes = publishStripes;
        }

        public int getRouteStripes() {
            return routeStripes;
        }

        public void setRouteStripes(int routeStripes) {
            this.routeStripes = routeStripes;
        }

        public int getDeliveryStripes() {
            return deliveryStripes;
        }

        public void setDeliveryStripes(int deliveryStripes) {
            this.deliveryStripes = deliveryStripes;
        }

        public int getStripeQueueCapacity() {
            return stripeQueueCapacity;
        }

        public void setStripeQueueCapacity(int stripeQueueCapacity) {
            this.stripeQueueCapacity = stripeQueueCapacity;
        }
    }
}
