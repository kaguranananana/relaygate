package io.relaygate.gateway.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "relaygate")
public class GatewayProperties {

    private final Ws ws = new Ws();
    private final RingBuffer ringBuffer = new RingBuffer();
    private final Ack ack = new Ack();
    private final Auth auth = new Auth();
    private final Executor executor = new Executor();
    private String busMode = "local";

    public Ws getWs() {
        return ws;
    }

    public RingBuffer getRingBuffer() {
        return ringBuffer;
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

    public String getBusMode() {
        return busMode;
    }

    public void setBusMode(String busMode) {
        this.busMode = busMode;
    }

    public static class Ws {
        private int port = 8090;
        private String path = "/ws";
        private boolean autoStart = true;
        private int maxFrameBytes = 65_536;
        private int maxMessageBytes = 1_048_576;
        private int writeBufferLowWaterMark = 1_048_576;
        private int writeBufferHighWaterMark = 4_194_304;
        private int readerIdleSeconds = 35;
        private int maxMissedHeartbeats = 2;
        private int httpIdleTimeoutSeconds = 5;
        private long shutdownDrainMillis = 3_000;
        private long shutdownChannelCloseMillis = 5_000;
        private long shutdownQuietPeriodMillis = 1_000;
        private long shutdownTimeoutMillis = 10_000;

        public int getPort() {
            return port;
        }

        public void setPort(int port) {
            this.port = port;
        }

        public String getPath() {
            return path;
        }

        public void setPath(String path) {
            this.path = path;
        }

        public boolean isAutoStart() {
            return autoStart;
        }

        public void setAutoStart(boolean autoStart) {
            this.autoStart = autoStart;
        }

        public int getMaxFrameBytes() {
            return maxFrameBytes;
        }

        public void setMaxFrameBytes(int maxFrameBytes) {
            this.maxFrameBytes = maxFrameBytes;
        }

        public int getMaxMessageBytes() {
            return maxMessageBytes;
        }

        public void setMaxMessageBytes(int maxMessageBytes) {
            this.maxMessageBytes = maxMessageBytes;
        }

        public int getWriteBufferLowWaterMark() {
            return writeBufferLowWaterMark;
        }

        public void setWriteBufferLowWaterMark(int writeBufferLowWaterMark) {
            this.writeBufferLowWaterMark = writeBufferLowWaterMark;
        }

        public int getWriteBufferHighWaterMark() {
            return writeBufferHighWaterMark;
        }

        public void setWriteBufferHighWaterMark(int writeBufferHighWaterMark) {
            this.writeBufferHighWaterMark = writeBufferHighWaterMark;
        }

        public int getReaderIdleSeconds() {
            return readerIdleSeconds;
        }

        public void setReaderIdleSeconds(int readerIdleSeconds) {
            this.readerIdleSeconds = readerIdleSeconds;
        }

        public int getMaxMissedHeartbeats() {
            return maxMissedHeartbeats;
        }

        public void setMaxMissedHeartbeats(int maxMissedHeartbeats) {
            this.maxMissedHeartbeats = maxMissedHeartbeats;
        }

        public int getHttpIdleTimeoutSeconds() {
            return httpIdleTimeoutSeconds;
        }

        public void setHttpIdleTimeoutSeconds(int httpIdleTimeoutSeconds) {
            this.httpIdleTimeoutSeconds = httpIdleTimeoutSeconds;
        }

        public long getShutdownDrainMillis() {
            return shutdownDrainMillis;
        }

        public void setShutdownDrainMillis(long shutdownDrainMillis) {
            this.shutdownDrainMillis = shutdownDrainMillis;
        }

        public long getShutdownChannelCloseMillis() {
            return shutdownChannelCloseMillis;
        }

        public void setShutdownChannelCloseMillis(long shutdownChannelCloseMillis) {
            this.shutdownChannelCloseMillis = shutdownChannelCloseMillis;
        }

        public long getShutdownQuietPeriodMillis() {
            return shutdownQuietPeriodMillis;
        }

        public void setShutdownQuietPeriodMillis(long shutdownQuietPeriodMillis) {
            this.shutdownQuietPeriodMillis = shutdownQuietPeriodMillis;
        }

        public long getShutdownTimeoutMillis() {
            return shutdownTimeoutMillis;
        }

        public void setShutdownTimeoutMillis(long shutdownTimeoutMillis) {
            this.shutdownTimeoutMillis = shutdownTimeoutMillis;
        }
    }

    public static class RingBuffer {
        private String storage = "memory";
        private String keyPrefix = "rg:rb:";
        private int maxRecordsPerChannel = 1_000;
        private int trimTriggerThreshold = 200;
        private int trimBatchSize = 200;
        private long keyTtlMinutes = 60;
        private long trimLockTtlMillis = 10_000;

        public String getStorage() {
            return storage;
        }

        public void setStorage(String storage) {
            this.storage = storage;
        }

        public String getKeyPrefix() {
            return keyPrefix;
        }

        public void setKeyPrefix(String keyPrefix) {
            this.keyPrefix = keyPrefix;
        }

        public int getMaxRecordsPerChannel() {
            return maxRecordsPerChannel;
        }

        public void setMaxRecordsPerChannel(int maxRecordsPerChannel) {
            this.maxRecordsPerChannel = maxRecordsPerChannel;
        }

        public int getTrimTriggerThreshold() {
            return trimTriggerThreshold;
        }

        public void setTrimTriggerThreshold(int trimTriggerThreshold) {
            this.trimTriggerThreshold = trimTriggerThreshold;
        }

        public int getTrimBatchSize() {
            return trimBatchSize;
        }

        public void setTrimBatchSize(int trimBatchSize) {
            this.trimBatchSize = trimBatchSize;
        }

        public long getKeyTtlMinutes() {
            return keyTtlMinutes;
        }

        public void setKeyTtlMinutes(long keyTtlMinutes) {
            this.keyTtlMinutes = keyTtlMinutes;
        }

        public long getTrimLockTtlMillis() {
            return trimLockTtlMillis;
        }

        public void setTrimLockTtlMillis(long trimLockTtlMillis) {
            this.trimLockTtlMillis = trimLockTtlMillis;
        }
    }

    public static class Ack {
        private long timeoutMillis = 30_000;
        private int maxRetries = 3;
        private long scanIntervalMillis = 5_000;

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
        private int deliveryStripes = 16;
        private int stripeQueueCapacity = 4_096;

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
