package io.relaygate.gateway.config;

/**
 * Netty WebSocket transport, watermark, heartbeat, and graceful shutdown settings.
 */
public class WsProperties {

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
    private double inboundRateLimitPerSecond = 2_000.0;
    private int inboundRateLimitBurst = 4_000;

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

    public double getInboundRateLimitPerSecond() {
        return inboundRateLimitPerSecond;
    }

    public void setInboundRateLimitPerSecond(double inboundRateLimitPerSecond) {
        this.inboundRateLimitPerSecond = Math.max(0.0, inboundRateLimitPerSecond);
    }

    public int getInboundRateLimitBurst() {
        return inboundRateLimitBurst;
    }

    public void setInboundRateLimitBurst(int inboundRateLimitBurst) {
        this.inboundRateLimitBurst = Math.max(1, inboundRateLimitBurst);
    }
}
