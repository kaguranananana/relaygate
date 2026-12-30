package io.relaygate.gateway.config;

/** Netty WebSocket transport, watermark, heartbeat, and graceful shutdown settings. */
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

    public int getPort() { return port; }
    public void setPort(int v) { this.port = v; }
    public String getPath() { return path; }
    public void setPath(String v) { this.path = v; }
    public boolean isAutoStart() { return autoStart; }
    public void setAutoStart(boolean v) { this.autoStart = v; }
    public int getMaxFrameBytes() { return maxFrameBytes; }
    public void setMaxFrameBytes(int v) { this.maxFrameBytes = v; }
    public int getMaxMessageBytes() { return maxMessageBytes; }
    public void setMaxMessageBytes(int v) { this.maxMessageBytes = v; }
    public int getWriteBufferLowWaterMark() { return writeBufferLowWaterMark; }
    public void setWriteBufferLowWaterMark(int v) { this.writeBufferLowWaterMark = v; }
    public int getWriteBufferHighWaterMark() { return writeBufferHighWaterMark; }
    public void setWriteBufferHighWaterMark(int v) { this.writeBufferHighWaterMark = v; }
    public int getReaderIdleSeconds() { return readerIdleSeconds; }
    public void setReaderIdleSeconds(int v) { this.readerIdleSeconds = v; }
    public int getMaxMissedHeartbeats() { return maxMissedHeartbeats; }
    public void setMaxMissedHeartbeats(int v) { this.maxMissedHeartbeats = v; }
    public int getHttpIdleTimeoutSeconds() { return httpIdleTimeoutSeconds; }
    public void setHttpIdleTimeoutSeconds(int v) { this.httpIdleTimeoutSeconds = v; }
    public long getShutdownDrainMillis() { return shutdownDrainMillis; }
    public void setShutdownDrainMillis(long v) { this.shutdownDrainMillis = v; }
    public long getShutdownChannelCloseMillis() { return shutdownChannelCloseMillis; }
    public void setShutdownChannelCloseMillis(long v) { this.shutdownChannelCloseMillis = v; }
    public long getShutdownQuietPeriodMillis() { return shutdownQuietPeriodMillis; }
    public void setShutdownQuietPeriodMillis(long v) { this.shutdownQuietPeriodMillis = v; }
    public long getShutdownTimeoutMillis() { return shutdownTimeoutMillis; }
    public void setShutdownTimeoutMillis(long v) { this.shutdownTimeoutMillis = v; }
    public double getInboundRateLimitPerSecond() { return inboundRateLimitPerSecond; }
    public void setInboundRateLimitPerSecond(double v) { this.inboundRateLimitPerSecond = Math.max(0.0, v); }
    public int getInboundRateLimitBurst() { return inboundRateLimitBurst; }
    public void setInboundRateLimitBurst(int v) { this.inboundRateLimitBurst = Math.max(1, v); }
}
