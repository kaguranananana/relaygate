package io.relaygate.gateway.config;

/** Per-channel Ring Buffer storage and async trim settings. */
public class RingBufferProperties {

    private String storage = "memory";
    private String keyPrefix = "rg:rb:";
    private int maxRecordsPerChannel = 1_000;
    private int trimTriggerThreshold = 200;
    private int trimBatchSize = 200;
    private long keyTtlMinutes = 60;
    private long trimLockTtlMillis = 10_000;

    public String getStorage() { return storage; }
    public void setStorage(String v) { this.storage = v; }
    public String getKeyPrefix() { return keyPrefix; }
    public void setKeyPrefix(String v) { this.keyPrefix = v; }
    public int getMaxRecordsPerChannel() { return maxRecordsPerChannel; }
    public void setMaxRecordsPerChannel(int v) { this.maxRecordsPerChannel = v; }
    public int getTrimTriggerThreshold() { return trimTriggerThreshold; }
    public void setTrimTriggerThreshold(int v) { this.trimTriggerThreshold = v; }
    public int getTrimBatchSize() { return trimBatchSize; }
    public void setTrimBatchSize(int v) { this.trimBatchSize = v; }
    public long getKeyTtlMinutes() { return keyTtlMinutes; }
    public void setKeyTtlMinutes(long v) { this.keyTtlMinutes = v; }
    public long getTrimLockTtlMillis() { return trimLockTtlMillis; }
    public void setTrimLockTtlMillis(long v) { this.trimLockTtlMillis = v; }
}
