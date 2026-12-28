package io.relaygate.gateway.config;

/**
 * Per-channel Ring Buffer storage and async trim settings.
 */
public class RingBufferProperties {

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
