package io.relaygate.gateway.config;

import java.util.ArrayList;
import java.util.List;

/** Kafka two-hop routing, watermark commit, and Redis slot-lease settings. */
public class KafkaRoutingProperties {

    private String bootstrapServers = "localhost:9092";
    private String busTopic = "rg.bus";
    private String busRouterGroup = "rg-bus-router";
    private String deliveryGroupPrefix = "rg-delivery-";
    private List<String> instanceTopicPool = new ArrayList<>(List.of("rg.inst.0", "rg.inst.1", "rg.inst.2"));
    private int replicasPerTopic = 1;
    private String slotKeyPrefix = "rg:slot:";
    private long slotLeaseMillis = 30_000;
    private long slotRenewIntervalMillis = 10_000;
    private String routeKeyPrefix = "rg:route:";
    private String seqKeyPrefix = "rg:seq:";
    private boolean earlyAck = false;
    private long watermarkCommitIntervalMillis = 100L;
    private int watermarkCommitBatchSize = 500;
    private int watermarkMaxInFlightPerPartition = 500;
    private int watermarkResumeInFlightPerPartition = 200;
    private long watermarkRevokeDrainMillis = 500L;
    private int producerLingerMs = 2;
    private int producerMaxBlockMs = 500;
    private int producerRequestTimeoutMs = 3_000;
    private int producerDeliveryTimeoutMs = 5_000;
    private long staleRouteSweepIntervalMillis = 60_000L;
    private int consumerConcurrency = 1;
    private long pollTimeoutMillis = 5_000;
    private long pollTimeoutWhilePausedMillis = 5;
    private int consumerMaxPollRecords = 500;
    private int consumerFetchMinBytes = 1;
    private int consumerFetchMaxWaitMs = 500;

    public String getBootstrapServers() { return bootstrapServers; }
    public void setBootstrapServers(String v) { this.bootstrapServers = v; }
    public String getBusTopic() { return busTopic; }
    public void setBusTopic(String v) { this.busTopic = v; }
    public String getBusRouterGroup() { return busRouterGroup; }
    public void setBusRouterGroup(String v) { this.busRouterGroup = v; }
    public String getDeliveryGroupPrefix() { return deliveryGroupPrefix; }
    public void setDeliveryGroupPrefix(String v) { this.deliveryGroupPrefix = v; }
    public List<String> getInstanceTopicPool() { return instanceTopicPool; }
    public void setInstanceTopicPool(List<String> v) { this.instanceTopicPool = v == null ? new ArrayList<>() : new ArrayList<>(v); }
    public int getReplicasPerTopic() { return replicasPerTopic; }
    public void setReplicasPerTopic(int v) { this.replicasPerTopic = v; }
    public String getSlotKeyPrefix() { return slotKeyPrefix; }
    public void setSlotKeyPrefix(String v) { this.slotKeyPrefix = v; }
    public long getSlotLeaseMillis() { return slotLeaseMillis; }
    public void setSlotLeaseMillis(long v) { this.slotLeaseMillis = v; }
    public long getSlotRenewIntervalMillis() { return slotRenewIntervalMillis; }
    public void setSlotRenewIntervalMillis(long v) { this.slotRenewIntervalMillis = v; }
    public String getRouteKeyPrefix() { return routeKeyPrefix; }
    public void setRouteKeyPrefix(String v) { this.routeKeyPrefix = v; }
    public String getSeqKeyPrefix() { return seqKeyPrefix; }
    public void setSeqKeyPrefix(String v) { this.seqKeyPrefix = v; }
    public boolean isEarlyAck() { return earlyAck; }
    public void setEarlyAck(boolean v) { this.earlyAck = v; }
    public long getWatermarkCommitIntervalMillis() { return watermarkCommitIntervalMillis; }
    public void setWatermarkCommitIntervalMillis(long v) { this.watermarkCommitIntervalMillis = Math.max(10L, v); }
    public int getWatermarkCommitBatchSize() { return watermarkCommitBatchSize; }
    public void setWatermarkCommitBatchSize(int v) { this.watermarkCommitBatchSize = Math.max(1, v); }
    public int getWatermarkMaxInFlightPerPartition() { return watermarkMaxInFlightPerPartition; }
    public void setWatermarkMaxInFlightPerPartition(int v) { this.watermarkMaxInFlightPerPartition = Math.max(1, v); }
    public int getWatermarkResumeInFlightPerPartition() { return watermarkResumeInFlightPerPartition; }
    public void setWatermarkResumeInFlightPerPartition(int v) { this.watermarkResumeInFlightPerPartition = Math.max(0, v); }
    public long getWatermarkRevokeDrainMillis() { return watermarkRevokeDrainMillis; }
    public void setWatermarkRevokeDrainMillis(long v) { this.watermarkRevokeDrainMillis = Math.max(0L, v); }
    public int getProducerLingerMs() { return producerLingerMs; }
    public void setProducerLingerMs(int v) { this.producerLingerMs = v; }
    public int getProducerMaxBlockMs() { return producerMaxBlockMs; }
    public void setProducerMaxBlockMs(int v) { this.producerMaxBlockMs = Math.max(50, v); }
    public int getProducerRequestTimeoutMs() { return producerRequestTimeoutMs; }
    public void setProducerRequestTimeoutMs(int v) { this.producerRequestTimeoutMs = Math.max(500, v); }
    public int getProducerDeliveryTimeoutMs() { return producerDeliveryTimeoutMs; }
    public void setProducerDeliveryTimeoutMs(int v) { this.producerDeliveryTimeoutMs = Math.max(1_000, v); }
    public long getStaleRouteSweepIntervalMillis() { return staleRouteSweepIntervalMillis; }
    public void setStaleRouteSweepIntervalMillis(long v) { this.staleRouteSweepIntervalMillis = Math.max(0L, v); }
    public int getConsumerConcurrency() { return consumerConcurrency; }
    public void setConsumerConcurrency(int v) { this.consumerConcurrency = Math.max(1, v); }
    public long getPollTimeoutMillis() { return pollTimeoutMillis; }
    public void setPollTimeoutMillis(long v) { this.pollTimeoutMillis = Math.max(10L, v); }
    public long getPollTimeoutWhilePausedMillis() { return pollTimeoutWhilePausedMillis; }
    public void setPollTimeoutWhilePausedMillis(long v) { this.pollTimeoutWhilePausedMillis = Math.max(1L, v); }
    public int getConsumerMaxPollRecords() { return consumerMaxPollRecords; }
    public void setConsumerMaxPollRecords(int v) { this.consumerMaxPollRecords = Math.max(1, v); }
    public int getConsumerFetchMinBytes() { return consumerFetchMinBytes; }
    public void setConsumerFetchMinBytes(int v) { this.consumerFetchMinBytes = Math.max(1, v); }
    public int getConsumerFetchMaxWaitMs() { return consumerFetchMaxWaitMs; }
    public void setConsumerFetchMaxWaitMs(int v) { this.consumerFetchMaxWaitMs = Math.max(1, v); }
}
