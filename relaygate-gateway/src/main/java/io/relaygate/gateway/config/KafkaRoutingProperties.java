package io.relaygate.gateway.config;

import java.util.ArrayList;
import java.util.List;

/**
 * Kafka two-hop routing, broadcast baseline, and Redis slot-lease settings.
 */
public class KafkaRoutingProperties {

    private String bootstrapServers = "localhost:9092";
    private String busTopic = "rg.bus";
    private String busRouterGroup = "rg-bus-router";
    private String broadcastGroupPrefix = "rg-bus-broadcast-";
    private String deliveryGroupPrefix = "rg-delivery-";
    private List<String> instanceTopicPool = new ArrayList<>(List.of("rg.inst.0", "rg.inst.1", "rg.inst.2"));
    private int replicasPerTopic = 1;
    private String slotKeyPrefix = "rg:slot:";
    private long slotLeaseMillis = 30_000;
    private long slotRenewIntervalMillis = 10_000;
    private String routeKeyPrefix = "rg:route:";
    private String seqKeyPrefix = "rg:seq:";
    private boolean earlyAck = false;
    private String commitStrategy = "watermark";
    private long watermarkCommitIntervalMillis = 100L;
    private int watermarkCommitBatchSize = 500;
    private int watermarkMaxInFlightPerPartition = 500;
    private int watermarkResumeInFlightPerPartition = 200;
    private long watermarkRevokeDrainMillis = 500L;
    private String ackMode = "MANUAL";
    private boolean asyncAcks = true;
    private int ackCount = 50;
    private long ackTimeMillis = 100;
    private boolean syncCommits = true;
    private int producerLingerMs = 2;
    private int producerMaxBlockMs = 500;
    private int producerRequestTimeoutMs = 3_000;
    private int producerDeliveryTimeoutMs = 5_000;
    private long staleRouteSweepIntervalMillis = 60_000L;
    private int consumerConcurrency = 1;
    private long pollTimeoutMillis = 5000;
    private long pollTimeoutWhilePausedMillis = 5;
    private int consumerMaxPollRecords = 500;
    private int consumerFetchMinBytes = 1;
    private int consumerFetchMaxWaitMs = 500;

    public String getBootstrapServers() {
        return bootstrapServers;
    }

    public void setBootstrapServers(String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
    }

    public String getBusTopic() {
        return busTopic;
    }

    public void setBusTopic(String busTopic) {
        this.busTopic = busTopic;
    }

    public String getBusRouterGroup() {
        return busRouterGroup;
    }

    public void setBusRouterGroup(String busRouterGroup) {
        this.busRouterGroup = busRouterGroup;
    }

    public String getBroadcastGroupPrefix() {
        return broadcastGroupPrefix;
    }

    public void setBroadcastGroupPrefix(String broadcastGroupPrefix) {
        this.broadcastGroupPrefix = broadcastGroupPrefix;
    }

    public String getDeliveryGroupPrefix() {
        return deliveryGroupPrefix;
    }

    public void setDeliveryGroupPrefix(String deliveryGroupPrefix) {
        this.deliveryGroupPrefix = deliveryGroupPrefix;
    }

    public List<String> getInstanceTopicPool() {
        return instanceTopicPool;
    }

    public void setInstanceTopicPool(List<String> instanceTopicPool) {
        this.instanceTopicPool = instanceTopicPool == null ? new ArrayList<>() : new ArrayList<>(instanceTopicPool);
    }

    public int getReplicasPerTopic() {
        return replicasPerTopic;
    }

    public void setReplicasPerTopic(int replicasPerTopic) {
        this.replicasPerTopic = replicasPerTopic;
    }

    public String getSlotKeyPrefix() {
        return slotKeyPrefix;
    }

    public void setSlotKeyPrefix(String slotKeyPrefix) {
        this.slotKeyPrefix = slotKeyPrefix;
    }

    public long getSlotLeaseMillis() {
        return slotLeaseMillis;
    }

    public void setSlotLeaseMillis(long slotLeaseMillis) {
        this.slotLeaseMillis = slotLeaseMillis;
    }

    public long getSlotRenewIntervalMillis() {
        return slotRenewIntervalMillis;
    }

    public void setSlotRenewIntervalMillis(long slotRenewIntervalMillis) {
        this.slotRenewIntervalMillis = slotRenewIntervalMillis;
    }

    public String getRouteKeyPrefix() {
        return routeKeyPrefix;
    }

    public void setRouteKeyPrefix(String routeKeyPrefix) {
        this.routeKeyPrefix = routeKeyPrefix;
    }

    public String getSeqKeyPrefix() {
        return seqKeyPrefix;
    }

    public void setSeqKeyPrefix(String seqKeyPrefix) {
        this.seqKeyPrefix = seqKeyPrefix;
    }

    public boolean isEarlyAck() {
        return earlyAck;
    }

    public void setEarlyAck(boolean earlyAck) {
        this.earlyAck = earlyAck;
    }

    public String getCommitStrategy() {
        return commitStrategy;
    }

    public void setCommitStrategy(String commitStrategy) {
        if (commitStrategy != null && !commitStrategy.isBlank()) {
            this.commitStrategy = commitStrategy.trim();
        }
    }

    public long getWatermarkCommitIntervalMillis() {
        return watermarkCommitIntervalMillis;
    }

    public void setWatermarkCommitIntervalMillis(long watermarkCommitIntervalMillis) {
        this.watermarkCommitIntervalMillis = Math.max(10L, watermarkCommitIntervalMillis);
    }

    public int getWatermarkCommitBatchSize() {
        return watermarkCommitBatchSize;
    }

    public void setWatermarkCommitBatchSize(int watermarkCommitBatchSize) {
        this.watermarkCommitBatchSize = Math.max(1, watermarkCommitBatchSize);
    }

    public int getWatermarkMaxInFlightPerPartition() {
        return watermarkMaxInFlightPerPartition;
    }

    public void setWatermarkMaxInFlightPerPartition(int watermarkMaxInFlightPerPartition) {
        this.watermarkMaxInFlightPerPartition = Math.max(1, watermarkMaxInFlightPerPartition);
    }

    public int getWatermarkResumeInFlightPerPartition() {
        return watermarkResumeInFlightPerPartition;
    }

    public void setWatermarkResumeInFlightPerPartition(int watermarkResumeInFlightPerPartition) {
        this.watermarkResumeInFlightPerPartition = Math.max(0, watermarkResumeInFlightPerPartition);
    }

    public long getWatermarkRevokeDrainMillis() {
        return watermarkRevokeDrainMillis;
    }

    public void setWatermarkRevokeDrainMillis(long watermarkRevokeDrainMillis) {
        this.watermarkRevokeDrainMillis = Math.max(0L, watermarkRevokeDrainMillis);
    }

    public String getAckMode() {
        return ackMode;
    }

    public void setAckMode(String ackMode) {
        if (ackMode != null && !ackMode.isBlank()) {
            this.ackMode = ackMode.trim();
        }
    }

    public boolean isAsyncAcks() {
        return asyncAcks;
    }

    public void setAsyncAcks(boolean asyncAcks) {
        this.asyncAcks = asyncAcks;
    }

    public int getAckCount() {
        return ackCount;
    }

    public void setAckCount(int ackCount) {
        this.ackCount = ackCount;
    }

    public long getAckTimeMillis() {
        return ackTimeMillis;
    }

    public void setAckTimeMillis(long ackTimeMillis) {
        this.ackTimeMillis = ackTimeMillis;
    }

    public boolean isSyncCommits() {
        return syncCommits;
    }

    public void setSyncCommits(boolean syncCommits) {
        this.syncCommits = syncCommits;
    }

    public int getProducerLingerMs() {
        return producerLingerMs;
    }

    public void setProducerLingerMs(int producerLingerMs) {
        this.producerLingerMs = producerLingerMs;
    }

    public int getProducerMaxBlockMs() {
        return producerMaxBlockMs;
    }

    public void setProducerMaxBlockMs(int producerMaxBlockMs) {
        this.producerMaxBlockMs = Math.max(50, producerMaxBlockMs);
    }

    public int getProducerRequestTimeoutMs() {
        return producerRequestTimeoutMs;
    }

    public void setProducerRequestTimeoutMs(int producerRequestTimeoutMs) {
        this.producerRequestTimeoutMs = Math.max(500, producerRequestTimeoutMs);
    }

    public int getProducerDeliveryTimeoutMs() {
        return producerDeliveryTimeoutMs;
    }

    public void setProducerDeliveryTimeoutMs(int producerDeliveryTimeoutMs) {
        this.producerDeliveryTimeoutMs = Math.max(1_000, producerDeliveryTimeoutMs);
    }

    public long getStaleRouteSweepIntervalMillis() {
        return staleRouteSweepIntervalMillis;
    }

    public void setStaleRouteSweepIntervalMillis(long staleRouteSweepIntervalMillis) {
        this.staleRouteSweepIntervalMillis = Math.max(0L, staleRouteSweepIntervalMillis);
    }

    public int getConsumerConcurrency() {
        return consumerConcurrency;
    }

    public void setConsumerConcurrency(int consumerConcurrency) {
        this.consumerConcurrency = Math.max(1, consumerConcurrency);
    }

    public long getPollTimeoutMillis() {
        return pollTimeoutMillis;
    }

    public void setPollTimeoutMillis(long pollTimeoutMillis) {
        this.pollTimeoutMillis = Math.max(10L, pollTimeoutMillis);
    }

    public long getPollTimeoutWhilePausedMillis() {
        return pollTimeoutWhilePausedMillis;
    }

    public void setPollTimeoutWhilePausedMillis(long pollTimeoutWhilePausedMillis) {
        this.pollTimeoutWhilePausedMillis = Math.max(1L, pollTimeoutWhilePausedMillis);
    }

    public int getConsumerMaxPollRecords() {
        return consumerMaxPollRecords;
    }

    public void setConsumerMaxPollRecords(int consumerMaxPollRecords) {
        this.consumerMaxPollRecords = Math.max(1, consumerMaxPollRecords);
    }

    public int getConsumerFetchMinBytes() {
        return consumerFetchMinBytes;
    }

    public void setConsumerFetchMinBytes(int consumerFetchMinBytes) {
        this.consumerFetchMinBytes = Math.max(1, consumerFetchMinBytes);
    }

    public int getConsumerFetchMaxWaitMs() {
        return consumerFetchMaxWaitMs;
    }

    public void setConsumerFetchMaxWaitMs(int consumerFetchMaxWaitMs) {
        this.consumerFetchMaxWaitMs = Math.max(1, consumerFetchMaxWaitMs);
    }
}
