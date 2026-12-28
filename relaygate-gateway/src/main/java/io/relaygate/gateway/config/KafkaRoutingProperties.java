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
}
