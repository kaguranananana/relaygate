# RelayGate Prometheus / Grafana 关键 PromQL 查询清单

适用于 `deploy/prometheus.yml`（每 5s 抓取 `gateway-1/2/3:8080/actuator/prometheus`）。

## 1. 吞吐与有效投递比（两跳路由 vs 全员广播）

```promql
# 集群每秒入站发布速率（Kafka Producer 写入 rg.bus）
sum(rate(relaygate_kafka_publish_total[1m]))

# 集群每秒实际下发至本地订阅者的 WS 帧数
sum(rate(relaygate_delivery_frames_total[1m]))

# 两跳模式：各节点 Hop-1 / Hop-2 消费速率
sum by (instance) (rate(relaygate_kafka_hop1_consumed_total[1m]))
sum by (instance) (rate(relaygate_kafka_hop2_delivered_total[1m]))

# 广播对照模式：各节点广播消费速率与无效投递比例（无本地订阅者）
sum by (instance) (rate(relaygate_kafka_broadcast_consumed_total[1m]))
sum(rate(relaygate_route_no_local_subscriber_total[1m])) / clamp_min(sum(rate(relaygate_route_total[1m])), 1)
```

## 2. 端到端推送延迟 / TTFT 与两跳耗时拆分

```promql
# 端到端推送延迟 P50 / P95 / P99（ms，基于 SLO 直方图桶）
histogram_quantile(0.50, sum by (le) (rate(relaygate_delivery_latency_seconds_bucket[1m]))) * 1000
histogram_quantile(0.95, sum by (le) (rate(relaygate_delivery_latency_seconds_bucket[1m]))) * 1000
histogram_quantile(0.99, sum by (le) (rate(relaygate_delivery_latency_seconds_bucket[1m]))) * 1000

# 第一跳（rg.bus -> 路由查表 -> rg.inst.* 转发）P95 / P99 耗时（ms）
histogram_quantile(0.95, sum by (le) (rate(relaygate_kafka_hop1_latency_seconds_bucket[1m]))) * 1000
histogram_quantile(0.99, sum by (le) (rate(relaygate_kafka_hop1_latency_seconds_bucket[1m]))) * 1000

# 第二跳（rg.inst.* -> RingBuffer -> Netty 扇出写）P95 / P99 耗时（ms）
histogram_quantile(0.95, sum by (le) (rate(relaygate_kafka_hop2_latency_seconds_bucket[1m]))) * 1000
histogram_quantile(0.99, sum by (le) (rate(relaygate_kafka_hop2_latency_seconds_bucket[1m]))) * 1000
```

## 3. 帧大小分布与 RingBuffer 断线补发 / 超窗降级

```promql
# 入站 / 出站 WS 帧大小 P50 / P95 / P99（bytes）
histogram_quantile(0.95, sum by (le, direction) (rate(relaygate_frame_size_bytes_bucket[1m])))
histogram_quantile(0.99, sum by (le, direction) (rate(relaygate_frame_size_bytes_bucket[1m])))

# RingBuffer 补发请求速率、补发帧速率与 cursor_expired 超窗比例
sum(rate(relaygate_replay_total[1m]))
sum(rate(relaygate_replay_frames_total[1m]))
sum(rate(relaygate_replay_cursor_expired_total[5m])) / clamp_min(sum(rate(relaygate_replay_total[5m])), 1)
```

## 4. 反压丢帧、Direct Memory 与槽位租约健康

```promql
# 慢消费者触发的出站反压累计丢帧与瞬时增长速率
sum by (instance) (relaygate_outbound_backpressure_dropped)
sum by (instance) (rate(relaygate_outbound_backpressure_dropped[30s]))

# Netty Pooled Direct Memory 与 JVM Direct Buffer / Heap 使用量（MB）
relaygate_netty_direct_memory_bytes / 1024 / 1024
jvm_buffer_memory_used_bytes{id="direct"} / 1024 / 1024
sum by (instance) (jvm_memory_used_bytes{area="heap"}) / 1024 / 1024

# 节点实例 Topic 槽位租约健康状态（0 = 失活栅栏触发，需告警）
min by (instance) (relaygate_slot_lease_healthy)

# 活跃长连接数、活跃频道数与亲和线程池积压
sum by (instance) (relaygate_connections_active)
sum by (instance) (relaygate_channels_active)
sum by (instance) (relaygate_executor_publish_queued + relaygate_executor_route_queued + relaygate_executor_delivery_queued)

# 单连接入站限流拦截速率与时间轮待确认 ACK 堆积 / 溢出丢弃
sum by (instance) (rate(relaygate_inbound_rate_limited_total[1m]))
sum by (instance) (relaygate_ack_pending)
sum by (instance) (relaygate_ack_overflow_dropped)

# Kafka 分区级滑动水位：在途偏移量、批提交速率、背压暂停分区数与失败回拨重试
sum by (instance) (relaygate_kafka_watermark_inflight)
sum by (instance) (rate(relaygate_kafka_watermark_commits_total[1m]))
sum by (instance) (relaygate_kafka_watermark_paused_partitions)
sum by (instance) (rate(relaygate_kafka_watermark_seek_retries_total[5m]))
```

> 开箱即用的 Grafana 面板已沉淀在 [deploy/grafana-dashboard.json](grafana-dashboard.json)，可直接导入 Grafana 使用。
