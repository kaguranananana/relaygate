# RelayGate M3 可观测性与 4 组实测压测报告

> 本报告全部数据均来自本机真实 3 节点 Docker Compose 集群（`3 × Gateway + Kafka 3.8.1 KRaft + Redis 7 + MySQL 8.0 + Control Plane + Prometheus 2.55.1`）的黑盒实测结果，零 mock、零估算。

## 1. 测试环境与一键复现

### 环境规格

| 项目 | 规格 |
| :--- | :--- |
| 宿主机 | macOS (Apple M4, 10 vCPU, 16 GB RAM) |
| 容器引擎 | Docker Desktop 29.3.1（分配 10 CPU / 8.0 GB RAM） |
| 运行时 | OpenJDK 17.0.18 LTS（容器内 `amazoncorretto:17-alpine`，每网关 `-Xms256m -Xmx512m`），Node.js `v26.12.1` |
| 集群拓扑 | `gateway-1/2/3`（3 实例，6 分区 Topic：`rg.bus`、`rg.inst.0..2`）+ `kafka` 3.8.1 KRaft + `redis:7-alpine` + `mysql:8.0` + `control` + `prometheus:v2.55.1` |
| 压测代码基线 | `scripts/bench/`（零第三方 npm 依赖，使用 Node 内置 WebSocket 与原始 TCP RFC-6455 Socket） |

### 一键复现命令

```bash
# 1. 全量单元测试与打包
mvn test && mvn -DskipTests package

# 2. 启动 3 节点集群并验证 M2 基础闭环（6/6）
docker compose -f deploy/docker-compose.yml up -d --build
node scripts/verify-cluster-m2.mjs

# 3. 一键自动执行全部 4 组对照实验（结果落盘至 scripts/results/*.json）
node scripts/bench/run-all.mjs

# 4. 清理容器
docker compose -f deploy/docker-compose.yml down -v
```

> 关键 Prometheus / Grafana 监控查询见 [deploy/promql-queries.md](../deploy/promql-queries.md)。

---

## 2. 实验 1：全员广播 vs 两跳精准路由（消除 $O(N)$ 广播放大）

### 实验设计
- 同一套 3 节点 Docker 集群分别以 `RELAYGATE_BUS_MODE=kafka-broadcast`（每节点独立 Consumer Group 消费全量 `rg.bus` 后本地过滤）和 `RELAYGATE_BUS_MODE=kafka`（Hop-1 共享 Group `rg-bus-router` 均摊查 Redis 路由 → Hop-2 精准投递至 `rg.inst.0..2`）运行；
- 60 个 `session:*` 频道均匀分布到 3 个节点（每节点持有 20 个频道的唯一订阅者），6 个发布连接跨 3 节点持续推流（`600 msg/s`，共 `6,000` 条 256B 消息，前置 300 条预热并等待完全收敛后采集 Prometheus 增量）；
- 每次切换前重建 Kafka Topic 与清理 Redis，消除跨轮积压干扰。

### 实测对比数据

| 指标 | `kafka-broadcast`（全员广播） | `kafka`（两跳精准路由） | 对比变化 |
| :--- | ---: | ---: | :--- |
| 发送 / 收到 / 丢失 / 重复 | 6,000 / 6,000 / **0** / **0** | 6,000 / 6,000 / **0** / **0** | 均 100% 完整 |
| 端到端有效吞吐（msg/s） | 559.7 | 559.7 | 持平（受控 600 msg/s 稳态） |
| 投递阶段 Kafka 总消费量（3 节点合计） | **18,000**（每节点 6,000） | **6,000**（每节点 2,000） | **-66.7%**（3 节点理论极限 $1 - 1/N$） |
| Hop-1 共享组消费量（3 节点均摊） | — | 6,000（gw-1: 2,100 / gw-2: 2,200 / gw-3: 1,700） | $O(1)$ 水平均摊 |
| 无本地订阅者空转消费（`no_local_subscriber`） | **12,000（66.67%）** | **0（0.00%）** | **-100% 消除无效路由** |
| 投递阶段有效投递比（`delivered / consumed`） | **33.33%** | **100.00%** | **3.0× 提升** |
| 客户端端到端延迟 Min / P50 / P95 / P99（ms） | 10.61 / 174.03 / 235.52 / 249.63 | **5.15 / 156.74 / 223.18** / 277.55 | **P50 -9.9%，P95 -5.2%** |
| Prometheus Hop-1 P95 耗时（3 节点） | — | **7.11 – 7.73 ms** | 非阻塞 `whenComplete` 流水线 |
| Prometheus Hop-2 P95 耗时（3 节点） | — | **4.28 – 4.51 ms** | RingBuffer Lua + Netty 写 |
| 3 节点平均总 CPU / 平均峰值内存 | 164.34% / 472.4 MiB | 201.25% / 501.4 MiB | 见下方规模化分析 |

### 工程结论与规模化分析
1. **精准投递验证**：在 3 节点规模下，两跳路由将投递阶段 Kafka 消费量从 `18,000` 降至 `6,000`（**-66.7%**），无效本地过滤从 `66.67%` 降至 **`0.00%`**，有效投递比从 `33.33%` 提升至 **`100.00%`**；
2. **吞吐/延迟与 $N$ 节点拐点**：3 节点时两跳模式额外承担 1 次 Hop-1 转发与 Redis 路由查表，因此在极小规模（$N=3$）下总 CPU 略高（201% vs 164%），但在非阻塞异步位点提交优化后客户端 P50/P95 延迟仍优于广播组（156.7ms vs 174.0ms）。当集群横向扩展至 $N=10\text{–}50$ 节点时，广播模式的消费放大倍数呈 $O(N)$ 线性暴涨（无效过滤达 $90\%\text{–}98\%$），而两跳路由每条消息全集群开销恒定为 $O(1)$（1 次 Hop-1 + 实际订阅节点数 Hop-2）。

---

## 3. 实验 2：高并发“一订一退”竞态探测

### 实验设计
- 针对真实 3 节点集群 + Redis 7，由 16 个并发分组（每组 2 条订阅连接共连 `gateway-2`，发布端连 `gateway-1` 跨节点路由）在非持久化频道 `ephemeral:bench:race-*`（`persist=false`，避免自投兜底掩盖路由误删）上执行 **16 组 × 80 轮 = 1,280 次同 tick 并发 `holder.unsubscribe` + `other.subscribe` 角色互换**；
- 每轮双方 ACK 后由 `gateway-1` 发探针消息，超时后发确认探针并执行重订阅自愈探针，结束时对迟到消息重分类，仅将「双探针永久丢失且重订阅后恢复」记为确凿竞态命中；
- 断开全部连接后直接查询 Redis 7 `KEYS rg:route:{ephemeral:bench:race-*}*`，核验路由表残留。

### 实测对比数据

| 指标 | 对照组：`bench-naive-routing`（先查本地再 `SREM` 主路由） | 生产实现：连接级引用 Set + `{channel}` 双 Key Lua + 原子 `SubscriptionRegistry.compute` |
| :--- | ---: | ---: |
| 并发订退互换总次数 | 1,280 | 1,280 |
| 正常到达（`ok`） | 780 | **1,280** |
| 迟到 / 异常 / 不确定 | 0 / 0 / 0 | **0 / 0 / 0** |
| **确凿竞态命中（路由被误删）** | **500 次** | **0 次** |
| **真实静默丢消息率** | **39.06%** | **0.00%** |
| 断连后 Redis 路由表残留 Key 数 | 0 | **0** |

### 实测发现的隐蔽并发缺陷（已根治）
- 首次实跑生产方案时，黑盒探测在 1,280 次并发互换中捕获了 **1 次（0.08%）** 真实丢失。沿调用链排查定位到 `SubscriptionRegistry` 中 `channelToConnectors.computeIfAbsent(ch, ...).add(id)` 与 `unsubscribe` 的 `computeIfPresent(ch, ... -> set.isEmpty() ? null : set)` 存在经典 `ConcurrentHashMap` 孤儿 Set 竞态；
- 改为原子 `ConcurrentHashMap.compute()`（并补充 5,000 轮双线程单元测试回归门禁）后，实测 1,280/1,280 全部命中 **0 丢失、0 残留**。

---

## 4. 实验 3：慢消费者反压、Direct Memory 稳态与断线补发完整性

### 实验设计
- 通过原生 `node:net` 实现 RFC-6455 客户端连入 `gateway-2`，订阅 `session:exp3-slow-*` 接收 10 条预热帧确定 `lastSeq` 后调用 `socket.pause()` 冻结内核 TCP 读（触发 TCP Zero Window → Netty `ChannelOutboundBuffer` 突破 4 MiB 高水位）；
- 同节点 `gateway-2` 上另挂一条健康订阅连接监听 `session:exp3-fast-*`（验证无队头阻塞 / 连接隔离）；
- 由 `gateway-1` 向慢频道突发推流 **800 帧 × 45 KB ≈ 35.2 MiB**（同时向健康频道发送 160 帧），每 500ms 采集 `gateway-2` Prometheus 指标；
- 强制断开慢连接后切换至 `gateway-3` 携带 `lastSeq` 重订阅，校验 RingBuffer 全量补发与严格单调有序性；最后另向旁路频道灌入 1,250 帧触发异步裁剪并校验 `cursor_expired` 降级计数。

### 实测数据

| 观测维度 | 实测结果 |
| :--- | :--- |
| 突发推流总量 | 800 帧 × 45 KB = **35.2 MiB** |
| `relaygate_outbound_backpressure_dropped` 增量 | **556 帧**（显式 `ByteBuf.release()`，无泄漏） |
| `relaygate_netty_direct_memory_bytes`（压前 → 峰值 → 断连后） | **12.00 MiB → 16.00 MiB → 16.00 MiB**（稳态无爬升、无 OOM） |
| `jvm_buffer_memory_used_bytes{id="direct"}`（压前 → 峰值 → 断连后） | **12.69 MiB → 20.79 MiB → 20.79 MiB** |
| `jvm_memory_used_bytes{area="heap"}`（压前 → 峰值 → 断连后） | **163.00 MiB → 127.24 MiB → 137.24 MiB** |
| 同节点健康租户隔离（`gateway-2` 健康连接） | **160 / 160（100% 到达）**，P50 252ms / P99 333ms |
| 断连重连至 `gateway-3` 补发完整性（`lastSeq`） | **800 / 800（0 丢帧）**，`strictlyOrdered = true`，收到 `CAUGHT_UP` |
| 超窗降级验证（先捕获真实首帧 `evictedSeq=1798445219785000`，灌入 1,250 帧触发异步 Trim 后直查 Redis `ZCARD` 并带 `evictedSeq` 重订） | Redis `ZCARD=1,048`（$\le 1,200$ 裁剪阈值，证实已驱逐 >200 条旧帧），返回 `error(code=cursor_expired)`，`relaygate_replay_cursor_expired_total` +1 |

### 实测发现并根治的 2 个生产级缺陷
1. **大批量补发自反压丢帧与共享条带保护**：重连后 `gateway-3` 在 `lifecycleExecutor` 紧循环内一次性写出 800 × 45KB（35.2 MiB）补发帧，瞬间冲破自身 4 MiB 高水位导致健康客户端丢失 381 帧却仍收到 `CAUGHT_UP`。在 `ChannelWriteSupport.writeWithBackpressureDeadline` 增加非 EventLoop 整批共享总预算（3s）水位等待，且超时立即 `channel.close()` 防止卡顿连接阻塞条带或静默缺帧，补发完整性由 `419/800` 提升至 **`800/800（100%）`**；
2. **Redis Lua 5.1 16 位序号科学计数法截断**：校验补发单调性时发现同毫秒多帧 `seq` 重复，追踪到 Redis 内置 Lua 5.1 的 `tostring(1798443843220001)` 默认采用 `%.14g` 截断低位。改为 `string.format('%.0f', nextSeq)` 保留完整 53-bit 精度后实现 100% 严格单调递增。

---

## 5. 实验 4：优雅停机（`docker stop`）vs 暴力强杀（`SIGKILL`）

### 实验设计
- 持续推流期间（下游：`gateway-1` 发布 200 msg/s 至 10 个频道，10 条订阅连接落在 `gateway-2`；上行在途：`gateway-2` 发布 100 msg/s 至 5 个频道，由 `gateway-3` 订阅验证），于 `t = 3s` 分别对 `gateway-2` 执行：
  - **优雅停机**：`docker compose stop gateway-2`（发送 `SIGTERM`，触发 `SmartLifecycle` 停机：`NettyWebSocketServer` 停监听 → 广播 `RECONNECT` → 3s Drain → Kafka 消费者 `leaveGroup()` → `TopicSlotClaimer` Lua 原子释放 Redis 槽位）；
  - **暴力强杀**：`docker compose kill -s SIGKILL gateway-2`（立即终止进程，无 `RECONNECT`、无 `leaveGroup()`、无槽位释放）。
- 客户端收到 `RECONNECT` 或感知断连后自动携带 `lastSeq` 重连至 `gateway-3` 补发，同时每 250ms 轮询 Redis `GET rg:slot:<gw2ClaimedTopic>` 记录槽位精确释放时间。

### 实测对比数据

| 指标 | 优雅停机（`docker stop` / `SIGTERM`） | 暴力强杀（`SIGKILL`） | 对比结论 |
| :--- | ---: | ---: | :--- |
| 下游客户端收到 `RECONNECT` 控制帧 | **10 / 10（100%）** | **0 / 10（0%）** | 优雅停机主动通知平滑迁移 |
| 消费者迁移至 `gateway-3` + `CAUGHT_UP` 耗时 | P50 **296 ms** / P99 **309 ms** | P50 253 ms / P99 257 ms（TCP 立刻 EOF） | 均 ~300 ms 内完成切换 |
| **Redis 槽位释放 / 回收耗时（`rg:slot:rg.inst.2`）** | **4,567 ms**（3s Drain + 排空注销后 Lua 立即释放） | **24,951 ms**（死等 30s TTL 过期） | **快 5.5×** |
| **上行在途消息丢失（`gw-2` 发布 → `gw-3` 订阅）** | **0 / 309（0.00% 丢失）** | **9 / 300（3.00% 丢失）** | **Drain 窗口保障在途 0 丢失** |
| **故障窗口下游消息丢失（`gw-1` → 迁移 `gw-3`）** | **5 / 1,686（0.30%）** | **600 / 1,678（35.76%）** | **异常丢帧减少 99.2%** |

> **机理说明**：暴力强杀下，`gateway-2` 未能调用 Kafka `leaveGroup()`，其持有的 2/6 个 `rg.bus` 分区在 `session.timeout.ms` 期间停止消费，且未注销 Redis 路由表与 `rg.inst.2` 槽位，导致故障窗口期 35.76% 的跨节点流量滞留；而优雅停机通过 `RECONNECT` 主动迁移 + `NettyWebSocketServer.stop()` 先排空 `lifecycleExecutor` 注销 Redis 路由 + Kafka 即时 rebalance + `SmartLifecycle` 顺序释放槽位，将上行在途丢失降为 **0**、槽位回收缩短 **5.5 倍**、下游扰动降低 **99.2%**（优雅组剩余 5 帧为切换瞬间已路由至 `rg.inst.2` 的在途尾帧，待旧实例重建接管消费 `rg.inst.2` 后可继续落盘）。
>
> **实测与独立审查根治的生命周期缺陷**：首次执行 `docker compose stop` 时发现因 `KafkaGatewayConfig` 通过 `ObjectProvider<StringRedisTemplate>` 间接获取 Redis 模板，导致 Spring 销毁阶段先关闭 `LettuceConnectionFactory` 后再执行 `TopicSlotClaimer.close()` 从而释放失败，且 `docker-compose.yml` 缺少 `stop_grace_period`；独立审查进一步指出 `NettyWebSocketServer.stop()` 未等待 `lifecycleExecutor` 排空 `channelInactive -> onDisconnect` 任务即进入 `TopicSlotClaimer.stop()`。已全部根治：改为直接注入 `StringRedisTemplate`、`NettyWebSocketServer.stop()` 停线程组后先 `lifecycleExecutor.close()` 排空、`TopicSlotClaimer` 实现 `SmartLifecycle`（阶段 `Integer.MAX_VALUE - 200`）并配置 `stop_grace_period: 20s`。

---

## 6. 实测 Prometheus 指标快照（`gateway-3:8080/actuator/prometheus`）

```prometheus
relaygate_delivery_frames_total 2003.0
relaygate_delivery_latency_seconds_count 2003
relaygate_delivery_latency_seconds_sum 405.606
relaygate_frame_size_bytes_count{direction="inbound"} 32
relaygate_frame_size_bytes_count{direction="outbound"} 2003
relaygate_frame_size_bytes_sum{direction="outbound"} 407559.0
relaygate_kafka_hop1_latency_seconds_count 1522
relaygate_kafka_hop1_latency_seconds_sum 11.493838785
relaygate_kafka_hop2_latency_seconds_count 2003
relaygate_kafka_hop2_latency_seconds_sum 3.159419796
relaygate_netty_direct_memory_bytes 8.8080384E7
relaygate_outbound_backpressure_dropped 0.0
relaygate_replay_cursor_expired_total 1.0
relaygate_replay_frames_total 803.0
relaygate_replay_total 22.0
relaygate_slot_lease_healthy 1.0
```

---

## 7. 可直接提炼到简历的核心量化亮点

1. **消除集群广播放大**：设计基于 Redis 槽位租约与 Kafka 两跳精准路由（共享总线 `rg.bus` → 实例专属 `rg.inst.*`），3 节点实测将投递阶段 Kafka 消费量降低 **66.7%**（18,000 → 6,000）、有效投递比由 **33.3% 提升至 100%**、无效路由空转归零，非阻塞流水线优化后 Hop-1/Hop-2 P95 耗时控制在 **7.7 ms / 4.5 ms**，客户端端到端 P50 延迟降低 **9.9%**（174.0ms → 156.7ms）。
2. **根治高并发订阅竞态**：设计连接级引用 Set（`instanceId::connectorId`）+ `{channel}` Hash Tag 双 Key Lua 原子释放 + 本地 `ConcurrentHashMap.compute` 原子订阅索引，在 3 节点 + Redis 7 的 **1,280 次高并发“一订一退”压测**中将静默丢消息率由朴素 `check-local + SREM` 方案的 **39.06%（500 次命中）压降至 0.00%**，断连后 Redis 路由表 **0 残留**。
3. **堆外内存稳态与断线无损续传**：基于 Netty 高低水位线反压 + 显式 `ByteBuf.release()` 防护与补发水位节流，在慢消费者 TCP 停读并发灌入 **35.2 MiB（800 × 45KB）** 突发流时安全丢弃 **556 帧**，Netty Pooled Direct Memory 稳定锁定 **12–16 MiB**（无 OOM / 无泄漏），同节点健康连接 100% 无阻塞，重连携 `lastSeq` 经 Redis ZSet+Hash+Lua RingBuffer 实现 **800/800 严格单调无损补齐**，超窗自动触发 `cursor_expired` 降级 MySQL 冷回源。
4. **优雅停机与故障自愈**：基于 Spring `SmartLifecycle` 严格分阶段停机（停监听 → 广播 `RECONNECT` → 3s Drain → 排空 `lifecycleExecutor` 路由注销 → Kafka `leaveGroup` → Redis Lua 释放槽位），对比 `SIGKILL` 强杀实测将上行在途丢失从 **3.00%（9/300）降至 0.00%（0/309）**、Redis 槽位回收耗时从 **25.0s 缩短至 4.6s（快 5.5×）**、下游故障窗口扰动减少 **99.2%**（600 帧 → 5 帧），消费者 **100%** 在 **309ms（P99）** 内平滑迁移补发。
