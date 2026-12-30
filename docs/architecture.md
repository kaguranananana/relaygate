# RelayGate 架构设计文档

## 1. 核心设计原则（Day-1 边界）

1. **Pure Pipe（纯管道）**：Gateway 不解析业务 `payload`，不承担业务状态机，仅依赖外层 `WSEnvelope` 传输字段完成路由、缓冲、去重、补发与 ACK 协调。
2. **热冷严格分离**：热路径（Netty → MessageBus → RingBuffer → Netty）零同步 DB IO；MySQL 仅位于控制面冷路径（权限真源、事件批量归档、`cursor_expired` 超窗回源）。
3. **不变量沉入类型层**：`ChannelName` 构造期强制校验命名空间白名单且禁止 `{` / `}` 与空白字符，确保 `{channel}` Hash Tag 在 Redis 分片/集群下永远落于单槽位，支撑双 Key Lua 原子操作。
4. **可切换总线策略**：通过 `MessageBus` 接口区分 `local`（单机低内存个人自用模式，无 Kafka）、`kafka-broadcast`（全员广播对照模式）与 `kafka`（多实例两跳精准路由集群模式）。

## 2. 传输层与可靠性设计

### 2.1 Netty 接入、反压与 Direct Memory 防护
- Linux 自适应 `Epoll` / macOS `NIO`，启用 `TCP_NODELAY`；
- 每次出站写统一经 `ChannelWriteSupport` 检查 `channel.isActive()` 与 `channel.isWritable()`；
- 超出高水位线时显式调用 `frame.release()` 防止 `ByteBuf` 引用泄漏，并节流告警避免日志风暴；
- 大批量 RingBuffer 补发在非 EventLoop 线程使用整批共享超时预算等待可写水位（`writeWithBackpressureDeadline`），超时则关闭连接并依赖后续重连，防止静默丢帧或阻塞共享条带；
- 入站通过单连接无锁令牌桶 `ConnectionTokenBucket` 限流（超限回 `rate_limited`，豁免 `PING`/`ACK`）；
- `AckTracker` 使用 Netty `HashedWheelTimer` 管理有界 ACK 重传（受 `maxPending` 上限约束）。

### 2.2 优雅停机（RECONNECT + Drain + 槽位释放）
1. 关闭 `serverChannel`，停止接收新连接；
2. 遍历所有活跃连接写入 `RECONNECT` 帧，flush 后延迟 `shutdown-drain-millis` 关闭连接（允许在途上行帧排空）；
3. `allChannels.newCloseFuture().await(...)` 等待收敛后关闭 EventLoopGroup；
4. 排空 `lifecycleExecutor` 中在途的 `channelInactive` 路由注销任务；
5. 由 `TopicSlotClaimer`（`SmartLifecycle`，直接注入 `StringRedisTemplate`）执行 Lua 校验 owner 后原子释放 Redis 实例槽位，确保在 Redis 连接关闭前完成释放。

### 2.3 Redis ZSet + Hash + Lua Ring Buffer
- ZSet（`rg:rb:{channel}`）存 `member=messageId, score=seq`，Hash（`rg:rb:{channel}:body`）存序列化记录；
- `APPEND_IF_ABSENT` Lua 脚本原子实现 `ZSCORE` 幂等判重 + 写入 + `PEXPIRE`；
- `RedisPerChannelSeqGenerator` 使用 `string.format('%.0f', nextSeq)` 格式化 16 位毫秒序号，避免 Lua 5.1 默认科学计数法截断低位；
- 超出 `maxRecords + trimThreshold` 时通过单线程异步执行器 + 分布式锁 + `TRIM` Lua 脚本分批裁剪，避免大 Key 同步阻塞 Redis；
- `replay(channel, lastSeq)` 检测 `lastSeq < earliestSeq` 时抛出 `CURSOR_EXPIRED`，触发客户端降级调用控制面 MySQL 回源。

## 3. 多实例 Kafka 两跳精准路由（`kafka` 模式）

- **非阻塞发布隔离**：`MessageBus.publish` 返回 `CompletableFuture<Void>`；`KafkaMessageBus` 将 Producer 发送卸载至有界 `publishAffinityExecutor` 并限制 `max.block.ms=500ms`，避免阻塞 Netty EventLoop，WS 入口回传 `PUBLISH_ACK` / `ERROR(ackId)`。
- **两跳拓扑**：Hop-1 由共享消费组 `rg-bus-router` 消费 `rg.bus`，查 Redis 路由表并生成权威 `seq` 后转发至目标实例专属 Topic `rg.inst.*`；Hop-2 由持有对应槽位租约的网关消费投递并写 RingBuffer。
- **连接级引用与双 Key Lua**：`ChannelInstanceRoutingService` 以 `{instanceId}::{connectorId}` 引用 Set 配合 `{channel}` Hash Tag 双 Key Lua 原子增删路由，辅以弃置 Topic 僵尸路由巡检，防止并发“一订一退”误删与宕机残留。
- **分区级滑动水位批提交（默认 `commit-strategy: watermark`）**：基于 `BatchConsumerAwareMessageListener` + `AckMode.MANUAL` + `asyncAcks=false`，按时间窗/批量阈值推进连续已确认水位；支持分区高/低水位 pause/resume 反压；队头失败时先提交确认前缀再 `consumer.seek` 回拨并用分区 `epoch` 栅栏屏蔽过期回调。保留 `commit-strategy: spring-async` 作为可配置回退开关（参数见 [PROJECT_STATUS.md](PROJECT_STATUS.md#3-kafka-提交策略与回退开关)）。
- **控制面独立冷归档**：`relaygate-control` 可启用独立消费组 `rg-control-archiver`，消费 Hop-1 已定序的 `rg.inst.*` 持久化事件并 `INSERT IGNORE` 幂等落 MySQL，与 Daemon `EventBatch` 互补缩小归档空洞。
