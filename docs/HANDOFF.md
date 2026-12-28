# RelayGate Handoff（交接上下文与实施蓝图）

## 1. 背景与定位

- **目标**：构建面向 **Agent Infra / Java 后端** 求职与个人日常自用的硬核开源精简版双向实时 WebSocket 网关，用于替代简历中的营销抽奖项目，与用户的 `Trivae`（Python AI Agent + gVisor 沙箱）和 OpenClaw 开源 PR 形成统一的 Agent Infra 画像。
- **个人日常自用场景**：云主机常驻 RelayGate，本机 Mac/Linux 挂 `relaygate-daemon` 主动外连（无需公网 IP/内网穿透），手机浏览器打开 `web-console` 实时对话操控本地 CLI Agent（Claude Code / Codex / Shell），支持弱网切网 `lastSeq` 自动补字、远程审批与中断。
- **工作原则**：严格遵守 `/Users/anontokyo/Downloads/Project/Learn/eng-kit/core/PRINCIPLES.md`（对齐 → 定案 → 执行；跨模块先用 `clean-feature` 核对验收标准；排障先用 `root-cause-fix`；交付前按 `REVIEW.md` 用 `code-review` 审查；所有结论基于真实运行与压测证据）。

## 2. 参考源码对照索引（`/Users/anontokyo/Downloads/Project/Learn/java-ks/ws-gateway`）

> 仅吸收架构思想与并发根因解法，严禁拷贝任何 `com.kuaishou.*` 内部依赖。

| 核心机制 | 参考实现路径（位于 `../java-ks/ws-gateway/`） | RelayGate 对应位置 & 改进点 |
| --- | --- | --- |
| 整体协议与纯管道边界 | `docs/ws_gateway_service_design_v1.md`<br>`docs/ws_gateway_transport_binding_protocol_v1.md` | `relaygate-protocol/`（已落地 `ChannelName` 强类型防 `{}`） |
| Netty 反压 & 优雅停机 | `.../api/ws/netty/ChannelWriteSupport.java`<br>`.../api/ws/netty/ChannelRegistry.java`<br>`.../api/ws/netty/NettyWebSocketServer.java` | `relaygate-gateway/.../netty/`（M1 已落地） |
| Redis ZSet+Hash Lua RingBuffer | `.../runner/redis/RedisRingBufferService.java`<br>`.../runner/redis/KsRedisSortedSetClient.java` | `relaygate-gateway/.../buffer/RedisRingBufferService.java`（M1 已落地，M2 需补充真实 Redis 集成测试） |
| **M2：槽位认领（改进原版 TODO）** | `.../runner/routing/TopicSlotClaimer.java` | 原版无 TTL，`kill -9` 后槽位残留；**RelayGate M2 必须做成 `SETNX + PEXPIRE` + 后台心跳续租 + Lua 校验 owner 续租/释放** |
| **M2：两跳精准路由 + 自投兜底** | `.../runner/kafka/GatewayKafkaConsumer.java`<br>`.../runner/kafka/DeliveryKafkaConsumer.java` | 第一跳同 ConsumerGroup 均摊消费公共总线 → 查 Redis 路由表 → 转发至实例 Topic；路由表空/Redis 异常时对 `persist=true` 消息自投本机实例 Topic 兜底；第一跳/第二跳独立 `ChannelAffinityExecutor` 线程池隔离 |
| **M2：并发一订一退竞态根治** | `.../runner/routing/ChannelInstanceRoutingService.java`<br>`.../runner/redis/KsRedisSetClient.java` | 副本引用 Set 存连接级 `{instanceId}::{connectorId}`；订阅顺序**先 SADD 副本集再 SADD 主路由**；退订走**双 Key Lua**（SREM 自身 → SCARD==0 才 SREM 主路由）；依赖 `{channel}` Hash Tag |
| **M3：压测与黑盒竞态探测范式** | `scripts/ws-e2e-bench.mjs`<br>`scripts/sub-unsub-race-e2e.mjs` | 复刻并精简为 `scripts/` 下 4 组自动化对照实验脚本 |

## 3. M2 待办清单（下一阶段首要任务）

1. **Redis 集群路由与槽位续租**（`relaygate-gateway/.../routing/`）
   - `TopicSlotClaimer`：启动从配置的 Topic 池抢占空闲槽位（`SETNX + PEXPIRE`），后台定时 Lua 校验 owner 续租，停机 Lua 校验 owner 释放。
   - `ChannelInstanceRoutingService`：连接级 `instanceId::connectorId` 副本引用 Set + `{channel}` 主路由 Set + 双 Key Lua `RELEASE_ROUTE_REFERENCE` + subscribe/unsubscribe/disconnect 生命周期挂点（register 失败须拒绝 SUBSCRIBE，deregister 失败仅告警）。
2. **Kafka 两跳精准路由**（`relaygate-gateway/.../kafka/`）
   - 实现 `KafkaMessageBus`（按 `channel` 分区发公共总线 Topic）；
   - `BusRouterKafkaConsumer`（第一跳，固定 ConsumerGroup，独立 `routeAffinityExecutor`，查路由表转发到实例 Topic，含 persist 自投兜底）；
   - `InstanceDeliveryKafkaConsumer`（第二跳，消费本机认领的实例 Topic，复用 `deliveryAffinityExecutor` + `MessageRouter#route`）；
   - 支持配置切换 `relaygate.bus-mode=local|kafka`（压测对照还需支持 `kafka-broadcast` 基线模式以便和两跳路由跑实测对比）。
3. **轻量控制面（`relaygate-control` + MySQL 8）**
   - 建表 DDL（`rg_node`、`rg_session`、`rg_session_event` 含 `(session_id, message_id)` 唯一键与 `(session_id, seq)` 联合索引）；
   - 设备/会话归属权鉴权接口 + Gateway 侧 Redis 旁路缓存；
   - Daemon `POST /api/v1/events/batch` JDBC 批写幂等落库；
   - `GET /api/v1/sessions/{id}/events?afterSeq=...&limit=...` 游标分页回源接口，配合 H5 在收到 `cursor_expired` 时自动降级拉取。
4. **Docker Compose 3 节点集群**（`scripts/docker/docker-compose.yml`）
   - 一键拉起 3 个 Gateway 实例 + Kafka (KRaft) + Redis 7 + MySQL 8 + Prometheus。

## 4. M3 必跑的 4 组实测对照实验（简历数据真源）

1. **全员广播 vs 两跳精准路由**：3 节点集群下对比 CPU、无效反序列化流量、端到端 P50/P99 延迟与 100% 投递完成率。
2. **高并发「一订一退」黑盒竞态探测**：实例级路由复现静默丢消息 vs 连接级 + 双 Key Lua 0 丢失（用 `ephemeral:*` 非持久化通道避免自投兜底掩盖）。
3. **慢消费者反压防 Direct Memory OOM**：关闭反压复现堆外内存打爆 vs 开启高低水位反压堆外内存封顶稳态 + 零 ByteBuf 泄漏。
4. **持续推流中 `SIGTERM` 滚动重启**：直接 kill 丢帧 vs `RECONNECT` + Drain 窗口 + RingBuffer 续传 0 丢失。
