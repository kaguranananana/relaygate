# RelayGate 项目状态

最后更新：2026-12-28 | 当前分支：`main` | 最新基准：`M2 完成`

## 已完成与实测验证

- **M0 & M1（已完成，推送至 `kaguranananana/relaygate` Private）**
  - `relaygate-protocol`：强类型 `ChannelName`（构造期白名单 + 禁 `{}` Hash Tag 防护）、`WSEnvelope`、`WSFrameType`、`TransportErrorCode`、`WSEnvelopeCodec`。
  - `relaygate-gateway`：Netty WS Server（单向心跳 + `RECONNECT` + Drain 优雅停机）、`ChannelWriteSupport`（高低水位反压 + 显式 `release()`）、`ChannelAffinityExecutor`、`RedisRingBufferService`（ZSet + Hash + 3 段 Lua 脚本）、`MessageRouter`、`AckTracker`、`JwtTokenService`、`GatewayHttpController`。
  - `relaygate-daemon` & `web-console/index.html`：单机端到端闭环。
- **M2（已完成并通过全套单测、3 节点真实集群 E2E 与 2 轮独立代码审查）**
  - **Kafka 三模式总线 & 两跳精准路由**：支持 `local` / `kafka-broadcast`（M3 压测对照组）/ `kafka`（公共总线 `rg.bus` 同 Group 均摊 → 实例 Topic `rg.inst.0..N` 精准投递）；第一跳/第二跳亲和线程池隔离；`asyncAcks=true` + 发送 Future 完成后才提交位点（瞬时失败不跳过位点）。
  - **Redis `SETNX + PEXPIRE` 槽位租约与失活栅栏**：`TopicSlotClaimer` 后台定时 Lua 校验 owner 续租 + 优雅退出 Lua 释放；租约永久丢失时立即栅栏停止 Hop-1/Hop-2 消费者，防止分区瓜分。
  - **并发“一订一退”竞态根治 & 崩溃自愈**：`ChannelInstanceRoutingService` 采用连接级引用 Set（`{instanceId}::{connectorId}`）+ `{channel}` Hash Tag + 双 Key Lua 原子释放（先 SADD 副 Key 再 SADD 主 Key，失败仅回滚自身成员）；崩溃接管扫描 + Hop-2 空订阅懒清理通过同一把双 Key Lua 清除僵尸成员；空路由/Redis 异常时 `persist=true` 自投本机实例 Topic 兜底落 RingBuffer。
  - **非阻塞 Netty 帧处理与冷缓存保序**：拆薄 `GatewayProperties` / `GatewayWebSocketFrameHandler` + `SubscriptionSessionService`，全仓库单文件均控制在 ~300 行以内；L1 Caffeine + L2 Redis + Control HTTP 旁路鉴权（瞬时 5xx 不写入负缓存，冷缓存同连接 `DATA` 帧严格 FIFO 保序）。
  - **`relaygate-control`（MySQL 8 冷路径）**：设备/会话归属权真源（防跨用户覆盖劫持 + 禁用无密钥自签 admin）、`X-Internal-Secret` 保护的 ACL 校验与 Redis 旁路预热、Daemon `EventBatch` JDBC `INSERT IGNORE` 幂等批写（`MEDIUMTEXT`）、JWT + ACL 保护的 `cursor_expired` 游标分页冷回源 API 及 H5 自动降级。
  - **Docker Compose 3 节点集群**：`deploy/docker-compose.yml`（3×Gateway + Kafka KRaft + Redis 7 + MySQL 8 + Control + Prometheus）及 `scripts/verify-cluster-m2.mjs`。
  - **已执行验证**：
    - `mvn test` 全 5 模块 `BUILD SUCCESS`，**19/19** 绿（含 16 线程并发订阅退订竞态、TTL 租约自愈与栅栏、崩溃僵尸清理、Hop-1/Hop-2 失败不提交位点、5xx 不负缓存、冷缓存保序、MySQL 控制面鉴权/防劫持/批写/冷回源测试）；
    - 真实 Docker 3 节点集群 `scripts/verify-cluster-m2.mjs` **6/6** 全绿。

## 下一步里程碑

- [ ] **M3**：Prometheus 指标完善（TTFT、帧大小分桶、两跳耗时）+ 4 组自动化压测与故障/竞态演练并输出可复现对比报告。
- [ ] **M4**：轻量云主机部署自用 + README 演示图与最终文档收尾。
