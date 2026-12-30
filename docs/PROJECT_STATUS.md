# RelayGate 项目状态

最后更新：2026-12-30 | 当前分支：`main`

本文汇总已落地的模块能力、部署形态、以及唯一的验证与压测脚本入口。**产品边界见[产品定位与技术研究方向](PRODUCT.md)，架构设计见[架构设计](architecture.md)。** 个人自用与本机集群实验分开验收，不将历史本机回环数据作为当前生产容量或性能承诺。

## 已完成能力

- **M0 & M1（协议与单机闭环）**
  - `relaygate-protocol`：强类型 `ChannelName`（构造期白名单 + 禁 `{}` Hash Tag 防护）、`WSEnvelope`、`WSFrameType`、`TransportErrorCode`、`WSEnvelopeCodec`。
  - `relaygate-gateway`：Netty WS Server（单向心跳 + `RECONNECT` + Drain 优雅停机）、`ChannelWriteSupport`（高低水位反压 + 显式 `release()`）、`ChannelAffinityExecutor`、`RedisRingBufferService`（ZSet + Hash + Lua 脚本）、`MessageRouter`、`AckTracker`、`JwtTokenService`、`GatewayHttpController`。
  - `relaygate-daemon` & `web-console/index.html`：单机端到端闭环。
- **M2（多实例路由与控制面冷路径）**
  - **Kafka 三模式总线 & 两跳精准路由**：支持 `local` / `kafka-broadcast` / `kafka`（公共总线 `rg.bus` 同 Group 均摊 → 实例 Topic `rg.inst.*` 精准投递）；第一跳/第二跳亲和线程池隔离；发送确认后才推进消费位点。
  - **Redis `SETNX + PEXPIRE` 槽位租约与失活栅栏**：`TopicSlotClaimer` 后台定时 Lua 校验 owner 续租 + `SmartLifecycle` 优雅退出 Lua 释放；租约永久丢失时立即栅栏停止 Hop-1/Hop-2 消费者，防止分区瓜分。
  - **并发“一订一退”路由保护 & 崩溃自愈**：`ChannelInstanceRoutingService` 采用连接级引用 Set（`{instanceId}::{connectorId}`）+ `{channel}` Hash Tag + 双 Key Lua 原子释放；空订阅懒清理与弃置 Topic 僵尸路由巡检通过同一双 Key Lua 清除残留；空路由/Redis 异常时 `persist=true` 自投本机实例 Topic 兜底落 RingBuffer。
  - **非阻塞 Netty 帧处理与冷缓存保序**：L1 Caffeine + L2 Redis + Control HTTP 旁路鉴权（瞬时 5xx 不写入负缓存，冷缓存同连接 `DATA` 帧严格 FIFO 保序）。
  - **`relaygate-control`（MySQL 8 冷路径）**：设备/会话归属权真源（防跨用户覆盖劫持 + 禁用无密钥自签 admin）、`X-Internal-Secret` 保护的 ACL 校验与 Redis 旁路预热、Daemon `EventBatch` JDBC `INSERT IGNORE` 幂等批写（`MEDIUMTEXT`）、JWT + ACL 保护的 `cursor_expired` 游标分页冷回源 API 及 H5 自动降级。
- **M3（可观测性与核心可靠性修复）**
  - **Prometheus 可观测性**：`GatewayMetrics` 暴露服务端投递延迟直方图（`relaygate.delivery.latency`，服务端投递计时，非客户端端到端延迟）、两跳耗时与分段拆解（`hop1` / `hop2`、`consume_wait` / `queue_wait` / `route_lookup` / `seq_gen` / `forward_wait`）、Redis RingBuffer 与 Netty 写耗时、入出站帧大小分桶、补发/超窗计数、EventLoop 待处理任务、线程池队列及 Netty Pooled Direct Memory 指标；查询与面板见 [deploy/promql-queries.md](../deploy/promql-queries.md) 和 [deploy/grafana-dashboard.json](../deploy/grafana-dashboard.json)。
  - **已修复的关键并发与生命周期问题**：
    1. `SubscriptionRegistry` 中 `computeIfAbsent().add()` 与 `computeIfPresent() -> null` 的孤儿 Set 竞态改为原子 `compute()`；
    2. `BusRouterConsumer` 亲和线程内同步 `.get()` 改为非阻塞 `.whenComplete()` 回调；
    3. `ChannelWriteSupport.writeWithBackpressureDeadline` 对大批量 RingBuffer 补发增加整批共享超时预算等待与超时关闭；
    4. `RedisPerChannelSeqGenerator` 使用 `string.format('%.0f', nextSeq)` 避免 Lua 5.1 科学计数法截断 16 位毫秒序号；
    5. `NettyWebSocketServer.stop()` 排空 `lifecycleExecutor` 后再由 `TopicSlotClaimer`（`SmartLifecycle`，直接注入 `StringRedisTemplate`）Lua 释放槽位，`docker-compose.yml` 配置 `stop_grace_period: 20s`。
- **M4（公网部署编排与口令护栏）**
  - **多节点编排（[deploy/docker-compose.prod.yml](../deploy/docker-compose.prod.yml) & [deploy/nginx.conf](../deploy/nginx.conf)）**：`Nginx`（`least_conn` 反代 WS + 托管 H5 + `403` 屏蔽 `/internal/`）+ `2 × Gateway`（`bus-mode=kafka`）+ `Kafka KRaft` + `Redis 7` + `MySQL 8` + `relaygate-control`。
  - **公网访问口令护栏与会话列表 API**：`ControlProperties` 支持 `access-passcode`（非空时对 `/api/v1/auth/token` 做常量时间口令校验）；新增 `GET /api/v1/sessions`（归属权隔离）与 [ControlPasscodeAuthTest.java](../relaygate-control/src/test/java/io/relaygate/control/ControlPasscodeAuthTest.java)。
  - **手机 H5 与 Daemon**：支持移动端适配、口令登录持久化、设备/会话抽屉、按 `runId` 聚合的流式输出卡片、心跳保活、断线重连与 MySQL 冷回源。
- **M5（原会话接续与 Kafka 滑动水位批提交）**
  - **桌面原会话接续与可靠指令状态机**：`SessionBindingStore` 按 `(source, nativeSessionId)` 1:1 绑定（禁止按标题匹配）；`ProjectAuthorization` 白名单校验；`CommandExecutionTracker` 持久化 `(relaygateSessionId, clientRequestId)` 生命周期并防重复入队/执行；`CodexDesktopSessionBridge`、`AntigravityDesktopSessionBridge` 与 [scripts/sidecar/relaygate-agy-bridge.mjs](../scripts/sidecar/relaygate-agy-bridge.mjs) 配合 `DesktopContentSanitizer` 脱敏透传；`ControlSchemaMigrator` 幂等补齐 `rg_session.source` / `native_id`。
  - **Kafka 分区级滑动水位批提交**：`PartitionOffsetWatermarkTracker`、`WatermarkCommitCoordinator`、`WatermarkIdleEventDispatcher` 基于 `BatchConsumerAwareMessageListener` + `AckMode.MANUAL` + `asyncAcks=false`，按时间窗/批量阈值推进连续已确认水位；分区高/低水位暂停与恢复反压；队头失败时先提交确认前缀再 `consumer.seek` 回拨与 `epoch` 栅栏屏蔽过期回调。
- **M5+（常驻稳定性与网关加固）**
  - **Daemon 常驻续期与补发**：`LocalAgentDaemon` 新增定时 Token 续期（带防抖）与 `401` 自动刷新，追踪 `daemon:<nodeId>` 游标并在重连时携带 `lastSeq` 补发断网期指令与入站去重；`EventBatchArchiver` 新增 `401` 刷新重试、瞬时故障退避及停机排空。
  - **非阻塞发布隔离 + 回执**：`MessageBus.publish` 返回 `CompletableFuture<Void>`；`KafkaMessageBus` 经有界 `publishAffinityExecutor` 卸载发布并收紧 `max.block.ms=500ms`；WS 入口回传 `PUBLISH_ACK` / `ERROR(ackId)`，HTTP `/api/v1/publish` 映射 `429/503/504`。
  - **Kafka 独立消费组冷归档**：`relaygate-control` 新增 `rg-control-archiver`（`relaygate.control.kafka-archive.enabled`），消费 Hop-1 已定序的 `rg.inst.*` 持久化事件 `INSERT IGNORE` 幂等落 MySQL。
  - **传输防护**：新增单连接无锁令牌桶 `ConnectionTokenBucket`（超限回 `rate_limited`、豁免 `PING`/`ACK`）、Linux `Epoll` / macOS `NIO` 自适应 + `TCP_NODELAY(true)`、`AckTracker` 切换 Netty `HashedWheelTimer` + `maxPending` 上限。

## 个人自用轻量部署

- **编排文件**：[deploy/docker-compose.personal.yml](../deploy/docker-compose.personal.yml) + [deploy/nginx.personal.conf](../deploy/nginx.personal.conf)。单 Gateway（`RELAYGATE_BUS_MODE=local`，无 Kafka）+ Control + Redis + MySQL + Nginx，复用既有 `mysql_data` / `redis_data` 卷。
- **本机启动**：云主机地址、口令与授权目录保存在本机未入库的 `~/.relaygate/cloud.env`（`chmod 600`），[scripts/start-daemon.sh](../scripts/start-daemon.sh) 启动时自动加载并探测本机 Antigravity Sidecar（`~/.relaygate/sidecar.token` / `127.0.0.1:18765`）。
- **个人手机端能力**：支持选择引擎、模型、推理强度与授权项目目录；长对话 WS 16,000 字符安全分片与历史分页；受管任务打断与排队撤回。

## 验证与压测入口

本节集中保留仓库内所有压测与验证脚本入口、关键配置开关及口径边界。

### 1. 环境与隔离编排

- **标准 3 节点集群**：`deploy/docker-compose.yml`（`3 × Gateway + Kafka KRaft + Redis 7 + MySQL 8 + Control + Prometheus`）。
- **隔离实验集群**：`deploy/docker-compose.agent-infra.yml`，建议使用独立项目名 `rg-ai`；仅绑定 `127.0.0.1`（Gateway HTTP `18080/18082/18083`、WS `18090/18092/18093`、Control `18081`、Redis `16379`、MySQL `13306`、Kafka `19092`），每网关配置 `2C / 1GiB`。
- **原始结果目录**：`scripts/results/`（被 `.gitignore` 忽略，复跑不会污染 Git 工作区）。
- **清理命令**：
  ```bash
  docker compose -f deploy/docker-compose.yml down -v
  docker compose -p rg-ai -f deploy/docker-compose.agent-infra.yml down -v
  ```

### 2. 测试与压测脚本清单

| 脚本路径 | 用途与关键测试方法 | 常用参数 / 前置说明 |
| --- | --- | --- |
| `scripts/verify-cluster-m2.mjs` | 3 节点集群基础端到端闭环验证 | 配合 `deploy/docker-compose.yml` 运行 |
| `scripts/verify-agent-e2e.mjs` | 跨节点受管 Agent E2E（ACL 隔离、伪造审批拒绝、Shell/Codex/Antigravity） | 配合 `rg-ai` 集群；提示词应限定不调用工具 |
| `scripts/bench/run-all.mjs` | 批量执行 `exp1`–`exp4` 四组对照实验 | 内部调度下方 4 个 `exp*.mjs` 脚本 |
| `scripts/bench/exp1-broadcast-vs-twohop.mjs` | `kafka-broadcast` vs `kafka` 两跳路由对照 | 切换模式前需重建 Kafka Topic 与清理 Redis（仅限可丢弃的隔离实验环境） |
| `scripts/bench/exp2-sub-unsub-race.mjs` | 并发“一订一退”路由竞态探测 | 使用 `persist=false` 非持久化频道避免自投掩盖误删 |
| `scripts/bench/exp3-backpressure-directmem.mjs` | 慢消费者 TCP 停读反压、Direct Memory 趋势与断线补发 | 通过原生 `node:net` RFC-6455 `socket.pause()` 触发零窗口 |
| `scripts/bench/exp4-graceful-vs-sigkill.mjs` | `docker stop`（`SIGTERM`）vs `SIGKILL` 迁移与槽位释放对比 | 轮询 `rg:slot:*` 并校验在途上行与迁移补发 |
| `scripts/bench/agent-infra-stream.mjs` | 强制跨节点（`pubGw !== subGw`）流式延迟/吞吐压测 | `--tag`、`--round`、`--streams`、`--seconds`、`--hz`、`--payload-bytes`、`--bus-mode`（`kafka` / `kafka-broadcast`）、`--tick-bucket-ms` |
| `scripts/bench/agent-infra-conn-capacity.mjs` | 单节点长连接建连、保活与活跃流叠加压测 | `--tag`、`--target`、`--hold-sec`；高连接数建议在同 Docker 网桥内直连 |
| `scripts/bench/agent-infra-slow-clients.mjs` | 固定总负载下按停读比例隔离压测 | 观察健康会话延迟、反压丢弃与堆外内存回落 |
| `scripts/bench/agent-infra-recovery-reconnect.mjs` | 窗口内补发与实时流交叠、`cursor_expired` 冷回源、归档未追平检测与批量重连 | 校验缺失、重复与去重后有序性；冷归档由实验手工写入，不证明独立 Kafka 归档全链路 |
| `scripts/bench/agent-infra-command-faults.mjs` | 4 窗口可靠指令故障注入（断连对账、回执丢失、Daemon SIGKILL、并发连点与桌面并发发言、Sidecar 离线/脱敏） | `--tag`；依赖隔离状态目录；模拟原生 Codex 和 agentapi，非真实模型执行 |
| `scripts/bench/agent-infra-sustained-chaos.mjs` | 长稳态混合混沌（健康流 + 停读慢消费 + 周期重连 + 中途网关停机重启 + 超窗冷回源） | `--tag`、`--duration-sec`、`--streams`、`--slow-ratio`、`--slow-payload-bytes`、`--hz`、`--bus-mode`；连续游标不代表网页端 |

### 3. Kafka 提交策略与回退开关

当前默认 `relaygate.kafka.commit-strategy: watermark`（见 [KafkaRoutingProperties.java](../relaygate-gateway/src/main/java/io/relaygate/gateway/config/KafkaRoutingProperties.java) 与 [application.yml](../relaygate-gateway/src/main/resources/application.yml)）。如需对照或零改码回退至 Spring 异步 ACK 方案，可调整环境变量：

- `RELAYGATE_KAFKA_COMMIT_STRATEGY=spring-async`（回退为 Spring Kafka `AcknowledgingMessageListener` + `asyncAcks=true`）
- `RELAYGATE_KAFKA_ACK_MODE=MANUAL` 或 `MANUAL_IMMEDIATE`（默认 `MANUAL`）
- `RELAYGATE_KAFKA_POLL_TIMEOUT_WHILE_PAUSED_MILLIS=5`（Spring 默认暂停轮询超时为 `100` ms）

### 4. 压测口径与适用边界

- **本地回环非生产承诺**：仓库中的多节点压测与故障演练均在本机 macOS Apple M4 / Docker Desktop 隔离回环环境执行，不代表公网生产容量、真实跨机网络延迟或 SLA。
- **消费记录 ≠ 端到端收益**：消费记录与消费次数受订阅拓扑影响，不能据此推断端到端延迟、系统吞吐或总体成本收益。
- **环境噪声与代理限制**：单机压测高负载下易受宿主机调度抖动影响，分析长尾时需同时核对发压端调度偏差（`schedP99`）、Kafka Lag 与容器 CPU 限流；单机高连接数压测经由 macOS `vpnkit` 端口代理会受限，需在同 Docker 网桥内直连网关容器。
- **公平对照前提**：在可丢弃的隔离实验环境中，每次切换总线模式或提交策略前须重建 Kafka Topic、清理 Redis 并做预热；禁止提前 ACK 或绕过持久化以换取延迟数字。
- **桌面调研边界**：[DESKTOP_OBSERVATION.md](DESKTOP_OBSERVATION.md) 记录的独立试验仅用于确认桌面协议读写能力，不作为性能基准。

## 后续可选演进

- [ ] **产品体验增强**：锁屏真推送 Webhook（Bark / 飞书 / Telegram，任务完成去重推送并一键跳回 H5）。
- [ ] **HTTPS / 域名接入**：绑定备案域名与 TLS 证书支持 `https://` 与 `wss://`。
- [ ] **真机长期验收**：蜂窝弱网、锁屏与休眠恢复等场景的持续实测。
