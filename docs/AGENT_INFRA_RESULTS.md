# RelayGate Agent Infra 三阶段实施与实测报告

基准提交：`0886c7e` | 执行日期：2026-12-29 | 环境：本机隔离回环集群（`rg-ai`，未修改任何现有桌面会话与云端资源）

## 0. 测试环境与隔离方式

- **宿主机**：macOS 26.6.2 (`25G83`) / Apple M4 (10 Core) / 16 GiB RAM
- **运行时**：Java 17.0.18 (Microsoft) / Maven 3.9.14 / Node.js v26.12.1 / Spring Kafka 3.2.5
- **Docker**：Docker Desktop 29.3.1 / Docker Compose v5.1.0（VM 10 CPUs, 8.22 GB RAM）
- **本机 Agent CLI**：`codex-cli 0.172.0`、`agy 1.6.4`
- **集群编排**：独立项目名 `rg-ai`，文件 [deploy/docker-compose.agent-infra.yml](../deploy/docker-compose.agent-infra.yml)，仅绑定 `127.0.0.1`（Gateway HTTP `18080/18082/18083`、WS `18090/18092/18093`、Control `18081`、Redis `16379`、MySQL `13306`、Kafka `19092`），每个 Gateway 固定 `cpus: "2.0"`、`mem_limit: "1024m"`。
- **原始数据目录**：`scripts/results/agent-infra/`（被 `.gitignore` 忽略，未覆盖仓库既有压测结果）。
- **连接拓扑说明**：所有阶段 1 压测均使用 `3` 条发布连接（每节点 `1` 条）向 `N` 个活跃会话发送 `10 msg/s × 256 B` 文本增量；每个会话的发布端与订阅端强制落在**不同**网关（`gw-1→gw-2`、`gw-2→gw-3`、`gw-3→gw-1` 均分，脚本强断言 `pubGw !== subGw`），保留 Kafka 两跳（`rg.bus` → `rg.inst.*`）、Redis Lua RingBuffer 持久化与真实 WebSocket 收发。

---

## 阶段 1：跨节点传输延迟拆解与优化（已完成）

### 1.1 根因定位（数据 + Spring Kafka 3.2.5 字节码双重证实）

在基线（`AckMode.MANUAL_IMMEDIATE`、`asyncAcks=true`、`syncCommits=true`、`pollTimeoutWhilePaused=100ms` 默认）下，60 会话 × 10 Hz × 30s（18,000 条，[base-mi-s60-r1-my83hklz.json](../scripts/results/agent-infra/base-mi-s60-r1-my83hklz.json)）的分段耗时如下：

| 阶段 | Avg (ms) | P50 (ms) | P95 (ms) | P99 (ms) |
|---|---:|---:|---:|---:|
| **Hop-1 consume wait** (`rg.bus` broker ts → `onMessage`) | 12.575 | 4.002 | 76.096 | **201.957** |
| Hop-1 queue wait (`routeAffinityExecutor`) | 0.252 | 0.269 | 1.015 | 4.912 |
| Hop-1 route lookup (Redis) | 0.269 | 0.275 | 0.854 | 2.364 |
| Hop-1 seq gen (Redis) | 0.407 | 0.295 | 1.254 | 4.126 |
| Hop-1 forward wait (Kafka send future) | 2.940 | 3.231 | 4.936 | 9.121 |
| **Hop-2 consume wait** (`rg.inst.*` broker ts → `onMessage`) | **107.989** | **112.342** | **236.524** | **247.562** |
| Hop-2 queue wait (`deliveryAffinityExecutor`) | 0.632 | 0.361 | 2.818 | 8.023 |
| Redis RingBuffer append (Lua) | 0.871 | 0.490 | 2.832 | 8.243 |
| Netty write completion | 0.292 | 0.276 | 0.911 | 3.744 |
| **Client E2E total** | **125.18** | **125.51** | **240.83** | **318.96** |

**两个叠加瓶颈（占总平均延迟 96.3%）：**
1. **Spring Kafka `asyncAcks=true` 暂停轮询睡眠**：通过 `javap` 核对 `KafkaMessageListenerContainer$ListenerConsumer.doPauseConsumerIfNecessary()` 与 `pollConsumer()`，当 `offsetsInThisBatch` 非空（异步工作线程尚未 ACK）时容器将 `pausedForAsyncAcks=true` 并调用 `consumer.pause()`，随后执行 `consumer.poll(pollTimeoutWhilePaused)`，而 `ContainerProperties.DEFAULT_PAUSED_POLL_TIMEOUT` 默认为 **`100ms`**，导致消费线程即使业务只需 `~1.6ms` 也被反复冻结 100ms 窗口。
2. **`AckMode.MANUAL_IMMEDIATE` 逐条同步提交**：每条离线程 `ack.acknowledge()` 都会触发 `commitSync()`；基线 60 会话 30s 发生 **26,852 次提交（1.49 commits/msg）**，总阻塞 `10.4s`；300 会话 30s 发生 **65,375 次提交**，总阻塞 **`28.1s`**。

### 1.2 单变量 2×2 对照矩阵与淘汰方案

所有对照均为 `missing=0`、`duplicates=0`、`wrong=0`、`reorderedIdx=0`、`reorderedSeq=0`、`missingSeq=0`，`plannedRate === actualSendRate`（调度偏差 P99 ≤ 1.71ms）。

**300 会话（3,000 msg/s × 30s = 90,000 条）关键对照：**

| 配置标签 | `ackMode` | `ptWhilePaused` | `syncCommits` | E2E P50 | E2E P95 | **E2E P99** | Hop-1 Consume P99 | Hop-2 Consume P99 | Commits | `syncCommitMs` | 结论 |
|---|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---|
| `base-mi` | `MANUAL_IMMEDIATE` | `100ms` | `true` | 216.36 ms | 417.98 ms | 618.19 ms | 280.92 ms | 454.03 ms | 65,375 | 28.1 s | 基线 |
| `var1-manual` | `MANUAL` | `100ms` | `true` | 89.74 ms | 239.37 ms | 360.73 ms | 220.53 ms | 248.18 ms | 38,098 | 10.0 s | 仅减提交，仍卡 100ms 暂停 |
| `var5-mi-pt5` | `MANUAL_IMMEDIATE` | `5ms` | `true` | 19.92 ms | 93.53 ms | 252.63 ms | 156.39 ms | 56.29 ms | 127,243 | 39.8 s | 仅缩暂停，触发提交风暴 |
| **`var2-manual-pt5`** | **`MANUAL`** | **`5ms`** | **`true`** | **11.37 ms** | **24.36 ms** | **76.70 ms** | **43.42 ms** | **23.55 ms** | **76,472** | **16.5 s** | **最优，已设为默认** |
| `var6-manual-pt15` | `MANUAL` | `15ms` | `true` | 18.18 ms | 41.85 ms | 83.02 ms | 43.42 ms | 47.75 ms | 60,567 | 13.2 s | 提交降 21%，保守备选 |
| `var4-manual-pt5-ac` | `MANUAL` | `5ms` | `false` | 10.43 ms | 50.74 ms | 103.84 ms | 70.46 ms | 22.79 ms | 88,291 | 0 s | **淘汰**：提交量更高且 P99 劣化 |
| `AckMode.TIME` | `TIME` | `5ms` | `true` | — | — | — | — | — | — | — | **取消淘汰**：字节码确认 `isAnyManualAck=false`，会跳过离线程 ACK 提前提交未完成位点 |

**60 / 150 会话收益摘要：**
- **60 会话 (600 msg/s)**：`base-mi` P50 **125.51ms / P99 318.96ms** → `var2-manual-pt5` P50 **9.50ms / P99 74.32ms**（P50 -92.4%，P99 -76.7%）。
- **150 会话 (1,500 msg/s，干净 Redis 重建槽位后连续 3 轮)**：
  - `base-mi` (r1)：P50 **167.32ms** / P95 **258.66ms** / P99 **322.43ms**
  - `clean-var2-pt5` r1/r2/r3：
    - r1：P50 **11.40ms** / P95 **68.47ms** / P99 **116.92ms** (`lag=0`)
    - r2：P50 **9.66ms** / P95 **27.96ms** / P99 **94.41ms** (`lag=0`)
    - r3：P50 **9.22ms** / P95 **16.07ms** / P99 **46.92ms** (`lag=0`)
  - 3 轮均值：P50 **10.09ms (-94.0%)**、P99 **86.08ms (-73.3%)**，全 3 轮 `lag=0`、`schedP99 <= 0.92ms`、零丢失/零重复/零乱序。

### 1.3 高压边界与重复验证中的诚实发现

- **300 会话干净 3 轮（`clean-var2-pt5`）**：r1 P99 **178.98ms** (`lag=0`)、r2 P99 **358.07ms** (`lag=0`)、r3 P99 **2,184.73ms** (`lag=755`, `schedP99=48.77ms`)。单机跑满 3×Gateway (2C 限额) + Kafka + Redis + 发压 Node 时，r3 连宿主机发压调度都出现 48ms 抖动；此前未清 Redis 的 `var2-manual-pt5-s300-r2` 也曾触达 `gateway avgCpu=205%` 限流（`e2eP99=8,272ms`, `lag=3,542`）。
- **500 会话 (5,000 msg/s × 30s = 150,000 条)**：`var2-manual-pt5-s500-r1` 完成全部投递（`missing=0`, `dup=0`, `reorderedSeq=0`），但出现 `peakLagMax=2,622`、`e2eP50=140.52ms`、`e2eP99=820.95ms`、`syncCommitMs=52.9s`。按计划“出现持续积压或资源压力停止加压”，未继续加压至 1,000 会话。
- **剩余结构性限制**：即便在 `MANUAL` + `pt=5ms` 下，Spring Kafka `asyncAcks=true` 仍会在每个 poll 周期调用 `commitSync`（~60k–76k 次/30s）；后续若需突破单机/高吞吐上限，应改造为基于批量监听器的按周期/按条数手动聚合提交（保持不跨未确认位点）。

### 1.4 已合入默认实现与回滚方式

- **代码改动**：
  - [KafkaRoutingProperties.java](../relaygate-gateway/src/main/java/io/relaygate/gateway/config/KafkaRoutingProperties.java)：新增可配置项并默认 `ackMode="MANUAL"`、`pollTimeoutWhilePausedMillis=5`（保持 `earlyAck=false`、`asyncAcks=true`、`syncCommits=true`）。
  - [application.yml](../relaygate-gateway/src/main/resources/application.yml)：显式同步默认配置。
  - [KafkaGatewayConfig.java](../relaygate-gateway/src/main/java/io/relaygate/gateway/kafka/KafkaGatewayConfig.java)：接入 `MicrometerConsumerListener` 与上述容器参数。
  - [GatewayMetrics.java](../relaygate-gateway/src/main/java/io/relaygate/gateway/metrics/GatewayMetrics.java)、[BusRouterConsumer.java](../relaygate-gateway/src/main/java/io/relaygate/gateway/kafka/BusRouterConsumer.java)、[DeliveryTopicConsumer.java](../relaygate-gateway/src/main/java/io/relaygate/gateway/kafka/DeliveryTopicConsumer.java)、[RedisRingBufferService.java](../relaygate-gateway/src/main/java/io/relaygate/gateway/buffer/RedisRingBufferService.java)、[NettyMessageDeliveryService.java](../relaygate-gateway/src/main/java/io/relaygate/gateway/netty/NettyMessageDeliveryService.java)：补齐阶段耗时直方图。
  - 回归守卫：[KafkaConfigDefaultsTest.java](../relaygate-gateway/src/test/java/io/relaygate/gateway/kafka/KafkaConfigDefaultsTest.java)、[GatewayMetricsTest.java](../relaygate-gateway/src/test/java/io/relaygate/gateway/metrics/GatewayMetricsTest.java)。
- **回滚命令（零改码）**：启动 Gateway 时设置 `RELAYGATE_KAFKA_ACK_MODE=MANUAL_IMMEDIATE` 与 `RELAYGATE_KAFKA_POLL_TIMEOUT_WHILE_PAUSED_MILLIS=100`。
- **可复现命令**：
  ```bash
  docker compose -p rg-ai -f deploy/docker-compose.agent-infra.yml up -d --build
  node scripts/bench/agent-infra-stream.mjs --tag clean-var2-pt5 --round 1 --streams 150 --seconds 30 --hz 10 --payload-bytes 256
  ```

---

## 阶段 2：手机接续 Agent 工作（Codex + Antigravity）（已完成核心闭环）

### 2.1 官方接口核实矩阵（协议声明 vs 实际验证）

仅在 `/tmp/rg-codex-probe` 下新建无敏感测试会话，**未读取或操作任何现有桌面会话**。

| 能力 | Codex App Server (`0.172.0`) | Antigravity ACP (`1.6.4`) |
|---|---|---|
| 初始化/鉴权 | 声明支持；**实测通过**（`account/read`: `chatgpt`, `model/list`: OK） | 声明支持；**实测通过**（`initialize` 返回 `protocolVersion: 1`） |
| 新建会话 | 声明 `thread/start`；**实测通过**（`ephemeral: true`, `approvalPolicy: "on-request"`, `sandbox: "read-only"`） | 声明 `session/new`；**实测通过** |
| 流式输出 | 声明 `item/agentMessage/delta`；**实测通过**（首字 `4,026ms`，总耗时 `4,141ms`） | 声明 `session/update` (`agent_message_chunk`)；**实测通过**（首字 `3,436ms`，总耗时 `3,616ms`） |
| 读取历史 | 声明 `thread/read`；**实测边界**：`ephemeral: true` 返回 `ephemeral threads do not support includeTurns`（非 ephemeral 会话未实测，已在能力中显式标为 `read_history_non_ephemeral` + `ephemeralHistoryRead: false`） | 声明 `session/load` / `session/list`；未单独实测 |
| 恢复会话 | 声明 `thread/resume`；适配器已接入，待用户验真非 ephemeral 持久化线程 | 声明 `session/resume`；适配器已接入，待用户验真跨重启恢复 |
| 附着桌面活动任务 | 不支持，已显式暴露 `attachDesktopActive: false` | 不支持，已显式暴露 `attachDesktopActive: false` |
| 追加指令 (`steer`) | 声明 `turn/steer`；适配器已接入 | 不支持，已显式暴露 `steer: false` |
| 中断 | 声明 `turn/interrupt`；适配器已接入 | 声明 `session/cancel`；适配器已接入 |
| 授权审批 | 声明 `item/commandExecution/requestApproval` / `fileChange` / `permissions`；适配器已接入且**永不自动批准** | 声明 `session/request_permission`；适配器已接入且**永不传 `--dangerously-skip-permissions`** |

### 2.2 Daemon 适配器、审批状态机与 H5 改造

- **纯管道不变**：未修改 `relaygate-gateway` 的 payload 解析逻辑，关联标识与首字时间戳通过 `WSEnvelope.meta` 传递。
- **Daemon 新增模块**（保留原有 Shell 交互 100% 兼容）：
  - [AgentAdapter.java](../relaygate-daemon/src/main/java/io/relaygate/daemon/agent/AgentAdapter.java)
  - [JsonRpcStdioClient.java](../relaygate-daemon/src/main/java/io/relaygate/daemon/agent/JsonRpcStdioClient.java)（独立 stderr 排空、按请求 ID 关联、退出清理）
  - [ApprovalRegistry.java](../relaygate-daemon/src/main/java/io/relaygate/daemon/agent/ApprovalRegistry.java)（严格绑定 `(sessionChannel, runId, approvalId, expiresAtMs)`，原子单次消费，过期/错配/重复均拒绝；单测 [ApprovalRegistryAndMetadataTest.java](../relaygate-daemon/src/test/java/io/relaygate/daemon/agent/ApprovalRegistryAndMetadataTest.java)）
  - [CodexAppServerAdapter.java](../relaygate-daemon/src/main/java/io/relaygate/daemon/agent/CodexAppServerAdapter.java)
  - [AntigravityAcpAdapter.java](../relaygate-daemon/src/main/java/io/relaygate/daemon/agent/AntigravityAcpAdapter.java)
  - [LocalAgentDaemon.java](../relaygate-daemon/src/main/java/io/relaygate/daemon/LocalAgentDaemon.java)（支持 `capabilities` / `diagnostics` / `approval_response` / `steer` / 精准 `stop` / `meta` 透传 / 有界脱敏诊断环）
- **H5 控制台升级**：[web-console/index.html](../web-console/index.html) 新增 `Shell / Codex / Antigravity` 引擎切换、流式无换行拼接、工具状态徽标、绑定 `runId`/`approvalId` 的审批卡片（提交即禁用按钮防重复）、`Codex` 追加指令按钮、首字双段耗时标签（注明跨机时钟限制），以及 `cursor_expired` 冷回源防死循环保护（已通过 JS 语法校验）。

### 2.3 真实跨节点端到端脱敏证据

运行 `node scripts/verify-agent-e2e.mjs`（`Daemon@gw-1` → Kafka 两跳 → `Client@gw-2`），原始结果：[agent-e2e-my8482d6.json](../scripts/results/agent-infra/agent-e2e-my8482d6.json)

| 校验项 | 结果 |
|---|---|
| 跨用户 ACL 隔离（`bob` 订阅 `alice` 会话） | `true`（返回 `unauthorized`） |
| 伪造/无效 `approval_response` 拒绝 | `true`（返回 `approval_rejected`, `status="not_found"`） |
| 有界脱敏诊断（无 `delta`/`content`/`token`/`command`） | `count=21`, `boundedMax=100`, `sanitized=true` |
| Shell (`echo RELAYGATE_SHELL_OK`) | `exit_0`, `firstDeltaMarked=true`, 请求→首字 `39ms`, 首字→客户端 **`12ms`** |
| Codex App Server (`ephemeral: true`, read-only) | `completed`, `firstDeltaMarked=true`, 请求→首字 `6,472ms`（含拉起子进程与建线程）, 首字→客户端 **`24ms`** |
| Antigravity ACP（新建无副作用会话） | `end_turn`, `firstDeltaMarked=true`, 请求→首字 `5,695ms`（含拉起子进程与建会话）, 首字→客户端 **`23ms`** |

> **计时与时钟说明**：`engineTtftMs = firstDeltaAtMs - requestAtMs` 与 `firstDeltaToClientMs = clientRecvMs - firstDeltaAtMs` 在本机单机测试下共享系统时钟；在真实手机↔Mac 跨机部署中，后者受两机 NTP 时钟偏差影响，仅作趋势参考，端到端严格参考应基于服务端/同机时间戳或 RTT 校正。

### 2.4 未验证项与环境限制

- **Ego Lite 前端自动化**：本机未安装 `ego-browser`（`/Applications/*Ego*` 为空），故未执行浏览器点击级自动化；已完成 H5 `<script>` 语法校验与协议层 E2E。
- **真实工具审批弹窗与 `turn/steer` / `turn/interrupt` 实机交互**：出于安全与不触碰现有会话原则，E2E 测试提示词均限定不调用工具；`ApprovalRegistry` 过期/错配/重复拒绝已通过单测与伪造请求 E2E 验证，真实审批卡片与打断操作留待用户验收。

---

## 阶段 3：弱网、恢复、隔离与可观测性（已完成）

### 3.1 停读慢消费占比隔离实验（0% / 5% / 10%）

运行 `node scripts/bench/agent-infra-slow-clients.mjs`（60 会话固定总负载 × 10 Hz × 20s；停读客户端在 `gw-2` 暂停 TCP 读取并发送 32KB 载荷触发反压；健康客户端分布跨节点），原始结果：[slow-clients-my84a7v0.json](../scripts/results/agent-infra/slow-clients-my84a7v0.json)

| 停读占比 | 停读数 | 健康缺失 | 健康 P50 | 健康 P99 | 反压丢弃 | Netty 堆外内存 (前→峰→后) | 重连 `gw-3` 补齐缺失 | 恢复 P99 |
|---:|---:|---:|---:|---:|---:|---|---:|---:|
| **0%** | 0 | **0** | 8.38 ms | 54.05 ms | 0 | `16 → 16 → 16 MiB` | 0 | — |
| **5%** | 3 | **0** | 7.07 ms | 20.16 ms | 60 | `16 → 28 → 16 MiB` | **0** | 145.26 ms |
| **10%** | 6 | **0** | 8.02 ms | 24.97 ms | 120 | `16 → 40 → 16 MiB` | **0** | 121.35 ms |

**结论**：堆外内存随停读连接可控上升（`+4 MiB / 停读连接`），销毁停读连接后**立即回落至 16 MiB 无泄漏**；健康会话零丢帧、零队头阻塞；停读端跨节点重连后 **100% 追平无缺失无乱序**。

### 3.2 断线续传、超窗冷回源、归档滞后与批量重连风暴

运行 `node scripts/bench/agent-infra-recovery-reconnect.mjs`，原始结果：[recovery-my84a7wz.json](../scripts/results/agent-infra/recovery-my84a7wz.json)

1. **窗口内 Redis 补发 + 并发实时新事件交叠**：断开期间生产 20 条、重连 `gw-3` 同时并发发送 20 条实时消息 → 期望 `41`、唯一收齐 **`41`**、**`missing=0`**、去重后乱序 **`0`**。
2. **超窗 `cursor_expired` → MySQL 冷回源（归档已追平）**：触发异步裁剪（`zcardAfterTrim=1,035`），重连 `gw-3` 精确收到 `cursor_expired`，随后分页冷回源补齐 **`1,249 / 1,249`**，**`missing=0`**。
3. **归档暂未追平检测**：仅写入 49 条冷归档，客户端以冷归档末尾 `nextSeq` 再订阅时网关明确返回 `cursor_expired`（`gapExplicitlyDetected=true`）；H5 端已增加 `coldFallbackRetries` 上限防止无限重连死循环。
4. **批量同时断开与跨节点重连追平（100 / 200 / 300 路，每路离线积压 5 条）**：

| 并发重连数 | 缺失 | 重复 | 乱序 | 重连→`caught_up` P50 | P95 | P99 | Max |
|---:|---:|---:|---:|---:|---:|---:|---:|
| **100** | **0** | **0** | **0** | 117.63 ms | 142.84 ms | **144.80 ms** | 144.80 ms |
| **200** | **0** | **0** | **0** | 101.11 ms | 138.62 ms | **144.48 ms** | 145.39 ms |
| **300** | **0** | **0** | **0** | 109.87 ms | 142.49 ms | **146.81 ms** | 149.74 ms |

### 3.3 新增可观测性指标

- **阶段耗时 Timer**：`relaygate.kafka.hop1.{consume_wait,queue_wait,route_lookup,seq_gen,forward_wait}`、`relaygate.kafka.hop2.{consume_wait,queue_wait}`、`relaygate.redis.ringbuffer.append`、`relaygate.netty.write_completion`。
- **Kafka 消费者原指标（`MicrometerConsumerListener`）**：`kafka_consumer_coordinator_commit_total`、`kafka_consumer_commit_sync_time_ns_total`、`kafka_consumer_fetch_manager_records_lag_max`、`kafka_consumer_fetch_manager_fetch_latency_avg`。
- **EventLoop 与队列/出站 Gauge**：`relaygate.netty.eventloop.pending_tasks`、`relaygate.executor.{route,delivery,lifecycle}.queued`、`relaygate.outbound.{accepted,backpressure.dropped,inactive.dropped}`。
- **单会话脱敏诊断**：Daemon 内存有界环（每会话最近 100 条），仅保留 `ts/seq/id/type/engine/runId/correlationId/firstDelta/engineTtftMs/approvalId/kind`。

---

## 最终验证与清理状态

- **单元测试 / 集成测试**：`mvn test` → **25/25 全部通过**（`relaygate-protocol: 3`、`relaygate-gateway: 18`、`relaygate-control: 2`、`relaygate-daemon: 2`，`BUILD SUCCESS`）。
- **已清理实验资源**：`docker compose -p rg-ai -f deploy/docker-compose.agent-infra.yml down -v` 已销毁 `rg-ai` 全部容器/网络/卷；已删除 `/tmp/rg-codex-schema`、`/tmp/rg-codex-probe`、`/tmp/rg-agy-acp-stderr.log`。
- **保留工作区**：全部源码修改、回归测试、压测/验证脚本与 `scripts/results/agent-infra/*.json` 原始结果均已保留供验收；**未执行任何 git commit / push**。
