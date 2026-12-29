# RelayGate 架构演进、原会话接续与多节点集群压测统一报告（M5）

执行日期：2026-12-29 ｜ 环境：本机隔离 3 节点分布式集群（`rg-ai`，`3 × Gateway [2C / 1GiB / G1GC]` + `Kafka 3.8.1 KRaft` + `Redis 7` + `MySQL 8` + `Control`；宿主机 Apple M4 10-Core / 16 GiB RAM / Docker Desktop 29.3.1）

> **口径声明（防误读）**：以下所有集群数据均来自本机 Docker 3 节点回环集群（`127.0.0.1` 隔离端口），强制跨节点收发（`pubGw !== subGw`），保留完整 Kafka 两跳路由、Redis Lua RingBuffer 与真实 WebSocket 收发，绝不宣传为公网或生产规模数据。每组实验均保留原始 JSON 于 `scripts/results/agent-infra/`（被 `.gitignore` 忽略，本地可复核）。

---

## 1. 真实 Coding Agent 桌面原会话接续与可靠指令状态机

在严守网关 **Pure Pipe（纯管道）** 与 **热冷分离** 不变量（`relaygate-gateway` 零业务 payload 解析、零同步 DB IO）的前提下，于 `relaygate-daemon`、`relaygate-control`、`scripts/sidecar` 与 `web-console/index.html` 完整落地桌面原会话接续链路：

- **强身份绑定与越权防护**：`SessionBindingStore` 在 `RELAYGATE_STATE_DIR` 持久化 `(source: codex_desktop | antigravity_desktop, nativeSessionId) <-> relaygateSessionId` 1:1 映射（按确定性前缀 ID 路由，**严禁按标题匹配**）；`ProjectAuthorization` 通过符号链接规范化校验 `RELAYGATE_AUTHORIZED_ROOTS` 白名单（默认拒绝）；绑定会话或未知桌面目标**绝不静默落入 Shell**（显式返回 `unknown_session_binding` / `unauthorized_project` 并 `preserveDraft: true`）。
- **可靠指令状态机与断线对账**：`CommandExecutionTracker` 持久化记录 `(relaygateSessionId, clientRequestId)` 的完整生命周期：`RECEIVED -> QUEUED (nativeReceiptId) -> RUNNING -> COMPLETED | FAILED | UNCERTAIN`。重复 `clientRequestId` 在任何状态下均**绝不二次入队/执行**；Daemon 重启或网络中断后先回读原会话对账再决定状态；完成通知按 `(sessionId, turnId/clientRequestId)` 持久化去重。
- **Codex & Antigravity 双原会话桥接 + 严格隐私脱敏**：
  - `CodexDesktopSessionBridge`：走独立 `codex app-server --stdio`（`capabilities.experimentalApi=true`），支持授权目录 `thread/list`、`thread/read` 脱敏历史、`thread/queue/add`（绑定 `clientUserMessageId=clientRequestId` 并保存 `queuedSubmission.id`），防并发桌面发言串线与独立服务短暂 `interrupted` 误报，发送前快照失败直接 fail-fast（杜绝历史回合冒充新回复）。
  - `AntigravityDesktopSessionBridge` + `scripts/sidecar/relaygate-agy-bridge.mjs`：只读解析授权 `transcript.jsonl`（带 `RELAYGATE_AGY_SETTLE_MS` 稳定窗口防多步 `PLANNER_RESPONSE(DONE)` 误判终态），续问走仅监听 `127.0.0.1` 的 Bearer 鉴权 Sidecar IPC（`execFile` 参数数组调用 `agentapi send-message`，无 shell 注入，强校验 `recipientId === conversationId`）；Sidecar 不可用时显式报 `sidecar_unavailable` 保留草稿（绝不伪造 ACP 副本），HTTP `502`/`504`/超时/读中断按 `UNCERTAIN` 处理而非终态失败。
  - `DesktopContentSanitizer`：剥离推理/思考字段、原始 Shell 参数、工具输出、代码 diff 与密钥模式（`Bearer`/`sk-`/`ghp_`/`AKIA`/`AIza`/JWT/私钥），仅透传可见文本、状态与工具类别标签。
- **Control 兼容迁移与 H5 单入口**：`ControlSchemaMigrator` 启动期按元数据幂等补齐旧 MySQL/H2 库的 `rg_session.source` / `native_id` 列；`web-console/index.html` 提供桌面发现/绑定面板、锁定原会话引擎、持久化草稿 `clientRequestId`、状态胶囊与一键 `对账`、终态防乱序回退及去重完成通知。

### Suite A：真实 3 节点集群 4 窗口故障注入与端到端实测

命令：`node scripts/bench/agent-infra-command-faults.mjs --tag w4-faults-final`
原始证据：`scripts/results/agent-infra/command-faults-w4-faults-final-my88cfxn.json`（`allPassed: true`，全程经 `Client@gw-2/3` ↔ Kafka 两跳 ↔ `Daemon@gw-1`）

| 故障窗口 / 场景 | 注入动作 | 核心实测结果 | 判定 |
| --- | --- | --- | --- |
| **Window 1：入队前/中途断连** | 发送指令后立即断连并以相同 `clientRequestId` 重连对账；同时验证未授权目录过滤 | `queueAddCount: 1`、`unauthorizedFilteredOut: true`、`outputMatches: true` | **PASS** |
| **Window 2：已入队但回执丢失** | 原生端已 `thread/queue/add`，模拟回执到达手机前断网，跨节点重连 `gw-3` 并用原 `clientRequestId` 重试/对账 | `queueAddCount: 1`、**`duplicateQueueAdds: 0`**、`turnCompletedCount: 1`、`outputMatches: true` | **PASS** |
| **Window 3：Daemon 执行中 `SIGKILL` 重启** | 回合运行中途强杀 Daemon 进程，以同一 `RELAYGATE_STATE_DIR` 重启自动对账 | `queueAddCount: 1`、`observedStates: [RECEIVED, QUEUED, RUNNING, COMPLETED]`、`turnCompletedCount: 1`、`outputMatches: true` | **PASS** |
| **Window 4a：5× 并发连点 + 桌面并发发言** | 5 个并发请求携带同一 `clientRequestId`，同时桌面侧插入另一回合 | `concurrentClicksSent: 5`、**`queueAddCount: 1`**、`duplicateAckObserved: true`、**`noCrossAttribution: true`** | **PASS** |
| **Window 4b：Antigravity Sidecar 离线** | 关闭 Sidecar 时发起原会话续问 | `errorCode: "sidecar_unavailable"`、**`draftPreserved: true`**（未新建伪副本） | **PASS** |
| **Window 4c：Antigravity Sidecar 正常续问 + 脱敏** | 通过真实 `relaygate-agy-bridge.mjs` 投递并读取含推理/密钥脏字段的 `transcript.jsonl` | **`sanitized: true`**、`turnCompletedCount: 1`、`finalAssistantTextPresent: true` | **PASS** |

- 既有受管 Agent E2E 回归（`node scripts/verify-agent-e2e.mjs`，`agent-e2e-my86mzln.json`）：**全部通过**（跨用户 ACL 隔离、伪造审批拒绝、Shell/Codex/Antigravity 首字到客户端 `14ms / 22ms / 19ms`、脱敏诊断环 `20/100`）。

---

## 2. Kafka 分区级滑动水位批提交架构与三节点对照压测（Suite B）

### 2.1 瓶颈诊断与架构改造

前期压测（[AGENT_INFRA_RESULTS.md](AGENT_INFRA_RESULTS.md)）暴露两大根因：
1. Spring Kafka `AcknowledgingMessageListener` + `asyncAcks=true` 虽靠 `MANUAL` + `pt=5ms` 缓解了 100ms 暂停睡眠，但仍在每次 poll 高频同步提交（30s 高达 60k–76k 次 `commitSync()`，阻塞 16.5s–52.9s）。
2. 容器 `deploy/Dockerfile.gateway` 以 `-Xmx512m` 运行于 1 GiB 容器时，OpenJDK 17 触发容器人体工学默认选择了单线程 **SerialGC**（STW 停顿叠加热路径 CFS 限流）。

**本次架构级改造**：
- 新增 **`PartitionOffsetWatermarkTracker` + `WatermarkCommitCoordinator` + `WatermarkIdleEventDispatcher`**（默认 `commitStrategy=watermark`，保留 `RELAYGATE_KAFKA_COMMIT_STRATEGY=spring-async` 零改码回退对照）：
  - 基于 `BatchConsumerAwareMessageListener` + `AckMode.MANUAL` + `asyncAcks=false`，彻底消除 Spring `pausedForAsyncAcks` 睡眠环与逐条提交风暴；
  - 每个 `TopicPartition` 以 `ArrayDeque + HashMap` 维护严格按 poll 顺序的在途条目，工作线程异步完成后仅推进连续无缺口的已完成水位，遇到 `PENDING`/`FAILED` 严格停步（保证 at-least-once）；
  - 消费线程按时间窗（`100ms`）或批量阈值（`500` 条）批量 `commitSync`，并在空闲期借由 `ListenerContainerIdleEvent`（经 Spring Kafka 3.2.5 字节码证实运行于 poll 线程）刷出尾水位；
  - 分区级在途反压（默认高水位 `500` 触发 `pause`，低水位 `200` 触发 `resume`），防止队列积压放大排队延迟（Little's Law）；
  - **队头失败自动自愈（独立审查发现并根治）**：当某分区队头出现瞬时 `STATE_FAILED` 时，poll 线程先提交此前连续已确认前缀，再执行 `consumer.seek(tp, failedOffset)` + `resume` + 递增分区 `epoch` 栅栏屏蔽过期异步回调，并记录 `relaygate.kafka.watermark.seek_retries`，根除分区永久死锁；
  - Rebalance 撤销时短暂排空（`500ms`）并仅提交连续已完成水位，分区丢失时绝不提交并清理状态。
- 升级 `deploy/Dockerfile.gateway` 为 `-XX:+UseG1GC -XX:MaxGCPauseMillis=20 -Xms512m -Xmx512m`，消除 SerialGC 单线程停顿与堆缩放抖动。

### 2.2 同环境控制变量对照矩阵（G1GC + `--tick-bucket-ms 10` + 会话固定发压连接）

所有对照均在同一 3 节点集群（每网关 `cpus: 2.0, mem_limit: 1024m`，强制跨节点 `pubGw !== subGw`，30s × 10 Hz × 256 B，10s 预热后采集）运行，**全部实现 `missing=0, duplicates=0, wrong=0, reorderedIdx=0, reorderedSeq=0`**。

#### A. 两跳 `watermark`（B1） vs 两跳 `spring-async`（B2，已调优 `MANUAL + pt=5ms`）

| 档位 | 策略 | E2E P50 (ms) | E2E P95 (ms) | E2E P99 (ms) | `commitSync` 次数 | 平均批大小 | `syncCommitMs` 累计 | 峰值 Lag | 原始 JSON |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 150 路 (1,500 msg/s) | **`watermark`** | **3,054.44** | **8,092.16** | **8,714.33** | **1,206** | 74.6 | **42,139.68** | 2,245 | `g1-wm-s150-kafka-s150-r1-my8745uq.json` |
| 150 路 (1,500 msg/s) | `spring-async` | 8,645.71 | 13,388.12 | 14,829.06 | 10,440 | — | 101,970.88 | 3,262 | `g1-sa-s150-kafka-s150-r1-my87axf3.json` |
| 300 路 r1 (3,000 msg/s) | **`watermark`** | **6,378.79** | **13,933.58** | **14,883.83** | **1,604** | 112.2 | **35,483.69** | 6,250 | `g1-wm-s300-kafka-s300-r1-my8751n3.json` |
| 300 路 r1 (3,000 msg/s) | `spring-async` | 8,904.15 | 14,506.48 | 16,025.25 | 17,392 | — | 100,152.58 | 6,843 | `g1-sa-s300-kafka-s300-r1-my87bwtu.json` |
| 300 路 r2 (3,000 msg/s) | **`watermark`** | **2,604.67** | 8,694.61 | 10,676.49 | **1,435** | 125.4 | **24,132.95** | 6,250 | `g1-wm-s300-kafka-s300-r2-my8763wp.json` |
| 300 路 r2 (3,000 msg/s) | `spring-async` | 5,772.95 | 8,002.12 | 8,615.53 | 19,865 | — | 81,506.11 | 6,843 | `g1-sa-s300-kafka-s300-r2-my87d005.json` |
| 300 路 r3 (3,000 msg/s) | **`watermark`** | **1,743.57** | **6,128.81** | **6,934.05** | **1,445** | 124.6 | **21,210.93** | 3,982 | `g1-wm-s300-kafka-s300-r3-my87700r.json` |
| 500 路 (5,000 msg/s) | **`watermark`** | **12,086.96** | **23,373.16** | **24,970.29** | **2,157** | 139.1 | **32,958.12** | 13,924 | `g1-wm-s500-kafka-s500-r1-my877v3c.json` |
| 500 路 (5,000 msg/s) | `spring-async` | 12,751.26 | 24,084.69 | 26,718.28 | 31,077 | — | 115,773.14 | 13,544 | `g1-sa-s500-kafka-s500-r1-my87dx31.json` |

**核心实测收益（`watermark` vs 已调优 `spring-async`）**：
- **`commitSync` 次数下降 8.7×–14.4×**（150 路 `10,440 → 1,206`；500 路 `31,077 → 2,157`）；
- **累计 `syncCommitMs` 阻塞下降 59%–72%**（500 路 `115.8s → 33.0s`）；
- **端到端 P50 全档领先**：150 路 **-65%**，300 路 **-28% 至 -55%**，500 路 **-5%**（本机压测期间宿主机并行运行桌面与蜂群控制进程，3 节点 + Kafka + Redis 共享 10 核 M4，故绝对延迟整体高于空载单测，但 B1/B2/B3 处于完全同等竞争环境）。

#### B. 同口径全链路对照：两跳定向路由（B1） vs 广播（B3，`kafka-broadcast` + `watermark`）

计入**两跳全链路全部 Kafka 消费记录**（Hop-1 + Hop-2 = `2.0 rec/msg`，以及 Redis 路由查询与序生成开销），与 3 节点广播（`3.0 rec/msg`）直接对照：

| 档位 | 模式 | E2E P50 (ms) | E2E P99 (ms) | 总 Kafka 消费量 (`rec/msg`) | 无本地订阅浪费 (`noLocalSub`) | 原始 JSON |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| 150 路 | **两跳 `kafka`** | **3,054.44** | **8,714.33** | **90,000 (`2.0`)** | **0 (0.0%)** | `g1-wm-s150-kafka-s150-r1-my8745uq.json` |
| 150 路 | 广播 `kafka-broadcast` | 10,852.43 | 16,357.44 | 135,000 (`3.0`) | 90,000 (66.7%) | `g1-bcast-s150-kafka-broadcast-s150-r1-my87h7qo.json` |
| 300 路 r1 | **两跳 `kafka`** | **6,378.79** | **14,883.83** | **180,000 (`2.0`)** | **0 (0.0%)** | `g1-wm-s300-kafka-s300-r1-my8751n3.json` |
| 300 路 r1 | 广播 `kafka-broadcast` | 12,966.43 | 20,354.82 | 270,000 (`3.0`) | 180,000 (66.7%) | `g1-bcast-s300-kafka-broadcast-s300-r1-my87i7e5.json` |
| 300 路 r2 | **两跳 `kafka`** | **2,604.67** | **10,676.49** | **180,000 (`2.0`)** | **0 (0.0%)** | `g1-wm-s300-kafka-s300-r2-my8763wp.json` |
| 300 路 r2 | 广播 `kafka-broadcast` | 8,042.43 | 18,267.07 | 270,000 (`3.0`) | 180,000 (66.7%) | `g1-bcast-s300-kafka-broadcast-s300-r2-my87jd50.json` |

**结论**：即便计入两跳全部消费、转发写入与 Redis 查询开销，在 3 节点单订阅拓扑下两跳定向路由仍比广播实现 **总 Kafka 消费量 -33.3%**、**消除 66.7% 无效投递**、**E2E P50 快 2.0×–3.6×**、**P99 快 1.4×–1.9×**（节点数 $N$ 越大，广播 $O(N)$ 相对两跳 $O(2)$ 的优势继续线性放大）。

---

## 3. 5 分钟长稳态混合混沌与堆外内存稳定性实测（Suite C）

命令：`node scripts/bench/agent-infra-sustained-chaos.mjs --tag g1-wm-chaos-300s-final --duration-sec 300 --streams 120 --slow-ratio 0.10 --slow-payload-bytes 16384 --hz 10 --bus-mode kafka`
原始证据：`scripts/results/agent-infra/sustained-chaos-g1-wm-chaos-300s-final-my88doca.json`

同时叠加：**108 路健康跨节点流式会话 + 12 路全程停读慢消费（16 KiB × 10 Hz）+ 周期性随机跨节点重连波 + 中途 `gateway-2` 优雅停机重启 + 结尾超窗 MySQL 冷回源**，全程每 15s 采集时序指标：

| 观测维度 | 实测结果 |
| --- | --- |
| **长连接保活** | 发送 2,606 次心跳，`unexpectedHealthyCloses: 0`，三节点网关 `heartbeat timeout: 0` |
| **Netty 反压隔离** | 12 路慢连接全程 300s 持续触发反压丢弃 **`32,006` 帧**（~1,800 帧/15s），**0 OOM**；稳态期健康会话 P50 保持 **`15.06–32.81ms`**（即便 `gw-2` 停机窗口 P50 为 `32.80ms`、`lag=0`） |
| **Netty Pooled Direct Memory 5 分钟曲线** | 基准 `{gw-1:16, gw-2:16, gw-3:16} MiB` → 48s 池化 Arena 预热至 `{40, 16, 40} MiB` → **`t=48s` 至 `t=317s`（连续 4.5 分钟）完全水平 `{40, 16, 40} MiB`（预热后斜率 `0.00 MiB/min`）**，证伪内存泄漏 |
| **`gateway-2` 中途优雅停机迁移** | **`35/35`（100%）** 订阅连接收到 `RECONNECT`，`migrationFailures: 0`，迁移追平 P50 `1,661ms` / P99 `2,177ms`，Redis 槽位 **`6.1s`** 主动释放（vs 30s TTL），节点恢复 `47.0s` |
| **周期性跨节点重连波** | **`64/64`** 全部成功（0 失败），追平 P50 `1,230ms` |
| **超窗 MySQL 冷回源** | 精确触发 `cursor_expired`，分页回源补齐 **`1,249 / 1,249`**（`missing=0`，`passed: true`） |
| **网关错误计数** | 三节点 `logback_events_total{level="error"} = 0`，`hop2_failed = 0`，`route_lookup_failed = 0`，`seek_retries = 0`，结束 `inflight = 0` |
| **健康消息全量对账（诚实说明）** | `323,941 / 324,000`（**99.982%**，`unexpectedDuplicates: 0`，`reorderedLocalSeq: 0`，`wrong: 0`）；`gw-2` 停机与 64 次重连波交错期间出现 `59` 帧（`0.018%`）缺口——源自客户端以最大收到序号 `maxServerSeq` 而非连续水位 `contiguousSeq` 作为 `lastSeq` 重放游标及停机瞬间发压端在途窗口 |

---

## 4. 压测与独立审查驱动修复的真实工程缺陷（全链路闭环）

1. **Kafka 水位跟踪器瞬时失败导致分区永久死锁（审查 `[Important #1]`）**：`markFailed` 后无重试/回拨路径导致分区高水位永久暂停 → 改为 poll 线程先刷连续确认前缀、再 `consumer.seek(tp, failedOffset)` + `resume` + 递增 `epoch` 栅栏屏蔽旧回调 + 暴露 `relaygate.kafka.watermark.seek_retries`。
2. **容器 OpenJDK 17 默认退化为 SerialGC（压测诊断发现）**：`deploy/Dockerfile.gateway` 在 1 GiB / `-Xmx512m` 下静默选中单线程 SerialGC → 改为 `-XX:+UseG1GC -XX:MaxGCPauseMillis=20 -Xms512m -Xmx512m`，并收紧水位在途上限 `2000/500 → 500/200` 抑制排队放大。
3. **旧 MySQL 库升级列缺失（审查 `[Important #2]`）**：`CREATE TABLE IF NOT EXISTS` 不会为既有 `rg_session` 加列 → 新增 `ControlSchemaMigrator` 启动幂等 `ALTER TABLE` 迁移并补 H2 升级回归单测。
4. **Antigravity Sidecar 模糊失败误标终态 & 多步 `DONE` 过早完结（审查 `[Important #3, #4]`）**：HTTP `502`/`504`/超时/读中断改为 `UNCERTAIN`（防盲目重试二次执行），客户端超时抬至 `15s > 10s`；隐式 `PLANNER_RESPONSE(DONE)` 增加 `RELAYGATE_AGY_SETTLE_MS` 稳定窗口。
5. **发送前历史快照吞错导致旧回合冒充回执（审查 `[Important #5]`）**：Codex / Antigravity 桥接改为 `snapshotTurnIds()` 失败直接 fail-fast 中止入队并保留草稿。

---

## 5. 验证汇总

- **全模块单元与集成测试**：`mvn clean test package` → **55/55 全绿**（`relaygate-protocol: 3`、`relaygate-gateway: 34`、`relaygate-control: 3`、`relaygate-daemon: 15`）。
- **独立代码审查（按 [REVIEW.md](../REVIEW.md)）**：第 1 轮发现 5 Important + 2 Nit → 全部根因修复并补回归测试 → 第 2 轮复审 **`No issues found.`**。
- **尚未覆盖的边界（诚实标注）**：真机移动蜂窝网锁屏推送与公网 HTTPS/WSS 域名接入尚未执行；所有多节点集群压测均在本机 Docker 隔离环境完成。
