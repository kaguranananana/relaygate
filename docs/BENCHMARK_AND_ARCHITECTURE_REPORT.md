# RelayGate 架构演进、原会话接续与多节点集群压测统一报告（M5）

最后更新：2026-12-29 ｜ 环境：本机隔离分布式集群（`rg-ai`，每网关固定 `2C / 1GiB / G1GC`，`Kafka 3.8.1 KRaft` + `Redis 7` + `MySQL 8` + `Control`；宿主机 Apple M4 10-Core / 16 GiB RAM / Docker Desktop 29.3.1）

> **口径声明（防误读）**：以下所有多节点集群数据均来自本机空载状态下的 Docker 3 节点隔离回环集群（`127.0.0.1` 隔离端口），强制跨节点收发（`pubGw !== subGw`），保留完整 Kafka 路由、Redis Lua RingBuffer 与真实 WebSocket 收发；单节点万级连接容量压测在同 Docker 网桥内直连单台 `2C / 1GiB` Gateway 容器以绕过 macOS `vpnkit` 端口转发代理限制。**所有对照基线均仅采用成熟稳定方案，不纳入任何早期误配或缺陷基线**。每组实验均保留原始 JSON 于 `scripts/results/agent-infra/`（本地可复核）。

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

## 2. Kafka 分区级滑动水位批提交架构与三大成熟方案对照（Suite B）

### 2.1 架构设计要点

在传统 Spring Kafka `AcknowledgingMessageListener` + `asyncAcks=true` 模型下，即便调优至 `AckMode.MANUAL` + `pollTimeoutWhilePaused=5ms`（框架官方异步方案上限），仍受限于每次 poll 触发 `commitSync()`（500–700 路 30s 高达 59k–65k 次同步提交，压垮 Kafka Broker 与网关 CPU）且缺少分区级在途背压。

**自研分区级滑动水位批提交架构**（`PartitionOffsetWatermarkTracker` + `WatermarkCommitCoordinator` + `WatermarkIdleEventDispatcher`，默认 `commitStrategy=watermark`，保留 `spring-async` 零改码回退开关）：
- 基于 `BatchConsumerAwareMessageListener` + `AckMode.MANUAL` + `asyncAcks=false`，彻底消除 Spring `pausedForAsyncAcks` 睡眠环与逐 poll 提交风暴；
- 每个 `TopicPartition` 以 `ArrayDeque + HashMap` 维护严格按 poll 顺序的在途条目，工作线程异步完成后仅推进连续无缺口的已完成水位，遇到 `PENDING`/`FAILED` 严格停步（保证 at-least-once）；
- 消费线程按时间窗（`100ms`）或批量阈值（`500` 条）批量 `commitSync`，并在空闲期借由 `ListenerContainerIdleEvent`（运行于 poll 线程）刷出尾水位，提交次数与消息吞吐解耦（呈 $O(1)$ 恒定）；
- 分区级在途反压（高水位 `500` 触发 `pause`，低水位 `200` 触发 `resume`），防止排队延迟放大；
- **队头失败自动自愈**：某分区队头出现瞬时 `STATE_FAILED` 时，poll 线程先提交连续已确认前缀，再执行 `consumer.seek(tp, failedOffset)` + `resume` + 递增分区 `epoch` 栅栏屏蔽过期回调，根除分区死锁；
- Rebalance 撤销时短暂排空（`500ms`）并仅提交连续已完成水位，分区丢失时绝不提交并清理状态。

### 2.2 空载同环境三大成熟方案对照（G1GC + `--tick-bucket-ms 10` + 会话固定发压连接）

所有对照均在宿主机空载的同一 3 节点隔离集群（每网关 `2C / 1GiB / G1GC`，强制跨节点 `pubGw !== subGw`，30s × 10 Hz × 256 B，每次切换方案重建 Topic 与清空 Redis 并预热 10s）执行，**全部实现 `missing=0, duplicates=0, wrong=0, reorderedIdx=0, reorderedSeq=0`**。

#### A. 两跳自研 `watermark`（终态） vs 两跳已调优 `spring-async`（`MANUAL + pt=5ms` 框架天花板）

下表展示稳态预热后（`schedP99 <= 0.32ms`）的同口径实测对照：

| 档位 | 策略 | E2E P50 (ms) | E2E P95 (ms) | E2E P99 (ms) | `commitSync` 次数 | 平均批大小 | `syncCommitMs` 累计 | 峰值 Lag | 网关平均 CPU | Kafka CPU | 原始 JSON |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 150 路 (1,500 msg/s) | **`watermark`** (r2/r3) | **8.77–9.02** | **14.70–15.85** | **67.38–74.46** | **1,657–1,662** | 54.2 | **1,367–1,469** | **0** | **34.1–35.6%** | 62.5–63.5% | `clean2-wm-s150-*-r{2,3}*.json` |
| 300 路 (3,000 msg/s) | **`watermark`** (r1) | **8.84** | **47.12** | **112.66** | **1,658** | 108.6 | **1,663.9** | **0** | **47.0%** | **84.2%** | `clean2-wm-s300-kafka-s300-r1-my8mqakc.json` |
| 300 路 (3,000 msg/s) | `spring-async` (r2) | 15.96 | 245.51 | 433.12 | 46,731 | — | 25,908.2 | 306 | 74.5% | 116.1% | `clean2-sa-s300-kafka-s300-r2-my8mzh7d.json` |
| 500 路 (5,000 msg/s) | **`watermark`** (r2) | **8.91** | **55.87** | **108.82** | **1,669** | 179.8 | **1,559.5** | **0** | **61.4%** | **65.0%** | `clean2-wm-s500-kafka-s500-r2-my8msom2.json` |
| 500 路 (5,000 msg/s) | `spring-async` (r1) | 14.82 | 55.86 | 117.72 | 64,902 | — | 19,463.5 | 0 | 81.2% | 101.0% | `clean2-sa-s500-kafka-s500-r1-my8n09va.json` |
| **700 路 (7,000 msg/s)** | **`watermark`** (r1) | **9.28** | **59.91** | **121.22** | **1,674** | **250.9** | **1,586.1** | **0** | **85.6%** | **74.1%** | `clean2-wm-s700-kafka-s700-r1-my8mtevv.json` |
| **700 路 (7,000 msg/s)** | `spring-async` (r1) | 53.41 | 268.34 | 356.17 | 59,385 | — | 41,466.0 | 210 | 129.3% | 135.0% | `clean2-sa-s700-kafka-s700-r1-my8n108y.json` |
| 1,000 路 (10,000 msg/s) | `watermark`（拐点摸顶） | 6,740.92 | 10,852.05 | 11,319.50 | 2,076 | 289.0 | 10,696.4 | 14,772 | 151.0% | 133.8% | `clean2-wm-s1000-kafka-s1000-r1-my8mucgg.json` |

**核心实测收益（`watermark` vs 已调优的 Spring Kafka 官方异步方案）**：
- **提交开销与吞吐彻底解耦**：从 1,500 msg/s 扩至 7,000 msg/s（吞吐提升 4.7×），`watermark` 的 30s 总 `commitSync` 次数恒定在 **`1,657–1,674` 次**（平均批大小自动弹性扩至 `251` 条），累计提交阻塞稳定 **`1.37–1.66s`**；对比 `spring-async` 在 500–700 路下减少 **`97.2%–97.4%`（35.5×–38.9×）** 次同步提交、提交阻塞下降 **`92.0%–96.2%`**；
- **700 路（7,000 msg/s，14,000 Kafka rec/s）高载分水岭**：`spring-async` 受提交风暴拖累出现积压（`peakLagMax=210`、P50 `53.4ms` / P99 `356.2ms`），而 `watermark` 保持 **`lag=0`**，实现 **E2E P50 降低 82.6%（`53.4 → 9.3ms`）**、**P99 降低 66.0%（`356.2 → 121.2ms`）**、**Kafka Broker CPU 降低 45.1%（`135.0% → 74.1%`）**、**3 节点网关平均 CPU 降低 33.8%（`129.3% → 85.6%`）**；
- **拐点与安全背压验证**：1,000 路（10,000 msg/s，600k Kafka 记录）达到本机 10 核单 Redis + 3 网关 + 发压端物理上限（`schedP99=25.6ms`），分区背压（`pausedPartitionsPeak=6`）按预期介入，仍做到 **0 丢消息、0 重复、0 乱序**。

#### B. 同口径全链路对照：两跳定向路由（`kafka`） vs 全员广播（`kafka-broadcast`）

两者均启用 `watermark` 批提交，计入两跳全链路全部 Kafka 消费记录（Hop-1 + Hop-2 = `2.0 rec/msg`）对比 3 节点全员广播（`3.0 rec/msg`）：

| 档位 | 模式 | E2E P50 (ms) | E2E P99 (ms) | 总 Kafka 消费量 (`rec/msg`) | 无本地订阅浪费 (`noLocalSub`) | 原始 JSON |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| 150 路 (1,500 msg/s) | **两跳 `kafka`** (r3) | 8.77 | 67.38 | **90,000 (`2.0`)** | **0 (0.0%)** | `clean2-wm-s150-kafka-s150-r3-my8mpk7e.json` |
| 150 路 (1,500 msg/s) | 广播 `kafka-broadcast` (r1) | 5.67 | 56.77 | 135,000 (`3.0`) | 90,000 (66.7%) | `clean2-bcast-s150-kafka-broadcast-s150-r1-my8n31bt.json` |
| 500 路 (5,000 msg/s) | **两跳 `kafka`** (r2) | 8.91 | 108.82 | **300,000 (`2.0`)** | **0 (0.0%)** | `clean2-wm-s500-kafka-s500-r2-my8msom2.json` |
| 500 路 (5,000 msg/s) | 广播 `kafka-broadcast` (r1) | 5.90 | 49.12 | 450,000 (`3.0`) | 300,000 (66.7%) | `clean2-bcast-s500-kafka-broadcast-s500-r1-my8n5yud.json` |
| 700 路 (7,000 msg/s) | **两跳 `kafka`** (r1) | 9.28 | 121.22 | **420,000 (`2.0`)** | **0 (0.0%)** | `clean2-wm-s700-kafka-s700-r1-my8mtevv.json` |
| 700 路 (7,000 msg/s) | 广播 `kafka-broadcast` (r1) | 6.39 | 80.52 | 630,000 (`3.0`) | 420,000 (66.7%) | `clean2-bcast-s700-kafka-broadcast-s700-r1-my8n6pi4.json` |

**架构权衡结论**：在 3 节点单订阅拓扑下，两跳精准路由仅引入约 **`+2.9ms` P50** 的路由跳转成本（`6.4ms → 9.3ms`），即可在全链路计入双跳消费后仍将 **Kafka 总消费量降低 33.3%**、**投递阶段消费量降低 66.7%** 并**完全消除 66.7% 的无效广播空转**；随着网关实例数 $N$ 横向扩展至 $10\text{–}50$ 节点，广播开销呈 $O(N)$ 线性膨胀（无效过滤达 $90\%\text{–}98\%$），而两跳定向路由全集群消费开销保持 $O(2)$ 恒定。

---

## 3. 单节点高并发 WebSocket 长连接容量画像（Suite D，新增）

在单台固定配额 **`2C / 1GiB / G1GC`** 的 Gateway 容器（`local` 模式 + Redis RingBuffer + Control ACL）上，通过 [scripts/bench/agent-infra-conn-capacity.mjs](../scripts/bench/agent-infra-conn-capacity.mjs)（在同 Docker 网桥内运行以绕过 macOS `vpnkit` 端口转发上限）进行真实万级长连接容量压测：每条连接均完成完整 TCP + RFC-6455 握手、JWT 鉴权、真实 `SUBSCRIBE -> SUBSCRIBED` 确认及 25s 错峰心跳保活，同时叠加 50 路 10 Hz（500 msg/s × 60s = 30,000 条）持久化活跃流。

原始证据：`scripts/results/agent-infra/conn-capacity-cap-single-bridge-c10000-my8ndo7u.json`（及 5,000 路宿主机实测 `conn-capacity-cap-single-c5000-my8n94gd.json`）

| 观测维度 | 5,000 真实长连接（宿主机直压） | **10,000 真实长连接（容器同网桥直压）** |
| --- | ---: | ---: |
| 建连成功率 / 建连速率 | `5,000 / 5,000`（0 失败，4.19s / 1,193 conn/s） | **`10,000 / 10,000`（0 失败，6.47s / 1,546 conn/s）** |
| 60s 保活心跳 / 异常断连 | `12,120` pings / `0` 异常断连 | **`23,680` pings（~400/s）/ `0` 异常断连** |
| 同步 50 路活跃流（500 msg/s × 60s） | `30,000 / 30,000`（0 丢失），P50 `5.43ms` / P99 `20.75ms` | **`30,000 / 30,000`（0 丢失），P50 `3.07ms` / P95 `6.20ms` / P99 `15.45ms`** |
| 容器 RSS 内存（基线 → 峰值 / 单连接增量） | 峰值 `553.9 MiB` / `1 GiB` | **基线 `246.9 MiB` → 峰值 `505.1 MiB` / `1 GiB`（`~25.8 KiB/conn`）** |
| JVM Heap 峰值 / 单连接堆增量 | 峰值 `210.9 MiB` / `512 MiB` | **峰值 `261.4 MiB` / `512 MiB`（`18.4 KiB/conn`）** |
| Netty Pooled Direct Memory | 稳态 **`16.0 MiB`** | **稳态锁定 `16.0 MiB`（0 增长）** |
| 稳态容器 CPU / 活跃线程 / EventLoop 积压 | 平均 `18.7%` / `0` 积压 | **平均 `~20.9%`（200% 配额内）/ 仅 `48` 条活线程 / `0` 积压** |
| 60s 稳态 G1GC 停顿 | — | **仅 4 次，累计 `60ms`（均值 `15ms`）** |
| 全量断连后残留（连接 / 频道 / 错误日志） | `0 / 0 / 0` | **`0 / 0 / 0`（CPU 立即回落至 `0.24%`）** |

---

## 4. 5 分钟长稳态混合混沌与堆外内存稳定性实测（Suite C）

命令：`node scripts/bench/agent-infra-sustained-chaos.mjs --tag clean2-wm-chaos-300s --duration-sec 300 --streams 120 --slow-ratio 0.10 --slow-payload-bytes 16384 --hz 10 --bus-mode kafka`
原始证据：`scripts/results/agent-infra/sustained-chaos-clean2-wm-chaos-300s-my8ngiyn.json`

同时叠加：**108 路健康跨节点流式会话 + 12 路全程停读慢消费（16 KiB × 10 Hz）+ 周期性随机跨节点重连波 + 中途 `gateway-2` 优雅停机重启 + 结尾超窗 MySQL 冷回源**（客户端重连游标采用连续确认水位 `contiguousServerSeq`），全程每 15s 采集时序指标：

| 观测维度 | 实测结果 |
| --- | --- |
| **健康消息全量对账** | **`324,000 / 324,000`（100.000%）**，`missing=0`、`seqGaps=0`、`unexpectedDuplicates=0`、`reorderedLocalSeq=0`、`wrong=0`（交叠补发去重 `604` 帧） |
| **5 分钟全周期健康流延迟与积压** | **E2E P50 `8.92ms` / P95 `11.94ms` / P99 `24.71ms`**；全部 20 个 15s 采样窗口 **`lag=0`** |
| **长连接保活** | 发送 `2,450` 次心跳，`unexpectedHealthyCloses=0`，`reconnectErrors=[]` |
| **Netty 反压隔离** | 12 路慢连接全程 300s 持续触发反压丢弃 **`32,161` 帧**，**0 OOM**、同节点健康流 0 阻塞 |
| **Netty Pooled Direct Memory 5 分钟曲线** | 基准 `{gw-1:16, gw-2:16, gw-3:16} MiB` → `t=32s` 池化 Arena 预热至 `{40, 16, 40} MiB` → **`t=32s` 至 `t=302s`（连续 4.5 分钟）完全水平 `{40, 16, 40} MiB`（预热后斜率 `0.00 MiB/min`）**，证伪内存泄漏 |
| **`gateway-2` 中途优雅停机与重启** | **`35 / 35`（100%）** 订阅连接收到 `RECONNECT`，`migrationFailures=0`，迁移追平 **P50 `265.7ms` / P99 `270.2ms`**，Redis 槽位 **`4.52s`** 主动释放（vs 30s TTL），节点恢复 **`7.28s`** |
| **周期性跨节点重连波** | **`64 / 64`** 全部成功（0 失败），追平 **P50 `150.6ms` / P99 `530.1ms`** |
| **超窗 MySQL 冷回源** | 精确触发 `cursor_expired`，分页回源补齐 **`1,249 / 1,249`**（`missing=0`，`passed: true`） |
| **网关错误计数** | 三节点 `error` 日志为 `0`，结束 `inflight=0`、`pausedPartitions=0` |

---

## 5. 并发一致性、优雅停机与补发风暴专项实测摘要（M3 / Stage 3）

- **高并发“一订一退”路由一致性**（[BENCHMARK_REPORT.md](BENCHMARK_REPORT.md)）：连接级引用 Set（`instanceId::connectorId`）+ `{channel}` Hash Tag 双 Key Lua 原子释放 + 本地 `ConcurrentHashMap.compute` 原子索引，在 3 节点 + Redis 7 的 **1,280 轮同 tick 并发订退互换**中实现 **`1,280 / 1,280` 零静默丢消息、断连后 Redis 路由表 0 残留**。
- **优雅停机 vs `SIGKILL` 强杀对比**（[BENCHMARK_REPORT.md](BENCHMARK_REPORT.md)）：`SmartLifecycle` 分阶段停机对比进程强杀，实现 **10/10（100%）** 主动 `RECONNECT` 迁移（P99 `309ms`）、上行在途丢帧 **`3.00% → 0.00%`**、Redis 槽位回收 **`25.0s → 4.6s`（快 5.5×）**、下游故障窗口异常丢帧减少 **`99.2%`**。
- **批量并发重连风暴**（[AGENT_INFRA_RESULTS.md](AGENT_INFRA_RESULTS.md)）：100 / 200 / **300 路**同时跨节点断线重连携带 `lastSeq` 补发，全部 **0 缺失 / 0 重复 / 0 乱序**，重连至 `CAUGHT_UP` **P99 `146.8ms`**。

---

## 6. 压测与独立审查驱动修复的真实工程缺陷（全链路闭环）

1. **Kafka 水位跟踪器瞬时失败导致分区永久死锁（审查 `[Important #1]`）**：`markFailed` 后无重试/回拨路径导致分区高水位永久暂停 → 改为 poll 线程先刷连续确认前缀、再 `consumer.seek(tp, failedOffset)` + `resume` + 递增 `epoch` 栅栏屏蔽旧回调 + 暴露 `relaygate.kafka.watermark.seek_retries`。
2. **并发订阅本地索引孤儿 Set 竞态（实验 2 压测抓出）**：`ConcurrentHashMap.computeIfAbsent().add()` 与 `computeIfPresent() -> null` 存在窗口竞态 → 改为原子 `compute()` 并补充 5,000 轮双线程回归单测。
3. **重连游标乱序推进导致跨节点迁移尾帧漏补（Suite C 混沌压测抓出）**：客户端以 `maxServerSeq` 作为重放游标会在跨实例 Topic 乱序到达时跳过在途尾帧 → 改为连续确认水位 `contiguousServerSeq`，5 分钟 324,000 帧混沌对账由 59 帧缺口压至 **0 缺失**。
4. **旧 MySQL 库升级列缺失（审查 `[Important #2]`）**：新增 `ControlSchemaMigrator` 启动幂等 `ALTER TABLE` 迁移并补 H2 升级回归单测。
5. **Antigravity Sidecar 模糊失败误标终态 & 多步 `DONE` 过早完结（审查 `[Important #3, #4]`）**：HTTP `502`/`504`/超时/读中断改为 `UNCERTAIN`，隐式 `PLANNER_RESPONSE(DONE)` 增加 `RELAYGATE_AGY_SETTLE_MS` 稳定窗口；发送前历史快照失败改为 fail-fast。

---

## 7. 验证汇总

- **全模块单元与集成测试**：`mvn test` → **66 / 66 全绿**（`relaygate-protocol: 3`、`relaygate-gateway: 34`、`relaygate-control: 3`、`relaygate-daemon: 26`）。
- **独立代码审查（按 [REVIEW.md](../REVIEW.md)）**：累计完成多轮独立审查，最终均收口 **`No issues found.`**。
- **尚未覆盖的边界（诚实标注）**：公网 HTTPS/WSS 域名接入与蜂窝弱网锁屏推送尚未执行；所有多节点集群压测均在本机 Docker 隔离环境完成。
