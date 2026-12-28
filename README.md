# RelayGate

> **面向 AI Agent 与远程设备的双向实时 WebSocket 长连接网关（Java 17 · Netty · Kafka · Redis Lua · MySQL）**

RelayGate 是一个**纯管道（Pure Pipe）式实时消息传输基础设施**，用于统一连接多端控制台（手机 H5 / Web / IDE）与运行在本机或云端的 AI Agent 守护进程（Claude Code / Codex / Shell Daemon），提供**毫秒级流式输出转发、断网重连补发（Ring Buffer）、高低水位反压防 OOM、多实例两跳精准路由、并发订阅竞态根治与优雅停机**。

## 核心架构特性

- **纯管道与统一连接者**：网关不解析业务 `payload`、不当状态权威；前端 UI 与本机 Agent Daemon 在网关视角下平等抽象为 Connector，基于强类型 `ChannelName` 路由。
- **Netty 生产级防护**：高低水位线（`Channel.isWritable()`）出站反压 + 显式 `ByteBuf.release()` 防 Direct Memory OOM + 补发水位节流；`SmartLifecycle` 分阶段优雅停机（先关监听端口 → 广播 `RECONNECT` → Drain 窗口排空在途帧 → Kafka `leaveGroup` → Redis Lua 立即释放槽位）。
- **断线续传 Ring Buffer**：基于 Redis **ZSet + Hash + Lua 原子脚本**实现 per-channel 幂等写入与 `lastSeq` 断线补发；分布式锁 + 异步分批 `trim` 防大 Key 阻塞；超窗返回 `cursor_expired` 降级由控制面 MySQL 冷回源。
- **多实例两跳精准路由 & 竞态根治**：Redis `SETNX + TTL` 续租槽位认领 + Kafka 总线/实例 Topic 两跳精准路由消除 $O(N)$ 广播；连接级引用 Set（`instanceId::connectorId`）+ `{channel}` Hash Tag + 双 Key Lua 脚本 + 原子 `SubscriptionRegistry.compute` 彻底根治并发“一订一退”路由误删丢消息。
- **Prometheus 全链路可观测性**：内置端到端延迟直方图（`relaygate.delivery.latency`）、两跳耗时拆分（`hop1`/`hop2`）、入出站帧大小分桶、补发/超窗计数与 Netty Pooled Direct Memory 指标，配套 [PromQL 查询清单](deploy/promql-queries.md)。

## M3 真实 3 节点集群实测结论摘要

以下数据均在本地真实 3 节点 Docker 集群（`3 × Gateway + Kafka 3.8 KRaft + Redis 7 + MySQL 8 + Control + Prometheus`）实测产出，完整原始数据与分析见 [docs/BENCHMARK_REPORT.md](docs/BENCHMARK_REPORT.md)：

| 对照实验 | 基线 / 故障组 | RelayGate 生产实现 | 量化收益 |
| :--- | :--- | :--- | :--- |
| **实验 1：广播 vs 两跳路由**（60 频道 / 6,000 消息） | 投递消费 18,000 帧，有效投递比 33.33%，无效空转 66.67%，P50 174.0ms | 投递消费 **6,000 帧**，有效投递比 **100.00%**，无效空转 **0.00%**，P50 **156.7ms**（Hop-1/Hop-2 P95 **7.7ms / 4.5ms**） | 投递阶段 Kafka 消费 **-66.7%**，有效投递比 **3.0×**，P50 延迟 **-9.9%** |
| **实验 2：高并发“一订一退”竞态**（16 组 × 80 轮 = 1,280 次并发互换） | 朴素 `check-local + SREM` 命中 **500 次**竞态（**39.06%** 静默丢消息） | 双 Key Lua + 原子本地索引 **0 命中（0.00% 丢失）**，断连后 Redis 路由 **0 残留** | 静默丢消息率 **39.06% → 0.00%** |
| **实验 3：慢消费者反压与补发**（TCP 停读灌入 800×45KB = 35.2 MiB） | 无反压将引发 Netty 堆外内存暴涨/OOM | 安全反压丢弃 **556 帧**，Netty Direct Memory 稳态 **12→16 MiB**，同节点健康连接 **160/160（100%）**，重连补齐 **800/800 严格有序** | 零泄漏/零 OOM，重连 **100%** 无损续传 |
| **实验 4：优雅停机 vs SIGKILL**（持续推流中停 `gateway-2`） | `SIGKILL`：0/10 收到 `RECONNECT`，槽位等待 **25.0s** TTL，上行丢 **9 帧**，下游窗口丢 **600 帧** | `SIGTERM` 优雅停机：**10/10** 收到 `RECONNECT`，P99 **309ms** 迁移，槽位 **4.6s** Lua 释放，上行在途 **0 丢失**，下游窗口仅 **5 帧** | 槽位回收 **快 5.5×**，上行在途 **0 丢失**，下游扰动 **-99.2%** |

## 模块结构

| 模块 | 职责 |
| --- | --- |
| `relaygate-protocol` | 纯传输协议信封（`WSEnvelope`）、强类型 `ChannelName`（构造期强制防 `{}` Hash Tag 冲突）、错误码（零 Spring 依赖） |
| `relaygate-gateway` | 核心 Netty WebSocket 网关、连接/订阅管理、Channel 亲和线程池、反压与补发节流、优雅停机、Redis Lua RingBuffer、两跳 Kafka 路由、Prometheus 指标、ACK 重传 |
| `relaygate-control` | 轻量控制面：JWT 鉴权与设备归属真源、Daemon `EventBatch` 异步批写 MySQL、超窗历史游标回源 REST API |
| `relaygate-daemon` | 极简本机 Agent 守护进程：主动 WS 连云端网关，桥接本机 CLI Agent / Shell |
| `web-console` | 极简单页 H5 手机控制台：设备切换、流式对话、断网 `lastSeq` 自动续传、批准/停止控制 |

## 快速开始与一键复现压测

```bash
# 1. 运行全部 5 模块单元测试与并发/指标回归测试（21/21）
mvn clean test

# 2. 一键启动 3 节点 Gateway + Kafka KRaft + Redis 7 + MySQL 8 + Control + Prometheus 集群
mvn -DskipTests package
docker compose -f deploy/docker-compose.yml up -d --build
node scripts/verify-cluster-m2.mjs

# 3. 一键复现 M3 全部 4 组压测与故障/竞态对照实验
node scripts/bench/run-all.mjs

# 4. 清理测试集群
docker compose -f deploy/docker-compose.yml down -v
```

## 公网云主机部署与真机联调（M4）

支持在单台 2C4G 云主机上部署完整分布式架构（`Nginx least_conn + 2 × Gateway + Kafka KRaft + Redis 7 + MySQL 8 + Control`）：

```bash
# 1. 本地编译并打包 Gateway / Control / 可执行 Daemon JAR
mvn clean test package

# 2. 云主机准备密钥（参考 deploy/.env.example）并启动生产集群
cp deploy/.env.example deploy/.env && chmod 600 deploy/.env
docker compose -f deploy/docker-compose.prod.yml up -d --build

# 3. 本机启动 Agent Daemon 连入云端网关，随后用手机浏览器打开 http://<云主机IP>:8080
RELAYGATE_SERVER=http://<云主机IP>:8080 RELAYGATE_PASSCODE=<你的口令> ./scripts/start-daemon.sh
```

## 里程碑进度

- [x] **M0**：初始化仓库与 `relaygate-protocol` 强类型契约层
- [x] **M1**：Netty 网关核心 + Redis Lua RingBuffer + 极简 Daemon & H5 端到端闭环
- [x] **M2**：Kafka 三模式两跳精准路由 + TTL 槽位续租与栅栏 + 双 Key Lua 竞态根治 + MySQL 控制面与 3 节点集群
- [x] **M3**：Prometheus 可观测性 + 4 组自动化压测与故障/竞态对照演练 + 实测报告落盘
- [x] **M4**：公网云主机部署（Kafka + 双节点 Gateway + Nginx 负载均衡 + 口令鉴权 + 手机 H5 与 Daemon 自愈重连）与真机端到端验收
