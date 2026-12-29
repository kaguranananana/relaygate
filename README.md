# RelayGate

> **面向 AI Agent 与远程设备的双向实时 WebSocket 长连接网关（Java 17 · Netty · Kafka · Redis Lua · MySQL）**

RelayGate 连接手机、Web 控制台与远端 Agent 执行设备。用户可以在电脑发起长任务，目标是在离开电脑后从手机查看进度、接收完成通知，再向原会话发送下一步指令。Codex 与 Antigravity 的桌面原会话已分别完成本机读写验证，手机端完整接续仍在开发计划中。

网关以 Netty 处理双向长连接，通过可切换的消息总线支持单实例转发与 Kafka 集群路由，使用 Redis 维护路由和近期事件，MySQL 在控制面负责归属与历史归档。详见[产品定位与技术研究方向](docs/PRODUCT.md)和[项目状态](docs/PROJECT_STATUS.md)。

## 核心架构特性

- **纯管道与统一连接者**：网关不解析业务 `payload`、不当状态权威；前端 UI 与本机 Agent Daemon 在网关视角下平等抽象为 Connector，基于强类型 `ChannelName` 路由。
- **Netty 生产级防护**：高低水位线（`Channel.isWritable()`）出站反压 + 显式 `ByteBuf.release()` 防 Direct Memory OOM + 补发水位节流；`SmartLifecycle` 分阶段优雅停机（先关监听端口 → 广播 `RECONNECT` → Drain 窗口排空在途帧 → Kafka `leaveGroup` → Redis Lua 立即释放槽位）。
- **断线续传 Ring Buffer**：基于 Redis **ZSet + Hash + Lua 原子脚本**实现 per-channel 幂等写入与 `lastSeq` 断线补发；分布式锁 + 异步分批 `trim` 防大 Key 阻塞；超窗返回 `cursor_expired` 降级由控制面 MySQL 冷回源。
- **多实例两跳精准路由 & 竞态根治**：Redis `SETNX + TTL` 续租槽位认领 + Kafka 总线/实例 Topic 两跳精准路由消除 $O(N)$ 广播；连接级引用 Set（`instanceId::connectorId`）+ `{channel}` Hash Tag + 双 Key Lua 脚本 + 原子 `SubscriptionRegistry.compute` 彻底根治并发“一订一退”路由误删丢消息。
- **Prometheus 全链路可观测性**：内置端到端延迟直方图（`relaygate.delivery.latency`）、两跳耗时拆分（`hop1`/`hop2`）、入出站帧大小分桶、补发/超窗计数与 Netty Pooled Direct Memory 指标，配套 [PromQL 查询清单](deploy/promql-queries.md)。

## 实验记录与适用范围

[早期三实例实验](docs/BENCHMARK_REPORT.md)覆盖路由对照、并发订退、慢连接补发和停机演练。[跨节点流式实验](docs/AGENT_INFRA_RESULTS.md)进一步拆分了消费等待、位点提交和批量重连耗时。均为本机实验。

- 路由对照中，每个频道只有一个订阅实例。投递阶段的消费量不包含第一跳路由消费和转发写入。并发订退的命中率只描述特定交错下的竞态复现。
- 慢连接实验验证了单次窗口内重放。早期报告的直接内存数字与本机保留的 `scripts/results/exp3-backpressure.json` 有出入，该文件的 Netty 采样值从 32 MiB 到峰值 36 MiB，无法据此判断长期泄漏。
- 优雅停机缩短了实例槽位回收时间。客户端中断时长和最终消息缺口需要独立核验。300 路跨节点压测的多轮尾延迟仍有明显波动。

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
