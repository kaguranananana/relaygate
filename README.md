# RelayGate

> **面向 AI Agent 与远程设备的双向实时 WebSocket 长连接网关（Java 17 · Netty · Kafka · Redis Lua · MySQL）**

RelayGate 连接手机、Web 控制台与远端 Agent 执行设备。用户可以在电脑发起 Codex / Antigravity 长任务，离开电脑后从手机查看脱敏进度、接收去重完成通知，并通过带 `clientRequestId` 幂等对账的原会话续问将下一步指令打回原对话。

网关以 Netty 处理双向长连接，通过可切换的消息总线支持单实例转发（`local`，适用于个人自用）与 Kafka 两跳精准路由（`kafka`，默认分区级滑动水位批提交，适用于多实例集群），使用 Redis 维护路由和近期事件，MySQL 在控制面负责归属与历史归档。详见[产品定位](docs/PRODUCT.md)、[架构设计](docs/architecture.md)和[项目状态与验证入口](docs/PROJECT_STATUS.md)。

## 核心架构特性

- **纯管道与统一连接者**：网关不解析业务 `payload`、不当状态权威；前端 UI 与本机 Agent Daemon 在网关视角下平等抽象为 Connector，基于强类型 `ChannelName` 路由。
- **Netty 生产级防护**：Linux `Epoll` / macOS `NIO` 自适应 + `TCP_NODELAY`；高低水位线（`Channel.isWritable()`）出站反压 + 显式 `ByteBuf.release()` 防 Direct Memory OOM + 补发水位节流；单连接无锁令牌桶入站限流（`rate_limited`）；Netty `HashedWheelTimer` 时间轮有界 ACK 重传；`SmartLifecycle` 分阶段优雅停机（先关监听端口 → 广播 `RECONNECT` → Drain 窗口排空在途帧 → Kafka `leaveGroup` → Redis Lua 立即释放槽位）。
- **断线续传 Ring Buffer & 无缝冷归档**：基于 Redis **ZSet + Hash + Lua 原子脚本**实现 per-channel 幂等写入与 `lastSeq` 断线补发；分布式锁 + 异步分批 `trim` 防大 Key 阻塞；控制面支持独立 Kafka 消费组（`rg-control-archiver`）消费 Hop-1 已定序的 `rg.inst.*` 幂等落 MySQL，超窗 `cursor_expired` 无缝冷回源。
- **多实例两跳精准路由 & 竞态根治**：有界亲和发布池隔离 Kafka Producer（`max.block.ms=500ms`，不阻塞 EventLoop）并支持上行 `PUBLISH_ACK` / 失败回执；Redis `SETNX + TTL` 续租槽位认领 + Kafka 总线/实例 Topic 两跳精准路由消除 $O(N)$ 广播；连接级引用 Set（`instanceId::connectorId`）+ `{channel}` Hash Tag + 双 Key Lua 脚本 + 弃置 Topic 僵尸路由巡检根治并发“一订一退”路由误删与永久宕机泄漏。
- **Prometheus / Grafana 全链路可观测性**：内置端到端延迟直方图（`relaygate.delivery.latency`）、两跳耗时拆分（`hop1`/`hop2`）、入出站帧大小分桶、单连接限流/反压/超窗计数与 Netty Pooled Direct Memory 指标，配套 [PromQL 查询清单](deploy/promql-queries.md) 与 [Grafana 面板](deploy/grafana-dashboard.json)。

## 适用范围与验证边界

RelayGate 区分两类部署与验收方式：**个人自用**使用单 Gateway、`local` 总线（无 Kafka），关注真实日常接续与运维成本；**多节点集群实验**使用多 Gateway、`kafka` 两跳路由，在本机隔离 Docker 回环环境验证跨节点路由、反压、停机与恢复语义。历史本机压测数据不代表公网生产容量或线上 SLA，拓扑决定的消费比例也不等同于整体吞吐收益。全部测试方法、脚本入口与压测边界统一维护在[项目状态与验证入口](docs/PROJECT_STATUS.md#验证与压测入口)。

## 模块结构

| 模块 | 职责 |
| --- | --- |
| `relaygate-protocol` | 纯传输协议信封（`WSEnvelope`）、强类型 `ChannelName`（构造期强制防 `{}` Hash Tag 冲突）、错误码（零 Spring 依赖） |
| `relaygate-gateway` | 核心 Netty WebSocket 网关、连接/订阅管理、Channel 亲和线程池、反压与补发节流、优雅停机、Redis Lua RingBuffer、两跳 Kafka 路由、Prometheus 指标、ACK 重传 |
| `relaygate-control` | 轻量控制面：JWT 鉴权与设备归属真源、Daemon `EventBatch` 异步批写 MySQL、超窗历史游标回源 REST API |
| `relaygate-daemon` | 极简本机 Agent 守护进程：主动 WS 连云端网关，桥接本机 CLI Agent / Shell |
| `web-console` | 极简单页 H5 手机控制台：设备切换、流式对话、断网 `lastSeq` 自动续传、批准/停止控制 |

## 快速开始

```bash
# 1. 运行全部模块单元测试
mvn test

# 2. 启动 3 节点集群（Kafka + Redis + MySQL + Control + Prometheus）并验证基础闭环
mvn -DskipTests package
docker compose -f deploy/docker-compose.yml up -d --build
node scripts/verify-cluster-m2.mjs

# 3. 清理测试集群
docker compose -f deploy/docker-compose.yml down -v
```

更多压测、故障注入与容量探测脚本入口及配置开关见[验证与压测入口](docs/PROJECT_STATUS.md#验证与压测入口)。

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
- [x] **M3**：Prometheus 可观测性 + 4 组自动化压测与故障/竞态验证脚本
- [x] **M4**：公网云主机部署（Kafka + 双节点 Gateway + Nginx 负载均衡 + 口令鉴权 + 手机 H5 与 Daemon 自愈重连）
- [x] **M5**：Codex & Antigravity 桌面原会话接续 + `clientRequestId` 可靠指令状态机与断线对账 + Kafka 分区级滑动水位批提交与失败回拨自愈
- [x] **M5+**：Daemon JWT 自动续期与重连 `lastSeq` 补发 + Gateway 非阻塞发布隔离 / `PUBLISH_ACK` / 单连接令牌桶限流 / Linux `Epoll` + `TCP_NODELAY` / Netty `HashedWheelTimer` 时间轮 ACK + Control `rg-control-archiver` 独立 Kafka 消费组冷归档 + Grafana 面板
