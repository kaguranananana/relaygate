# RelayGate

> **面向 AI Agent 与远程设备的双向实时 WebSocket 长连接网关（Java 17 · Netty · Kafka · Redis Lua · MySQL）**

RelayGate 是一个**纯管道（Pure Pipe）式实时消息传输基础设施**，用于统一连接多端控制台（手机 H5 / Web / IDE）与运行在本机或云端的 AI Agent 守护进程（Claude Code / Codex / Shell Daemon），提供**毫秒级流式输出转发、断网重连补发（Ring Buffer）、高低水位反压防 OOM、多实例两跳精准路由、并发订阅竞态根治与优雅停机**。

## 核心架构特性

- **纯管道与统一连接者**：网关不解析业务 `payload`、不当状态权威；前端 UI 与本机 Agent Daemon 在网关视角下平等抽象为 Connector，基于强类型 `ChannelName` 路由。
- **Netty 生产级防护**：高低水位线（`Channel.isWritable()`）出站反压 + 显式 `ByteBuf.release()` 防 Direct Memory OOM；`SmartLifecycle` 优雅停机（先关监听端口 → 广播 `RECONNECT` → Drain 窗口排空在途帧 → 关闭连接与线程组）。
- **断线续传 Ring Buffer**：基于 Redis **ZSet + Hash + Lua 原子脚本**实现 per-channel 幂等写入与 `lastSeq` 断线补发；分布式锁 + 异步分批 `trim` 防大 Key 阻塞；超窗返回 `cursor_expired` 降级由控制面 MySQL 冷回源。
- **多实例两跳精准路由 & 竞态根治** *(M2)*：Redis `SETNX + TTL` 续租槽位认领 + Kafka 总线/实例 Topic 两跳精准路由消除 $O(N)$ 广播；连接级引用 Set（`instanceId::connectorId`）+ `{channel}` Hash Tag + 双 Key Lua 脚本彻底根治并发“一订一退”路由误删丢消息。

## 模块结构

| 模块 | 职责 |
| --- | --- |
| `relaygate-protocol` | 纯传输协议信封（`WSEnvelope`）、强类型 `ChannelName`（构造期强制防 `{}` Hash Tag 冲突）、错误码（零 Spring 依赖） |
| `relaygate-gateway` | 核心 Netty WebSocket 网关、连接/订阅管理、Channel 亲和线程池、反压、优雅停机、Redis Lua RingBuffer、两跳 Kafka 路由、ACK 重传 |
| `relaygate-control` | 轻量控制面：JWT 鉴权与设备归属真源、Daemon `EventBatch` 异步批写 MySQL、超窗历史游标回源 REST API |
| `relaygate-daemon` | 极简本机 Agent 守护进程：主动 WS 连云端网关，桥接本机 CLI Agent / Shell |
| `web-console` | 极简单页 H5 手机控制台：设备切换、流式对话、断网 `lastSeq` 自动续传、批准/停止控制 |

## 快速开始

```bash
# 运行全部 5 模块单元测试与并发/控制面回归测试
mvn clean test

# 一键启动 3 节点 Gateway + Kafka KRaft + Redis 7 + MySQL 8 + Control + Prometheus 集群
mvn -DskipTests package
docker compose -f deploy/docker-compose.yml up -d --build
node scripts/verify-cluster-m2.mjs
```

## 里程碑进度

- [x] **M0**：初始化仓库与 `relaygate-protocol` 强类型契约层
- [x] **M1**：Netty 网关核心 + Redis Lua RingBuffer + 极简 Daemon & H5 端到端闭环
- [x] **M2**：Kafka 三模式两跳精准路由 + TTL 槽位续租与栅栏 + 双 Key Lua 竞态根治 + MySQL 控制面与 3 节点集群
- [ ] **M3**：Prometheus 可观测性 + 4 组自动化压测与故障/竞态对照演练
- [ ] **M4**：云主机部署自用 + 完整实测文档与演示
