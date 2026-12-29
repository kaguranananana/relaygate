# RelayGate 项目状态

最后更新：2026-12-29 | 当前分支：`main` | 已完成基准：`M5（原会话接续 + Kafka 滑动水位架构 + 多节点混沌压测）`

**先读[产品定位与技术研究方向](PRODUCT.md)与[M5 统一架构与压测报告](BENCHMARK_AND_ARCHITECTURE_REPORT.md)。** 本次已完成 Codex / Antigravity 桌面原会话接续与可靠指令状态机、Kafka 分区级滑动水位批提交架构（含 G1GC 容器修复与失败回拨自愈）、真实 3 节点集群 4 窗口故障注入 / 三模式压测 / 5 分钟混合混沌验证，并通过 2 轮独立代码审查（终审 `No issues found.`），全模块单测 **55/55** 全绿。

## 已完成与实测验证

- **M0 & M1（已完成，推送至 `kaguranananana/relaygate` Private）**
  - `relaygate-protocol`：强类型 `ChannelName`（构造期白名单 + 禁 `{}` Hash Tag 防护）、`WSEnvelope`、`WSFrameType`、`TransportErrorCode`、`WSEnvelopeCodec`。
  - `relaygate-gateway`：Netty WS Server（单向心跳 + `RECONNECT` + Drain 优雅停机）、`ChannelWriteSupport`（高低水位反压 + 显式 `release()`）、`ChannelAffinityExecutor`、`RedisRingBufferService`（ZSet + Hash + 3 段 Lua 脚本）、`MessageRouter`、`AckTracker`、`JwtTokenService`、`GatewayHttpController`。
  - `relaygate-daemon` & `web-console/index.html`：单机端到端闭环。
- **M2（已完成并通过全套单测、3 节点真实集群 E2E 与 2 轮独立代码审查）**
  - **Kafka 三模式总线 & 两跳精准路由**：支持 `local` / `kafka-broadcast` / `kafka`（公共总线 `rg.bus` 同 Group 均摊 → 实例 Topic `rg.inst.0..N` 精准投递）；第一跳/第二跳亲和线程池隔离；`asyncAcks=true` + 发送 Future 完成后才提交位点（瞬时失败不跳过位点）。
  - **Redis `SETNX + PEXPIRE` 槽位租约与失活栅栏**：`TopicSlotClaimer` 后台定时 Lua 校验 owner 续租 + `SmartLifecycle` 优雅退出 Lua 释放；租约永久丢失时立即栅栏停止 Hop-1/Hop-2 消费者，防止分区瓜分。
  - **并发“一订一退”竞态根治 & 崩溃自愈**：`ChannelInstanceRoutingService` 采用连接级引用 Set（`{instanceId}::{connectorId}`）+ `{channel}` Hash Tag + 双 Key Lua 原子释放；崩溃接管扫描 + Hop-2 空订阅懒清理通过同一把双 Key Lua 清除僵尸成员；空路由/Redis 异常时 `persist=true` 自投本机实例 Topic 兜底落 RingBuffer。
  - **非阻塞 Netty 帧处理与冷缓存保序**：L1 Caffeine + L2 Redis + Control HTTP 旁路鉴权（瞬时 5xx 不写入负缓存，冷缓存同连接 `DATA` 帧严格 FIFO 保序）。
  - **`relaygate-control`（MySQL 8 冷路径）**：设备/会话归属权真源（防跨用户覆盖劫持 + 禁用无密钥自签 admin）、`X-Internal-Secret` 保护的 ACL 校验与 Redis 旁路预热、Daemon `EventBatch` JDBC `INSERT IGNORE` 幂等批写（`MEDIUMTEXT`）、JWT + ACL 保护的 `cursor_expired` 游标分页冷回源 API 及 H5 自动降级。
- **M3（已完成并跑通 4 组真实 3 节点集群压测与故障/竞态演练，详见 [BENCHMARK_REPORT.md](BENCHMARK_REPORT.md)）**
  - **Prometheus 可观测性补全**：新增 `GatewayMetrics` 统一暴露端到端延迟直方图（`relaygate.delivery.latency`）、两跳耗时拆分（`relaygate.kafka.hop1.latency` / `hop2.latency`）、入出站帧大小分桶（`relaygate.frame.size.bytes`）、补发/超窗计数（`relaygate.replay.total` / `frames.total` / `cursor_expired`）、无效路由计数（`relaygate.route.no_local_subscriber`）与 Netty Pooled Direct Memory 指标，并补充 [deploy/promql-queries.md](../deploy/promql-queries.md)。
  - **压测驱动发现并根治的 4 个真实生产级缺陷**：
    1. `SubscriptionRegistry` 中 `computeIfAbsent().add()` 与 `computeIfPresent() -> null` 的 CHM 孤儿 Set 竞态 → 改为原子 `compute()` + 5,000 轮双线程回归单测；
    2. `BusRouterConsumer` 亲和线程内同步 `.get()` 阻塞 Kafka `linger.ms` 批处理 → 改为非阻塞 `.whenComplete()` 回调提交位点（保持单频道 FIFO 与失败不提交语义）；
    3. `ChannelWriteSupport.writeWithBackpressureDeadline` 解决大批量 RingBuffer 补发（35.2 MiB）自反压丢帧，同时整批共享 3s 总预算并在超时时关闭卡顿连接，避免阻塞共享 `lifecycleExecutor` 条带；
    4. `RedisPerChannelSeqGenerator` 修复 Redis Lua 5.1 `tostring()` 对 16 位毫秒序号科学计数法截断（改用 `string.format('%.0f', nextSeq)`）；`NettyWebSocketServer.stop()` 停组后先排空 `lifecycleExecutor` 再由 `TopicSlotClaimer`（`SmartLifecycle` + 直接注入 `StringRedisTemplate`）Lua 释放槽位，并配置 `stop_grace_period: 20s`。
  - **4 组真实 3 节点集群实测核心结论**：
    - 实验 1（广播 vs 两跳）：投递阶段 Kafka 消费量 **-66.7%**（18,000 → 6,000），有效投递比 **33.33% → 100.00%**，Hop-1/Hop-2 P95 **7.7ms / 4.5ms**，客户端 P50 延迟 **-9.9%**；
    - 实验 2（一订一退竞态）：朴素 `check-local + SREM` 丢消息率 **39.06%（500/1,280）** vs 生产双 Key Lua **0.00%（0/1,280）+ 0 残留**；
    - 实验 3（慢消费反压）：35.2 MiB 突发灌入安全丢弃 **556 帧**，Netty Direct Memory 稳态 **12→16 MiB**，同节点健康连接 **160/160（100%）** 无阻塞，重连补齐 **800/800 严格单调有序**，真实首帧 `evictedSeq` + Redis `ZCARD=1,048` 证实异步裁剪与 `cursor_expired` 降级计数；
    - 实验 4（优雅停机 vs SIGKILL）：优雅停机 **10/10** 收到 `RECONNECT`、P99 **309ms** 迁移补发、上行在途 **0/309 丢失（vs 9/300）**、槽位释放 **4.6s vs 25.0s（快 5.5×）**、下游窗口丢帧减少 **99.2%**（5 vs 600）。
  - **已执行验证**：`mvn test` 5 模块 **21/21** 全绿；真实 3 节点集群 `scripts/verify-cluster-m2.mjs` **6/6** 绿；`scripts/bench/run-all.mjs` 4 组自动化实验全部退出码 0；2 轮独立代码审查最终 `No issues found.`。
- **M4（已完成公网全套分布式集群上线、手机 H5 联调与端到端验收）**
  - **公网生产编排（[deploy/docker-compose.prod.yml](../deploy/docker-compose.prod.yml) & [deploy/nginx.conf](../deploy/nginx.conf)）**：单台 2C4G 云主机部署完整分布式架构——`Nginx`（`least_conn` 反代 WS + 托管 H5 + 显式 `403` 屏蔽 `/internal/`，开放 `80/8080`）+ **`2 × Gateway`**（`gw-prod-1` / `gw-prod-2`，`bus-mode=kafka`）+ **`Kafka 3.8 KRaft`**（限堆 `256m–384m`）+ `Redis 7` + `MySQL 8` + `relaygate-control`；整机实测稳态内存 **2.3 / 3.4 GiB**（`Swap 0B`），7 容器全部 `healthy`。
  - **公网访问口令护栏与会话列表 API**：`ControlProperties` 新增 `access-passcode`（非空时对 `/api/v1/auth/token` 做常量时间口令校验，防止公网任意签发 JWT）；新增 `GET /api/v1/sessions`（归属权隔离）；补充 [ControlPasscodeAuthTest.java](../relaygate-control/src/test/java/io/relaygate/control/ControlPasscodeAuthTest.java)。
  - **手机端 H5 与本机 Daemon 生产增强**：升级 [web-console/index.html](../web-console/index.html)（移动端安全区与 `100dvh` 适配、同源自动连接、口令登录持久化、设备/会话侧滑抽屉、按 `runId` 聚合的流式输出卡片与复制、20s 心跳、断线指数退避重连与 MySQL 冷回源）；升级 [LocalAgentDaemon.java](../relaygate-daemon/src/main/java/io/relaygate/daemon/LocalAgentDaemon.java)（口令自动鉴权与设备注册、20s 心跳保活、断线自动重连并刷新 Token、Shade 单文件可执行 JAR 与 [scripts/start-daemon.sh](../scripts/start-daemon.sh)）。
  - **公网真实跨节点验收**：实测手机 H5（`8080` 端口）与本机 Mac Daemon 经 Nginx `least_conn` 分别落在 `gw-prod-2` 与 `gw-prod-1`，Redis 槽位租约 `rg:slot:rg.inst.0/1` 正常续租，Prometheus `hop1/hop2` 计数与 `no_local_subscriber=0` 证实真实跨节点 Kafka 两跳精准投递，MySQL 冷回源 5/5 完整，Nginx 重启后 Daemon 1 秒内自动重连恢复。

## 后续可选演进

- [ ] **产品体验增强**：本机 Daemon 接入 Claude Code / Codex 结构化 JSON 流式会话，手机 H5 升级为自然语言 Markdown 对话界面（告别手动敲 CLI 命令）。
- [ ] **HTTPS / 域名接入**：绑定备案域名与 TLS 证书支持 `https://` 与 `wss://`。
