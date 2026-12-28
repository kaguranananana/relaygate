# RelayGate 项目状态

最后更新：2026-12-28 | 当前分支：`main` | 最新基准：`M1 完成`

## 已完成与实测验证

- **M0 & M1（已完成，推送至 `kaguranananana/relaygate` Private）**
  - `relaygate-protocol`：强类型 `ChannelName`（构造期白名单 + 禁 `{}` Hash Tag 防护）、`WSEnvelope`、`WSFrameType`、`TransportErrorCode`、`WSEnvelopeCodec`。
  - `relaygate-gateway`：
    - Netty WebSocket Server（`SmartLifecycle`、HTTP 空闲兜底、单向心跳检测、先关监听 → 广播 `RECONNECT` → Drain 窗口优雅停机）；
    - `ChannelWriteSupport`（高低水位 `isWritable()` 反压 + 显式 `ByteBuf.release()` + 1/1024 告警节流）；
    - `ChannelAffinityExecutor`（按 `channel` 哈希亲和的条带化串行线程池）；
    - `RedisRingBufferService`（ZSet + Hash + 3 段 Lua 脚本：幂等 `APPEND_IF_ABSENT`、异步分布式锁分批 `TRIM`、`UNLOCK`）与 `InMemoryRingBufferService`；
    - `MessageRouter`（Caffeine 去重 + 异常回滚 + 单调 `seq` + 扇出 + ACK 注册）、`AckTracker`、`JwtTokenService`、`GatewayHttpController`。
  - `relaygate-daemon`：`LocalAgentDaemon`（主动 WS 外连网关，流式推送本地命令输出并响应 `stop` 控制命令）。
  - `web-console/index.html`：极简 H5 控制台（设备/会话对话、`lastSeq` 断网续传、停止指令）。
  - **已执行验证**：`mvn test` 全 5 模块 `BUILD SUCCESS`，8/8 测试通过（含 `ChannelNameAndCodecTest` 3/3、`BackpressureAndCoreUnitTest` 4/4、`GatewayEndToEndTest` 真实 TCP/WS 端到端链路 1/1）。

## 下一步里程碑

- [ ] **M2**：Kafka 两跳精准路由 + Redis `SETNX+TTL` 续租槽位认领 + 连接级引用 Set & `{channel}` 双 Key Lua 路由表 + 自投兜底 + `relaygate-control`（MySQL 8 权限真源 / EventBatch 批写 / `cursor_expired` 游标回源）+ Docker Compose 3 节点集群。
- [ ] **M3**：Prometheus 指标完善（TTFT、帧大小分桶、两跳耗时）+ 4 组自动化压测与故障/竞态演练并输出可复现对比报告。
- [ ] **M4**：轻量云主机部署自用 + README 演示图与最终文档收尾。
