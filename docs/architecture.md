# RelayGate 架构设计文档

## 1. 核心设计原则（Day-1 边界）

1. **Pure Pipe（纯管道）**：Gateway 不解析业务 `payload`，不承担业务状态机，仅依赖外层 `WSEnvelope` 传输字段完成路由、缓冲、去重、补发与 ACK 协调。
2. **热冷严格分离**：热路径（Netty → MessageBus → RingBuffer → Netty）零同步 DB IO；MySQL 仅位于控制面冷路径（权限真源、Daemon 批量事件归档、`cursor_expired` 超窗回源）。
3. **不变量沉入类型层**：`ChannelName` 构造期强制校验命名空间白名单且禁止 `{` / `}`，确保 `{channel}` Hash Tag 在 Redis 分片/集群下永远落于单槽位，支撑双 Key Lua 原子操作。
4. **可切换总线策略**：通过 `MessageBus` 接口区分 `local`（单机低内存自用模式）与 `kafka`（多实例两跳精准路由集群模式）。

## 2. 关键可靠性设计

### 2.1 Netty 出站反压与 Direct Memory 防护
- 每次出站写前检查 `channel.isActive()` 与 `channel.isWritable()`；
- 超出高水位线时显式调用 `frame.release()` 防止 `ByteBuf` 引用泄漏，按位掩码（每 1024 次）节流告警避免日志风暴；
- 客户端因弱网断连后携带 `lastSeq` 重连，通过 Ring Buffer 补回反压期间缺失帧。

### 2.2 优雅停机（RECONNECT + Drain 窗口）
1. 关闭 `serverChannel`，停止接收新连接；
2. 遍历所有活跃连接写入 `RECONNECT` 帧；
3. 挂 `ChannelFutureListener`，待 flush 完成后延迟 `drainMillis` 关闭连接（允许在途上行帧排空），而非 write 后立即 close 触发 RST；
4. `allChannels.newCloseFuture().await(...)` 等待关闭收敛后再 shutdown EventLoopGroup。

### 2.3 Redis ZSet + Hash + Lua Ring Buffer
- ZSet（`rg:rb:{channel}`）存 `member=messageId, score=seq`，Hash（`rg:rb:{channel}:body`）存序列化记录；
- `APPEND_IF_ABSENT` Lua 脚本原子实现 O(1) `ZSCORE` 幂等判重 + 写入 + `PEXPIRE`；
- 超出 `maxRecords + trimThreshold` 时通过单线程异步执行器 + 分布式锁 + `TRIM` Lua 脚本分批裁剪，避免大 Key 同步阻塞 Redis；
- `replay(channel, lastSeq)` 检测 `lastSeq < earliestSeq` 时抛出 `CURSOR_EXPIRED`，触发客户端降级调用控制面 MySQL 回源。
