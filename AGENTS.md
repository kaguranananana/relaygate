# RelayGate

- **项目定位**：面向 AI Agent 与远程设备的双向实时 WebSocket 长连接网关（开源实现，参考架构见 `/Users/anontokyo/Downloads/Project/Learn/java-ks/ws-gateway`，不引入任何公司内部依赖）。
- **核心架构不变量**：
  - **纯管道与热冷分离**：`relaygate-gateway` 热路径（Netty → MessageBus → Redis RingBuffer → Netty）不做同步 DB IO、不解析业务 `payload`；MySQL 仅位于 `relaygate-control` 冷路径（设备/会话归属权真源、Daemon 批量事件归档、`cursor_expired` 超窗回源）。
  - **强类型频道约束**：所有频道经 `ChannelName.parse/of` 构造，禁止 `{`、`}` 与空白字符（保障 Redis `{channel}` Hash Tag 双 Key Lua 单槽位执行）。
  - **反压与堆外内存安全**：Netty 出站写统一走 `ChannelWriteSupport`，被反压或非活跃丢弃时显式 `release()`。
- **文档与审查**：进度看 [PROJECT_STATUS.md](docs/PROJECT_STATUS.md)，架构见 [architecture.md](docs/architecture.md)，审查按 [REVIEW.md](REVIEW.md)。
- **构建与验证**：默认 `mvn test`（Java 17 / Maven 3.9）；远端私有库 `kaguranananana/relaygate`（`main`）。
