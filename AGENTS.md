# RelayGate

- **项目目标与定位**：面向 AI Agent 与远程设备的双向实时 WebSocket 长连接网关（开源精简生产版，对标参考架构见 `/Users/anontokyo/Downloads/Project/Learn/java-ks/ws-gateway`）。严禁引入任何公司内部依赖；保持核心 Java 代码紧凑可控（目标 3,500–4,500 行）。
- **核心架构不变量**：
  - **纯管道与热冷分离**：`relaygate-gateway` 热路径（Netty → MessageBus → Redis RingBuffer → Netty）严禁同步 DB IO、严禁解析业务 `payload`；MySQL 仅归属 `relaygate-control` 冷路径（设备/会话归属权真源、Daemon 批量事件归档、`cursor_expired` 超窗回源）。
  - **强类型约束**：所有频道必须经 `ChannelName.parse/of` 构造，禁止 `{`、`}` 与空白字符（保障 Redis `{channel}` Hash Tag 双 Key Lua 单槽位执行）。
  - **堆外内存与反压**：一切 Netty 出站写必须经 `ChannelWriteSupport`，被反压/非活跃丢弃时必须显式 `release()`。
- **文档**：当前进度与验证记录看 [PROJECT_STATUS.md](docs/PROJECT_STATUS.md)，交接上下文与对照蓝图看 [HANDOFF.md](docs/HANDOFF.md)，架构契约同步 [architecture.md](docs/architecture.md)。
- **验证与审查**：默认验证门禁为 `mvn test`（含真实 TCP/WebSocket E2E）；涉及 Redis/Kafka/MySQL 主链路或压测演练须附真实 Docker 实测输出。交付前按 [REVIEW.md](REVIEW.md) 对应风险级别执行独立审查。
- **运行与工具链**：本机默认 OpenJDK 17（`maven.compiler.release=17`）+ Maven 3.9 + Docker；GitHub 远端为私有库 `kaguranananana/relaygate`（`main` 分支）。
