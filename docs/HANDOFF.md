# RelayGate 交接 · 在手机上继续电脑原有的 Agent 对话

2026-12-29 ｜本地 main，HEAD 为 0886c7e（M4）。**当前停在调研完成、正式接入尚未开始。** 长期方向以[产品定位与技术研究方向](PRODUCT.md)为准，本页记录接入步骤。旧三阶段计划与报告保留作历史依据。

## 新会话先读这里

> 请先读 AGENTS.md、docs/PRODUCT.md 和 docs/HANDOFF.md，检查 git status --short 及现有未提交实现。按本次任务选择切入点。做自用功能时先读 docs/DESKTOP_OBSERVATION.md，打通从手机接续原生会话的最短路径。做系统研究时先读 docs/AGENT_INFRA_RESULTS.md，优先复现 300 路跨节点长尾波动。保留已有工作，按仓库流程定案后实施。

**继续用这个本地工作区。** Helium High 已退出，工作树中保留了它对 Gateway、Daemon、H5 的修改和未跟踪的适配器、脚本、测试、文档。没有提交或推送。先看 `git status --short`、`git diff --stat` 和未跟踪目录，避免 reset、clean 或仅从 HEAD 新开工作树。旧实验集群已清理。原始结果在 `scripts/results/agent-infra/`，交接时 28 个 JSON 均被 Git 忽略。换机器或工作树须另行保留需要的证据。

## 自用场景与范围

**工程投入以网关为主。** Codex 和 Antigravity 负责提供实际使用入口；接通后不以增加适配器数量为目标。面试主要解释 Kafka、Netty、Redis、MySQL 的技术取舍和实测证据。

用户主要投 AI Agent 岗位。平时在 Mac 原生 Codex、Antigravity 客户端开启较长的开发任务，希望出门后偶尔在手机查看进展，完成时收到通知，再发下一步要求。回到电脑时在**原对话**里看到后续结果，能继续工作。

- 手机只有一个入口，按设备和会话选择。不要让用户选择 Observe / Managed，不要求从手机、CLI 或 RelayGate 重新发起已有任务。适配能力差异留在 Daemon 内部。
- 第一版优先支持**上一轮结束后的续问**。运行中强行插话、复杂审批、多 Agent 调度、接入 Trivae、改简历均不在第一条链路内。Trivae 已有独立 Web UI，没必要为证明通用性重接。
- 定位为跨端 AI Agent 会话网关。个人自用验证产品，多节点实验验证扩展性。云端 2C4G 保留日常使用，本机 M4 16GB 做实验。先本地验收，未授权不动云端。此前授权的测试和临时配置已收尾，不把旧授权当作操作其他工作会话的许可。

## 已验证的关键路径

详细证据、产品版本、时间线及官方链接见[桌面会话调研](DESKTOP_OBSERVATION.md)。两端各一次真实桌面样本，桌面在线、原对话空闲约 15 分钟，独立本机程序续问。没有用 UI 模拟输入来完成这次跨进程发送。**尚未经过手机、RelayGate 网关或锁屏环境。**

| 来源 | 如何读 | 如何向原对话发送 | 已知限制 |
| --- | --- | --- | --- |
| Codex | 独立 App Server 的 thread/read 已读到阶段文字和两轮历史 | 开启 experimentalApi，thread/queue/add 后由原客户端取走，桌面第三轮返回 RG71-QUEUE | 独立进程可能误报 interrupted。thread/resume 遇到 active writer，不能抢写。入队不保证开始 |
| Antigravity | App 的 transcript.jsonl 可读到进度、工具类别和结果 | 官方 App Sidecar 内调用 agentapi send-message，原窗口返回 RT82-BRIDGE | 外部输入显示为 Message from System。ACP session/load 不能加载该 App 的会话。不能把副本当原会话 |

尚未验证自动发现、Hooks、电脑端切换到其他会话或最小化后的自动执行、原生客户端重启、手机通知送达、锁屏与真机双向交互。电脑睡眠与锁屏分开处理。测试 Sidecar 已移除，配置逐字节恢复。**不要复用旧测试 ID、依赖 /tmp 临时脚本或上传原始会话文件。**

## 现有代码从哪里接

| 入口 | 当前行为与改动边界 |
| --- | --- |
| [LocalAgentDaemon](../relaygate-daemon/src/main/java/io/relaygate/daemon/LocalAgentDaemon.java) | 搜索 `"prompt".equals(type)`、`emitSessionEvent` 和 `resolveEngine`。当前 prompt 按 engine 创建受管任务，缺失或未知 engine 可能走 shell。桌面续问必须按本机已验证绑定分发，未知目标明确拒绝，绝不落入 shell |
| [Agent 适配器](../relaygate-daemon/src/main/java/io/relaygate/daemon/agent/) | 现有 CodexAppServerAdapter 与 AntigravityAcpAdapter 负责自建会话，attachDesktopActive=false 是该实现的边界。原生线程不经 startTurn 新建或恢复。复用已有事件输出与 JSON-RPC 能力，按职责拆分读写 |
| [Control](../relaygate-control/src/main/java/io/relaygate/control/) | 核对设备、会话归属、列表、历史事件和 ACL。先确认现有表能否正确表达绑定与归档，不要让云端和本地都成为执行状态真源 |
| [Web Console](../web-console/index.html) | 已有设备/会话、订阅、重连、消息输入。手机发往 daemon 频道，结果走 session 频道。已绑定会话按身份路由，不能由用户任意切换引擎来解释同一对话 |
| [网关架构](architecture.md) | 保持纯传输、热冷分离。网关不解析 Agent payload，不同步查 MySQL。遵守 ChannelName 与 ChannelWriteSupport 不变量 |

## 自用链路的实施顺序与验收门槛

以下是建议方案，尚未变更协议或数据库。先用源码核对边界，再按 AGENTS.md 定案。

1. **Codex 纵向打通。** 在授权项目下发现或显式选择一个新桌面线程。先用一个真实绑定验证 H5 → Gateway → 本机 Daemon → 原线程 → H5。每台设备在本地按来源和原生 ID 建立稳定映射，手机只用 RelayGate 会话 ID。标题只展示，不作寻址。验证手机续问后桌面有且仅有一个新回合。
2. **Antigravity 复用入口。** 由桌面端管理的 Sidecar 与本机 Daemon 通信，仅处理已配对、已授权、匹配会话的请求。用参数数组传递文本，不能拼 shell 命令。明确系统来源的权限边界与手机发送记录。Sidecar 未启用或不支持时给出真实原因，保留草稿。
3. **补齐观测与可靠性。** 验证两端 Hooks 能力，结合按需读取的历史事件补缺。分开记录设备在线、会话、单轮执行和单条指令。对每条指令保留 requestId、原生回执和可核对的新轮次。区分已收到、已排队、执行中、本轮结束、失败与待确认。断线后先对账；手机重复点击、桌面同时发言和进程重启均不得盲目重投。结束通知按会话与轮次去重，步骤 DONE 不等于任务成功。
4. **真机验收。** 对两端分别执行下表，保存脱敏记录。测试本地 Java 17 与 Maven 3.9，跑 mvn test 和真实集群路径。再按需求验证手机锁屏通知及公网 TLS、设备配对。未覆盖的环境明确留空，不能用服务端测试代替真机。

| 验收场景 | 通过标准 |
| --- | --- |
| 原对话接力 | 桌面输入随机测试码并发起长任务 → 手机中途打开可见进度 → 完成只通知一次 → 手机上不带测试码续问 → 桌面同一 ID 答出测试码 → 电脑继续问，手机可追平 |
| 同名及并发 | 两个同名会话不串线。手机和桌面同时发言时能辨认对应回合，不能把别的回复当回执 |
| 断线与重试 | 入队后断网、回执丢失、Daemon 重启、切网关均验证。核对真实回合数，未知时显示待确认 |
| 权限与隐私 | 未授权项目不采集、跨设备越权拒绝。只转发用户允许的可见文字和摘要，禁传推理字段、原始日志、工具参数和密钥 |
| 离开电脑 | 测试目标对话未选中、应用最小化、锁屏但未睡眠、睡眠后恢复。每项分开记录，离线不虚报完成 |

## 与之前工作的关系

- [三阶段计划](AGENT_INFRA_PLAN.md)与[Helium 执行报告](AGENT_INFRA_RESULTS.md)记录早期方案和实验。报告中的“附着不支持”针对当时的独立适配器。后续同会话读写已取得上表的独立证据。它们并不证明产品已接通。
- [既有 E2E 脚本](../scripts/verify-agent-e2e.mjs)验证新建受管任务。报告记录当时 mvn test 25/25，通过不代表上述验收满足。旧实验有单独的 Compose 和脚本，复跑前先看端口、工作目录和清理范围。
- Kafka 性能留作独立验收。300 路每秒各 10 条的三次 clean-var2-pt5 实测客户端 P99 为 178.98、358.07、2184.73 ms，不能摘取另一次 76.70 ms 宣称稳定收益。三节点投递阶段减少 66.7% 主要由订阅拓扑决定。不要把任何本地数据写成线上规模。
