# RelayGate 桌面会话观测实测

2026-12-29，macOS。本机 Codex 桌面会话配合独立 codex-cli 0.172.0，Antigravity App 2.43.1 配合 agy 1.6.4。仅使用两条新建测试对话，保留桌面进程。首轮只读调查未修改设置，第二轮按授权临时启用一次性 Sidecar，结束后配置已还原。未部署手机端，未启用 Hooks。每端一个样本，用于判断能否读取及写入，不作为性能数据。

## Codex

桌面会话执行 sleep 20。独立 stdio App Server 每秒调用 thread/read，指定测试线程 ID 和 includeTurns=true。

- 11:06:48 已见阶段文字，独立进程报告 notLoaded 和 interrupted。同期桌面工具状态为 inProgress。11:07:08 读取到 completed、命令记录和 RG71-DONE。独立服务器对运行状态的判断不可直接作为告警依据。
- 会话记录出现两轮 task_started 和 task_complete。第一轮完成后，独立服务器执行 thread/resume 得到 -32600，already has an active writer。通过原桌面控制通道续问后，第二轮返回 RG71-FOLLOW，独立读取可见两轮结果。桌面控制通道并非已提供给 RelayGate 的接口。
- [App Server 协议](https://developers.openai.com/codex/app-server/)将只读查询与订阅区分开。可通过 [Hooks](https://developers.openai.com/codex/hooks/) 捕获生命周期，历史大时用分页读取。记录文件格式没有稳定兼容承诺。

## Antigravity

桌面新对话执行 sleep 25。按 [Hooks 文档](https://antigravity.google/docs/hooks/)给出的 transcriptPath 只读检查测试对话。

- 11:08:03 已见 RT82-START 和 run_command，11:08:15 已见 RUNNING。随后同一文件追加等待文字、RT82-DONE、第二轮输入和 RT82-FOLLOW。历史步骤在任务结束后仍可保留 RUNNING，中间回复也有 DONE，不能拿单条状态判定整轮完成。
- 默认 agy acp 初始化返回 loadSession=true，session/load 传入桌面会话 ID 得到 -32002，提示属于另一个应用数据目录。[CLI 搜索文档](https://antigravity.google/docs/search/)描述跨应用导入副本。副本需独立标识，不能向用户显示为原会话。
- 当前可执行文件为 ~/.local/bin/agy。机器上另一同名启动脚本指向失效路径，部署时需验证实际二进制。

## 首轮建议（已由第二轮验证更新）

最新产品目标与当前边界见[产品定位](PRODUCT.md)。

1. 桌面发起的会话先验证只读观察。通过用户选择的项目和会话授权，使用官方 Hooks 报告开始、工具活动及结束。只在本机处理原始数据，默认仅发送来源、匿名会话标识、轮次、事件序号、时间、状态、工具类别。禁发原始转录、推理字段、命令参数和工具输出。
2. 区分步骤完成、本轮结束和业务成功。缺少终止证据时显示最后活动时间和状态待确认。按来源、会话、轮次和事件 ID 去重。通知点击后返回统一会话页，按当前会话实际能力提供续问。
3. 下一轮在独立项目验证 Hooks 自动发现、正常完成、取消、失败、等待授权、断线补报、重复通知和同一会话下一轮。用真机核对接收时间与通知条数，并确认未授权项目没有上报。只有这一步完成后，才可声称已实现桌面到手机的统一观测。

## 原会话续问的第二轮验证

测试环境为 macOS、codex-cli 0.172.0、桌面应用随附的 codex-cli 0.180.0-alpha.5.1。以下结果区分公开协议、实验接口与真实桌面可用性。

### Codex

在两个版本上分别运行了两组实验。每次使用新的临时 CODEX_HOME，不读用户工作会话，不使用模型生成结果。

- 两个 JSON-RPC 客户端共用同一本地 App Server。A 创建新线程，执行只输出 RG_FIRST 的测试指令，B 用相同 ID 恢复线程并输出 RG_SECOND。A 收到了 B 的执行事件，回读历史能看见第二条指令。空白线程尚无落盘记录时，恢复会报 no rollout found。实验表明共享服务具备双向能力，尚未证明原生桌面 UI 能加入指定服务。[App Server 文档](https://developers.openai.com/codex/app-server/)将 WebSocket 传输标为实验性质。实验仅监听回环地址。
- 两个独立 App Server 共用同一临时目录。B 可以读取 A 的会话，但恢复会被 active writer 拒绝。B 通过实验接口 thread/queue/add 入队后，A、B 均能读到 1 条待执行消息。B 的 thread/queue/start 被拒绝，要求先恢复线程。共享队列可见性不保证原进程自动调度。下方原生桌面实验另行验证了是否自动消费。
- 本机两个版本查询默认 app-server daemon 控制端点均未连接成功。这不表示用户的桌面线程没有在运行。不能把独立服务的读状态当作桌面调度器的确认。

### Antigravity

[官方 Sidecars](https://antigravity.google/docs/sidecars/) 提供 agentapi send-message，入口在桌面应用管理的 Sidecar 内。已对普通项目的桌面对话完成下述验证。此前 ACP session/load 的应用隔离只说明该接口不适合此路径。

### 真实桌面续问结果

2026-12-29 本地时间 11:23，沿用第一轮桌面端创建的两条测试会话。两条原会话均已空闲约 15 分钟。续问不包含原测试码。独立本机进程发起指令，无 UI 模拟键盘操作、无历史复制、无新建对话。两个客户端均运行中，未验证锁屏、退出或休眠。

| 项目 | Codex | Antigravity |
| --- | --- | --- |
| 请求方式 | 独立 CLI 0.172.0 App Server，initialize 开启 experimentalApi，thread/queue/add | 临时本地 Sidecar，restart_policy=never，agentapi send-message |
| 目标 | RG71 原 threadId | RT82 原 conversationId |
| 发送内容 | 队列连通性实验，不调用工具。只回复最初测试码加 -QUEUE。 | 桌面续问验证，不要调用工具，只回答本对话最初的测试码，后接 -BRIDGE。 |
| 桌面确证 | 原线程第三轮 userMessage 和 final_answer，RG71-QUEUE | 原窗口显示 Message from System 和 RT82-BRIDGE，原记录追加 SYSTEM_MESSAGE 与 PLANNER_RESPONSE |
| 清理 | 已消费，列表核验无残留 | 移除临时 Sidecar，config.json 与实验前逐字节一致 |

Codex 11:23:09 入队可见，11:23:15 队列项消失、第三轮已创建，独立读取短暂显示 interrupted。11:23:17 得到 completed。原生桌面接口也确认为同一个线程、第三轮已完成。此次未调用 thread/resume、thread/queue/start 或 turn/start。时间为两秒采样，不能当成稳定延迟。实验能力可能随版本变化，接入需探测支持情况。命令返回的 queuedSubmission.id 和输入端生成的 clientUserMessageId 分别保留，不能假定重复请求必然幂等。

Antigravity 11:23:22，Sidecar 收到目标会话的发送回执，原始记录与原窗口确认应答。桌面将外部消息列为系统来源，不能将任意远端内容直接当作受信任的系统指令。产品中应保留用户身份、来源标记和原始请求，绑定已配对设备和明确许可的会话，不扩大现有工具权限。UI 中要能追溯这条手机发送的消息。

### 统一入口的产品约束

手机按设备、来源和原始会话 ID 寻址，禁止按标题匹配。每次发送使用独立请求 ID，区分本机已收到、已排队、原会话已开始、本轮已结束。只有在同一会话内观察到对应新一轮，才可宣称已执行。断网后先对账，不能因为回执超时直接重发。无法确认原线程可以接收时保留输入并标为待确认，不自动创建副本。

锁屏、显示器关闭和系统睡眠必须分开验收。先保证宿主机联网且未睡眠。在真实桌面原会话完成后再从另一端发新问题，不带原答案，验证它记得前一轮的测试码，原生对话 ID 不变且只有一条新回复。再验证重连、重复请求和下一次从电脑端继续。测试未经过手机真机或锁屏时不可把此项计为通过。


## 复现实验所需的最小调用信息

仅在自行创建的无敏感内容测试会话运行。先令桌面记住一个随机码并完成一轮，保持桌面运行。下面是调研记录，不是已接入的产品协议。

### Codex

通过独立 `codex app-server` 的 stdio 逐行发送 JSON-RPC。先 initialize，参数含 `clientInfo` 和 `capabilities.experimentalApi=true`，成功后发 initialized 通知。确认目标会话和空队列，实验请求的结构如下。

```json
{
  "id": 4,
  "method": "thread/queue/add",
  "params": {
    "threadId": "<新建桌面测试线程 ID>",
    "clientUserMessageId": "<本次请求的 UUID>",
    "input": [{"type": "text", "text": "不要调用工具，只回复最初测试码加 -QUEUE。"}]
  }
}
```

保存响应中的 `result.queuedSubmission.id`。本次每两秒查 `thread/queue/list` 和 `thread/read`（includeTurns=true），同时在原桌面核对新增的用户输入与最终回复。只看到队列项消失不能视为成功。若验证需要撤回，仅处理仍在排队且 ID 匹配的本次测试项。可用 `codex app-server generate-json-schema --experimental --out <临时目录>` 核对当前版本。

### Antigravity

仅在官方 App 管理的 Sidecar 中调用 `agentapi send-message <原生测试会话ID> <续问文本>`，普通终端未必能找到 agentapi。实验以一次性脚本、防重标记及 `restart_policy=never` 限制发送次数，不授予额外工具权限。检查返回的 `response.sendMessage.recipientId` 与原 ID 相同，再确认原窗口和该会话的 transcript 新增同一条回答。不要把测试时的一次性 Sidecar 安装到用户工作环境作为常驻实现。
