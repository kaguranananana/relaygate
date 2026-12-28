# RelayGate 独立审查

## 1. 审什么

从本次改动影响的一个真实链路（连接建立/鉴权、订阅/退订并发、消息路由与补发、反压、优雅停机、控制面回源）出发，沿调用路径核对输入、状态变化与实测结果：

- **根因**：哪条规则最早失守？换个入口（HTTP/WS）或经过断连重试、实例重启后修复是否仍成立？是否靠特判、静默吞错或削弱测试过关？
- **并发、网络与内存安全**：
  - Netty 路径是否阻塞 EventLoop、是否遗漏 `ChannelWriteSupport` 反压校验或 `ByteBuf.release()` 泄漏；
  - 优雅停机是否先关监听、挂 flush Listener 再进 Drain 窗口（防止直接 close 触发 RST 丢 `RECONNECT`）；
  - Redis 双 Key Lua 是否共享同一 `{channel}` Hash Tag；订阅/退订路由表变更是否存在“一订一退”竞态误删；槽位认领是否具备 TTL 续租与 owner 校验；
  - Kafka 两跳路由与 `ChannelAffinityExecutor` 是否保持单频道严格有序、无订阅持久化消息是否自投兜底不丢。
- **规则归属与边界**：热路径是否混入 DB IO 或业务 payload 解析？`ChannelName` 强类型不变量是否被绕过？是否新增会独立漂移的状态副本？
- **必要性与防复发**：删掉新增分支或抽象会破坏哪个真实需求？同类缺陷能否用类型约束、Lua 原子脚本或确定性并发/行为测试独立挡住？

## 2. 风险分级与触发

主 Agent 先完成对应验证（`mvn test` / 集成与压测脚本），再按改动涉及的最高风险级别执行审查：

| 风险 | 范围 | 验证通过后 |
| :--- | :--- | :--- |
| High | `relaygate-gateway/.../netty/`、`relaygate-gateway/.../buffer/`、`relaygate-gateway/.../routing/`、`relaygate-gateway/.../kafka/`、`relaygate-gateway/.../auth/`、`relaygate-gateway/.../core/MessageRouter.java`、`relaygate-control/` SQL 与持久化、`pom.xml`、`AGENTS.md`、`REVIEW.md` | `~/.agents/skills/code-review/run-review.sh --deep` |
| Medium | 其余生产代码、`relaygate-protocol/`、`relaygate-daemon/`、`web-console/`、`scripts/`、契约文档 | `~/.agents/skills/code-review/run-review.sh` |
| Low | 非契约文档（`PROJECT_STATUS.md`、`HANDOFF.md`、`README.md`）、纯单测补充、无行为变化整理 | 可直接交付 |

## 3. 报告格式

首行输出 `Found X Important, Y Nit, Z Pre-existing.`（无问题写 `No issues found.`）。每条必须附 `文件:行号`、触发路径与实际影响，不为凑数构造假想场景。

- **[Important]**：消息静默丢失/乱序/重复、并发路由竞态、Netty 堆外内存/ByteBuf 泄漏、热路径阻塞或引入 DB IO、鉴权绕过、常规路径可稳定复现的功能或契约缺陷。
- **[Nit]**：有证据的非阻塞设计或可读性建议，每轮最多两条。
- **[Pre-existing]**：本次差异之外的存量问题，仅记录。

## 4. 收尾与沉淀

主 Agent 核实全部意见并修复真实 `[Important]` 后重验；复审沿用风险参数并传 `--round 2 --focus "..."`，最多两轮。反复出现的缺陷必须在负责该规则的位置补充可执行约束（类型检查 / Lua 原子性 / 并发回归测试），避免把历史个案追加到指令里。
