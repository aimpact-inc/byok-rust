# ADR-0012 TS 版余下的功能各放在哪里

## 决定

owner 在 2026-12-24 定下。要做的七项是 [plan.md 的 M4](../plan.md#m4-下游切换) 的工作包。

按 [ADR-0006](0006-sdk-and-product-boundary.md) 的条件逐项判断：两个下游都用，或者 owner 认定是核心功能，才进 SDK。另加一条：下游切换时少了它，用户正在用的东西就会停，那么切换前必须有着落。

**切换 Salesko 之前做**

| 功能 | 放在哪里 | 为什么 |
| --- | --- | --- |
| 预先准备输入 | `byok-device`，状态归 `byok-kernel` | Salesko 的对话只走这一条路，没有它，新的对话发不出去 |
| 产品自己的 Agent home 投影 | `byok-device` 给一个 trait，产品在编译期实现格式、摘要和写文件 | 现在只认 Bot 的说明。Salesko 用自己的格式，同步不了 |

**切换 AiphaBee 之前做**

| 功能 | 放在哪里 | 为什么 |
| --- | --- | --- |
| Agent 记忆：开工前读进去，用工具改 | 文件和工具在 `byok-device`，写给 agent 的话在 `byok-bot-collaboration` | 默认开着。Rust 版写给 Bot 的话已经让它用记忆，而现在没有记忆 |
| 做梦 | `byok-bot-collaboration` 的一个定时回合 | 默认开着，排在记忆之后 |
| 本机技能 | `byok-device` | 技能库在用，现在带技能的任务会被拒绝 |
| 启动 stdio 的 MCP server | `byok-device` 的网关 | ADR-0006 已经定了第三方扩展走进程外的 MCP server，还差把它启动起来。AiphaBee 有 7 个以上 |
| 待办工具和“3/5”这样的进度 | 工具在 `byok-worker`，只给内置 Pi；进度从每个 agent 自己的清单里读 | 界面在用。Codex 和 Claude Code 自带清单，只差把数目报出来 |

**归产品**

| 功能 | 怎么接 |
| --- | --- |
| 网页读取和搜索 | 产品提供一个 MCP 工具集。用哪家搜索、谁付费是产品的事，SDK 不带默认的一家 |
| 给扩展作者写 MCP server 的库 | 留在 TS。server 是单独的进程，用什么语言写都一样 |
| 程序的升级和回滚 | 跟着产品的安装包走。两个下游都没有用 SDK 的这一份 |

**不做**，等有产品要用再提

| 功能 | 为什么现在不做 |
| --- | --- |
| Windows 的后台服务 | macOS 和 Linux 已经有。Salesko 的本机 agent 靠它常驻，但它的代码里没有提到 Windows。要给 Windows 用户时再加进 `byok_platform::service` |
| 子 Agent（`pi-subagents`） | 用 API key 的线路在 TS 版也不加载它。只有用 Pi 自己登录的才有，而 Rust 版没有这条线路 |
| Host 下发的技能包 | 只有测试在用 |
| Host 发起的记忆修改、投影和恢复 | 没有产品在用。协议的类型留着，设备不确认这种消息 |
| Host 下发加密的 provider key | 没有产品在用。取请求的接口由产品定，厂商对应哪个地址也在产品的目录里，现在写只能靠猜。`byok-wire` 已经能封和拆；要做时，时间窗口、重复请求、代次、登记和安置由设备检查 |

## 理由

- Salesko 先切换（[plan.md](../plan.md#m4-下游切换)），所以它要的两项排在最前面。
- “做”的每一项都对应产品里现在开着的功能。“不做”的最后三项，在两个下游的产品代码里找不到调用；子 Agent 只有 AiphaBee 用 Pi 自己登录时才有。
- 依据是读代码得到的，没有运行两个产品：AiphaBee 看的是 `desktop/`，Salesko 看的是 `apps/`。

## 没有选

- **全部照搬。** 只有测试在用的功能也要一直维护，还要带回 TS 版（[ADR-0007](0007-carry-results-back.md)）。
- **让 Salesko 改走普通的 offer。** 对话的每一轮都要改，准备输入时冻结下来的内容和审计记录也要另想办法。
- **SDK 自带网页工具。** 搜索要选厂商和计费，这正是 ADR-0006 留给产品的部分。
