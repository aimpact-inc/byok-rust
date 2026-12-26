# ADR-0012 TS 版余下的功能各放在哪里

## 决定

owner 在 2026-12-24 定下，同一天又改了一次：打开网页和子 Agent 改成要做，待办工具和做梦移到 AiphaBee 切换之后，做梦改成默认关闭。随后补上原来漏掉的远端 MCP server，和插件（[ADR-0013](0013-plugin-package.md)）。要做的每一项都是 [plan.md 的 M4](../plan.md#m4-下游切换) 的工作包。

按 [ADR-0006](0006-sdk-and-product-boundary.md) 的条件逐项判断：两个下游都用，或者 owner 认定是核心功能，才进 SDK。另加一条：下游切换时少了它，用户正在用的东西就会停，那么切换前必须有着落。

**切换 Salesko 之前做**

| 功能 | 放在哪里 | 为什么 |
| --- | --- | --- |
| 预先准备输入 | `byok-device`，状态归 `byok-kernel`，做法见 [ADR-0015](0015-prepared-input.md) | Salesko 的对话只走这一条路，没有它，新的对话发不出去 |
| 产品自己的 Agent home 投影 | `byok-device` 给一个 trait，产品在编译期实现格式、摘要和写文件 | 现在只认 Bot 的说明。Salesko 用自己的格式，同步不了 |

**切换 AiphaBee 之前做**

| 功能 | 放在哪里 | 为什么 |
| --- | --- | --- |
| Agent 记忆：开工前读进去，用工具改 | 文件和工具在 `byok-device`，写给 agent 的话在 `byok-bot-collaboration` | 默认开着。Rust 版写给 Bot 的话已经让它用记忆，而现在没有记忆 |
| 打开网页 | `byok-worker` 的一个工具，只给内置 Pi | TS 版的内置 Pi 一直带着它，AiphaBee 自带的技能也让 agent 去读公开网页。Claude Code 自带 `WebFetch` |
| 技能包 | `byok-device` 从本机的技能库读并锁定内容，`byok-worker` 按每个 agent 的方式交给它 | 技能库在用，现在带技能的任务会被拒绝 |
| 启动 stdio 的 MCP server | `byok-device` 的网关 | 产品自带的和用户自己加的本机 server 靠它。AiphaBee 有 7 个以上 |
| 连接远端的 MCP server | `byok-device` 的网关，登录和 key 存进密钥库 | AiphaBee 的用户能按地址添加 server，有的要登录或填 key。插件的 server 也走这里 |
| Codex 和 Claude Code 的“3/5”进度 | 从它们自己的清单里读 | 界面在用。清单是自带的，只差把数目报出来 |
| 每个 runtime 多账号（byok-sdk ADR-0066） | `byok-device` 管理隔离的 CLI 配置目录（`CLAUDE_CONFIG_DIR`、`CODEX_HOME`）、登录与按账号读额度，`byok-platform` 负责 macOS 删号清钥匙串，`byok-worker` 按环境变量运行；`byok-wire` 和 `byok-bot-collaboration` 已有对应字段和规则 | AiphaBee 桌面端在用（`desktop/nsh-app/src/features/settings/AgentsPanel.tsx`、`desktop/src/host/agents/domain.ts` 接 `daemon.accounts` 做新增、重登、改名、暂停和删除，并经 `desktop/src/host/usage/domain.ts` 读 `accountUsage`）；当前 `byok-device/src/runtimes.rs` 仍拒绝 `target.account` 并报 `accounts: None` |

**切换 AiphaBee 之后做**

| 功能 | 放在哪里 | 为什么 |
| --- | --- | --- |
| 内置 Pi 的待办工具 | `byok-worker` | 少了它任务照样能做完，只是界面上暂时没有内置 Pi 的进度 |
| 内置 Pi 同时派几个子 Agent | `byok-worker` | owner 认定要有。这是新功能，不是移植：TS 版用 API key 的线路不加载 `pi-subagents` |
| 读插件包 | `byok-device` 读、检查和复制，并保存允许名单；界面归产品 | AiphaBee 现在还没有插件，切换时不会少什么 |
| 做梦：每晚整理记忆 | `byok-bot-collaboration` 的一个定时回合 | 会花用户的模型额度，所以默认关闭，由用户打开。AiphaBee 现在的设置默认开着，切换时要跟着改 |

打开网页时，worker 直接访问那个网址，不经过第三方，所以不用选厂商，也没有人要付费。它不运行网页里的脚本，靠脚本才出内容的网页读不到。工具不能叫 `web_read` 或 `web_search`，pi-runtime 留着这两个名字。ADR-0006 里归产品的“网页”是产品生成给用户看的页面，和这里无关。

**归产品**

| 功能 | 怎么接 |
| --- | --- |
| 网页搜索 | 产品提供一个 MCP 工具集。用哪家搜索、谁付费是产品的事，SDK 不带默认的一家（已被 [ADR-0024](0024-cross-runtime-search-contract.md) 取代） |
| 给扩展作者写 MCP server 的库 | 留在 TS。server 是单独的进程，用什么语言写都一样 |
| 程序的升级和回滚 | 跟着产品的安装包走。两个下游都没有用 SDK 的这一份 |
| 盯盘（`watch-worker`） | 产品插件提供（AiphaBee 配用户自己 Cloudflare 账号上的 watch Worker；TS 版也随 M5 移出核心放进 `watch-worker` 插件）。命中后经 `byok-bot-collaboration` 已公开的入口 `byok_bot_collaboration::store::Bots::execute` 提交 `Call { request: Some(Request { key, digest }), beside, intent: Intent::Trigger { .. }, .. }` 触发回合（按 `Request` 去重，`beside` 可与产品自己的游标行同事务提交；`Turns::command` 只收人的命令，Host 与插件事件走 `Bots::execute`，与 `Routines` 相同；外部数据用 `Authority::Outside`，命中送到主线程）。创建、暂停、删除盯盘和写 Cloudflare secret 的确认卡片，按普通动作注册到 `byok_host::extensions::Registry`。不需要在 M4 新增 SDK 工作包 |

**不做**，等有产品要用再提

| 功能 | 为什么现在不做 |
| --- | --- |
| Windows 的后台服务 | macOS 和 Linux 已经有。Salesko 的本机 agent 靠它常驻，但它的代码里没有提到 Windows。要给 Windows 用户时再加进 `byok_platform::service` |
| Host 下发的技能包 | 只有测试在用 |
| 按需查找工具：很多工具只换成“查找”和“调用”两个（TS 版的 `exposure: 'search'`） | 没有下游自带的工具集用它。工具多到占掉太多上下文时再做，放在设备的网关里，`ToolGate` 要看到里面真正的工具名 |
| Host 发起的记忆修改、投影和恢复 | 没有产品在用。协议的类型留着，设备不确认这种消息 |
| Host 下发加密的 provider key | 没有产品在用。取请求的接口由产品定，厂商对应哪个地址也在产品的目录里，现在写只能靠猜。`byok-wire` 已经能封和拆；要做时，时间窗口、重复请求、代次、登记和安置由设备检查 |
| 从用户本机 Pi 原生会话摘要做梦（byok-sdk ADR-0050） | 没有产品在用。AiphaBee 桌面端（`desktop/src/host/compose.ts`、`desktop/src/host/settings/types.ts`、`desktop/nsh-app/src/features/settings/DreamingForm.tsx`）和 Salesko 都没有引用或打开 `DaemonConfig.nativeSessions`，做梦设置只有 `enabled` 和 `models`；且普通做梦（M4-4）已移到切换 AiphaBee 之后并默认关闭 |

## 理由

- Salesko 先切换（[plan.md](../plan.md#m4-下游切换)），所以它要的两项排在最前面。
- 切换之前做的每一项，都对应产品里现在开着的功能。“不做”里由 Host 下发或发起的三项，在两个下游的产品代码里找不到调用。
- 依据是读代码得到的，没有运行两个产品：AiphaBee 看的是 `desktop/`，Salesko 看的是 `apps/`。

## 没有选

- **全部照搬。** 只有测试在用的功能也要一直维护，还要带回 TS 版（[ADR-0007](0007-carry-results-back.md)）。
- **让 Salesko 改走普通的 offer。** 对话的每一轮都要改，准备输入时冻结下来的内容和审计记录也要另想办法。
- **SDK 自带网页搜索。** 搜索要选厂商和计费，这正是 ADR-0006 留给产品的部分。
