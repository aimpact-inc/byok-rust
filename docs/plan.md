# 开发计划

每个里程碑写明做什么、怎样算完成。完成的标准是能跑的证据。进度记在 GitHub issue。

```mermaid
flowchart LR
  M0[M0 骨架] --> M1[M1 runtime 接缝]
  M0 --> W[wire v9 payload 和加密]
  M1 --> M15[M1.5 一条真实任务]
  M15 --> M2[M2 设备端]
  W --> M2
  M2 --> M3[M3 协调端]
  M3 --> M4[M4 下游切换]
  M3 --> B[Bot 协作]
  B --> M4
  M4 --> M5[M5 带回 TS 版]
```

M1 和 wire 可以并行，两边不改同一个 crate。M1.5 需要的设备端部分（M2-3a、M2-3c 和 M2-4）提前做，不等 M1 全部结束。

## 并行时的约定

- 同一时间，一个文件只有一个人改。
- `byok-kernel`、`byok-runtime`、`byok-wire`、`byok-store` 的公开接口被多项工作共用。要改它们，先单独提一个小 PR，合并后其他人再接着做。
- 缺陷记成 GitHub issue，带 `bug` 和优先级标签，不并进别人的功能任务。P0 停下相关开发先修；P1 在所属里程碑完成前关闭；P2 写明归哪个工作包；P3 以后再说。

## M0 骨架

内核、store、wire 帧、runtime 合约、依赖检查。已经在仓库里。

完成标准：README 里的四条命令全部通过。

## M1 runtime 接缝

风险最高，所以最先做。它要回答一个问题：`oar` 和 pi-runtime 能不能在不 fork、不大改的前提下守住我们的约束。两个上游都在并行开发。

| 工作包 | crate | 内容 | 完成标准 |
| --- | --- | --- | --- |
| M1-1 | `byok-platform` | 进程树：POSIX 进程组加残留扫描；Windows 先挂起、放进 Job，再恢复 | 对 worker 和设备各做一次 SIGKILL，三个系统上都没有残留进程 |
| M1-2 | `byok-worker` | 设备与 worker 之间的管道协议，key 只走管道 | 用标记 key 检查环境变量、命令行、子进程环境、scratch 目录和日志，全都找不到 |
| M1-3 | `byok-worker` | `oar` driver，先做 Codex，再做 Claude Code | 真实 CLI 加本机回环模型，通过 `check_runtime`；Host 的 MCP 工具能被调用；恢复会话后历史还在 |
| M1-4 | `byok-worker` | pi-runtime 的 RPC driver | 同上；另外 `ToolGate` 拒绝的调用没有执行；连续两轮和重开会话后，模型收到的请求开头与上次逐字节相同 |
| M1-5 | `byok-worker` | 内置 agent 的 `read`、`bash`、`edit`、`write`，移植自 Pi | 同样的输入，定义、结果文本和截断与 TS 版 Pi 相同，不同处写明原因；用户打开“不问直接执行”后能读写工作目录之外的文件，任务点名范围后拒绝越界，也包括经过符号链接；`ToolGate` 拒绝的调用没有执行；取消后命令的子进程全部结束 |

依赖：M1-1 → M1-2 → M1-3 和 M1-4 → M1-5。M1-3 和 M1-4 可以并行。

M1 结束时要能用证据回答：

- 不 fork `oar` 能不能守住约束。先行研究见 [oar 能不能守住我们的约束](research/2026-12-23-oar-fit.md)。
- Codex、Claude Code 和 Pi 能不能共用现在的 `Runtime` 合约。
- 恢复会话后上下文还在，Host 的 MCP 工具能稳定调用。
- agent 崩溃后，能不能确认它的进程都结束了。

M1-4 先对着模拟厂商做原型。正式接入前要 [pi-runtime](https://github.com/aimpact-inc/pi-runtime) 补三项：[失败结果带结构化原因](https://github.com/aimpact-inc/pi-runtime/issues/14)、[接受 JSON Schema 2020-12](https://github.com/aimpact-inc/pi-runtime/issues/15)、[带版本标识并发布可固定版本的可执行文件](https://github.com/aimpact-inc/pi-runtime/issues/16)。

设备重启后，上一次没有结果的工具调用不重跑。driver 告诉 pi-runtime 这次调用被打断、结果未知，由模型核对后决定要不要重新发起，新的调用照常过 `ToolGate`。

## wire v9

| 工作包 | 内容 | 完成标准 |
| --- | --- | --- |
| W-1 | 任务类 payload：offer、claim、started、progress、complete、fail、decline、cancel、steer、approval | golden 全部往返；`packages/protocol/src` 里每条 `refine` 有一个反例，结果与 TS 解码器一致 |
| W-2 | 其余 payload 和 HTTP 请求体 | 同上，加 46 行 HTTP golden |
| W-3 | 设备证明、断言、规范 JSON | TS 的签名向量逐字节一致 |
| W-4 | HPKE、加密任务、直连通道 | TS 的加密向量全部通过；篡改后失败，不退回明文 |
| W-5 | 与 TS 双向互通，进 CI | Rust 写的密文、签名和成员链由固定版本的 TS 包读通，反向也读通；任一边改坏，CI 失败 |

W-1 和 W-3 是 M2 的前提。W-2、W-4 和 W-5 可以晚些。

## M1.5 一条真实任务

尽早发现各模块装不到一起的问题。只做一条路：测试 Host 提交任务，设备写本地账本、启动 worker，真实的 Codex CLI 对着本机回环模型跑完，结果回到 Host 的 store。

测试 Host 就在测试进程里，用 `byok-store` 和 wire v9 的帧，不经过 HTTP。一台设备、一个 workspace、一种任务。配对、HTTP、Postgres 和界面都不做。

依赖：M1-3、M2-3a、M2-3c、M2-4。

完成标准：

- 正常跑完一次，Host 读到的结果和 agent 给出的一致。
- agent 工作时强杀设备再重启：任务报告为中断，没有第二次执行；旧进程全部结束后才放开 workspace。
- 终态写入账本后、发出前强杀设备再重启：Host 收到同一份终态，只有一份。

## M2 设备端

对端是 TS 的 `createByokServer`，固定在 0.57.0。

| 工作包 | 内容 | 完成标准 |
| --- | --- | --- |
| M2-1 | 设备身份、配对、系统密钥库 | 与 TS 服务端配对、续期、吊销都成功 |
| M2-2 | 设备端状态机，放进 `byok-kernel`。以 TS 的 `task-runner/reducer*.ts` 为依据 | 穷举测试；TS 的 reducer 用例导出后结果一致 |
| M2-3a | 本地账本，执行状态机给出的动作 | `Persist` 成功后才做后面的动作；在每个写入点杀进程再启动，状态正确 |
| M2-3b | 收件、发件、游标 | 重复、乱序和断线重连都不丢、不重；先持久提交，再推进游标 |
| M2-3c | 启动时恢复，worker 和 workspace 的收尾 | 不重复执行、不丢终态；上次留下的进程全部结束后才放开 workspace |
| M2-3d | wire 接到设备端 | 发送者不在已验证成员链上的密文不被使用；不支持的输入用固定代码拒绝 |
| M2-4 | Agent home、单写者锁、workspace 检查 | 两个设备进程抢同一个 home，只有一个成功；符号链接逃逸被拒绝 |
| M2-5 | MCP 网关和工具授权 | 吊销后的下一次调用被拒绝 |
| M2-6 | `byok-cli` 无界面运行 | 在没有 Node 的机器上跑完一次 Codex 任务和一次 Pi 任务 |

依赖：M2-3a → M2-3b 和 M2-3c → M2-3d。M2-3a、M2-3c 和 M2-4 不等真实 agent，先用脚本 agent 验证。每一项都要用强杀真实进程来验收，崩溃恢复不留到最后一起测。

完成标准：同一组任务分别跑 TS 设备端和 Rust 设备端，服务端读到的结果一致。另外，在没有 Node 的机器上，Rust 设备端连接 TS 的 Host，用真实 Codex CLI 跑任务，中途强杀设备再启动，不重复执行、不丢终态、不提前放开 workspace。

## M3 协调端

| 工作包 | 内容 | 完成标准 |
| --- | --- | --- |
| M3-1 | Run、重试和排队，按行存储 | 历史增长到 10 倍，一次命令读写的行数不变 |
| M3-2 | HTTP 接口和认证，租户只取自已认证主体 | TS 设备端 0.57.0 能连上并跑完整组任务 |
| M3-3 | Postgres 后端 | 通过与 SQLite 相同的检查，另加并发认领 |
| M3-4 | 内容存储，读取方必须校验摘要 | 被换掉内容的 blob 被拒绝 |
| M3-5 | 扩展注册表：工具、动作、连接 | 用一个只读工具集和一个有写入的动作验证，后者在丢失回执后不会重复写 |

先做 M3-1 和 M3-2，接口稳定后再做其余三项。

## Bot 协作

crate `byok-bot-collaboration`，分界和规则来源见 [ADR-0008](adr/0008-bot-collaboration-crate.md)。它是 AiphaBee 切换的前提，Salesko 不等它。

| 工作包 | 内容 | 完成标准 |
| --- | --- | --- |
| B-1 | 纯规则：线程、回合、收件合并、转发、卡片、提问、免确认规则、预算、优先级 | TS 的规则用例导出后逐条对照，结果一致，或者写明为什么不同；不碰 I/O，能编译到 wasm |
| B-2 | 按行存储，与 Run 在一次提交里写入 | 在每个写入点强杀进程再打开，没有丢失或重复的回合；历史增长到 10 倍，一次命令读写的行数不变；同一个请求重复提交只生效一次 |
| B-3 | 接到 Host：给 agent 的上下文、回合结果的校验、渠道接口、定时触发 | TS 的 commit、delivery、routine 和 thread lifecycle 共用用例通过；真实 agent 跑完“提问、确认卡片、执行动作”一轮；同一线程连续几轮，系统提示和工具不变，变化的内容只出现在新消息里 |
| B-4 | 保留期限和压缩 | TS 的 retention 用例通过；清理后，迟到的重复请求仍被拒绝 |

依赖：B-1 现在就能做。M3-1 → B-2 → B-3 和 B-4。B-3 还要 M2-5 和 M3-5。

完成标准：AiphaBee 产品代码用到的 [78 个名字](research/2026-12-27-aiphabee-bot-surface.md)逐个有对应，或者写明不再需要；关掉 Bot 协作编译，`byok-host` 的公开接口不变。

## M4 下游切换

先无界面设备（Salesko 的 local agent），再桌面（AiphaBee）。前一个稳定后才开始后一个。AiphaBee 还要等 Bot 协作完成。桌面端按 [ADR-0017](adr/0017-in-process-host-transport.md) 在进程内连接 Personal Host。

Salesko 的设备端和协调端一起切到 v9。协调端在 Postgres 所在区域运行原生 Host，Worker 只转发。部署前验收项见 [ADR-0014](adr/0014-salesko-native-host.md) 和[本机验证](research/2026-12-24-salesko-native-host.md)。

切换之前要补上产品正在用、Rust 版还没有的功能。去留和理由见 [ADR-0012](adr/0012-placement-of-remaining-features.md)。

| 工作包 | crate | 内容 | 完成标准 |
| --- | --- | --- | --- |
| M4-1 | `byok-kernel`、`byok-device`、`byok-worker` 等 | 预先准备输入。做法和分工见 [ADR-0015](adr/0015-prepared-input.md)（`pi-runtime` 三原语见 [pi-runtime#40](https://github.com/aimpact-inc/pi-runtime/issues/40)） | Salesko 的一轮对话从准备输入到结果跑通；在每个写入点强杀设备再启动，准备好的输入不丢，也不执行两次 |
| M4-2 | `byok-device` | 产品自己的 Agent home 投影：产品在编译期实现格式、摘要和写文件 | 用 Salesko 的格式验证，SDK 里没有它的字段；写到一半强杀设备，重启后写完再答复 Host |
| M4-3 | `byok-device`、`byok-bot-collaboration` | Agent 记忆：开工前读进去，用工具改 | 一个会话记下的内容，下一个会话开工时能读到；只读的任务改不了；同一个会话里，系统提示和已有的历史不变 |
| M4-5 | `byok-runtime`、`byok-device`、`byok-worker` | 技能包：用户放在本机技能库里的 | 任务点名的技能，Codex、Claude Code 和内置 Pi 都用得到；设备没有的，在认领前用固定代码拒绝；锁定以后文件被改过，也在认领前拒绝；用户自己的 agent 配置没有变 |
| M4-6 | `byok-device` | 网关启动 stdio 的 MCP server | 任务能调用它的工具，`ToolGate` 拒绝的调用没有执行；任务结束或设备被强杀后，server 的进程全部结束；没有声明的环境变量不传给它 |
| M4-8 | `byok-worker` | 内置 Pi 打开网页：给一个网址，读到正文 | `ToolGate` 拒绝的调用没有发出请求；本机和内网的地址被拒绝，重定向过去也一样；太长的正文截断，并告诉模型 |
| M4-10 | `byok-worker`、`byok-device` | Codex 和 Claude Code 的“3/5”进度 | 两个 agent 清单里的数目都到 Host |
| M4-11 | `byok-device` | 网关连接远端的 MCP server（`streamable-http`）：不用登录、填 key、浏览器登录三种 | 三种各连一个，任务能调用它的工具；允许名单上的工具直接跑，不在上面的先问用户，见 [ADR-0013](adr/0013-plugin-package.md)；server 的地址变了，名单上原来的项不再算数；key 和登录只在密钥库里；断开以后，正在跑的调用结束，之后的被拒绝；server 中途改了工具，开着的会话看到的列表不变 |
| M4-13 | `byok-device`、`byok-worker`、`byok-platform` | 每个 runtime 多账号：隔离的 CLI 配置目录、登录管理与按账号读额度，见 [ADR-0012](adr/0012-placement-of-remaining-features.md) | Claude Code 和 Codex 各登录受管账号加系统默认账号，凭据互不可见、SDK 不复制 token；删号时清目录与对应 macOS 钥匙串项；`conn.hello` 报 `accounts`；`offer` 带 `account` 按该账号运行，未知或已删账号在认领前用固定代码拒绝、不回退到默认账号；支持按账号读取额度 |

M4-1 和 M4-2 在切换 Salesko 之前完成，其余在切换 AiphaBee 之前完成。它们互不依赖。M4-1 还要等 pi-runtime 和 TS 仓的协议包先改。

下面四项在 AiphaBee 切换之后做，不算进 M4 的完成标准，也不挡 M5。先做 M4-7，再做另外三项。

| 工作包 | crate | 内容 | 完成标准 |
| --- | --- | --- | --- |
| M4-7 | `byok-worker`、`byok-device` | 内置 Pi 的待办工具 | 模型能调用它，`ToolGate` 拒绝时没有执行；Pi 的“3/5”进度也到 Host |
| M4-9 | `byok-worker` | 内置 Pi 同时派几个子 Agent。做法见 [ADR-0016](adr/0016-pi-subagents.md)（待批准后开工） | 几个子 Agent 同时做，结果都回到父任务；同时的数目有上限；子 Agent 的每次工具调用都过 `ToolGate`；取消或强杀父任务后，它们的进程全部结束；用量计入父任务；key 仍守住 [I9](spec.md) |
| M4-4 | `byok-bot-collaboration` | 做梦：每晚整理一次记忆。依赖 M4-3 | 默认关闭，打开之前不触发，也不调用模型；打开后每晚只触发一次，Host 重启后不重复；关掉后不再触发 |
| M4-12 | `byok-device` | 读插件包：技能交给技能库，远端的 MCP server 交给网关，见 [ADR-0013](adr/0013-plugin-package.md)。依赖 M4-5 和 M4-11 | 包能装上、升级和删除；装好以后改原来的文件夹，用的仍是复制的那一份；指到包外的链接被拒绝；stdio 的 server 和 hooks 被报告，其他照装；刚装的插件没有工具在允许名单上，加进名单以后，没有人看着的任务也能跑完；只读的主对话拿不到这些工具 |

AiphaBee 切换时从空的数据开始，不写导入和迁移代码。如果切换前有了真实用户，这一条要重新决定。

第一个产品切换之前，做一次完整的 macOS 验收：手动运行 `macOS` 工作流，arm64 和 Intel 都要全绿，再在真机上验收钥匙串和程序更新。CI 都是手动触发：每到一个里程碑跑一次全量，第一次在 M1.5 跑通之后。最近一次见 [M2、M3 和 Bot 协作的全量运行](research/2026-12-24-ci-evidence.md)。

完成标准：两个产品的真实流程、重启恢复和约定负载都通过；旧写入者先停。

### Personal Host 的独立验收

Personal Host 可以单独验收，不改变 Salesko 和 AiphaBee 的切换顺序。界面、手机能调用的方法、内容过滤和中继服务端归产品仓。SDK 提供执行机制和手机的通道（[ADR-0026](adr/0026-remote-crates.md)），不感知部署方式。

| 接口 | SDK 验收 | 产品验收 |
| --- | --- | --- |
| P0 公开面 | 对照 [模块边界](module-map.md)、固定版本的 `api.tsv` 和 TS 行为证据 | 在产品仓逐项说明继承、移除和产品新增的能力 |
| P1 [同进程传输](adr/0017-in-process-host-transport.md) | `cargo test -p byok-host --locked --test in_process` 验证配对与续期、Blob、取消、超时、零监听和强杀恢复 | 以产品锁定的 SDK、真实 Worker 和 Pi 运行，强杀后重开同一目录，原 Attempt 以 `Interrupted` 结束且不重复执行 |
| P3 [进度](adr/0018-live-attempt-progress-snapshot.md) 与 [审批](adr/0019-host-head-tool-approval.md) | `cargo test -p byok-host --locked --test live --test approvals` 验证快照隔离和审批持久化 | 重连后以 Host 为准，丢失进展不改变 Run 结果或待批状态 |
| 手机通道 [`byok-remote`](adr/0026-remote-crates.md) | `cargo test -p byok-remote -p byok-relay-wire --locked` 验证配对、撤销、默认不监听、中继和直连 | 删掉自己的那一份，用真实手机经过公网中继完成配对、收发和撤销 |

SDK 当前提交和产品锁定提交分别记录。只有产品改用对应提交并重跑验收，才能认定下游已经切换。

## M5 带回 TS 版

在 TS 仓里做，按 [byok-sdk#3499](https://github.com/aimpact-inc/byok-sdk/issues/3499) 的顺序推进。做法和理由见 [ADR-0007](adr/0007-carry-results-back.md)。

| 阶段 | 内容 | 完成标准 |
| --- | --- | --- |
| 阶段 0：先删 | 删掉没有下游在用、Rust 版也不做的代码和重复的内存 store 副本（按需查找工具、Host 下发技能包、Host 发起的记忆修改、Host 下发加密 provider key、内存版 store 副本、升级应用与回滚）；数据库表、已发布迁移和 wire v9 类型与 golden 暂留 | 仅删除代码，现有下游编译与行为不受影响；产品源码净减少 |
| 阶段 A：立检查 | 接入对齐检查进 CI：按本仓 `architecture.toml` 检查包依赖方向；用本仓导出的 `attempt.json`、`run.json`、`device.json` 核对 SQLite 和 Postgres；用共享 Bot 规则用例核对 `bot-collaboration`；用本仓 `api.tsv` 对照公开 API；打包后的产物跑通两个下游示例 | 改动本仓内核转移、Bot 规则或引入违反方向的依赖，TS 仓 CI 失败 |
| 阶段 B：修缺陷 | 随阶段 0 和阶段 A 并行在 `main` 上修复对照中发现的缺陷与行为对齐项（重试标记、401 解绑、无响应收敛、加密 v2、无人值守开关等） | 对应回归测试通过，行为与本仓一致 |
| 阶段 C：切断跨层 import | 按 `architecture.toml` 的方向切断旧包之间的反向依赖：统一基础标识与错误归属，store 不再 import wire 或 Host，runtime 合约独立，分离 device/worker/platform，bot-collaboration 不再依赖 device | 不改行为、数据库、wire 和公开名字；依赖方向基线清零 |
| 阶段 D：收拢规则和存储 | AiphaBee 切到 Rust 版后启动：TS 版只留一处状态规则、受理和终态一次提交、Host 账本按行存储、设备端显式状态机，同步纳入 [ADR-0021](adr/0021-unified-outbox-and-working-state.md)（Unified Outbox / `WorkingState`）与 [ADR-0023](adr/0023-work-class-and-weekly-pace-routing.md)（`WorkClass`）Bot 协作规则用例，并把盯盘规则与状态整个移进 `watch-worker` 插件 | 规则数据文件全量通过无已知差异；历史增长到 10 倍读写行数不变；`daemon/` 里没有 `this['…']`；核心包不再认识盯盘 |
| 阶段 E：换包与对齐公开 API | 对齐到冻结的 `api.tsv` 标签（[#270](https://github.com/aimpact-inc/byok-rust/issues/270)），在**一条集成分支**上按 [TS 版的包怎样对齐 Rust 版](module-map.md) 完成全部 10 个包的搬迁、移出产品目录和公开 API 对齐，**一次性合进 `main`** 作为一次破坏性版本发布 | 违反方向的依赖让 CI 失败；行为测试除 import 与接口形状调整外全部通过；旧包全部删除，没有转发；公开名字与对照表一致；打包示例通过 |

依赖：先删（阶段 0）→ 立检查（阶段 A）→ 切断 import（阶段 C）→ 收拢规则与存储（阶段 D，等 AiphaBee 跑在 Rust 上，期间 `main` 随时可发补丁）→ 集成分支一次性换包与对齐 API（阶段 E）。阶段 B 可与阶段 0、A 并行。

TS 的 `pi-auth-store` 不属于阶段 0 的删除范围。`packages/client/src/adapters/pi/runtime-launch.ts:91` 在没有 `keysSessionDir` 时选择它，`packages/client/src/bin/pi-rpc-host.ts:243` 的精确原生模型选择也依赖它。迁移前列出实际下游，在普通启动和预备输入两条路径验证本地登录、精确选模与 `keys-profile` 隔离。只有确认无消费者或等价替代通过验收，才能在同一变更中切换并移除旧入口。涉及行为或凭据权限变化时按仓库约定单独审批。

完成标准：两个版本跑同一份状态与 Bot 规则数据文件，结果一致；TS 版依赖方向基线清零，公开 API 与冻结的 `api.tsv` 对齐，产品源码净减少。

## 什么时候停

出现任何一条就停下来重新决定，不靠延期解决：

- M1 要守住约束，就得 fork `oar`，或者 pi-runtime 的 RPC 给不出必需的信号。
- M2 结束时，仍有必需的 v9 行为对不上。
- 任一下游切换后还得自己留一份执行逻辑。
- TS 仓换到 wire v10，而 Rust 版还没过 M2。

停下之后，已经验证的状态规则仍可以按 M5 的阶段 A 和阶段 D 带回 TS 版，M1 的 `byok-platform` 仍可以给 TS 设备端当 helper 用。

## owner 已定的事

2026-12-23 定下：

- **TS 仓的方向文档**：现在就在 TS 仓补一份 ADR，写明先完成 Rust 版、再按它重构 TS 版。它取代 `product-direction.zh-CN.md` 里沿用 TypeScript Host 的说法。
- **切换时用户的本地数据**：重新配对，新版不读旧账本。AiphaBee 现有的都是 owner 的测试账号，旧数据不用保留，聊天记录也不导入。Salesko 的旧数据仍原样留在磁盘上，新版验证通过后再清理。
- **Bot 协作**：是 SDK 的核心功能，在本仓做成独立的 crate，见 [ADR-0008](adr/0008-bot-collaboration-crate.md)。行情和盯盘是产品功能，不进本仓。
- **Salesko 的 Workers 协调端**：M3 期间保留 TS 版，两边说同一个 v9。M3 之后再评估，结论见下面。
- **TS 版的包**：Rust 版测试完成后，在 byok-sdk 原仓库里重新整理，边界对齐 Rust 版。不另建仓库。

2026-12-24 定下：

- **两个版本都长期维护**，用户自己选。架构、公开 API 和 ADR 尽量对齐，以 Rust 版为准，见 [ADR-0007](adr/0007-carry-results-back.md) 第 7 条。
- **Salesko 的协调端换成 Rust 版。** 当时放在哪里运行还没定：它现在是 Worker，经 Hyperdrive 连 Postgres，而 `PostgresStore` 要用 `LISTEN` 和会话设置，不能经过这种按事务分配会话的代理（[ADR-0010](adr/0010-postgres-store.md)）。它现在的 0.22.0 说 wire v1，所以两端要一起切换，用新的数据库，设备重新配对。随后已完成本机验证并定案：原生 Host 与 Postgres 同区运行、Worker 只转发，见 [ADR-0014](adr/0014-salesko-native-host.md)。
