# TS 版基线与技术债去向

取证对象是 `aimpact-inc/byok-sdk` 的 `ed772a78e`（0.57.0）。行数不含测试和 vendored 代码，是当天用 `wc -l` 量的。路径都相对该仓库。

## 规模

| 部分 | 行数 |
| --- | --- |
| `packages/client/src` | 114,733 |
| `packages/client/vendor/oar` | 78,410 |
| `packages/cloud/src` | 19,907 |
| `packages/bot-collaboration/src` | 17,581 |
| `packages/core/src` | 14,123 |
| `packages/protocol/src` | 12,359 |
| `packages/cloud-dataplane/src` | 12,284 |
| `packages/server/src` | 10,663 |
| `packages/keys/src` | 10,059 |
| `examples/desktop-bot-app/src` | 55,684（其中 `host/` 44,046） |

## 不移植的结构

“已完成”指骨架里已有代码和测试。重写时新发现的问题接着往下加行，每行写清问题在哪、Rust 版怎么做、TS 版怎样照用。

| # | TS 版的问题 | 证据 | Rust 版怎么做 | 带回 TS 版 |
| --- | --- | --- | --- | --- |
| 1 | 状态规则分散，转移表没人执行 | `protocol/src/task-state.ts`；`cloud/src/inbound.ts`；三份 `task-attempts.ts` 共 1,120 行 | 内核唯一的 `decide`，已完成 | M5-2 |
| 2 | 受理和终态分多次写入，靠重放修补 | `cloud/src/api/enqueue.ts`；`cloud/src/inbound.ts` 的 `recordTerminal` | 一次决定一次提交，已完成 | M5-3 |
| 3 | Attempt 用可选字段表示状态 | `cloud/src/stores/ports.ts` 的 `TaskAttempt` | 和类型，已完成 | M5-2 |
| 4 | Host 账本整份读写 JSON | `server/src/execution-core/ledger.ts:293` | 按行存储，M3-1 | M5-4 |
| 5 | 设备端任务状态分散，跨文件访问私有字段 | `client/src/daemon` 里 627 处 `this['…']` | 显式状态加带类型的效果，M2-2 | M5-5 |
| 6 | 三条并行执行路径：普通、prepared、durable | `adapters/pi`、`adapters/pi-durable`、`daemon/input-preparation*.ts` | 只保留一条。Salesko 在用 prepared 输入 | M5-5，去留随功能清单一起定 |
| 7 | 两份 OAR：vendored fork 和 npm 包 | `client/vendor/oar`；`adapters/npm-*.ts`；TS 仓 #3433、#3439 | `byok-worker` 里只有一份 | 已在做，不等 M5 |
| 8 | 设备端按 runtime 名字分支 | `task-runner/offer-launch.ts`、`offer-runtime.ts` | `Descriptor` 和 `Launch`，合约已完成 | M5-5 |
| 9 | 产品功能进了协议包和设备端 | `protocol/src/watch.ts`、`report-layout*`；`cloudflareCli` 出现在 `daemon/create-daemon.ts` 等 3 个文件 | 留在产品仓，见 ADR-0006 | M5-6 |
| 10 | 连接器名单写进 SQL 约束 | `examples/desktop-bot-app/src/host/store/store.ts:179` | 注册表校验字符串，M3-5 | M5-6 |
| 11 | 桌面产品靠 fork 示例接入 | 有库入口 `openPersonalHost`，但仓内只有测试调用，桌面示例没有用它 | `byok-host` 是库，下游直接依赖 | M5-6 |
| 12 | 密钥库实现了多份，靠命令行工具和 koffi | `keys/src`；`client/src/daemon/device-credential-store.ts` | `byok-platform` 一份，M2-1 | 不带回，依赖 Rust 的系统调用 |
| 13 | Host 的 Run 和 Attempt 分在两个库，提交前先记“结果未知”，交出去再读回核对，出错还要再读一次 | `server/src/execution-core/core.ts:819`、`submit.ts:63` | 两者在同一次提交里写完，见 ADR-0009。少了中间状态，也不用对账 | 两者进同一个库、同一个事务，删掉读回和重发。和第 4 条一起做 |
| 14 | 只有两个 busy 代码会重试，设备端加一种暂时性拒绝，Host 这里要跟着改 | `server/src/execution-core/core.ts:949` | 按设备在拒绝里标的可重试决定。是否暂时只由设备说一次 | 改判设备的标记。其他拒绝原因的行为会变，先问 owner |
| 15 | `steer` 在 pi 收下帧时就算成功。回合先结束时这段话可能没进对话，调用方不知道 | `client/src/adapters/pi/pi-session.ts:268` | pi 把文字放进对话后才回成功，回合先结束就回 `NotRunning`。主人能知道这句话要重发 | 记下未进对话的 steer，看到对应的用户消息才 resolve，回合结束时拒绝剩下的 |
| 16 | 等 `agent_settled` 的函数本身没有时限，时限靠各个调用方自己加，memory lane 的两处没有加 | `client/src/adapters/pi/interrupt-settlement.ts:9`、`daemon/task-runner/lifecycle.ts:76`、`daemon/runtime-start.ts:76` | 时限在 driver 里，10 秒没结束就结束会话。调用方漏不掉 | 把时限放进 `abortPiRpcAndSettle`，超时就关掉子进程 |
| 17 | 第 201 个待审批会把最早的那个拒掉，被拒的是和新请求无关的任务 | `client/src/daemon/approvals.ts:115` | 上限按一次执行算（1 个给 Host 看，16 个排队），超过时拒绝新来的，已经在等的不动 | 满了就拒绝新登记的请求，上限按任务算 |
| 18 | `send()` 忽略还在发送中的 id，结算回调返回前 id 一直算在发，回调里的重发可能丢掉 | `client/src/daemon/connection-manager.ts:493` | 先排好删除，再告诉接收方，接收方听到后才删。回调里同 id 的重发写在删除之后，会再发一次 | 结算回调之前先把这批 id 从 `queuedIds` 里去掉 |
| 19 | 整批请求被 4xx 拒绝时原样放回队首重试，一条坏消息挡住所有任务 | `client/src/daemon/long-poll-transport.ts:365`、`connection-manager.ts:662` | 整批被拒就逐条发。单独被拒的只挡住自己的任务 | 收到 `refusedStatus` 后把这批拆成单条发，按任务保持顺序 |
| 20 | 一页里未知类型之前有空号就整页拒绝，说不出它保护什么 | `client/src/daemon/long-poll-transport.ts:192` | 不要这条。未知类型本来就挡住游标 | 删掉这项检查 |
| 21 | 第一条消息前要先把游标 0 写盘，用“没有游标”和“0”表示两种状态 | `client/src/daemon/connection-manager.ts:910` | 游标总是一个数字，轮询总是带上它。少一次写入和一个状态 | 游标默认 0，删掉初始化分支。要先确认 Host 对 `cursor=0` 和省略游标的处理 |
| 22 | 单写者靠租约标记文件，要比主机、启动次数、pid 和启动时间来猜写入者还在不在，Windows 上复用的 pid 会让标记留到重启 | `client/src/agent-home-writer.ts:18`、`:269` | 用系统文件锁，进程死了内核自己放开。不用推断 | Node 没有这个调用，要靠原生模块。不单独带回 |
| 23 | runtime 做不做得到一个选项要查四遍：设备拿广播过的能力查一遍、拿 descriptor 查一遍，adapter 的 `prepare()` 再查，启动时又和 manifest 比一遍 | `client/src/daemon/task-runner/offer-runtime.ts:592`；`client/src/adapters/cursor/cursor-adapter.ts:154`、`:171` | 只有 `byok_runtime` 里的一个函数，认领前的 `probe` 和认领后的 `open` 都用它 | adapter 只填 descriptor，`prepare()` 和 `start()` 里的重复检查删掉 |

Bot 协作规则的改进在 [Bot 协作规则对照](2026-12-23-bot-rules.md) 里，这里不重复。

## 随 Node 一起消失的部分

jiti 预热、undici 版本顺序、Bun 的 SQLite 句柄、SEA 打包、koffi、npm 安装脚本、SQLite worker 线程，以及 Pi 的 launcher 和相关 bin。这些只为在 JS 里承载 agent 而存在。

外部 CLI 自己仍可能需要 Node，例如用 npm 安装的那些。

## 必须带过来的经验

| 经验 | TS 版位置 | 落点 |
| --- | --- | --- |
| 先持久提交，再推进游标 | `daemon/connection-manager.ts` | M2-3 |
| 重启后，认领过的任务报告为中断，不重跑 | `daemon/create-daemon/start-run.ts` | M2-3；`Report::Interrupted` 已有 |
| 终态原样重发，字节不变 | `daemon/journal` | M2-3 |
| 确认写入者已死才回收锁：主机、启动次数、进程启动时间都要对上 | `agent-home-writer.ts`、`util/daemon-owner.ts` | M2-4 |
| macOS 上普通 fsync 不够，要用 `fullfsync` | `util/sqlite-support.ts` | store 已采用 |
| Windows 的 Job 在启动后才绑定，中间派生的进程会漏掉 | `adapters/process-tree.ts` | M1-1 改为先挂起 |
| Windows 上 `O_NOFOLLOW` 不起作用 | `task-runner/support.ts:614` | M2-4 用目录句柄 |
| 对象存储路径不重算摘要，真正的校验在读取方 | `cloud-dataplane/src/stores/r2-blobs.ts` | M3-4 |

## 下游实际用了什么

`api-surface/*.d.ts` 列出 3,661 个（入口，名字）对。AiphaBee 和 Salesko 的产品代码用到 482 个，约 13%。Salesko 的检出停在 9 月，用的是 0.22.0，所以它的需求要在 M2 开工前重新核对。

## pi-rust 的 RPC 实测

内置 Pi 后来改用 [pi-runtime](https://github.com/aimpact-inc/pi-runtime)，协议不同，见 [ADR-0004](../adr/0004-runtime-contract-and-worker.md)。下表只说明 pi-rust 当时的行为。

2026-12-23 在 macOS 上，用 `ca87e46` 的 debug 构建和本机模拟厂商跑的。

| 行为 | 结果 |
| --- | --- |
| key 经标准输入交付 | 磁盘、参数和环境变量里都找不到 |
| 工具调用、用量、终态 | 每个 prompt 有一个 `agent_settled`；用量在 `message_end` 里 |
| 工具等待时取消 | 0.06 秒内结算为 `aborted`，迟到的回复不被接受 |
| 运行中 steer | 下一次模型请求里带上了 |
| 工具执行时 SIGKILL，再打开同一会话 | 不会自己重跑；历史里注明那次调用结果未知；新 prompt 能继续 |
| 失败原因 | 只有文字，见 [pi-rust#8](https://github.com/Ancienttwo/pi-rust/issues/8) |
| 声明 2020-12 的工具 schema | 整批拒绝，见 [pi-rust#9](https://github.com/Ancienttwo/pi-rust/issues/9) |
| 工作目录 | 多出 `.rpi/` 下两个文件，见 [pi-rust#10](https://github.com/Ancienttwo/pi-rust/issues/10) |
| 版本识别 | `ready` 里没有版本，见 [pi-rust#11](https://github.com/Ancienttwo/pi-rust/issues/11) |

模型要先写进 `models.json`，只给 `--base-url` 和未知模型名会被拒绝。

## 没有查清的

- macOS 上由 `/usr/bin/security` 写入的条目，换成原生调用读取时会不会弹窗。
- pi-rust 目前支持 Anthropic、OpenAI Completions 和 Responses 三种协议，够不够覆盖现有用户的 provider。
- `oar-rs` 的上游归属：独立仓 `botiverse/oar-rs` 和 `botiverse/oar#1627` 并存。
