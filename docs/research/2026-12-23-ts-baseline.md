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
| 24 | 一个太大的工具回答会关掉整个 MCP 会话 | `client/src/mcp-server/index.ts` 的 `closeOutboundLimit` | 只有这一次调用失败，其他工具照常 | 默认返回工具错误 |
| 25 | 网关的工具按上游给的顺序列出，重开会话时不核对 | `client/src/mcp/loopback-gateway.ts:266` | 排好序，带摘要。工具变了就换新会话，不悄悄丢掉厂商缓存 | 排序，摘要和会话一起存 |
| 26 | 网关为一次请求维护会话表、淘汰、SSE 和模拟的 stdio | `client/src/mcp-server/http.ts:86-224` | 一个请求一个 JSON 应答，地址就是会话 | 没有进度的自定义工具先改 |
| 27 | 路由状态靠可选字段和标记拼出来 | `client/src/mcp/loopback-gateway.ts:69-85` | 会话和授权各有一个生命周期值 | 每条路由和每次授权各用一个 AbortController |
| 28 | agent 结果先写一个持久文件，但重启、失败和取消都不读它 | `client/src/daemon/agent-result-store.ts` | 放在内存里，终态才是持久的事实。少一次写入，不用清理 | 删掉这个 store |
| 29 | 为一个工具单独起进程和控制 socket | `client/src/bin/agent-result-mcp-server.ts` | 在进程内提供 | 用网关的 `custom` 上游 |
| 30 | 只读工具在 MCP 服务旁边再声明一遍 | `client/src/host-extensions.ts:63`、`:144` | 定义和实现是同一个 `Tool`，不会不一致 | 删 `readOperations`，从注册的工具得出 |
| 31 | 外部动作超时或 Host 重启后，结果永远是未知 | `bot-collaboration/src/rules/cards.ts:40` | 用只读的 `find` 去问对方系统，把回执补上。动作不重做 | 给 `CardConnector` 加 `find` |
| 32 | 回执丢了会把文档再建一次 | `CliConnectorService`，见 `docs/researches/2026-12-19-3326-external-write-recovery.md` | 先提交“开始了”，一个 key 只执行一次 | 调用厂商之前先写一行 |
| 33 | 连接器用返回 `true` 或 `false` 认领卡片 | `examples/desktop-bot-app/src/host/k8/conversation.ts:150-180` | 按名字找到动作，动作返回 `Outcome` | 每个分支写成自己的 `run` 和 `find` |
| 34 | 对账在哪把锁下做的，存下来到运行时再比 | `client/src/daemon/create-daemon/start-run.ts:48` | 用类型串起来，漏不掉一步 | 同样用类型传递 |
| 35 | 进程记录有一份坏了就停下，让用户手工清理 | `client/src/daemon/owned-process-ledger.ts:32`、`:125` | 能读的都收尾，再说出剩下的，并继续重试 | 同样处理 |
| 36 | 启动时收不了尾，只写 `console.error` | `client/src/daemon/startup-ownership.ts:84`、`:104` | 有一个可读的状态，界面能告诉用户 | 把状态放进 daemon 的 status |
| 37 | 临时目录有认领、第二个短根目录和 `released` 标记 | `client/src/daemon/retention/scratch.ts:82`、`:221`、`:318` | 设备锁下的 `tmp/<n>`，启动时清空 | 同样处理 |
| 38 | 谁能等 home 空出来，由三种计数拼出来 | `client/src/daemon/task-runner/offer-admission.ts:70-130` | 只有 `expect_release` 一处 | 合成一条规则（TS #476） |
| 39 | 内容存储用清单、预留和 `uploaded` 标记说同一件事 | `core/src/blob.ts:122`；`cloud/src/handlers/blobs.ts:85`、`:139` | 有名字的文件说明内容完整；数据库里每个 blob 一行，说明能不能引用、留到什么时候 | 每个 blob 留一行清单，清理和引用靠它不错过对方；把预留和 `uploaded` 标记并进这一行 |
| 40 | 上传整份读进内存，同时只能有一个 PUT | `cloud/src/handlers/blobs.ts:240`、`:264` | 按 256 KiB 流式写，边收边算摘要 | 改成流式 |
| 41 | 读元数据时把内容也读出来 | `sqlite/blobs.ts:83`、`:125` | `size()` 只读元数据 | 选列 |
| 42 | 同样的内容换一个类型就拒绝 | `in-memory/blobs.ts:112`；`sqlite/blobs.ts:154` | 类型属于引用，不属于内容 | 把类型移到引用上 |
| 43 | 第二个没有类型的 401 算作吊销 | `client/src/daemon/auth-manager.ts:35-42` | 算暂时性失败，代理出错不会让设备停下 | 只认带类型的 401 |
| 44 | 轮询的应答没有时限和大小上限 | `client/src/daemon/long-poll-transport.ts` | 两样都有 | 加上 |
| 45 | 一个太大的进度事件会让任务失败 | `client/src/daemon/progress-batcher.ts:77` | 只发开头和结尾，实时显示不会毁掉工作 | 同样截短 |
| 46 | 被永远拒绝的终态，只有带 blob 的加密报告才会换一条 | `client/src/daemon/sealed-task.ts:470`；`create-daemon/start-terminals.ts:166` | 所有永远不会收的报告都换成不带内容的终态，Host 知道每个任务的结局 | 同样处理 |
| 47 | 不认识的控制消息会挡住整个收件箱 | `client/src/daemon` | 读过它继续往下，任务照常 | 同样处理 |
| 48 | 同一台机器的注册同时用事务级 advisory lock 和唯一索引守着 | `cloud-dataplane/src/stores/devices.ts:190-203` | 只靠唯一索引，撞上的一方重来。一条约束只有一处 | 去掉锁，遇到唯一冲突时重试 |
| 49 | 连接没有设置 `synchronous_commit`，跟着服务器的配置走 | `cloud-dataplane/src` | 服务器设成 `off` 时，每条连接改回 `on`，更强的设置保留。已经确认过的消息在崩溃后还在 | 建连接时设置 |
| 50 | 连接没有设置 `enable_seqscan`，表还小时定下的全表扫描计划会一直用到表变大 | `cloud-dataplane/src` | 每条连接关掉顺序扫描，每个查询都有索引 | 同样在建连接时设置 |
| 51 | 成员链的移除和 KEM 轮换历史在 keyring 里又存了一份 | `client/src/daemon/e2ee-keyring.ts:167-171`、`:861` | 按序号直接问成员链（`hash_at`、`scope_at`），只有一处来源 | 给成员链加 `hashAt` 和 `scopeAt` |
| 52 | 成员钥匙、配对验证和公开状态是密钥存储里的三个条目，分几次写 | `client/src/daemon/device-member-custody.ts:57-59`、`:129`、`:286` | 钥匙留在密钥存储；公开状态是数据库里的一条记录，一次提交写完，各部分总是配套的 | 公开状态搬到设备的数据库 |
| 53 | 封不住的终态到发送时才换成失败 | `client/src/daemon/sealed-task.ts:316-327`、`:465-467` | 写账本之前就决定，账本和 Host 看到同一个结局 | 写 journal 之前决定 |
| 54 | 结果的合约名和 schema 是两个值，每个校验处重新拼在一起 | `client/src/daemon/task-runner/terminal-evidence.ts:105`、`agent-message.ts:94`；`protocol/src/result-schema.ts:356` | `ResultContract` 一个类型装两样，读 offer 时建好，之后只传它 | 解析 offer 时建一个对象，校验都收这个对象 |
| 55 | 取消中的吊销分在两个可选字段里，读结果时把取消原因当作 `terminalCause` 返回 | `cloud/src/stores/in-memory/task-retirement.ts:29`；`cloud/src/api/task-reads.ts:107-117` | `Settlement::Host.closed_by` 一个值说清取消是怎么结束的：设备的回报，或吊销和它的原因 | 改成带标签的字段，`terminalCause` 从它读 |
| 56 | 封不住的审批问题只写一行日志，agent 一直等到有人在本机处理 | `client/src/daemon/sealed-task.ts:480-498` | 当场拒绝那一次工具调用，agent 接着做别的 | 同样处理 |
| 57 | 输出要加密、但没有列出 `agent-message` 的任务照样可以带 `messageEgress` 和产品的工具，两样都以明文到 Host。这些条款由 Host 写，客户端的密封管不到，所以 Host 自己加上就能读到 agent 的话 | `client/src/daemon/task-runner/support.ts:745`、`offer-admission.ts:315-335` | 认领之前用 `sealed_key_unavailable` 拒绝 | 由 owner 定：同样拒绝，或者把这两项放进密封的绑定里 |
| 58 | 输出要加密的只读任务仍以明文报告 home 里哪些文件变了，文件名是 agent 起的，`homeAccess` 又是 Host 写的 | `docs/security.md:946`、`:964` 记为已知残留 | 报 `unmeasured`，任务照跑 | 没有列出 `memory-projection` 时同样只报 `unmeasured` |
| 59 | 重启后十分钟内读不到成员链，这次运行就不再收加密的任务，直到下一次重启 | `client/src/daemon/device-member.ts`（`MEMBER_REWALK_TIMEOUT_MS`） | Host 没有回答就一直试，间隔有上限；加密的任务等着，Host 恢复以后接着做。Host 明确拒绝（4xx）时和 TS 一样，这次运行不再收 | 同样一直试 |
| 60 | Codex 和 Claude Code 默认就不问用户，Codex 也不用沙箱。用户没有同意过，也没有一处能收回 | `client/src/adapters/codex/codex-adapter.ts:413`、`claude/claude-adapter.ts:201`；ADR-0037 | 默认按用户自己的配置，另外只能写工作目录和查网页，其他要问的没有人回答就拒绝。用户同意后才在设备上打开，随时能收回，见 [ADR-0004](../adr/0004-runtime-contract-and-worker.md) 第 7 条，内置 Pi 见第 10 条 | owner 定：默认改成一样，写升级说明 |
| 61 | 已登记账号重登后无法确认身份或遇到重复身份时，直接清理已有账号会丢失本地记录和目录 | `packages/client/src/accounts/runtime-accounts.ts:160-178` | 重登前先持久化待核验标记，核验成功才允许再次执行，保留用户暂停选择。只有未登记的临时目录才走失败清理 | M5 区分新增和重登，验证超时后重启仍保留账号且不能派工 |
| 62 | 手机的连接层直接 import 产品的方法清单和内容过滤，每个产品只能把整个目录复制过去再改 | `examples/desktop-bot-app/src/host/connect/mobile-remote.ts:35-41`、`:852`（`bc9c5c9c6`） | 连接层只认识 `PhoneBridge`，方法和过滤由产品实现，见 [ADR-0026](../adr/0026-remote-crates.md) | [byok-sdk#3499](https://github.com/aimpact-inc/byok-sdk/issues/3499) 定要不要成包；接口可以照用 |
| 63 | 配对请求的正文没有自己的时限，靠 Node 默认的 5 分钟。显示二维码时，外人能用不发正文的请求一直占着连接 | 同目录 `mobile-listener.ts:206-230` | 正文和请求头一样最多等 10 秒，超时回 408 | 同样加时限 |
| 64 | 还没有证明身份的连接没有数量上限，外人开很多不说话的连接就能用完进程的文件句柄 | 同目录 `mobile-listener.ts:435` 没有设 `maxConnections` | 每个监听最多 128 个还没有成为会话的连接，多的立刻关掉；关闭监听时一起断开 | 设 `maxConnections` |
| 65 | 主线程先占槽时，工作线程准入仍按总占用再预留一槽。四槽设备可能只有两个工作线程和一个主线程在跑 | `packages/bot-collaboration/src/rules/priority.ts:70-75` 的 `admitDeviceSlot` | 设备行区分主线程和其他占用。所有任务受总量限制，只有工作线程和产品任务共同受非主线程上限限制 | 用同一条规则，四个槽在主线程任一入场顺序都能容纳三个工作线程和一个主线程 |
| 66 | 同一个设备目录换了租户重新配对，新租户用同一个 Agent id 就读到旧租户的记忆 | `packages/device/src/agent-home.ts:63`、`:364`：home 是 `<hostStorageRoot>/agents/<agentId>`，路径和租约都不看租户 | 根目录里只放当前租户的 home，换租户时把旧的整个移到一边，换回来再放回（[ADR-0025](../adr/0025-layered-memory-and-consolidation.md) §3.4） | 用同样的记号和步骤 |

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
| 内容的摘要由读取方校验，存储层不替它担保 | `cloud-dataplane/src/stores/r2-blobs.ts` | M3-4 |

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
