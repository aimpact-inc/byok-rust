# 架构

crate 清单、职责和依赖方向以 [architecture.toml](../architecture.toml) 为准。这里解释它们怎么配合。

## 分层

```mermaid
flowchart TB
  subgraph bins[可执行程序]
    cli[byok-cli]
    worker[byok-worker<br/>唯一认识 oar 和 pi-runtime RPC 的 crate]
  end
  subgraph apps[组合]
    channels[byok-channels]
    bots[byok-bot-collaboration]
    host[byok-host]
    device[byok-device]
    remote[byok-remote]
  end
  subgraph ports[合约与适配]
    store[byok-store]
    brain[byok-brain]
    platform[byok-platform<br/>唯一允许 unsafe]
  end
  subgraph pure[纯规则]
    kernel[byok-kernel]
    wire[byok-wire]
    relay[byok-relay-wire]
  end
  cli --> host & device
  channels --> bots & host & store
  bots --> host & store
  host --> store & wire
  device --> store & wire & brain & platform
  worker --> brain & platform
  remote --> wire & relay & platform
  store --> kernel
  brain --> kernel
  device -. 启动进程 .-> worker
```

`byok-device` 和 `byok-worker` 之间没有编译依赖，只有进程边界。两边说的帧和编解码在 `byok_brain::pipe`，因为它就是合约跨进程的形式。对设备来说，worker 只是一个普通的 `Brain`。daemon 里不链接任何 agent 库，agent 崩溃或升级不影响 daemon 的账本。

worker 直接链接 `oar` 来驱动外部 CLI。CLI 由 `oar` 启动，不经过 `ProcessTrees`，工具脱离出去的进程 `oar` 也看不全。所以这类 driver 的 `close()` 只负责好好收尾，从不声称进程已经结束；证明由设备给出，靠它手里 worker 的那棵进程树。

权限由 agent 和用户自己的配置决定，agent 要求审批时没有人回答，一律算拒绝。用户没有另外规定时，agent 可以写自己的工作目录，也可以查网页：

- Codex 沿用用户的全部设置。用户没有选沙箱时（`sandbox_mode` 和 `default_permissions` 都没有写），worker 加上 `workspace-write`，并且不含 `/tmp`。为了知道用户选了什么，每个会话开始前多问一次 `config/read`；恢复会话时用 `thread/settings/update` 把这些规则再报一次，因为 Codex 会沿用会话开始时的。
  worker 在参数里把工作目录标成 `untrusted`。不标的话，Codex 只要能写这个目录，就会往用户的 `config.toml` 里写上信任它，然后读里面的 `.codex`。
  Windows 上 Codex 默认没有沙箱，每条命令都要问，也就全部被拒绝。所以用户没有选过 `windows.sandbox`，也没有打开更早的那三个 `features` 时，worker 选不要管理员权限的 `unelevated`。它挡得住写别处，挡不住命令联网（Codex 0.179.0 实测）。
- Claude Code 用 `acceptEdits`，另外放行 `WebFetch` 和 `WebSearch`。它只读用户自己的设置（`--setting-sources=user`），不读工作目录里的 `.claude`、`.mcp.json` 和 `CLAUDE.md`。用户的 `allow`、`ask` 和 `deny` 规则仍然有效，`defaultMode` 不生效，要等 `oar` 支持沿用才能补上。它读不了工作目录以外的文件，所以在自己目录里跑的读者看不到 home 里的其他文件，记忆要用 `memory_recall` 读。
- 内置 Pi 没有自己的配置，也没有沙箱，所以由 worker 拒绝：命令一条都不跑，`write` 和 `edit` 只写工作目录，也不写里面的 `.git` 和 `.agents`，见[内置 agent 的工具](#内置-agent-的工具)。已知的不同：它能写工作目录里的 `.codex`，Codex 把它设成只读；理由见 [ADR-0004](adr/0004-runtime-contract-and-worker.md)。

用户可以在设备上打开“不问直接执行”，见 [ADR-0004](adr/0004-runtime-contract-and-worker.md) 第 7 条。`Brains::with_consent` 收下这个开关，可以只对指定的 agent 打开，每个 offer 重新看一次，所以收回以后，下一个任务就按原来的规则跑；正在跑的任务做完为止，要立刻停下就取消它。`byok` 的开关是配置文件里的 `run-without-asking = true`，下次启动生效，启动和 `byok doctor` 都会说出来。

**只读的 agent。** Bot 的主对话只协调、不动手；只有别人的话的回合（`Authority::Outside`）在哪个线程都一样。offer 里写 `coordinator: true`，设备把它变成 `Launch::read_only`。做不到的 brain 在认领前拒绝，代码是 `coordinator_unsupported`。用户平时允许 agent 做的事在这里不算数，用户自己的 MCP 服务也不给。设备的工具只给不改东西的，由 `Gateway::serve` 一处决定，driver 不用再筛；`submit_result` 只影响这次任务，所以由 `Tools::is_for_read_only` 放行；远端 MCP server 的 `readOnlyHint` 不可信（`Tools::trusts_read_only_hint` 返回 `false`），只读会话拿不到任何远端工具（[ADR-0013](adr/0013-plugin-package.md)）：

- 内置 Pi 只留 `read`、`web_fetch`、`todo` 和 `subagent`（`todo` 仅改写本会话内存中的待办清单，不触及外部状态，非并行；`subagent` 继承只读限制，传 `readOnly: false` 一律拒绝，且不向下嵌套）。
- Claude Code 只留读文件和查网页的工具（`--tools`），查网页不用问。列出留下的，不列禁掉的，这样以后新增的命令工具也不会漏过去。
- Codex 关掉 shell，所以也读不了文件。只靠只读沙箱不够：用户的规则允许过的命令，Codex 会放到沙箱外面跑，实测能写文件。只读沙箱仍然开着，管它剩下的工具。用户的 MCP 服务用同名的、起不来的占位，等 `oar` 能说 `enabled = false` 再去掉。

**Agent 的长期指令。** Host 用 `agent.home.projection` 把 Bot 的人设交给设备，`byok_device::profiles` 存进自己的数据库，每次开始和恢复会话都放进 `Launch::instructions`。文件不放在 home 里，所以 agent 改不到自己的指令；任务正在跑也能收下，下一个会话生效。

- 先比 `profileRevision`，再比 `hostRevision`：更新的收下（`applied`），一样的不动（`idempotent`），更旧的不收（`stale`），同一版本内容却不同也不收（`conflict`）。回复走 `PUT /byok/agent-home-projections/{requestId}/completion`，Host 存好之后设备才确认消息。同一个请求再来，回复不变。
- 设备只认 `bot-profile.v1`。别的内容，或者和哈希对不上的，就不确认，游标停在那里，直到设备升级；新的内容格式要先有新的 capability，Host 才能发。
- offer 写的版本和设备存的不一样，认领前就拒绝，没有代码；设备的版本更旧时可以重试，因为新的可能还在路上。从来没收到过指令的 agent 照常运行。
- 会话记得自己开始时的 brain、指令，和用户有没有让它不问直接执行。恢复时有一样不同，或者设备不认识这个会话，就拒绝，代码是 `reader_session_unavailable`，不可重试，Host 随即换新会话。Codex 和 Claude Code 自己发现不了指令换过。设备升级到有这份记录的版本之前开始的会话，也算不认识，会这样被拒绝一次。

内置 Pi 是另一个可执行文件 pi-runtime，worker 经标准输入输出驱动它，并替它执行工具。

**本机技能库。** `byok_device::skills::Skills` 从本机目录读取并校验符合 `agentskills.io` 格式的技能文件夹（拒绝符号链接、硬链接和非法前置字段，剥离 `allowed-tools`/`compatibility`/`metadata`），对每个文件算 SHA-256 锁定。带 `requiredSkills` 的 offer 在认领前校验并投影到本次执行的 `scratch`：设备没有的技能以 `offer_capability_missing` 拒绝，锁定后文件被改动、增删或替换为链接的以 `context_hash_mismatch` 拒绝。worker 按各 brain 的方式交付且不改用户自己的 agent 配置：内置 Pi 写进 `pi.json` 的 `skills` 数组并在恢复会话时校验一致；Claude Code 写进 `scratch` 下的 `--plugin-dir`；Codex 临时复制到 `<cwd>/.agents/skills/byok-*` 并在会话结束时清理。

**插件包。** `byok_device::plugins::Plugins` 按公开的 Agent Plugins 1.1.0 布局读取与管理插件文件夹（`plugin.json`、可选 `skills/<name>/SKILL.md`、可选 `mcp.json`，不接受自定义 `byok.plugin.json` 或专用字段，见 [ADR-0013](adr/0013-plugin-package.md)）。全包拒绝符号链接与非法 `plugin.json`；`hooks.json`、`stdio`/`sse` server、带固定 `headers` 的远端 server 以及单个非法或与现有插件/用户/产品重名的技能或 server 按项跳过并报告诊断，其余有效项照常安装。采用预览—复制—摘要核对流程：`preview` 对待装内容算规范 SHA-256 摘要，`install` 先复制到设备独占目录 `<root>/plugins/installed/<name>/<gen>/` 再对副本重算摘要并比对，源目录在预览与安装之间被改动则拒绝，安装后改动或删除源目录不影响已装副本。技能不加前缀交给 `Skills`，远端 `streamable-http` MCP server 不加前缀注册进 `RemoteMcpStore`（初始 0 条允许名单，经 `Toolsets::plugins` / `Toolsets::with_plugins` 接入任务与 `conn.hello`，wire v10 不变，只读主对话拿不到插件工具）；升级原子切换至新世代目录（运行中任务用旧副本做完，工具集摘要变更的会话按 I12 重新开启，URL 不变时保留用户凭据与允许名单，URL 变更或删除插件时同步清掉技能副本、远端注册、允许名单与 `KeyStore` 密钥）。

`byok-host` 和 `byok-device` 互不依赖。Personal Host 由 `byok-cli` 或产品把两者装在一起。

**手机连接。** `byok-remote` 让手机连进桌面应用，和 Host、设备都没有依赖：产品实现 `PhoneBridge`，自己决定手机能调用什么、看到什么，再把调用转给 Host。手机经本机监听（前面通常是一条隧道）、中继或局域网直连进来，三条路用同一种加密会话和同一份撤销记录。中继的合约在 `byok-relay-wire`，它不依赖别的 byok crate，所以中继服务端里没有解密的代码。见 [ADR-0026](adr/0026-remote-crates.md)。

## 公开接口的清单

[api.tsv](../api.tsv) 列出 `architecture.toml` 里每个 crate 的公开接口，由 `cargo xtask api` 生成，不手改。`cargo xtask arch` 核对它和代码是否一致。byok-sdk 按固定的提交读它，对照 TS 的名字。

第一行是列名，后面每行一项，用制表符分开：

| 列 | 意思 |
| --- | --- |
| `crate` | `architecture.toml` 里的名字 |
| `path` | 完整的公开路径，从 crate 的库名开始 |
| `kind` | `module`、`struct`、`enum`、`variant`、`field`、`trait`、`function`、`method`、`constant`、`type_alias`、`assoc_const`、`assoc_type`、`use` 等 |
| `name` | 路径的最后一段 |
| `signature` | 编译器读到的声明 |
| `os` | 哪些系统有它，用逗号分开；`all` 是三个都有 |
| `features` | 要打开哪个 Cargo feature 才有它；`-` 是不用打开。用逗号分开几个时，打开其中一个就有 |

- 数据来自固定工具链的 rustdoc JSON，所以宏生成的项、`pub use` 和可见性都由编译器判断。这份 JSON 的格式还不稳定，换工具链时 `public-api` 要一起换，格式对不上就报错。
- 标了 `#[doc(hidden)]` 的项也在里面。
- 有 feature 的 crate，不开 feature 读一遍，每个 feature 单独打开再各读一遍，`features` 这一列由比较得出，不解析 `cfg`。一个 feature 只是因为打开了另一个才有这一项时，只写后一个：`testing` 会打开 `sqlite`，所以 `SqliteStore` 写 `sqlite`。要同时打开几个才有的项，或者打开后反而没有的项，这一列写不出来，命令报错。
- 一项从几个路径都能用到，就每个路径一行。签名里的类型写它定义的位置，可能是私有模块，例如 `byok_kernel::ids::TenantId`，所以按路径那一列找名字，不从签名里找。路径不是唯一的键：泛型不同的几个 `impl` 可以有同名的方法，例如 `byok_wire::proof::Envelope::verify` 有三行。
- 另一个 crate 的项在这里是 `use`，签名写出它原来的路径，字段和方法在原来的 crate 里找。
- 没有单独的行：`impl` 和它给 trait 写的方法，元组结构的字段（签名里有）。所以删掉一个类型的 trait 实现，这里看不出来。
- `byok-platform` 在每台机器上都按 Linux、macOS 和 Windows 各读一遍，`os` 这一列由此得出。其他 crate 只按本机读一遍，它们的公开接口不能随系统变。

## 一次任务

```mermaid
sequenceDiagram
  participant P as 产品
  participant H as byok-host
  participant S as store
  participant D as byok-device
  participant W as byok-worker
  P->>H: 提交 Run
  H->>S: 提交 Run + Attempt(Offered) + Offer 消息
  D->>H: 取消息
  D->>D: 准入，写入本地账本
  D->>H: Claim
  H->>S: 提交 Claimed
  H-->>D: 认领成功
  D->>W: 启动 worker，经管道交付启动参数和 key
  D->>H: Start
  W-->>D: 事件流
  W-->>D: TurnEnded
  D->>D: 终态写入本地账本
  par 上报结果
    D->>H: Settle
    H->>S: 提交 Settled + 下一个 Attempt 或重试时间
    H-->>D: 确认
  and 停止 worker
    D->>W: close，确认进程树结束
    D->>D: 释放 workspace
  end
```

设备端的每一步由 `byok_kernel::device::decide` 决定：先持久提交，再执行其余动作。上报和停止互不等待，只有“已取消”要等进程确认结束后才上报。

协调端每一步都是同一个动作：读出状态，内核决定，带着期望版本一次提交。版本对不上就重读重算。一次 Attempt 在受理后最多提交 4 次，所以它自己的重试有上界。会改变 Run 的命令还要和同一队列的其他写入竞争，上限是 32 次。

## 设备的收件和发件

`byok_device::mailbox` 和 Host 交换消息，规则写在它的模块文档里。

- 收件：`Receiver` 把效果写成持久状态后才算收下。游标只越过连续收下的消息，落盘后由下一次轮询告诉 Host。
- 不认识的类型不交给任何人，一直挡住游标，等能读懂它的版本。认识类型但读不了的消息交给 `Receiver`，由它答复后再确认。两种情况都不影响后面的消息。
- 发件：消息先落盘再发，Host 答复之前一直重发同样的字节。同一个任务的消息保持顺序。
- 只有 `task.progress` 和 `agent.message.draft` 可以丢：积压超过 8 MiB 时丢最早的；Host 读不了的那一条也丢掉，后面的终态照常发出。
- Host 的答复先告诉 `Receiver`，再删消息。`Receiver` 听到答复后又发同一个 id，算一条新消息，会再发一次。

游标和发件在同一个文件里，因为答复要不晚于确认落盘。账本是另一个文件：两者之间断开时，要么 Host 再发一次，要么账本把终态再交一次。

`byok_device::connection` 用 HTTP 和 `Identity` 收发：

| Host 的应答 | 设备怎么做 |
| --- | --- |
| 401 | 换一个令牌再试一次。换令牌时 Host 说设备已吊销就停下；再得一个 401 只当暂时不可用 |
| 409 `cursor_too_old` | 停下 |
| 409 `storage_entitlement_missing`、408、425、429、500 以外的 5xx、3xx、超时 | 暂时不可用。等 2 秒，逐次加倍到 64 秒；`Retry-After` 更长就按它等，最多一小时 |
| 其他 4xx、500、读不懂的应答 | 可能是这批消息引起的，改成一条一条发 |
| 只有 `conn.hello` 的请求得到 400，或者 hello 被拒绝 | 停下：Host 不接受这个版本或这台设备。404 不算，正在部署的 Host 也会这样答 |

身份属于别的 Host、还没配对完或者已经重新配对时，也会停下，但 Host 没说过任务要结束，所以本地的任务不动。收发文件按 Host、租户和设备 id 命名：重新配对后 Host 从头编号，旧游标会一直得到 409。账本也按同样的办法命名，别的 Host 不能收到旧任务的结果。存指令的文件也一样，因为别的 Host 从头数版本。新的配对完成后，`HttpTransport::remove_old_files` 删掉别的登记留下的这些文件。

换令牌、排队和收发都不看任务内容。读任务内容的是 `byok_device::tasks`：`Tasks` 把 Host 的消息交给 `Executions`，`TaskOutbox` 把执行的话写成 wire v10。

同进程 Host 在收到结果时用 `Executions::worker_cleanup(&attempt)` 订阅这次尝试的回收进度。先读当前值，再等变化。撤销工具后是 `Pending`，停止证明被内核接受、工作区归还后才是 `Reclaimed`。需要重启、没有本机证据或旧记录已淘汰时显示 `Unknown`。只保留最近 8192 个已回收的尝试 ID，不保留进程、模型或会话内容。线程换了 attempt 就换订阅。会话引用仍在原结果里，下一次激活另开进程。远程 Host 不能从 wire v10 的完成消息推断回收。

- 设备做不到的要求在 claim 之前用固定的 code 拒绝，都不可重试。`Assignment::plain` 写出 offer 的每个字段，wire 加字段时编译不过，要先有人决定怎么办。
- wire v10 没有给输入准备、provider 配置和 memory intent 留拒绝的回复。设备不确认它们，游标停在那里，后面的任务照常进行。
- Host 用 `not_permitted` 拒绝终态时，claim 可能还没到。claim 和终态隔 2 秒再发，间隔逐次加倍，最多 8 次，之后等下次启动。
- Host 永远不会收的终态（`payload_invalid`、`limit_exceeded` 等）换成一条不带内容的终态，只换一次。账本留着原来那条，所以重启后会再走一遍。
- 指令可以放在 Host 的 blob 里。`TaskAdmission` 选好 brain 之后、claim 之前下载，核对长度和 SHA-256。暂时下不到就以可重试的原因拒绝；内容不符、Host 没有、超过 8 MiB 都不可重试。
- 一个任务的事件超过 64 MiB 就失败，不可重试（`executions::MOST_OUTPUT_BYTES`）。工具的值最多按 64 KiB 算，因为 Host 只看到这么多。
- claim 带上选中的 brain 会什么，以及准入用了多久。Host 只对说了会 steer 的任务发 `task.steer`。
- `task.progress` 只供观看，不影响任务。工具的输入输出太长或者嵌套超过 127 层时，只发开头和结尾，完整的值存到 Host 的 blob 里。上传时后面的事件排队，终态不等它；传不上去就在事件里写明原因。加密的任务不传，只有密封的开头和结尾。Codex 启动时带 `-c tools.update_plan.enabled=true`，driver 将其根线程的 `turn/plan/updated` 投影为 `update_plan` 工具调用对；Claude Code 放行并透传 `TodoWrite`；内置 Pi 的 `todo` 工具把每次成功调用的完整任务列表放进 `details.tasks`，经 `pi/session.rs` 投影为 `output.result.details.tasks`；三者共用 `byok_wire::v10::event::todo_progress` 折叠成 `{ done, total }`。

加密的部分有固定位置：`TaskOutbox::assignment` 打开 offer，`Tasks` 打开 steer，报告、进度和审批问题出去时都经过 `tasks.rs` 的 `protect`。密钥在 `byok_device::sealed` 的 `Keyring`，设备现在是不是成员由 `Membership` 回答。没有密钥的设备一律用 `sealed_key_unavailable` 拒绝要求加密的任务。

加密内容带有写它的成员的签名，收到的一方用已验证成员链里的公钥核对，核对通过以后才打开。设备密封报告时也签名。签名覆盖内容放在哪里、header、salt、nonce 和密文的 SHA-256。

设备要先成为成员，才打得开加密的任务。发布的程序暂未开放这一步：`byok pair --e2ee` 直接报错，只有测试用的程序能走完。

1. `byok pair --e2ee` 配对以后，把密钥放进密钥库，十分钟后作废。重新配对会先删掉旧的成员密钥，所以旧的信任不会延续。
2. `byok run` 向 Host 登记自己的公钥包，用这个密钥证明是用户手里的那台设备。客户端核对以后把设备写进成员链，再用同一个密钥回答。Host 不知道密钥，所以换不掉任何一边的公钥。
3. 设备验证回答和成员链，记下链头，才在能力列表里加上 `sealed-content-v2`，并重新发一次 hello。以后每次启动都从头验证一遍，链比记下的短就拒绝，所以 Host 收不回设备已经看到的移除。设备还没看到的，Host 仍然可以瞒着。

验证完之前到的加密任务先等着，不认领也不拒绝。没有人批准过的设备直接拒绝。被移除、过了十分钟或者 Host 拒绝登记时，设备照常跑不加密的任务，并在日志里写明原因。

数据库文件只有本用户能读（0600，WAL 和 SHM 相同）；权限更宽的旧文件在打开时收紧。device root 里的目录都是 0700，root 本身别人能读时也一样。Windows 上权限来自所在目录，由调用方选只有本用户能读的目录，比如 `%LOCALAPPDATA%` 里的。

## 准入

`byok_device::brains` 在认领之前选好 brain，填好 `Launch`。做不到的在这里拒绝，任务还能去别的设备。

- Host 点名了 brain，就用那一个。让设备自己选时，按产品给的顺序取第一个能跑的。
- 用 agent 自己的登录：`device-default` 什么都不改，`subscription` 指定模型，并要求登录的确是订阅，免得改走按量付费的 key。说不出登录是不是订阅的 agent 用 `adapter-model` 指定模型。能选的模型由 `Brain::models` 向 agent 查询。
- 用 byok 的服务：`byok-profile` 从本机的档案里取地址、模型和 key。没有 brain 支持 `byok`，所以拒绝。
- 选好后 `probe` 一次：选项按 `Descriptor` 核对，和 `open` 用同一个函数；再确认程序在哪、能不能启动、版本够不够。CLI 按用户的 `PATH` 和常见安装位置找，内置 Pi 的位置由产品给。
- 拒绝带 wire v10 的代码和能不能重试。原因里不写本机路径，也不引用 agent 的原话。

Codex 要先问过自己的服务，才说得出登录是不是订阅，所以断网时答案是“没查到”，可以重试。

## Attempt 的状态

```mermaid
stateDiagram-v2
  [*] --> Offered
  Offered --> Claimed: Claim
  Claimed --> Running: Start
  Running --> Settled: 完成 / 失败 / 中断
  Claimed --> Settled: 失败 / 中断
  Offered --> Settled: 拒绝 / 中断
  Offered --> Cancelling: Host 取消
  Claimed --> Cancelling: Host 取消
  Running --> Cancelling: Host 取消
  Cancelling --> Settled: 设备确认，或 Installation 被吊销
  Settled --> [*]
```

进入 `Cancelling` 时结果就已经是“已取消”。设备确认只说明工作真的停了。

Installation 被吊销时，还没结束的 Attempt 直接进入 `Settled`。

## 设备身份

一次登记的全部长期状态是系统密钥库里的一个条目：当前的登记（Host 的 origin、租户、设备 id、密钥），加上还没完成的配对（origin、新密钥、完整的请求）。条目的名字是随机数，写在 device root 的 `identity-slot` 文件里。`DeviceRoot` 的锁让一个 root 同一时间只有一个进程使用。它管不到 root 的副本：在同一台 Mac 或 PC 上复制一份 root，两份指向同一个条目，同一个身份就会被打开两次。

```mermaid
sequenceDiagram
  participant D as byok-device
  participant K as 系统密钥库
  participant H as Host
  D->>K: 写入 1：新密钥和请求，旧登记保留
  D->>H: /byok/pair
  H-->>D: 租户、设备 id、访问令牌
  D->>K: 写入 2：新登记，替换前面两样
  Note over D: 令牌只在内存里
  D->>H: 到期前：/byok/challenge，/byok/token
```

| 进程死在 | 留下什么 | 再启动 |
| --- | --- | --- |
| 写入 1 之前 | 和没开始一样 | 重新配对 |
| 写入 1 和写入 2 之间 | 旧登记和未完成的配对 | `Identity::resume` 重发同一个请求。Host 按配对码和公钥认出它，只登记一次。用户拿新配对码来，也先把这一次做完 |
| 写入 2 之后 | 新登记 | 用密钥换一个令牌 |

未完成的配对只发给它自己的 origin。登记也只在自己的 origin 上换令牌，换一个 URL 打开时什么都不发：别的服务器可以随便回一个令牌，或者把请求转给真的 Host，自己留下令牌。Host 搬家后要重新配对。吊销只认 Host 带 `device_not_registered` 的 401，没有原因的 401 可能来自网关，隔一段时间再试，间隔逐次加倍。

配对、换令牌各在自己的 task 里跑完，调用方丢掉 future 也不会让密钥库比内存新。

吊销不落盘：进程重启后，Host 会再说一次。root 被删掉就找不到旧身份，因为账本也一起没了，Host 会把已经开始过的任务再投一遍。

条目里还有产品 id。`byok_device::identity::stored` 不加锁、不联系 Host 就能读出这些，所以设备运行时也能查看。

## 命令行

`byok-cli` 只把各部分装在一起，程序名是 `byok`。

| 命令 | 做什么 |
| --- | --- |
| `byok pair <Host 地址> --product <id>` | 配对。配对码在终端里输入（不显示），或者从标准输入读一行。命令行里的配对码会被拒绝，因为同一台机器上的其他用户看得到。`--e2ee` 暂未开放 |
| `byok run` | 接收任务并运行 agent，直到收到 SIGINT、SIGTERM 或 SIGHUP（用 `nohup` 启动时不算），或者 Host 不再接受这台设备 |
| `byok status` | 显示本机记录的配对，不问 Host |
| `byok service install`、`start`、`stop`、`restart`、`status`、`uninstall` | 把 `byok run` 装成当前用户的后台服务：macOS 用 launchd，Linux 用 systemd 用户单元，Windows 还没有。`--name` 给服务换名字，同一台机器上的第二台设备要用另一个 |
| `byok doctor` | 检查密钥库、配对、Host、后台服务和每个 agent，写出问题和修复命令。不改设备上的东西，只向 Host 要一次 token。有问题时退出码是 1 |
| `byok provider set <名字>`、`list`、`remove` | 管理自带模型服务的档案，给没有自己配置的 agent 用，例如内置 Pi。key 和配对码一样从终端或标准输入来。输出里的 Revision 和 Hash 填进 Host 的 offer。桌面密钥库和 `--key-file` 的文件各存各的：命令只改打开的那个，另一个里可能还有同名档案时，`set` 和 `remove` 会说出是哪一个 |
| `byok unpair` | 删掉配对和密钥，再删掉这个配对的信箱、账本、说明和成员记录，因为里面可能有用户的话；别的密钥库里的配对的文件不动，只说出来；不通知 Host。打开的密钥库里没有配对时退出码是 3，因为它可能在 `--key-file` 的文件里，或者反过来 |

- `--config <文件>` 是一个 TOML 文件，字段有 `root`、`key-file`、`host`、`product`、`run-without-asking`，和按先后顺序写的 `[[agents]]`（`id`，要指定程序时加 `program`）。命令行参数优先。路径必须是绝对的，不认识的字段是错误，里面不放密钥。文件写了 `host` 或 `product`，而设备配对的是另一个，`byok run` 就拒绝启动。只有名单里的 agent 接任务。
- 后台服务随用户登录启动，异常退出后 10 秒重启。连续早退时等待时间翻倍，最长 15 分钟，跑满 10 分钟后归零。没有配对、参数错误或被 Host 拒绝时不再重启，等人执行 `byok service start`。停止时最多等 60 秒，让 agent 先结束。
- 后台服务启动时运行一次用户的登录 shell，只取 `PATH` 和配置文件 `environment` 里列出的变量名，因为其余变量里可能有 agent 不需要的密钥。日志是设备目录里的 `service.log`，超过 1 MiB 就换一次，只留上一份。
- 服务的定义和启停在 `byok_platform::service`，产品可以用自己的名字和程序调用它。同名的服务来自别的文件，或者文件不是 byok 写的，就拒绝并说出是哪个文件。除了 `install`，其他命令的设备目录都从装好的服务里读，不看 `--root`。
- 启动时最多等 agent 60 秒，超过的在这次 hello 里算不可用。
- 状态放在主目录的 `.byok-device`，`--root` 可以换。一次配对用一个目录。
- 没有桌面的 Linux 用 `--key-file` 指定密钥文件。不指定就用系统密钥库，用不了就报错。
- 地址写错时，配对码不会丢：用正确的地址再配一次，加上 `--abandon-other`。
- 退出码说明下一步该做什么，见 `byok --help`。任何输出都不含密钥、配对码和令牌。

`byok run` 启动时依次做：确认上次留下的 agent 全部结束，做完没做完的配对，探测每个 agent，恢复账本里的任务，再连接 Host。hello 里列出能用的 agent，和不能用的原因；没有档案能用时，内置 Pi 算没有配置。探测只在启动时做一次，之后装的 agent 要重启才会出现在 hello 里，但每个 offer 到来时还会再探测。agent 拿到的是这条命令的环境，去掉 `CLAUDECODE` 和 `BYOK_*`，所以服务管理器要给它合适的 `PATH`。

- `--agent <id>` 指定用哪些 agent 和先后顺序，`--agent <id>=<程序>` 同时指定程序的位置。不写就用配置文件里的，再没有就用 worker 认识的全部 agent；内置 Pi 必须写明程序位置。
- 收到停止信号后不再接新任务。已经启动过 agent 的任务报告失败，不可重试，因为它可能已经做了事；还没启动的可以重试；还没认领的留在账本里，下次启动再处理。确认 agent 全部结束后，最多再等 5 秒把报告送出去，送不完的下次启动再送。
- 第二个信号立刻退出，剩下的由下次启动收尾，和被强杀一样。
- 有 agent 证明不了已经结束，只有重启才能清理时，它照样先停下别的任务，再以退出码 6 结束，让服务管理器重新启动它。

## 服务报告的响应模型

运行时只有在能确认整个成功回合由同一模型作答时，才在 `TurnEnded(Completed)` 前发出一次 `Event::ResponseModel`。配置名、请求的 model、服务 URL、Agent 对话和输出里的自述都不能证明实际使用了哪个模型。这里的证据限于服务通过结构化响应报告的 ID，不能验证网关背后运行的权重。

Pi 驱动只读当前 turn 的 assistant `message_end.message.responseModel`。普通工具往返要求每个请求都有对应的答复、同一个非空模型 ID，且请求记录完整。缺失、重试造成的歧义、多模型、压缩、子代理、请求或用量记录超限和中断都不认定单一模型。事件队列没有余量时保留正常完成通知，省略身份。此前的模型名不会带到下一个回合。设备只将完整回合的身份写进 wire v10 已有的 `task.complete.usage.model`。逐步用量与实时进度没有独立的模型证据，不能倒填。

使用方应在 Host 确认任务成功后，以 tenant、AttemptId 和提交的结果摘要关联模型证据。单独收到内容或看到实时事件，不能证明相应执行已提交。直接消费运行时的调用者也必须等到回合成功结束。没有可靠的模型身份时，需要不同模型的业务规则应保持未满足。

## 内置 agent 的工具

内置 agent pi-runtime 自己不带文件和命令工具，由 `byok_worker::tools` 提供 `read`、`bash`、`edit`、`write`、`web_fetch` 和 `todo`，并由 `byok_worker::pi` 在父会话额外提供 `subagent`（见 [ADR-0016](adr/0016-pi-subagents.md)）。前四个移植自 TS 版 Pi 1.9.1，模型看到的名字、参数、说明、结果文本和截断都一样；`tests/pi_golden` 用同一组输入跑过 TS 版 Pi，测试逐条比较。`web_fetch` 直接从 worker 经 HTTP(S) 读取公开网页正文（不执行脚本，拒绝本机和内网地址及重定向，长正文截断至 2000 行或 50 KB，避开 pi-runtime 保留的 `web_read` / `web_search`）。`todo` 为每个会话维护独立的内存待办清单（支持 `create`、`update`、`list`、`get`、`delete`、`clear` 及状态机与依赖环校验），失败时不改状态；成功时把完整清单放在 `Answer.details` 里，经 pi-runtime 的 `externalToolResult` 透传而不发给模型，再由 driver 投影为 wire v10 的 `output.result.details.tasks`。`subagent` 经共享的 `ProcessTrees` 派生独立的一次性 `pi-runtime` 子进程并行执行子任务（同时最多 4 个、在途排队最多 16 个、嵌套深度固定为 1，子进程配置显式关闭内置搜索 `"search": false` 且不继承父会话 `instructions`/`skills`，不暴露 `subagent`/`todo`/`mcp__byokagentresult__*`/`mcp__byokagentmessage__*`，并将逐次请求的 `request_usage` 实时并入父任务 `Event::Usage`）。

只有 `read` 和 `web_fetch` 标为只读，可以并行，也可以重跑；`subagent` 声明 `parallel: true` 以支持并行派发，但并非只读且不可重跑（崩溃恢复时直接丢弃未完成轮次，不重放）；`todo` 改写本会话状态所以非并行。只读模式（`Launch::read_only`）下 `todo` 和 `subagent` 均予放行，`subagent` 强制继承只读并拒绝 `readOnly: false`；可写父任务若为某次子 Agent 传 `readOnly: true`，该子 Agent 只拿到 `read` 和 `web_fetch` 且不给任何 MCP 工具（[ADR-0013](adr/0013-plugin-package.md)）。driver 把内置工具排在 Host 的 MCP 工具前面，合成一份清单（最多 128 个，含 `subagent`；预先准备输入隐藏内置工具时不含内置工具）；两种工具走同一条路，先问 `ToolGate` 再执行。pi-runtime 发请求时按名字重排。driver 不声明 `variesBySession`：它把 Host 的 MCP 工具移到清单最后，换角色时能多共用一段缓存，但实测的 4B 模型在有答案时仍继续调用这些工具，停在等用户批准。这组定义对所有 session、目录和系统都相同：厂商按字节缓存对话的开头，定义一变，用户就要为整段历史重新付费。

**权限。** `read` 能读用户的每个文件。`bash`、`edit` 和 `write` 看用户有没有打开“不问直接执行”：

- 打开时有用户的全部权限。相对路径从工作目录算起，绝对路径、`~`、`..` 和符号链接都能用。
- 关着时没有人替用户回答，所以 `bash` 一律拒绝，`edit` 和 `write` 只能写工作目录，路径上有符号链接也拒绝，和下面的范围是同一个检查。工作目录里任何一层的 `.git` 和 `.agents` 也不能写，不分大小写，读可以。拒绝是一次失败的调用（`isError`），附一句能转告用户的话，这一轮接着做。工具清单不变。
- 有 `ToolGate` 时由 Host 逐次决定，不看开关。

`read` 一个目录就列出里面的名字，不管开关开没开。`bash` 的拒绝里说了这一点，`read` 的说明没有说，因为改了它，以前开始的会话就不能恢复。关着时 agent 仍然不能搜索、移动和删除文件。

**范围。** 任务点名了范围（`Launch::file_scope`），`read`、`edit` 和 `write` 就只能用范围里的目录，每个目录可以设成只读。路径上有符号链接或 junction 就拒绝，调用中途换上的也一样，因为每一级都从上一级的句柄打开。硬链接可以用：pnpm、uv 装的依赖就是硬链接，而写入会换成新文件，不动其他名字下的内容。

**`bash` 不是沙箱，有范围时也不是。** 命令能读写用户的每个文件，也能联网，检查路径管不住它。所以没有 `ToolGate` 时，`byok_brain::open` 拒绝范围，让每条命令都由 Host 决定。TS 版同样只在 Host 接管审批时接受范围。

**进程。** 命令被取消、超时，或者调用方不再等它，会先结束整棵进程树再返回。命令正常结束后，它留在后台的进程（`npm run dev &`）继续运行，下一条命令可以访问。shell 退出后，输出停顿 100 毫秒，调用就返回，即使后台进程还占着管道。返回时关闭管道，后台进程之后再写 stdout 或 stderr 会失败，写日志的服务要先重定向到文件，这些都和 Pi 一样。

中断一轮时，正在运行的命令先结束，设备才收到这一轮的结束。`Tools::close` 结束所有留下的进程并给出证明。driver 的 `close()` 让 pi 和工具同时结束，4 秒内没有证明就返回 `StillRunning`；设备等 worker 5 秒（`pipe::CLOSE_WITHIN`），之后自己结束整棵进程树。worker 被强杀后，由设备收尾，和 agent 的进程一样。一个 session 最多有 32 条命令留着后台进程，已经跑完的在下一次 `bash` 调用时清掉。Linux 和 macOS 上，只要还有后台进程，worker 每秒至少读一次系统进程表，macOS 上这些进程每次 fork 也读一次，读一次约 1 毫秒。所有命令合用一次读取。

**密钥。** 命令和子 Agent 的环境就是 `Launch.env`，去掉值里含有 provider key、搜索密钥（`search_keys`）或 MCP 地址的变量。用户自己放在环境变量里的其他密钥，命令能看到。

和 Pi 不同的地方：

| 工具 | Pi | 这里 | 原因 |
| --- | --- | --- | --- |
| `bash`、`write`、`edit` | 从来不问，有用户的全部权限 | 用户没有打开“不问直接执行”、也没有 `ToolGate` 时，不跑命令，只写工作目录，不写 `.git` 和 `.agents` | 和其他 agent 一样由用户决定（ADR-0004 第 10 条） |
| `write`、`edit` | 原地改写 | 先写临时文件再改名 | 中途被杀不会留下半个文件。代价是需要目录的写权限，不保留所有者、ACL 和扩展属性，硬链接的其他名字保持旧内容，也不能穿过断掉的链接新建文件 |
| `edit` | 不是 UTF-8 的字节写回去变成 U+FFFD | 拒绝，文件不变 | 会损坏文件 |
| `edit` | 读到写之间别人改了文件，覆盖掉 | 报错，保留别人的内容 | 会丢掉用户的修改 |
| `read`、`edit` | 能打开管道和设备，大小不限 | 只用普通文件；`edit` 和图片最大 32 MB | 有的管道和设备永远读不完 |
| `read` | 目录报 `EISDIR` | 列出目录里的名字，一行一个，按名字的字节排序，含隐藏的，子目录以 `/` 结尾，不进子目录，也不管链接指向哪里；`offset`、`limit` 和截断按行算，和文件一样；超过 100000 个名字就报错 | 不能跑命令时，agent 也要知道有哪些文件 |
| `read` | 一行超过 50 KB 时提示改用 `bash` | 不能跑命令时只说这一行太长 | 照着提示做只会被拒绝 |
| `read` | 负的 `limit` 少给最后几行，续读提示里的行号是错的；带小数的 `offset` 显示小数行号 | 负的 `limit` 当作没给，小数舍去 | Pi 的结果没有意义 |
| `read` | 图片最多 4.5 MB base64 | 最多 4 MB，超过就再缩小 | pi-runtime 的一帧最多 4 MiB |
| `bash` | 后台进程数量不限，session 结束后还留着 | 最多 32 条命令留着后台进程，再多就结束新命令的后台进程并报错；session 结束时全部结束 | `close()` 要证明没有进程留下，看管进程的开销也要有上限 |
| `bash` | 完整输出存在系统临时目录，大小不限 | 存在这个 session 的 scratch 目录，最多 1 GB | 随 session 一起清理，不会写满磁盘 |
| `bash` | Windows 上找不到 Git Bash 时会用 WSL | 不用 WSL，提示安装 Git | WSL 的进程在虚拟机里，取消时结束不了 |
| `bash` | 设置 `PI_SESSION_ID` 等变量 | 不设 | 它们描述的是 TS 版的会话文件 |
| `bash` | 输出开头的 BOM 去掉 | 保留 | 照命令的原样给出 |
| `edit` | 容错匹配后行数对不上（最后一行只有空格），报 `Cannot preserve unchanged lines…` | 报 `Could not map the edits to the lines of…` | 两边都不改文件，这里的说明带上路径 |
| 全部 | 参数不对时，按模型给的顺序完整回显 | 按字母顺序回显，每段文字最多 200 字节，整条说明最多 8 KB | 模型刚写过这些内容，再发一遍会占满上下文，用户还要再付一次费 |
| 全部 | 必填的文字给了 `null`，当成 `"null"` | 报错 | Pi 会读写名叫 `null` 的文件，或者把 `null` 写进文件 |
| 全部 | 数字可以写成 `true`（1）、`""`（0）和 `"0x10"`（16） | 报错；`"10"` 照样接受 | 看不出模型要的是哪个数字 |
| 全部 | 类型不对时，整数叫 `integer` | 叫 `number` | 不影响含义 |

## 设备启动

顺序由类型保证，跳不过去：

1. `DeviceRoot::open` 拿设备锁。拿不到就是另一台设备还在运行，返回 `Busy`。
2. `DeviceRoot::recover` 结束上次留下的 agent，确认之后才返回 `Homes`。这一步按整台设备做一次。没确认就一直重试，间隔从 1 秒加倍到 60 秒。
3. `Executions::open` 收下 `Homes`，读账本，恢复每个没结束的执行。之后才能受理任务。

   已结束的执行只保留最近存入的 8192 条，更早的在启动时删除。重复的 offer 只会来自邮箱游标之后，而邮箱最多比游标多读 4096 条，所以会再来的 offer 一定还能在账本里找到。

第 2 步没完成时，设备不连 Host，任务和结果都留在原处等。用户从 `DeviceRoot::orphans` 看到“上次的 agent 可能还在运行”和原因。重启电脑一定能解决，因为记录里带着开机编号。

先开 `DeviceRoot`，再把它借给 `Identity::open` 和 `Providers::open`，它们和 `Homes` 共用同一把锁。

Agent home 由 `AgentWorkspaces` 按执行保存，确认 worker 结束后才放开。home 正在用时，新任务以可重试的原因拒绝；只有前一个任务已经有结果、worker 正在收尾时才等它。

`homeAccess: memory-reader` 的任务只读 home，可以和写者同时跑，一个 home 最多 8 个读者。它在 `<home>/.byok/runs/<任务 id>/` 里工作，目录在任务结束后留 7 天，一个 home 最多留 32 个。接着跑读者的会话要回到原来的目录，设备在 `<root>/readers/<agent>/` 里记着哪个会话在哪个目录；目录清掉以后，这个会话就用 `reader_session_unavailable` 拒绝。写者和读者不能接对方的会话。

**一个设备目录一次只有一个租户的 home。** `agents/`、`state/` 和 `readers/` 一起属于当前配对的租户，也就是 Host 的 origin 加租户 id，记在 `homes-tenant` 里。本机的 Host 都算 `https://byok.internal`：进程内的，和 `localhost`、`*.localhost`、`127.0.0.0/8`、`[::1]` 上任何协议和端口的。产品给自己的 Host 换端口或搬进进程，home 照旧。网络上的 Host 按 origin 分开，换了地址就算新租户。同一个租户重新配对，设备 id 变了，home 不变。换了租户，这次启动第一次用到 home 时把旧的整个移到 `other-tenants/<名字>/`，再把新租户以前留下的放回来，路径不变，所以会话还能续接。名字是 `["<origin>","<租户 id>"]` 的 SHA-256 的前 32 个十六进制字符，本机的 Host 用上面那个 origin。什么都不删。

- **由 `home/tenants.rs` 一处移动，由 `Registry::settle` 一处决定。** 每个找 home 的入口都先经过它。先移走，再改记号，再放回，所以中途被杀时，根目录里的总是记号所说的那个租户的，下次启动接着做完。
- **旧版本留下的 home 没有记号，归升级时已配对的租户。** 新的配对或 `byok unpair` 换掉登记之前先写下记号，所以升级后马上换租户也不会交错。那时没有配对，或者登记读不出来，就记成 `unknown`，谁也得不到，文件在 `other-tenants/unknown/`。
- **启动时定下的租户不变。** 运行中换了租户，正在跑的任务做完为止，新的请求得到 `HomeError::OtherTenant`，重启设备以后才用新租户的 home。
- **说不清就停下。** 记号读不懂，或者同一个租户的目录在两处都有，就不给 home，也不移动，任务的拒绝理由里写明是哪个文件。

**不是每个 brain 都能挡住读者写记忆。** 设备在开始时和 agent 的进程都结束后比较 `MEMORY.md` 和 `notes/`，把改动写进报告的 `agentHomeMemoryChange`。取消和超时的报告不等进程结束，写 `unmeasured`。产品让 Host 批准工具时，Pi 的文件工具写不了 home，但 `bash` 照样能写。没有人批准、用户也没有打开“不问直接执行”时，Pi 不跑命令，只能写 `runs/<任务 id>/`。读者看到的是正在用的文件，没有快照。

有些事当前进程再也证明不了：没有释放就丢掉的 `HomeLease`、丢掉后结束不了的 worker、panic 的执行。它们列在 `Homes::restart_needed` 里，用户重启设备程序即可。只有涉及的那个 agent 受影响。

## 给 agent 的工具

设备和产品的工具经 `byok_device::gateway` 交给 agent。它在回环地址上开一个端口，每个会话的每组工具是一个 MCP 服务，有自己的地址，放进 `Launch::mcp_servers`。各个 agent 用的是同一个服务。

- **地址就是凭证。** 路径里有 256 位随机数，会话一结束就作废。没有错误信息或 `Debug` 会写出它。worker 发给设备的文字里，它的路径和单独的随机部分会和 provider key 一样被换掉。用户设了代理时，Codex 和 Claude Code 对本机地址不走代理，代理看不到它。用户自己的文件可能盖过这个设置：Claude Code 有优先级更高的 `--settings`，worker 把用户的名单合并进去；Codex 没有，所以 `CODEX_HOME/.env` 里的 `NO_PROXY` 不含 `127.0.0.1` 时，带 MCP server 的会话不启动，并说明原因。Grok 会把 MCP 服务的地址写进自己的会话日志，所以给它的地址不含随机数，随机数放在 `Authorization` 头里。Antigravity 也会把地址存进它的会话数据库（只有用户自己能读），而 `oar` 不能替它带请求头，所以这一条留着：会话结束地址就作废，期间每次调用仍要先问 Host。
- **每次调用都先问 `Permission`。** 得到的 `Grant` 只在它的 `GrantHolder` 还在时有效。收回以后，下一次调用被拒绝，正在跑的调用也结束。
- **列表只读一次。** `Tools::listed` 给出 server 的名字、`tools/list` 的 JSON 和两者的摘要，网关一字不改地发出去。Host 的工具集直接用 `ListedToolset` 的那三样，设备自己的工具由 `Listed::new` 排序并生成。会话开始时，设备把 `Serving::digest` 按 sessionRef 记进账本。要重开的会话如果现在有别的工具，设备在认领之前就以 `reader_session_unavailable` 拒绝，Host 听到后自己开新会话（I12）。没有记录就是当时没有工具。
- **agent 自己不再问一遍。** worker 替 Claude Code 放行 `Launch::mcp_servers` 里的服务，用户写的 `deny` 和 `ask` 仍然有效。Codex 还不行：`oar` 不能带上 `default_tools_approval_mode`。用户没有写 `approval_policy`，或者写了 `on-request` 时，既不是 `only_reads` 也不是 `is_harmless` 的工具会被 Codex 拒绝。`submit_result` 声明了无害，所以不受影响。

调用从外面被结束时，模型读到的是原因，以及工具有没有开始跑。已经开始的，写明结果未知，免得模型当作没有发生：

| 结束的原因 | 模型读到 |
| --- | --- |
| 权限被收回，超过时间，会话关闭 | 失败，附原因和“没有运行”或“结果未知” |
| agent 自己取消，或者断开连接 | 没有答复，工具停止 |
| 答案太大 | 失败，写明工具已经跑完 |

`Serving::close` 等所有调用都停下才返回，之后才能释放 workspace。默认上限是请求 4 MiB、答案 1 MiB、一个会话同时 64 次调用、每次 120 秒，等用户点头的时间也算在内。

本机 stdio MCP server 也由网关启动和托管（`gateway::StdioServer`、`gateway::StdioSpec`、`gateway::GatePermission` 与 `toolsets::StdioToolset`）：通过设备共用的 `ProcessTrees` 以 `env_clear()` 启动，只传入显式声明的环境变量，不继承设备或 agent 的环境；工具列表在 `initialize` 与 `tools/list` 后按名字排序并计入会话摘要（I12）；调用先经过 `ToolGate` / `Permission` 拒绝则不执行；任务结束时由 `Serving::close` 确认整棵进程树退出后再释放 workspace，设备被强杀时在 Windows 上随 Job 退出、在 Unix 上于重启 `DeviceRoot::recover` 清理孤儿树。

远端 `streamable-http` MCP server 由网关连接与托管（`gateway::RemoteServer`、`gateway::RemoteMcpStore`、`gateway::RemotePermission`、`gateway::RemoteApprover`、`gateway::OAuthOpener` 与 `toolsets::RemoteToolset`）：支持无认证、API Key / Bearer Token 以及交互式浏览器 OAuth 2.1（`RemoteAuth::OAuth` + `RemoteMcpStore::login_oauth`，按 RFC 9728 / RFC 8414 发现元数据、可选 RFC 7591 动态注册、强制 PKCE `S256` + RFC 8707 `resource` 绑定与 `127.0.0.1` 回环回调，到期或收到 HTTP 401 时按 server 串行单飞刷新并轮换持久化，所有凭据与 OAuth 令牌均只保存在系统密钥库 `KeyStore` 并绑定规范化 URL 的 SHA-256，不落明文文件、日志或 `Debug`，且拒绝规范里携带固定 `headers` 与 HTTP 重定向，见 [ADR-0013](adr/0013-plugin-package.md)）；`POST` 同时支持 `application/json` 和 `text/event-stream` 应答，传播 `MCP-Protocol-Version` 与 `Mcp-Session-Id`，并执行 `Limits.answer_bytes` 和 `Limits.time`；允许名单按 `(canonical_server_url, tool_name)` 原子持久化在设备根目录（Host 不能经 wire 修改），命中则直接执行，未命中则经审批回调决定 `AllowOnce`、`AlwaysAllow` 或 `Deny`，URL 变更后旧项失效并清除旧 OAuth 令牌与密钥，删掉 server 时同步清除其允许名单与密钥库条目；断开时中止在途调用与刷新、尽力发送 `DELETE` 并确定性拒绝后续调用；工具列表在会话开启时经 `Listed::from_mcp_tools` 固化并在续接时校验摘要（I12）；只读会话拿不到任何远端工具（即便远端自报 `readOnlyHint: true`）。

brain 自己有 `ToolGate` 时（内置 Pi），网关里的工具会先后问两处。组合的一方要让同一次调用只打扰用户一次。

### 任务的结果文档

offer 要求 `result-document` 时，`gateway::SubmitResult` 给 agent 一个 `submit_result` 工具，参数的 schema 就是 offer 里的那一份。比较由 `ResultContract::admit` 做，不符合的地方逐条告诉模型，最多 20 条、4096 字节，它改好可以再交。收下一份以后不再改。调用里没有 `arguments`，或者它不是对象，就由这个工具自己拒绝，并告诉模型下一步怎么做，不当作 `{}`；其他工具没有 `arguments` 时收到 `{}`，因为模型写了空文字时 Codex 会省掉它，不是对象的由网关拒绝。

合约和 schema 合成一个 `ResultContract`。`bot-turn-outcome.v4` 还有 schema 写不出的规则：文字不能空白，同一个对象不能有两条指令，选项要存在，表情要是一个 emoji，日程要会发生。违反一条，Host 就拒绝整份结果，而回合已经付了钱。所以这些规则在 `byok-wire` 里，设备在收下结果之前就查，模型还来得及改。这个前缀下不认识的版本一律拒绝；其他合约属于产品，只看 schema。

一台设备只有一个网关，第一个需要它的任务打开它。`Work::result` 有合约时，执行在打开会话之前起这个服务。回合结束后先关服务、读结果，再把报告写进账本，结果就是报告里的 `document`。没有合格的结果，任务以 `output_schema` 失败，原因以 `result_not_submitted` 开头。每个工具都要 Host 批准时，这一个不问，因为结果本来就交给 Host。结果从 agent 直接到网关，不经过 worker 的替换，所以里面有 provider key 或网关地址的结果不收，理由里不重复它们。

结果只在内存里，和任务一起消失。任务的终态写进账本时才算持久，因为重启之后也只认终态。先关掉服务，再读 `SubmitResult::result`：agent 从没调用过这个工具，而 schema 又接受 `{}`，结果就是 `{}`；调用过但被拒绝就不算，网关没读懂的请求也当作调用过；只有空数组 `[]`，以及被合约拒绝、每个字段都是空数组的对象（如 `{"open_thread":[]}`），当作没调用过，因为里面没有内容可丢（owner，2026-12-28）；没有结果，任务就是失败。

### agent 给 Host 的消息

offer 带 `messageEgress` 时，任务欠 Host 一条消息，也就是用户读到的那条回复。agent 用 `send_agent_message` 工具在干活途中发，只能发一条，发了不能改。它没有发，设备在回合结束时用它最后的回答代替；没有回答，或者回答超过 `maxBytes`，任务失败。

- **先存后发。** 设备把信封的字节和执行的状态写进同一行 journal，工具才答复“已发出”。之后每次发送都是这些字节，消息 id 也是信封 id。
- **到 Host 正好一次。** 设备至少发一次，Host 按消息 id 只收一次。设备被杀掉，重启后先补发消息，再发报告，因为任务结束后 Host 不再收消息。取消的任务不补发。
- **完成要等 Host 决定。** Host 用 `agent.message.disposition` 答复。`accepted` 之后任务才能 `complete`；`refused`，或者 Host 直接拒绝了信封，任务失败，不重试；读不懂的答复也算拒绝，没写是哪条消息也一样，因为一个任务只有一条；`held` 就一直等，直到 Host 取消或时限到了。
- 回合完成了但缺结果文档时，消息照样发，然后报失败，不等 Host 决定。
- 等 Host 决定时设备重启，任务报 `daemon_interrupted`，消息不受影响。

不支持 MCP 的 agent 接不了这种任务，认领之前就拒绝。加密 `agent-message` 的 offer 仍然拒绝；输出要加密的任务也不能带 `messageEgress` 或产品的工具，因为这两样会以明文到 Host，而且这些条款是 Host 自己写的，客户端的密封管不到。这种任务带 `homeAccess` 时照跑，但只报 `unmeasured`，不说哪些文件变了，因为文件名是 agent 起的。

### Agent 的记忆

一个 Agent 的 home 里，`MEMORY.md` 和 `notes/` 是它的记忆，每个任务共用。读、存、比较都在 `byok_device::memory`。offer 的 `agentMemory` 决定任务能做什么：

| `agentMemory` | 新会话的开头 | 工具 |
| --- | --- | --- |
| `none` | 没有 | 没有 |
| `read`、`read-if-admitted`，读者没有写这一项时也是 | 当时的 `MEMORY.md` | `memory_recall` |
| `read-write`、`read-write-if-admitted`，写者没有写这一项时也是 | 同上 | `memory_recall`、`memory_save` |

读者要 `read-write`，设备用 `agent_memory_selection_invalid` 拒绝。agent 不接受 MCP server 时，写明 `read` 或 `read-write` 的 offer 被拒绝，别的照常跑，没有记忆。`agentMemoryCommit` 仍然拒绝：工具存下的内容马上生效，任务失败也留着。

- **系统提示里没有记忆。** 它是第一条消息的开头，一行 JSON，标明是信息、不是指令。续接的会话只收到新内容，要看最新的就用工具读，所以已有的历史一个字节都不变（I12）。
- **太长的 `MEMORY.md` 不挡会话。** 超过 8 KiB 时，开头写明它有多大、用 `memory_recall` 读；能存的任务还会看到要先把它改短。超过 256 KiB 就没有工具能读它，`memory_save` 用 `unread:<字节数>` 当 `revision` 才能换掉它。写者结束时文件仍然太长，报告里有 `residentMemoryOverLimit`。没有这个文件就是空的记忆。
- **不能当记忆读的文件挡住会话。** `MEMORY.md` 有几个硬链接、不是普通文件或者不是 UTF-8，任务在认领之后、agent 启动之前失败，`failure.class` 是 `agent_memory_resident_*`。用 `agentMemory: none` 的任务可以修好它。输出加密的任务不在明文里说出这个原因。
- **存的时候要说改的是哪一版。** `memory_recall` 给出内容的 `revision`，`memory_save` 带上它；文件已经变了就不存，模型得重读。写入先写旁边的临时文件，再替换，目录也落盘。
- **上限和 TS 一样。** 一个文件 256 KiB，一共 128 个文件、1 MiB。只让记忆变小的保存不受后两项限制。不跟随任何链接。
- **按词查找。** `memory_recall` 带 `query` 时返回最多 10 个文件，每个有路径、`revision`、范围和一行显示匹配处的片段，并写明是信息、不是指令。`path` 和 `query` 不能一起给。规则见 [ADR-0025](adr/0025-layered-memory-and-consolidation.md) §3.2 和 §3.4：默认只找各项目共用的文件；产品在 `Admission::home_use` 里给出 `HomeUse::project` 时，加上 `notes/projects/<project>/` 里的文件；别的项目和 `notes/threads/` 不在结果里。项目不写进工具的说明，所以换项目不影响续接会话。
- **索引只是缓存。** 它在 `<home>/.byok/memory-index/`，跟着 home 走，不算记忆的文件，也不进改动报告。每次查找都重新读文件，按内容的 `revision` 更新索引。索引坏了、没有或写不了，查找照样有结果。
- **不问主人。** 任务的 `agentMemory` 就是许可。只读的任务看不到 `memory_save`，硬调也会被拒绝。
- 任务交还 home 之前，设备等正在写的那次保存做完，之后的一律拒绝。

### 产品自己的工具

offer 用 `requiredToolsets` 点名工具集，只有名字，没有定义。定义是产品程序里的静态数据：`byok_device::toolsets::Toolset` 有名字、工具列表、audience 和一个路径。设备自己不运行这些工具，它把每次调用发给产品的服务，地址是已配对的 Host 加这个路径，并附上一份任务断言。agent 只看到网关里的一个 MCP 服务。

程序启动时检查静态数据：名字不重复，server 名字不能只差 `-`、`_` 或大小写，audience 要在断言的列表里。有工具集的设备在 hello 里报出名字（`configuredToolsets`）。能力 `host-mcp-task-context` 要两边都有才报：设备每次连接先读一次 Host 的 `GET /byok/capabilities`，Host 没有声明它、五秒内没有回答，或者回答读不懂，这次连接就不报，别的照常。offer 点了设备没有的工具集，设备在认领之前拒绝，不带代码，可以重试，和 TS 一样；不支持 MCP 的 agent 也在认领之前拒绝。

**设备和服务之间的合约。** 它属于产品，不是 wire v10 的一部分。设备发 `POST <路径>`，正文是 JSON：

| 字段 | 内容 |
| --- | --- |
| `assertion` | `byok-task-assertion-v1` 的整个信封。请求没有别的凭证 |
| `requestId` | 一次调用的 UUID。重发时不变 |
| `toolset`、`tool` | 工具集和工具的名字 |
| `input` | 模型给的参数，一个 JSON 对象。还没有和 schema 比较过 |

服务的回答决定模型读到什么：

| 回答 | 意思 | 设备怎么做 |
| --- | --- | --- |
| 2xx，`{"result": …}` | 工具跑完了。文字原样给模型，其他值给它的 JSON | 结束 |
| 2xx，`{"error": "…"}` | 工具跑了，没有成功 | 结束，模型读到这段文字 |
| 2xx，别的正文，或者超过 1 MiB | 工具跑了，答案读不了 | 结束，不重发 |
| 4xx（408、425、429 除外） | 拒绝，工具没有跑。可以带 `{"error": "…"}` | 结束，写明没有跑 |
| 其他状态，断线，55 秒没有回答 | 不知道 | 半秒后用同一个 `requestId` 和一份新断言重发一次 |

重发以后还是没有结果，模型读到“没有人知道它跑没跑”。重发得到 4xx 也算不知道，因为它说的不是第一次。

服务必须做到：

- 按断言的规则验签，确认任务还在跑，而且任务的 offer 点了这个工具集。`toolset` 要和断言里的一样。每个 `jti` 只收一次。
- **同一个任务的同一个 `requestId` 只做一次。** 有副作用的工具靠这一条才能重发。服务把回答和副作用在同一次提交里存下，至少存到任务结束，重发时原样再给一次。第一次还没做完，就等它，或者回 503。同一个 `requestId` 换了内容，回 409。

`byok_host::http::ToolCalls` 是这个服务的现成实现，工具来自 Host 的[登记表](#扩展)。路径由产品的服务器决定，收到后把请求交给 `ToolCalls::handle`。

- 它查断言的签名、issuer、产品、audience 和时间，设备没有被吊销，任务由这台设备认领、没有被取消也没有结束，offer 里的 agent 和工具集都对得上。哪一条不对都答同一个 403，不说是哪一条。
- `jti` 在工具运行之前用掉，和设备是否已吊销在同一次提交里检查。用掉以后再读一次任务，在这之前提交的取消或结束都会拦住这次调用。别的被拒绝的调用不占用它。
- offer 点了、登记表里却没有的工具集答 404，设备不重发，`Environment::failed` 会听到，因为这是产品配错了。
- 正文最多 5 MiB，断言在正文里，所以要先读完才知道是谁发的。`ToolCalls` 自己不限流：产品的服务器要限制读正文的时间，和同一个来源同时有多少个请求。
- 登记表里的工具什么都不改，所以重发时再跑一次，不按 `requestId` 存回答。会改变东西的事在 Host 上是动作，由人确认后执行。自己写服务、工具又有副作用的产品，仍然要按上面的规则存回答。
- 要用账号的工具集，由产品的 `Accounts` 说明这个任务用哪个连接。

参数里有 provider key 或本会话某个 server 的地址时，设备不发，模型读到原因。这条规则只有一处（`executions/servers.rs` 的 `Discreet`），设备自己的 `submit_result` 和 `send_agent_message` 也走它。

任务被取消，或者报告已经定下，正在等的调用马上结束，也签不出新的断言。已经到服务的请求收不回来，所以服务自己也要查任务的状态。

## 设备和任务的断言

产品自己的服务要认出一台设备，或者一个任务里的一个工具，又不想再发一份凭证。`byok_device::assertions` 用设备的密钥签一份短期的说明，格式是 `byok-wire` 里的两种断言。

- **没有别的进程能要。** 没有 socket、文件或环境变量通到这里。`Assertions` 是设备程序里的一个值，属于产品自己的代码；工具从设备手里拿到 `ToolAssertions`，任务、agent 和工具集都已经填好，工具改不了。agent 只看到工具的地址和答案，看不到断言。所以同一个用户的其他程序，和 agent 自己的 shell，都不能冒充设备或任务。
- **给谁用写死。** 产品的程序列出全部 audience，逐字比较。一个都不列，就什么也不签。
- **活 120 秒，每次新签一份。** `jti` 是 128 位随机数，不缓存。检查的一方不容忍时钟误差，设备的时钟快了就会被拒绝。
- **吊销、解除配对和任务结束。** 读配对和签名在同一把锁里，中间插不进吊销。`TaskAssertions` 被丢掉以后，这个任务的工具再也签不出来，正在同时签的也一样。任务只属于它开始时的那次配对：设备重新配对以后，旧任务的工具不会用新身份签。

发出去的断言收不回来。收的一方必须当场查设备有没有被吊销、任务还在不在跑，而且同一个 `jti` 只收一次。这里也挡不住能读系统密钥库的程序。

## Run 和队列

一个 Installation 上的一个 Agent 有一个写者队列；只读 home 的 Run 每个 lane 一个队列，互不等待。规则见 [ADR-0009](adr/0009-runs-and-queue.md)。

```mermaid
stateDiagram-v2
  [*] --> Offered: 队列空着
  [*] --> Queued: 前面有别的 Run
  Queued --> Offered: 前一个 Run 让出队列
  Offered --> Working: 设备认领
  Offered --> Waiting: 设备拒绝，可重试
  Working --> Waiting: 失败，可重试
  Waiting --> Offered: 到时间，新的 Attempt
  Working --> Stopping: Host 取消
  Offered --> Ended: 不再重试、取消或过期
  Working --> Ended: 完成或失败
  Stopping --> Ended: 设备确认停止
  Waiting --> Ended: 取消或过期
  Queued --> Ended: 取消或过期
  Ended --> [*]
```

除了 `Queued` 和 `Ended`，其余状态都占用队列。让出队列和下一个 Run 开始在同一次提交里。

## Bot 的回合

`byok_bot_collaboration::turns::Turns` 把规则、存储、`Runs` 和 `Actions` 接成一个 Host 的一部分。产品实现 `Product`，说明回合在哪里跑、Bot 能选什么；它的整个 Host 都用 `Turns::runs`，包括和 Bot 无关的 Run。这样不管谁让一个 Run 结束，回合都在同一次提交里结束。

主线程的每个回合都会读到 Bot 其他开着的线程：标题、状态和最近一次回答的开头，最多 16 个。`Product::main_hears_of` 可以让某个线程不出现在里面，它也不占这 16 个位置。它只管主线程看到什么，不拒绝指向那个线程的请求。

```mermaid
sequenceDiagram
  participant O as 主人
  participant T as Turns
  participant S as store
  participant D as 设备
  O->>T: say
  T->>S: 回合进队列
  T->>S: start：回合、槽位和 Run 一次提交
  S->>D: offer
  D->>S: task.complete
  Note over S: Run 结束、回合结束、答案、卡片和新回合一次提交
  T->>O: answers
```

**说明先到设备，回合才开始。** 两种角色要守的规矩、名字和长期指示是 `introduction`，用 `Runs::give_home` 送到设备，每个 Run 都带着它，会话被压缩也不丢。设备没答应收下之前，线程登记等它，不占槽位；过了 `Place::wait` 或设备拒收，回合停下来让主人看到原因，设备晚些答应了会自己接着跑。`Turns::describe` 改名字或指示，下一个回合先等新的说明到设备，再开新会话。

**一个会话只付一次固定部分的钱。** 工具、动作、结果的 schema 和说明的修订号在会话里不变，它们的摘要是 `Setup::opening`。续接的回合只发角色和新内容。会变的东西（线程的状态、可选的模型、能用的账号、上次没做成的事）都写在消息里，和上次告诉 Bot 的一样就不再写。其中任何一样变了就开新会话，并带上最近 12 个回合。

**线程共用一份记忆，只有主线程能存。** offer 的 `agentMemory` 对主线程是 `read-write`，对别的线程是 `read`。主人只转来别人的话时（`Authority::Outside`），主线程也是 `read`：回答仍然给主人，所以 Bot 照样知道它记着什么，但别人的话改不了它。会话的工具不能中途变，所以这一项也在 `Setup::opening` 里，这样的回合另开会话，在别的线程里也是，因为它没有能改东西的工具。设备只能对独占 home 的 Run 收走工具，所以它和主线程共用写者队列，一次只跑一个，后来的等前面的结束。记什么、不记什么写在 `content` 的说明里，所有线程的说明是同一份。

**没有槽位的线程不轮询。** 它在自己的行上登记等哪一处，腾出槽位的那次提交留一条记号，`advance` 按等待的先后把它们启动。

**时钟归产品。** `Turns::advance` 和 `next_wake` 不等外部系统；到期、投递和等待都是带时间的行，换一个进程接着做。`Actions` 有自己的时钟。

**动作只发生一次。** 卡片的 id 就是动作的 key。卡片进入“执行中”和动作开始在同一次提交里，结束也是。`advance` 交出已批准的卡片，产品给每张卡片开一个任务去调用 `Turns::act`；没人接手，一分钟后再交一次。主人停止时，同一个进程里的动作马上中断，之后由 `Actions` 去查结果。查得晚了，不新开回合，写进这个线程的下一条消息。

**只有主人说了算。** `Turns::command` 是人下命令的唯一入口，先认 Bot 的主人。模型给不了任何 id：新线程、回合、提问和卡片的 id 都由 Host 从回合算出来，重读同一份结果得到同样的 id。

### 定时任务

`byok_bot_collaboration::routine::Routines` 到点就给 Bot 一个回合。每个定时任务有自己的线程，id 相同。它的行写着下一次的时间，开始回合的那次提交同时把这个时间往后移，所以一个时间最多开始一次。

- Host 停过之后只补一次：最近错过的那个时间，不超过 7 天，并在请求里写明本来是几点。
- 新的一次到了，还在等的上一次作废，在跑的继续。
- 主人的修改对下一次开始生效，在跑的那次不变。暂停期间错过的不补。到了点还没开始就被改掉的，留下一条记录。
- Bot 暂停时到点不开始，行里留下原因；Bot 归档了，定时任务也就结束。
- 一个 Bot 最多 8 个没结束的定时任务。没结束的任务让它的线程保持打开。
- Bot 自己也能建、改和结束定时任务，规则在 `rules/routine.rs`：只有主线程可以，外面来的内容不可以，只观察的 Bot 要主人开口才能建、改或结束。建它的回合有多大权限，每次开始就有多大权限；Bot 改了主人的任务，权限降到 Bot 的。

### 做梦

`byok_bot_collaboration::dream::Dreaming` 每晚读一次共享记忆，留下一份整理报告。它不改记忆，报告也没有人自动应用（[ADR-0025](adr/0025-layered-memory-and-consolidation.md) §3.6）。规则全部在 `rules/dream.rs`：

- **默认关闭。** 主人显式打开前没有行、没有唤醒时间，永远不会触发回合，也不会调用模型。
- **每晚最多一次。** 打开后按 `Nightly` 当地时间表，在 Bot 的主线程上触发一个独立的做梦回合（`Source::Dream`、`Authority::Bot`，用 `Home::Writer`，保持只读协调者约束；规则层面拒绝任何 deed/ask、不向渠道推送回复、不改写主会话与未读状态，且在设备离线多晚时以新代旧只保留最新一晚）。开始回合、写入按夜去重的请求回执（`dream/"<bot>"/<tz>/<YYYY-MM-DD>`）和推进做梦行在同一次提交里完成，Host 重启或并发推进都不会在同一晚重复触发。
- **只读记忆。** 做梦回合的 offer 固定是 `AgentMemory::Read`，由 `turns/ear.rs` 的 `Context::opening` 决定，和回合的权限无关。设备不给它 `memory_save`，硬调也拒绝。用户自己的回合照旧可读可写。
- **报告。** 回合成功时，回复的原文和回合结束写在同一次提交里，存进这一晚的行，`Dreaming::last_record` 的 `report` 读出来。没成功的一晚没有报告，历史游标也不动。报告会引用记忆的原文，所以这些引文存在 Host 上。它不另设长度上限，和别的回合的答案一样只受设备一次上报的大小限制。手动排队、没有对应夜次的做梦回合不存报告。
- **关掉立刻停止。** 关闭会把唤醒时间清成 `None`，并保留最近一次处理的日期；同一晚关掉再打开或改时间，也不会在同一晚触发第二次。
- **离线补跑与停用。** Host 离线多晚后只补跑最近一晚（12 小时内），不连补多晚。Bot 暂停时跳过并推进到下一晚；Bot 归档后永久关闭。不做 Pi 原生会话做梦（见 [ADR-0012](adr/0012-placement-of-remaining-features.md)）。

### 渠道

`byok_bot_collaboration::messaging` 让主人在聊天平台上和 Bot 说话。平台实现 `Platform`，它只验证和翻译，Host 作决定，规则在 `rules/messaging.rs`。`byok-channels` 提供[十种聊天连接及 onboarding](../crates/byok-channels/bridge/README.md)，产品也可以自行实现 Platform。

```mermaid
stateDiagram-v2
  [*] --> Waiting: 回合结束的同一次提交
  Waiting --> Sending: 一次尝试是一个动作
  Sending --> Arrived: 平台收下，或平台回显
  Sending --> Waiting: 确定没收下，可以再试
  Sending --> Refused: 不能再试，或已试 3 次
  Waiting --> Refused: 没有路可走
  Waiting --> Arrived: 平台回显
```

- **不重复发。** 一次尝试就是 `Actions` 的一个动作，key 带着第几次。没有答复就去查，24 小时内间隔越来越长；查不清就停在 `Sending`，主人看到“可能没送达”，可以自己再发一条。平台确定没收到，才有下一次尝试。平台每次拿到的投递 id 都一样。
- **路。** 先用主人那条消息的回复凭据；过期了，走主人允许过的地址；都没有就不发，主人在应用里看。回合结束时回复凭据已经过期，也留下一条“太晚了”的记录，主人允许地址以后可以再发。撤回允许，等着的消息立刻作废。
- **凭据。** 回复凭据只在收到的那条消息的行里，发送时才读出来；过期或没有东西再需要它，就删掉。动作的记录和 `Messaging::received` 的列表里都没有它。
- **发什么。** 主线程的答案、提问和卡片。别的线程只发一条“需要你”，内容在应用里看。
- **谁能说话。** 只有适配器验证过、并且是 Bot 主人的人能开始回合。群和话题需要独立的授权和明确的点名或回复，见 [ADR-0029](adr/0029-brain-and-chat.md)。没验证的人和不是主人的人，每个对话只留最近 50 条记录，最多 30 天，和主人的消息不在同一行。
- **转发和引用。** 主人转发或引用的别人的话，适配器放进 `Incoming::quoted`，不能放进 `text`。Bot 收到的是标明“别人的话”的数据。主人只转发、自己一个字没写，这个回合的权限是 `Outside`：可以回答和提问，不能要求动作和规则，在哪个线程都没有能改东西的工具。做不到只读的 brain 不接这样的回合。

`Messaging::due` 列出该发的，产品给每条开一个任务去调用 `Messaging::send`，因为它要等平台。

**原生 Telegram 和 Discord 私聊。** 产品用 token 换来一个 `Bot`，按租户加进 `Channels`，再给 `Bot::listen` 开一个任务。产品另外实现两个接口：`Desk` 说一个平台账号是谁、和哪个 Bot 说话，`Words` 写发出去的文案。

- **收。** 只收真人的私聊文字，没绑定的账号由产品决定要不要配对。Telegram 的更新等 Host 存好才确认，进程中途退出不丢。Discord 短暂断线会补上，进程重启或离线几分钟以上的那段收不到。
- **发。** 平台明确说没收才算没收，超时、断线和 5xx 都算不知道。长文分段发；只要到了一段，后面失败就算不知道，这样 Host 不会整篇重发。两个平台都不能按投递 id 查，所以 `find` 总是答不知道。
- **停。** `Bot::listen` 自己重连，只有要人处理时才返回：token 失效，Telegram 的消息被别的程序或 webhook 读走，或 Discord 永久关闭连接。
- **网络。** 两个平台都从产品的机器往外连，不需要公网地址，共用 `Http` 里的一个代理设置。

## 界面读什么

`byok_bot_collaboration::views::Views` 是界面读 Bot 的地方：Bot 的列表、一个 Bot 的线程、一条线程和它的回合，以及从回合或 Attempt 的 id 找到线程。它每次都从现有的行算出来，不另存一份，状态只由 `Thread::status` 决定。

- 只有 Bot 的主人读得到。对别人，这个 Bot 不存在。
- 每一页最多 50 条，每一条都由索引找到，历史再长也一样贵。不数总数，只说后面还有没有。
- 回合按自己在线程里的序号排，顺序不变，两个方向都能翻。
- 一个界面要读几次，中间可能有行改变。所以先用 `RunStore::listen_tenant` 监听，再读；读的时候来了信号就重读。隔一段时间没有信号，也再读一次。
- 正在运行的 agent 在问能不能用某个工具，这件事现在没有行记着，所以这里读不到。

## HTTP 应用

`byok_host::http::App` 收一个请求，给一个应答。它不开端口、不起后台任务，时钟、随机数和等待由部署方实现，所以同一份代码可以放在 hyper 后面，也可以编译进 Worker。Run、Attempt、设备、配对码和 token 都在 Host 的同一个库里。产品在自己的进程里用 `App::runs` 提交 Run。

改变 Run 只有一个入口 `byok_host::runs::Runs`：产品的提交和取消、设备的报告、定时器和吊销都经过它。所以每个新的 Run 都检查过它引用的 blob，跟着 Run 一起变的数据（例如 Bot 的回合）只要实现一次 `Follower`，就和每一步写在同一次提交里。只在某一步附加的内容用 `Runs::apply` 的 `Join`，它可以拒绝这一步。

agent 每次开工前都要有的说明不放进 offer。`Runs::give_home` 把它用 `agent.home.projection` 先送到设备，设备存好以后用 `PUT /byok/agent-home-projections/{请求}/completion` 回一次，之后每个 Run 都带着它。说明存成一行，mailbox 里的消息只指向这一行，所以没被读过的旧说明不会再送。修订号只增不减，也不小于时钟，Host 丢了数据也不会落后于设备。`Follower::home` 和这次回答在同一次提交里写自己的行。

设备在 hello 里没有报 `agent-home-projection` 时不送，因为旧程序读不懂这条消息，会一直停在它前面。还没有发过 hello 的设备照常送。Run 完成时设备会报它带着哪份说明，和 offer 里的对不上就由 `Home::after_run` 记下，下一次重新送。只重送一次：再对不上就照常往下跑，因为每次重送都要换新会话，而有的程序从来不报这一项。之后有 Run 报对了，才又会重送。

| 路径 | 谁调用 | 凭证 |
| --- | --- | --- |
| `POST /byok/pair` | 设备 | 配对码：10 分钟内有效，只能登记一台设备，错 5 次作废 |
| `POST /byok/challenge`、`/byok/token` | 设备 | 用设备私钥签一个一次性 nonce，换 1 小时的 access token |
| `GET /byok/events`、`POST /byok/messages` | 设备 | access token |
| `POST /byok/blobs`、`/byok/blobs/<id>/finalize`，`GET /byok/blobs/<id>/url` | 设备 | access token |
| `PUT`、`GET /byok/blobs/<id>/content` | 拿到地址的人 | 地址里的签名，15 分钟内有效 |
| `POST /byok/host/pairing-codes`、`/byok/host/revocations` | 产品 | 产品自己的登录，经 `Login` trait |
| `GET /byok/host/live?run=<id>` | 产品 | 同上 |

- 租户只来自凭证：设备的登记行，或产品的登录。body、路径和 header 里的租户一律不读。
- 别的租户的任务和不存在的任务得到同一个应答。
- 配对码和 token 在库里只有 SHA-256。
- 吊销立即生效，等待中的 poll 也会结束。删除凭证和记下“待关闭”是同一次提交；接着每个没结束的 Run 提交一次；最后删除登记行。
- 新的 Run 在自己的提交里检查设备已登记、没有被吊销，所以“待关闭”的 Run 只会变少。
- 设备会拒绝 id 相同而字节不同的消息，所以同一条消息每次取到的字节都一样。
- poll 先开始监听，再读，最后等待。读和等待之间写入的消息或吊销会立刻结束等待。监听由 store 提供（`RunStore::listen`），任何入口写入的消息都算，产品不用另外通知。别的进程写入的可能听不到，要靠 `Environment::sleep` 提前返回再读一次。
- 界面用 `RunStore::listen_tenant` 等一个租户的变化，规则相同：先监听，再读，最后等待，隔一段时间也再读一次。它不说变了什么，几次变化可以合成一次。

长的指令、图片和设备的产物作为 blob 单独传。

- blob 的 id 就是内容的 SHA-256，每个租户各存各的。读取方拿到的每个字节都比对过摘要：`byok_store::blobs` 的类型不让没比对过的内容出去，流式读取也一样。内容被换掉时，设备得到错误或中断的应答，产品再放一次同一份内容就修好；设备不一定会重传，因为它能读到的 blob，TS 设备端可能直接引用。
- 产品先用 `Runs::put` 存 blob，再提交引用它的 offer。租户没有这个 blob 或大小不对，提交被拒绝。Run 的那次提交同时记下这台设备可以读它，设备只读得到自己的任务引用的 blob。
- 地址只允许一种操作：读这个 blob，或写入它。签名绑定方法、租户、设备、blob、大小和到期时间。租户每次都从设备的登记行来，所以吊销后没到期的地址也失效。
- 上传 30 秒没有新数据就中断，最长 15 分钟。写完时再查一次设备，已吊销的不算数。
- 设备问 `finalize` 时，本租户有这个摘要就答“有”，不管是谁传的。

设备用 `task.artifact` 报告的产物落库，产品用 `Runs::artifacts` 按到达顺序读：

- 每条消息一行，记着 Run、Attempt 和设备给的名字、类型、内容或 blob。重复发来的同一条得到同样的答复，不会多一行。
- 设备只能引用自己上传过、或本来就能读的 blob。只知道摘要不够。
- Attempt 认领后才收，结束后不再收新的：设备得到 `state_conflict`，什么也不写，它已经上传的 blob 到期后清理。一个 Run 最多 1000 件，每件的 JSON 最多 512 KiB，超过答 `limit_exceeded`。
- 加密任务的产物原样保存，Host 打不开。

没人引用的 blob 由 `Runs::clean_blobs` 清理，产品每天在 `Runs::clean` 之后调用一次。规则在 `byok_store::blob_rows`：

| 谁引用 | 留到什么时候 |
| --- | --- |
| offer | Run 结束七天后忘掉内容，引用在同一次提交里结束 |
| 产物，和终态报告里的 `artifactRefs` 或密文 | 一直留着 |
| Bot 消息里的图片 | 和消息一样久 |
| 还没人引用，产品存的 | 24 小时 |
| 还没人引用，设备上传的 | 七天：设备可能睡过一个周末才发引用它的消息 |

- 引用和它所属的行在同一次提交里写下。这次提交还要求 blob 的行没变，所以清理和引用不会错过对方：要么引用留住 blob，要么引用的一方得知 blob 没了。
- 每次上传写两次库：内容落盘之前和之后各一次。中间被强杀，留下的行会到期，清理接着做完。
- 清理只删它看过的那一份。同时传完的另一份留着。
- `task.progress` 里的长输出只在它的上传期限内留着。Host 不存进度，要长期保存进度的产品得自己另存一份。
- 终态报告引用了 Host 没有的 blob，报告照样算数，这个引用不留住任何东西。TS 版也这样。

产品用 `App::watch`，或者同样内容的 server-sent events 地址，看一个 Run 正在做什么：

- 先给出库里的状态，之后每次变化再给一次；中间是 `task.progress` 的内容（文字、工具的输入输出、用量）。结束状态排在所有进度后面，也是最后一条。wire v10 的进度里没有思考过程的文字，只有它的 token 数。
- 进度不落库，只给此刻在看的人。每个读者最多积压 1 MiB，读得慢就丢最早的，并告诉它丢了几条。断开后重新连接，从库里的状态接着看，中间的进度不补。
- 只有认领了任务的设备能发进度，从认领到结束为止；取消之后、设备确认停下之前仍然收。
- 有几个 Host 进程时，进度只到设备连着的那一个。连到别的进程的产品照样看到状态，最多晚 5 秒，但看不到进度。需要进度的部署把同一个租户的设备和产品送到同一个进程。
- 加密任务的进度原样转交，Host 打不开。
- TS 设备端把 250 毫秒内的事件合成一条，除了错误和待办列表，只留最后一个事件，所以产品看到的是进展，不是完整记录。
- 页面收到 `phase` 为 `ended` 后要关掉 `EventSource`，否则浏览器会一直重连。登录失效后，连接在 35 秒内结束。没有消息时，连接每 15 到 20 秒发一行空注释，免得代理把它当成断线。一个租户同时最多开 100 条（`Settings::watches_per_tenant`），再多答 429，浏览器不会自动重试。

部署方要做六件事：

- **来源地址和限速。** TLS、总的限速和请求超时由前面的服务器负责。它还要把可信的来源地址放进请求的扩展（`byok_host::http::Source`），取自连接本身或自己信任的代理，不能取自客户端能写的头。有了它，`App` 限制每个来源每分钟配对 10 次、登录 60 次（`Settings`），IPv6 按 /64 算一个来源，超过答 429 和 `Retry-After`。每个 Host 进程各算各的。给不出可信地址时，`App` 不限，服务器必须自己限制 `/byok/pair` 的总数：没有配对码的人也能猜中某个码的前 4 位（共 2^20 种），猜中 5 次就让它作废。每个地址每分钟最多 10 次时，它在 10 分钟内废掉某一个码的机会约为 1/52000。
- **定时器。** 启动时和之后每隔几秒调用 `finish_revocations` 和 `Runs::advance`。替换旧设备的配对请求如果中途断开，不会有人重复它，旧设备的 Run 只能靠定时器关闭。没有要做的事时，两者各查一次索引。
- **内容。** `Results::keep` 保存的结果要比引用它的 Attempt 活得久。`FileBlobs` 的目录同时只能给一个进程用。
- **地址的签名密钥。** `App::address_key` 是 32 个保密的随机字节，应答同一批设备的每个进程要用同一个。换掉它，已发出的地址就失效，设备会重新要。
- **日志。** `/byok/blobs/<id>/content` 的查询串里有签名，拿到就能读写这个 blob，直到地址到期。代理和服务器的访问日志不能记它。
- **上传数。** `Limits::uploads` 要给得宽：TS 设备端上传得到 429 时不重试，那条工具输出就只剩开头和结尾。按一个租户同时工作的任务数来定，再留余量。一台设备最多同时占 32 个（`Settings::uploads_per_device`），占不满整个租户。

## 扩展

第一方和 SaaS 产品用编译期的 Rust trait 注册工具和动作。插件是一个文件夹，里面是技能、进程外的 MCP server，或者两样都有；用户、第三方和产品的领域能力都用它。包里只说有什么，授权始终由用户和 Host 决定。细节见 [ADR-0006](adr/0006-sdk-and-product-boundary.md) 和 [ADR-0013](adr/0013-plugin-package.md)。

产品启动时填好一个 `byok_host::extensions::Registry`，之后不再改。登记了不等于能用：一个会话只有 `Registry::tools` 点名的工具集。

**工具**（`Tool`）什么都不改，agent 不用问人就能调用，也可以并行调用或重跑。会改变东西的不能登记成工具。

- 一个工具集对 agent 来说是一个 MCP server，定义就是 `tools/list` 答复里的那段 JSON。这段字节由登记表在登记时生成一次，`Tools::definitions` 连同摘要一起给出（`ListedToolset`），agent 读到的必须和它一字不差。工具按名字排序，和登记的先后无关。
- wire v10 的 offer 只带工具集的名字（`requiredToolsets`），不带定义。设备一侧见[产品自己的工具](#产品自己的工具)。Host 一侧由 `byok_host::http::ToolCalls` 收这些调用，交给登记表里的工具。Host 和设备在同一个进程里的产品也可以把登记表直接接到网关。
- `Tools::digest` 是这个会话全部定义的摘要。会话要存下它。产品升级后摘要变了，就得开新会话，因为厂商只对没变过的开头按缓存价计费（I12）。
- 工具从 `Caller` 知道谁在调用：租户、Agent、Run 和 Attempt。这些来自会话，不来自模型写的参数。Run 的 id 是产品自己起的，Bot 协作用它找到自己的回合和线程。
- 工具出错时，模型只看到“the tool failed”，原因留给日志。
- 工具集的名字是小写字母和数字，中间用 `-` 或 `_` 隔开。wire v10 还允许点，这里不允许，因为厂商不接受名字里有点的工具。只差 `-` 和 `_` 的两个名字算重名，因为 Codex 会把它们写成一样。
- 名字不合要求、schema 不是 object 或者重名，登记时就报错，不等到第一次请求被厂商整个拒绝。

**动作**（`Action`）会改变外面的东西，例如发消息、建文档。agent 不能调用，只能提出；人或免确认规则同意之后，由 `Actions::start` 执行。

```mermaid
stateDiagram-v2
  [*] --> Open: 提交“已开始”，和提出方的行一起
  Open --> Ended: 执行完，或查到了结果
  Open --> Open: 还查不到，过一会儿再查
  Open --> Ended: 24 小时都查不到，记为未知
  Open --> Known: 结果知道了，提出方的行写不进去
  Known --> Ended: 稍后写进去，不再查
  Ended --> [*]
```

- 每个动作有一个由提出方给的键，例如卡片的 id。同一个键永远是同一个动作：重复提交只返回已知的结果，内容不同就拒绝。
- 提出方把自己读过、决定所依赖的行（例如免确认规则）作为 `checks` 交给 `Actions::start`。提交“已开始”时这些行已经变了，动作就不开始；开始之后再变，不会停下它。
- `Action::run` 对一个键最多调用一次。回执丢了、超时了、进程被杀了，都改为调用只读的 `Action::find` 去查，不会重做。“已开始”提交之后、发出之前被杀，动作就没有执行，`find` 能确定时记为没有执行，由人决定要不要再来一次。
- `find` 没找到不等于没发生，请求可能还在路上，所以拿不准就要答 `Unknown`。
- 扩展拿到的 `Call::id` 在所有租户里唯一，可以当作对方系统的幂等键，或者写进新建的对象里，供 `find` 查找。
- Host 停过一段时间再启动，至少还要查 10 次才放弃，前后 40 多分钟，因为刚开机时可能还没有网络。所以总时间可以超过 24 小时。定时器每次都晚 10 分钟以上的 Host 看起来一直刚回来，所以查满 100 次也算够了。
- 回执和提出方的行（`Asker::ended`）在同一次提交里写入，所以卡片和回执不会说法不同。`Asker::ended` 报错时先单独存下回执，之后只重试写提出方的行。
- 回执和 `NotDone` 的原因会经卡片给人看，也会回到模型那里，扩展不要在里面写内部信息。`Unknown` 的原因不给他们看，写进日志；第一次说不清的原因（超时、断线、被打断）还留在动作的行里，供查问题用。
- 确认时记下 `Offered::contract`，它是名字、说明、schema 和 connector 的摘要。产品升级后含义变了，旧的确认就作废。
- 部署方在启动时和 `Actions::next_wake` 给出的时间调用 `Actions::advance`。几个进程共用一个库时，它们的时钟要对准：执行的期限和别人开始查的时间是同一个时刻。

**连接**（`Connector`）通向另一个系统的账号。登录、保存和刷新凭据都归产品，Host 的库里只有连接的 id。

- 一个 id 永远是同一个账号，换账号登录就是新的 id。动作记下确认时的连接，之后查结果也只用它，不会换成另一个账号。
- 不需要 connector 的工具集和动作如果收到连接，直接拒绝，不会悄悄忽略。
- 每次调用前都向 `Connector` 要一次凭据，动作最多等 30 秒。连接收回后，下一次工具调用被拒绝，新的动作不会开始；已经发出的动作不中断，等连接恢复再查，最多等 24 小时。
- 工具的答复、动作的回执和两者的错误里如果出现凭据，都换成 `[redacted]` 再交给模型、日志或库。认得 `Credential::new` 列出的原文，它在 JSON、Rust 的 `{:?}` 和 URL 里转义后的样子，以及它在 base64 里的样子（7 个字节以上，这段 base64 再转义过也认得）。算过摘要或拆成几段的认不出来，扩展自己不要写进文字。
- 读不到凭据时只说读不到（`Unavailable`），原因由 `Connector` 自己记，因为那段文字里可能有 Host 不认识的密钥。

## 时间表

`byok_host::schedule::Schedule` 是某些日子的一个当地时间，字段和 TS 版一样：分、时、星期几、每月几号、几月、时区。它只回答一个问题：某一刻之后，下一次是什么时候。谁来等、到点做什么，归使用它的一方。

- 时钟拨快时跳过的时间，顺延同样的长度；拨慢时重复的时间只算第一次。
- 永远不会到的日子（4 月 31 日）和可能要等 8 年的日子（2 月 29 日）在写入时就拒绝。
- 时区数据随 `jiff` 编译进来，不读系统的，所以每台机器和 wasm 算出的时间一样。各国改了时区规则，要升级 `jiff-tzdb` 才会生效。
