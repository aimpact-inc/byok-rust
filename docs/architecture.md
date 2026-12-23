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
    bots[byok-bot-collaboration]
    host[byok-host]
    device[byok-device]
  end
  subgraph ports[合约与适配]
    store[byok-store]
    runtime[byok-runtime]
    platform[byok-platform<br/>唯一允许 unsafe]
  end
  subgraph pure[纯规则]
    kernel[byok-kernel]
    wire[byok-wire]
  end
  cli --> host & device
  bots --> host & store
  host --> store & wire
  device --> store & wire & runtime & platform
  worker --> runtime & platform
  store --> kernel
  runtime --> kernel
  device -. 启动进程 .-> worker
```

`byok-device` 和 `byok-worker` 之间没有编译依赖，只有进程边界。两边说的帧和编解码在 `byok_runtime::pipe`，因为它就是合约跨进程的形式。对设备来说，worker 只是一个普通的 `Runtime`。daemon 里不链接任何 agent 库，agent 崩溃或升级不影响 daemon 的账本。

worker 直接链接 `oar` 来驱动外部 CLI。内置 Pi 是另一个可执行文件 pi-runtime，worker 经标准输入输出驱动它，并替它执行工具。

`byok-bot-collaboration` 建在 `byok-host` 上面，Host 不认识它，不用 Bot 的产品不链接它，见 [ADR-0008](adr/0008-bot-collaboration-crate.md)。

`byok-bot-collaboration` 建在 `byok-host` 上面，Host 不认识它，不用 Bot 的产品不链接它，见 [ADR-0008](adr/0008-bot-collaboration-crate.md)。

`byok-host` 和 `byok-device` 互不依赖。Personal Host 由 `byok-cli` 或产品把两者装在一起。

## 一次任务

```mermaid
sequenceDiagram
  participant P as 产品
  participant H as byok-host
  participant S as store
  participant D as byok-device
  participant W as byok-worker
  P->>H: 提交 Run
  H->>S: 提交 Attempt(Offered) + Offer 消息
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
    H->>S: 提交 Settled
    H-->>D: 确认
  and 停止 worker
    D->>W: close，确认进程树结束
    D->>D: 释放 workspace
  end
```

设备端的每一步由 `byok_kernel::device::decide` 决定：先持久提交，再执行其余动作。上报和停止互不等待，只有“已取消”要等进程确认结束后才上报。

协调端每一步都是同一个动作：读出状态，内核决定，带着期望版本一次提交。版本对不上就重读重算。一次 Attempt 在受理后最多提交 4 次，所以重试有上界。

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

## 给 pi-runtime 的工具

内置 agent pi-runtime 自己不带文件和命令工具，由 `byok_worker::tools` 提供六个：`read_file`、`write_file`、`edit_file`、`list_files`、`search_files` 和 `run_command`。只有纯读取的三个标为只读，可以并行，也可以重跑。

工具的名字、说明和 schema 对所有 session、workspace 和系统都相同。厂商按字节缓存对话的开头，定义一变，用户就要为整段历史重新付费。

**`run_command` 不是沙箱。** shell 有用户的全部权限，能读写用户的每个文件，也能联网。它只是从 workspace 开始运行。文件工具的限制用来防止误操作，挡不住一个能跑命令的 agent。要逐次把关就用 `ToolGate`。

文件工具出不了 workspace：

| 情况 | 结果 |
| --- | --- |
| `..`、绝对路径、`C:foo`、`~` | 拒绝，并告诉模型给相对路径 |
| 符号链接、junction，也包括调用中途换上的 | 不跟随。每一级目录都从上一级的句柄打开 |
| Windows 的 `a:b`、保留名（`NUL.txt`）、结尾的点或空格 | 在创建任何东西之前拒绝 |
| 8.3 短名、另一种大小写 | 指向同一目录里的同一个文件，改完后原来的名字不变 |
| 硬链接 | 可以读。写入会换成新文件，其他名字下的内容不变 |

允许硬链接，是因为 pnpm、uv 这类工具装的依赖就是硬链接，而且从文件本身看不出它的其他名字在哪里。TS 版一律拒绝硬链接（`packages/client/src/file-scope-guard.ts` 的 `hardlink`），它原地写入，会改到 workspace 之外的那个名字。这里的写入都是先写临时文件再改名，没有这个问题。代价是新文件不保留原来的 ACL、扩展属性和所有者。

命令结束、被取消、超时，或者调用方不再等它，都会先结束整棵进程树再返回。`Tools::close` 证明所有命令的进程都已结束，driver 的 `close()` 要等它。worker 被强杀后，由设备收尾，和 agent 的进程一样。

命令的环境就是 `Launch.env`，去掉值里含有 provider key 或 MCP 地址的变量。用户自己放在环境变量里的其他密钥，命令能看到。

## 扩展

第一方和 SaaS 产品用编译期的 Rust trait 注册工具和动作。用户和第三方用进程外的 MCP server 加一份声明。声明说明需要什么权限，授权始终由 Host 决定。细节见 [ADR-0006](adr/0006-sdk-and-product-boundary.md)。
