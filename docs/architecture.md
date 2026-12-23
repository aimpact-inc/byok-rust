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

## Run 和队列

一个 Installation 上的一个 Agent 有一个队列。规则见 [ADR-0008](adr/0009-runs-and-queue.md)。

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

## 扩展

第一方和 SaaS 产品用编译期的 Rust trait 注册工具和动作。用户和第三方用进程外的 MCP server 加一份声明。声明说明需要什么权限，授权始终由 Host 决定。细节见 [ADR-0006](adr/0006-sdk-and-product-boundary.md)。
