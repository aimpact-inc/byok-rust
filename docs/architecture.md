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

一个 Installation 上的一个 Agent 有一个队列。规则见 [ADR-0009](adr/0009-runs-and-queue.md)。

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

## HTTP 应用

`byok_host::http::App` 收一个请求，给一个应答。它不开端口、不起后台任务，时钟、随机数和等待由部署方实现，所以同一份代码可以放在 hyper 后面，也可以编译进 Worker。Run、Attempt、设备、配对码和 token 都在 Host 的同一个库里。产品在自己的进程里用 `App::submit` 提交 Run。

| 路径 | 谁调用 | 凭证 |
| --- | --- | --- |
| `POST /byok/pair` | 设备 | 配对码：10 分钟内有效，只能登记一台设备，错 5 次作废 |
| `POST /byok/challenge`、`/byok/token` | 设备 | 用设备私钥签一个一次性 nonce，换 1 小时的 access token |
| `GET /byok/events`、`POST /byok/messages` | 设备 | access token |
| `POST /byok/host/pairing-codes`、`/byok/host/revocations` | 产品 | 产品自己的登录，经 `Login` trait |

- 租户只来自凭证：设备的登记行，或产品的登录。body、路径和 header 里的租户一律不读。
- 别的租户的任务和不存在的任务得到同一个应答。
- 配对码和 token 在库里只有 SHA-256。
- 吊销立即生效，等待中的 poll 也会结束。删除凭证和记下“待关闭”是同一次提交；接着每个没结束的 Run 提交一次；最后删除登记行。
- 新的 Run 在自己的提交里检查设备已登记、没有被吊销，所以“待关闭”的 Run 只会变少。
- 设备会拒绝 id 相同而字节不同的消息，所以同一条消息每次取到的字节都一样。
- poll 先开始监听，再读，最后等待。读和等待之间写入的消息或吊销会立刻结束等待。监听由 store 提供（`RunStore::listen`），任何入口写入的消息都算，产品不用另外通知。别的进程写入的可能听不到，要靠 `Environment::sleep` 提前返回再读一次。

部署方要做三件事：

- **限速。** TLS、限速和请求超时由前面的服务器负责，其中 `/byok/pair` 必须按来源地址限速。没有配对码的人也能猜中某个码的前 4 位（共 2^20 种），猜中 5 次就让它作废。每个地址每分钟最多 10 次时，它在 10 分钟内废掉某一个码的机会约为 1/52000。请求经隧道或代理进来、看不到可信的来源地址时，改为限制总数。
- **定时器。** 启动时和之后每隔几秒调用 `finish_revocations` 和 `Runs::advance`。替换旧设备的配对请求如果中途断开，不会有人重复它，旧设备的 Run 只能靠定时器关闭。没有要做的事时，两者各查一次索引。
- **内容。** `Results::keep` 保存的结果要比引用它的 Attempt 活得久。

## 扩展

第一方和 SaaS 产品用编译期的 Rust trait 注册工具和动作。用户和第三方用进程外的 MCP server 加一份声明。声明说明需要什么权限，授权始终由 Host 决定。细节见 [ADR-0006](adr/0006-sdk-and-product-boundary.md)。
