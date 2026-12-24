# 状态规则数据

这里是 `byok-kernel` 的状态规则，导出成不依赖语言的数据（[ADR-0007](../../../docs/adr/0007-carry-results-back.md)）。规则只以内核为准，这些文件不手改，别的仓库整份引用并记下 SHA-256。

| 文件 | 规则 | 状态从哪里来 |
| --- | --- | --- |
| `attempt.json` | `attempt::Attempt::decide` | 全部可达状态 |
| `run.json` | `run::Run::submit`、`run::State::decide`、`run::State::report`、`run::Run::forget` | 走遍一个小世界，留下有新回答的状态 |
| `device.json` | `device::decide` | 同上 |

```bash
BYOK_BLESS=1 cargo test -p byok-kernel --test rules   # 重新生成
cargo test -p byok-kernel --test rules                # 过期就失败
node crates/byok-kernel/rules/check.mjs               # 不用 Rust 核对三份文件，bun 也可以
```

`check.mjs` 逐行检查这些规则的承诺，例如“同一条命令不写两次”“队列在同一次提交里交给下一个”。有意改规则时，它也可能要跟着改。

## 三份文件共同的部分

| 字段 | 内容 |
| --- | --- |
| `format` | 文件格式版本。读法变了才改，规则变了不改 |
| `leftOut` | 文件里没有的部分 |
| `commands` | 全部命令，用数组下标指代 |
| `states` | 状态，每个状态带上 `on` |
| `states[].on` | 每组给出一个决定和适用的命令下标。同一个状态里，一条命令只有一个回答（`run.json` 是每个时刻一个） |

`decision` 是 `commit`（写新状态）、`refuse`（拒绝，原因在 `refusal`，用内核的名字），或“什么都不写”：attempt 和 run 叫 `replay`，设备叫 `keep`，因为设备这时仍可能要做事。

`run.json` 和 `device.json` 的每个状态占一行，下面每个决定占一行。`commit` 直接写出新状态，不用编号，因为新状态不一定在文件里。

### 为什么不是全部状态

`run.json` 和 `device.json` 的 `walked` 是走到的状态总数。大多数状态只重复别的状态的回答，全部写出来就没法审阅。所以按广度优先的顺序走，状态带来一种新的回答才写进文件，写就写全部命令。“一种回答”由下面几项决定，定义在 `tests/rules/run.rs` 和 `tests/rules/device.rs` 的 `place` 和 `kind`：

- 命令，决定，拒绝原因，写入的内容，消息或 effect。
- 设备：phase；`received` 时两个密封开关；`ending` 时还在等什么；因为消息没定而不能完成时，消息是没回答还是被拒绝。
- Run：phase 或结论；现在和自己的期限、`until`、下一个 run 的期限相比是早、相等还是晚；没有 `next` 时已经用了几次 attempt，`working` 时还看 `failures`。

因此，状态不一定都能只沿着文件里的 `commit` 走到，有些要经过没写进来的状态。读者可以直接写入状态，也可以自己找一条命令的路径。除了 `run.json` 里丢了 attempt 的那个，每个状态都能用命令走到。

只是原样传递的值不算新：`reason` 和它旁边的 `retryable`、次数和时间的具体数字、批准请求变化时的 `runner`。已结算的 attempt 收到哪种报告也不算，那由 `attempt.json` 穷举。

## `attempt.json`

| 字段 | 内容 |
| --- | --- |
| `maxCommits` | offer 之后最多提交几次 |
| `attempt` | 所有行共用的 attempt、installation、agent |
| `offer` | 创建时的状态编号和要发的消息 |
| `states[]` | `phase` 是状态，`outcome` 是读者看到的结果（`null` 表示还没有） |

`commit` 带新状态的编号 `next`，和同一事务里写入的 `messages`。

值只区分“相同”和“不同”：`installation-1` 是 offer 的目标，`installation-2` 是别人；`executor-a` / `executor-b`、`digest-a` / `digest-b`、`reason-a` / `reason-b`、`cancel-a` / `cancel-b`、`retire-a` / `retire-b` 是两个不同的值；`executor: null` 表示没带。

## `run.json`

时间是毫秒。`run-1` 在 10 提交，期限是 14；排在它后面的 `run-2` 也在 10 提交，期限是 15。命令在 `times`（11 到 16）的每个时刻各来一次，每个期限前、到点、过后都有。一个状态只有它出现之后的时刻。

| 字段 | 内容 |
| --- | --- |
| `states[].queue` | `holder` 是占着队列的 run，`last` 是发出去的最大位置。`run-0` 是别人，它自己的状态没有规则会读 |
| `states[].run` | 命令针对的 run，就是内核存下的样子。`submission.retry.delays` 是每次重试前等多久，这里是 0 和 1：第一次重试在同一次提交里开始，第二次要等，之后没有了 |
| `states[].attempt` | 最近一次 attempt，`report` 命令针对它。编号不是 `<run>.<attempts>` 的是更早的一次，这种状态只回答 `report` |
| `states[].next` | 同一队列里位置最小的排队中的 run。`run` 自己在排队时就是它自己 |
| `states[].wake` | 什么时候要发 `wake`，`null` 表示不用 |
| `on[].now` | 这个回答适用的时刻 |

命令 `wake`、`cancel`、`retire` 给 run，`report` 把 `command` 交给 attempt，它的写法和值与 `attempt.json` 相同。

设备被吊销时，调用者要先对排队的 run 发 `retire`，最后才对占着队列的那个发。顺序反了，下一个 run 会在同一次提交里开始，给已吊销的设备发出 offer。这个顺序由 `byok_store::runs` 的 `open_run` 保证，规则本身不检查。

`commit` 是这次要写的全部内容，没有的写 `null` 或空：

| 字段 | 内容 |
| --- | --- |
| `queue` | 队列的新值。写了任何 run 就一定有它，哪怕值没变，因为队列的版本保护它的所有 run |
| `runs` | 变了的 run，只列会变的三项，其余保持不变。`ended` 是 `"now"` 时表示命令的时刻 |
| `attempt` | `states[].attempt` 的新 `phase` |
| `started` | 新的 attempt |
| `messages` | 按顺序发给设备的消息 |

有一个状态是 `offered` 却没有 attempt。正常走不到，只有丢了数据的 store 才有，用来给出 `AttemptMissing`。

`submissions` 是提交：`before` 是提交前的队列，run 是 `submission`，只换掉 `wait`。`wait` 和 `maxTime` 写成字符串，因为超过了 JavaScript 能精确表示的整数，要用 `BigInt` 读。新 run 的位置是提交后的 `queue.last`。

`forgets` 是删除内容：`ended` 和 `forgotten` 是 run 现在的值，`keep` 是保留多久，`content` 是内容的摘要，`writes` 是写进 `forgotten` 的值，`null` 表示还不能删或已经删了。

## `device.json`

这是一次执行在设备上的过程，从收到 offer 到释放工作区。设备的配对和吊销不在内核里，这里没有。

`state` 就是设备存下的样子，`null` 表示这台设备不认识这次执行。`said` 是 agent 对 Host 说的那句话，`accepted` 为 `null` 表示 Host 还没回答；没有这个字段表示没说过。

命令是 `device::Input`，effect 是 `device::Effect`。没有内容的写成名字，有内容的写成只有一个键的对象，键是名字。`commit` 给出新的 `phase` 和 `said`，offer 的四个字段不变，第一次来自命令。`effects` 要按顺序执行；`persist` 失败时这个决定没有发生，后面的都不能做。

值怎么取：

- 第一次 offer 有四种，输入和输出是否密封各自独立。
- `approval-1` 和 `approval-2` 依次来排队，`approval-18` 从不在队里。排满是 `maxWaitingApprovals` 加上 Host 正在看的那一个，文件里有差一个和刚好排满两种。
- agent 只说 `message-1`，`message-2` 是别的消息。
- runtime 能不能 steer 有两种，名字都是 `executor-a`，因为规则不比较它。
- 请求被拒绝时，`answer` 里 `deny.reason` 是给人看的文字，不用逐字对照。

## TS 一侧怎么读 `attempt.json`

M5-2 把规则收成一个纯函数 `decide(phase, command)` 后，测试对每个状态、每条命令调用它，和表里的决定、`messages`、新状态比较。要直接测 store，就从 `offer` 沿着 `commit` 走到目标状态，再发命令；每个状态都能这样到达。

现有接口对应的命令：

| TS | 命令 |
| --- | --- |
| `reserveAgentOffer` | `offer` |
| `claim` | `claim` |
| `task.started` | `start` |
| `task.complete` | `settle` + `completed` |
| `task.fail` | `settle` + `failed` |
| 带 `recovery` 的 `task.fail` | `settle` + `interrupted` |
| `task.decline` | `settle` + `declined` |
| `task.cancelled` | `settle` + `cancelled` |
| `cancellations.request` | `cancel` |
| 设备吊销、替换、`abandonTask` | `retire` |

`phase` 对应的 TS 行：

| `phase` | `status` 和其他字段 |
| --- | --- |
| `offered` / `claimed` / `running` | 同名 |
| `cancelling`，`executor` 为空 | `cancelled`，带 `cancellation` |
| `cancelling`，`executor` 有值 | `cancel_requested`，带 `cancellation` |
| `settled.by = installation` | 按 `outcome`：`complete`、`failed` 或 `cancelled` |
| `settled.by = host` | `cancelled`，带 `cancellation`；`closed_by.retirement` 时 `terminalCause` 是吊销原因 |
| `settled.by = retired` | `cancelled`，`terminalCause` 是吊销原因 |

`reserveAgentMessage` 的条件是目标设备且 `outcome` 为 `null`。`recordFirstOutput` 的条件是 `claimed`、`running`，或带 `executor` 的 `cancelling`。这两个不改状态，文件里没有单独的命令。

## `attempt.json` 和 TS 版的差异

byok-sdk 在 CI 里用这份文件跑 SQLite 和 Postgres 两套 store（`packages/conformance/src/rules/`）。表里共 7280 个用例，两套 store 的数目相同：3006 个一致，1854 个属于已列出的差异，2420 个没有问。差异少一条或多一条，那里的测试都会失败。

没有问的是 TS 的入口不收或走不到的：带 executor 的 `decline`，不带 executor 的 `complete`，以及认领前就取消、再由 `complete`、`fail` 或 `retire` 结束的状态。

这些差异都已经定下来（[ADR-0003](../../../docs/adr/0003-one-kernel-one-commit.md)），TS 在 M5-2 按内核改：

| 情况 | TS | 内核 |
| --- | --- | --- |
| 认领后 `decline` | 接受，记为 `failed` | `AlreadyClaimed` |
| 设备报告结束后又来一份不同的报告 | 回 `accepted`，保留第一份 | `AlreadySettled` |
| 认领过的 attempt 在取消或设备报告结束后，原 executor 重发 `claim` | 接受 | `Cancelled` / `AlreadySettled` |
| 认领过的 attempt 在取消或设备报告结束后来了 `task.started` | 接受，状态不变 | `Cancelled` / `AlreadySettled` |
| 对已结束的 attempt 请求取消（结束原因不是 Host 取消） | 原样返回 | `AlreadySettled` |
| 认领前的 `task.cancelled` 带了 executor | 拒绝 | 接受，不记 executor |
| 认领前就取消，之后这台设备报 `complete` 或普通 `fail` | `task_not_claimed` | 收下作 `closed_by.report`，结果仍是取消 |
| 认领前就取消 | 直接是终态 `cancelled` | `cancelling`，结果已定，等设备报告或 `retire` |

下面三种是运行之后才发现的：

| 情况 | TS | 内核 | 用例 |
| --- | --- | --- | ---: |
| 认领前就取消，之后 `retire` | 已经结束，什么都不变，不留吊销原因 | 结束等待，吊销原因记进 `closed_by.retirement` | 4 |
| 取消或结束之后来的命令，同时没有认领过，或 executor 不对 | 先查认领和 executor：`task_not_claimed`（212），`claim_executor_mismatch` 或 `terminal_executor_mismatch`（762），回 `not_permitted` | 先看取消和结束：`Cancelled` 或 `AlreadySettled`，回 `state_conflict` | 974 |
| 认领、取消、`abandonTask` 之后，仍登记着的设备又报告 | 存成一份新的终态回执。这是 TS 的缺陷，在 byok-sdk 单独处理 | `AlreadySettled` | 80 |

第二种两边都拒绝，只是原因不同。设备的产品代码不区分 `not_permitted` 和 `state_conflict`。

认领之后取消、再被吊销，两边一样：结果和原因仍是 Host 的取消，吊销原因另记一份（TS 的 `terminalCause`，内核的 `closed_by.retirement.cause`）。

内核没有、TS 有的部分：`cancellations.request` 的 `ifUnclaimed`、审批状态、claim 时的 capabilities 快照、各种时间戳、归档和脱敏。

拒绝原因的名字两边不同，文件用内核的名字。

## TS 一侧对应 `run.json` 和 `device.json` 的地方

- 队列和重试在 `packages/server/src/execution-core/`。
- 设备的状态机在 `packages/client/src/daemon/task-runner/reducer*.ts`。它的用例已经和内核比过，差异见 [`tests/ts/README.md`](../tests/ts/README.md)。

TS 还没有运行这两份文件，差异也没有逐行核对。
