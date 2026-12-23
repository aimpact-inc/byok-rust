# Attempt 状态规则数据

`attempt.json` 是 `byok_kernel::attempt` 全部“状态 × 命令 → 结果”的导出（[ADR-0007](../../../docs/adr/0007-carry-results-back.md)）。规则只以内核为准，这个文件不手改，别的仓库整份引用并记下 SHA-256。

```bash
BYOK_BLESS=1 cargo test -p byok-kernel --test rules   # 重新生成
cargo test -p byok-kernel --test rules                # 过期就失败
node crates/byok-kernel/rules/check.mjs               # 不用 Rust 核对，bun 也可以
```

## 结构

| 字段 | 内容 |
| --- | --- |
| `format` | 文件格式版本。读法变了才改，规则变了不改 |
| `leftOut` | 没有穷举的部分 |
| `maxCommits` | offer 之后最多提交几次 |
| `attempt` | 所有行共用的 attempt、installation、agent |
| `offer` | 创建时的状态编号和要发的消息 |
| `commands` | 全部命令，用数组下标指代 |
| `states` | 全部可达状态，用数组下标指代。`phase` 是状态，`outcome` 是读者看到的结果（`null` 表示还没有） |
| `states[].on` | 每组给出一个决定和适用的命令下标。每条命令在每个状态里恰好出现一次 |

`decision` 有三种：`commit`（新状态 `next` 和同一事务里写入的 `messages`）、`replay`（什么都不写）、`refuse`（拒绝，原因在 `refusal`）。

值只区分“相同”和“不同”：`installation-1` 是 offer 的目标，`installation-2` 是别人；`executor-a` / `executor-b`、`digest-a` / `digest-b`、`reason-a` / `reason-b`、`cancel-a` / `cancel-b`、`retire-a` / `retire-b` 是两个不同的值；`executor: null` 表示没带。

## TS 一侧怎么读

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
| `settled.by = host` | `cancelled`，带 `cancellation` |
| `settled.by = retired` | `cancelled`，`terminalCause` 是吊销原因 |

`reserveAgentMessage` 的条件是目标设备且 `outcome` 为 `null`。`recordFirstOutput` 的条件是 `claimed`、`running`，或带 `executor` 的 `cancelling`。这两个不改状态，文件里没有单独的命令。

## 和 TS 版的差异

下面的 TS 行为读自 `byok-sdk@ed772a78e` 的 `cloud/src/inbound.ts` 和三套 store，只读过代码，没有运行。

已经定下来的差异（[ADR-0003](../../../docs/adr/0003-one-kernel-one-commit.md)）：

| 情况 | TS | 内核 |
| --- | --- | --- |
| 认领后直接 `complete` | 接受 | `NotStarted` |
| 认领后 `decline` | 接受，记为 `failed` | `AlreadyClaimed` |

还没有决定记录的差异。M5-2 要求 TS 行为保持不变，所以动手前要逐条定成同一条规则：

| 情况 | TS | 内核 |
| --- | --- | --- |
| 设备报告结束后又来一份不同的报告 | 回 `accepted`，保留第一份 | `AlreadySettled` |
| 认领过的 attempt 在取消或设备报告结束后，原 executor 重发 `claim` | 接受 | `Cancelled` / `AlreadySettled` |
| 认领过的 attempt 在取消或设备报告结束后来了 `task.started` | 接受，状态不变 | `Cancelled` / `AlreadySettled` |
| 对已结束的 attempt 请求取消（结束原因不是 Host 取消） | 原样返回 | `AlreadySettled` |
| 认领前的 `task.cancelled` 带了 executor | 拒绝 | 接受，不记 executor |
| 认领前就取消，之后这台设备报 `complete` 或普通 `fail` | `task_not_claimed` | 收下作 `late_report`，结果仍是取消 |
| 认领前就取消 | 直接是终态 `cancelled` | `cancelling`，结果已定，等设备报告或 `retire` |
| 取消中被吊销 | `terminalCause` 记吊销原因 | 保留 Host 的取消原因，丢掉吊销原因 |

内核没有、TS 有的部分：`cancellations.request` 的 `ifUnclaimed`、审批状态、claim 时的 capabilities 快照、各种时间戳、归档和脱敏。

拒绝原因的名字两边不同，文件用内核的名字。
