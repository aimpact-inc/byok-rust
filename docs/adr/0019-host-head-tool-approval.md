# ADR-0019 Host 侧 `0..=1` 队头工具审批持久化与原子投递

状态：已实现（不改 `byok-store` `Format::version = 8`、`byok-device` 与 `byok-wire` v9）。

## 问题

`byok-device` 与 `byok_kernel::device` 早已实现工具审批的本地队列与线协议收发，但 Host 侧 `crates/byok-host/src/http/messages.rs` 仍对 `task.await_approval` 和 `task.approval_resolved` 返回 `TypeUnsupported`，导致设备在 `host_approves = true` 时把每一次工具审批直接按拒绝收场，也无法把待审批请求交给产品层或原子下发 `task.approve`/`task.reject`。

同时必须守住几条硬边界：

1. 审批状态能不能变只由 `byok-kernel` 决定（[ADR-0003](0003-one-kernel-one-commit.md)），`byok-store` 和 `byok-host` 不得比较 `attempt.phase()` 做判断。
2. 不改 `byok-store` 表结构版本（保持 `Format::version = 8`），也不改 `Attempt::MAX_COMMITS == 4`。
3. 严格对齐 `crates/byok-kernel/src/device.rs:647-720` 的队头语义和 `byok-device` 的实际发包行为。
4. 保持 `SealedAwaitApproval` 对 Host 不透明（[I9](../spec.md)）。
5. 不在本 ADR 中引入 `byok-relay`（P5）或跨网络推送链路。

## 决定

### 1. 三层审批模型

byok 的审批按职责与覆盖范围严格分为三层，彼此不混用状态：

| 层级 | 位置 | 覆盖范围 | 是否经过 Host |
| --- | --- | --- | --- |
| **Bot Card / Question** | `byok-bot-collaboration` 与产品层 | 全部 runtime（会话级确认卡、用户输入提问） | 是（产品/协作层行与动作） |
| **ToolGate** | `byok_runtime::ToolGate` → `byok_device::executions::Tools` → `byok_kernel::device` | 仅限支持 `tool_gate: true` 的 runtime：内置 `pi`（`crates/byok-worker/src/pi.rs:110`）以及经 `Gateway` 挂载 `GatePermission`（`crates/byok-device/src/gateway/stdio.rs:102`、`crates/byok-device/src/toolsets.rs:712/765`）的 MCP 工具调用；`codex`/`claude` 等 CLI 原生内置工具因 `tool_gate: false`（`crates/byok-worker/src/cli.rs:253`）不经 `ToolGate` | 是（本 ADR 范围） |
| **RemoteApprover** | `crates/byok-device/src/gateway/remote.rs:95` | 仅桌面端本地交互（远端 streamable-http MCP 的 `AllowOnce` / `AlwaysAllow` / `Deny` 及设备端持久化 allowlist） | 否 |

### 2. 与 `byok_kernel::device` 的 `1 head + 16 queued` 对齐

1. 只有 `attempt::Phase::Running` 才允许产生与处理工具审批。
2. 设备本地保留 `1` 个队头和最多 `MAX_WAITING_APPROVALS = 16` 个排队请求，任意时刻只向 Host 暴露 `approvals.first()`（即 `0..=1` 个队头）。
3. **Host 裁决 `A1`**：Host 发出 `task.approve`/`task.reject` 后，设备在 `host_decided`（`device.rs:680`）向 `decided` 传入 `first = None`，因此**不发** `task.approval_resolved(A1)`，若队列中有 `A2` 则立即发 `task.await_approval(A2)`。
4. **设备本地裁决 `A1`**：设备执行 `device_decided`（`device.rs:684`），先发 `task.approval_resolved(A1)`，再为排队的 `A2` 发 `task.await_approval(A2)`。

### 3. Host 侧内核规则（`byok_kernel::approval`）

新增纯规则模块 `crates/byok-kernel/src/approval.rs`（仅依赖 `serde`、`thiserror`）：

- `HeadApproval` 五态：`Idle`、`Waiting { approval_id }`、`Decided { approval_id, verdict }`、`Resolved { approval_id, verdict }`、`Closed`。
- `Verdict`：`Approve`、`Reject { reason: Option<String> }`。
- `Command`：`Await { approval_id }`、`Decide { approval_id, verdict }`、`ResolveLocal { approval_id, verdict }`、`Close`。
- `Decision`：`Commit { next, send_verdict }`、`Replay`。
- `should_close(&Attempt) -> bool`、`decide(&Attempt, &HeadApproval, Command)`、`decide_with_history(...)`、`remember_settled(...)`。

关键不变量：

- `attempt.phase()` 仅在 `byok_kernel::approval` 内检查：`Offered`/`Claimed` 拒绝（`AttemptNotRunning`），`Cancelling`/`Settled` 对 `Await`/`Decide`/`ResolveLocal` 拒绝（`AttemptClosed`）且仅允许 `Close`。
- 在 `Running` 且 `Waiting { A1 }` 时：重复 `Await(A1)` 返回 `Replay`（HTTP 应答丢失重试，回 `SendOutcome::Duplicate`）；不同的 `Await(A2)` 返回 `AlreadyWaiting`（回 `StateConflict`）。
- 在 `Decided { A1, .. }` 或 `Resolved { A1, .. }` 时：重复 `Await(A1)` 返回 `Replay`；新的 `Await(A2)` 推进到 `Waiting { A2 }` 并把 `A1` 记入有界 FIFO 历史（`MAX_SETTLED_HISTORY = 128`），使更迟到的 `Await(A1)` 仍按 `Replay` 处理。
- 同权威重复裁决（`Decide` 对 `Decided`、`ResolveLocal` 对 `Resolved`）按完整 `Verdict` 比较：完全相同为 `Replay`，否则 `Conflict`。
- 跨权威比较（`Decide` 对 `Resolved`、`ResolveLocal` 对 `Decided`）按 `Verdict::same_decision`（仅比较允许/拒绝）对齐，因为 wire v9 的 `ApprovalResolved` 不带 `reason` 字段。

### 4. 竞态收敛

Host `Decide(A1, v1)` 与设备 `ResolveLocal(A1, v2)` 可能并发发生，两种到达顺序都必须收敛：

1. **`ResolveLocal(A1, v2)` 先到**：状态进入 `Resolved { A1, v2 }`。随后 `Host Decide(A1, v1)` 若极性相同则返回 `Replay` 且不投递消息；若极性相反则返回 `Conflict` 且不投递消息。
2. **`Host Decide(A1, v1)` 先到**：状态进入 `Decided { A1, v1 }` 并原子入队 `Mail::Row(A1)`。随后 `ResolveLocal(A1, v2)` 若极性相同则返回 `Replay`；若极性相反则提交 `Resolved { A1, v2 }`（以设备实际执行的裁决为准）并从待投递 `verdicts` 表移除 `A1`（尚未被设备轮询到的过期 `Mail::Row` 在 `events.rs` 直接跳过）。若过期 `task.approve`/`task.reject` 已发出，设备在 `device.rs:676` 以 `Refusal::NotWaiting` + `Acknowledge` 忽略并收敛。

### 5. 持久化、原子投递与确定性渲染

复用 `extension_rows`（`area = "approvals"`，`key = attempt_id`），仿照 `crates/byok-host/src/runs/homes.rs`：

- 行内保存 `head`、`history`（有界 `MAX_SETTLED_HISTORY = 128`）、`asked_at`、原始 `request` JSON（`Payload::from(ask).encode()`，`SealedAwaitApproval` 保持字节级不透明）以及 `verdicts`（有界 FIFO `MAX_VERDICT_RECORDS = 128`）。
- `byok_host::runs::Runs::pending_approval` 按 `run.attempt()` 读取行，仅在队头为 `Waiting` 时返回 `PendingApproval`。
- `byok_host::runs::Runs::decide_approval` 经 `byok_kernel::approval` 校验后，调用 `byok_store::runs::tell` 在**同一事务**内更新 `approvals` 行并写入 `Mail::Row { area: "approvals", key: attempt_id, version: approval_id }`（仅在 `send_verdict == true` 时写入）。
- `verdicts` 按 `approval_id` 保存 `verdict` 和 `decided_at`，即使 `A2` 覆盖了 `head`，`events.rs` 仍按 `Mail::Row.version` 确定性渲染 `task.approve`/`task.reject`（`Header.id` 由 `secret::uuid_of` 基于租户、设备、`attempt_id`、`approval_id` 派生，`ts` 取 `decided_at`，`task_id = Some(attempt_id)`，`seq = Some(delivery.seq)`），保证轮询重试字节一致。
- `messages.rs` 收到 `TaskAwaitApproval` 或 `TaskApprovalResolved` 并在提交成功后调用 `self.live.changed(&device.tenant, run)` 唤醒 `Watch`。

### 6. 取消、吊销与终态的原子关闭

在 `crates/byok-host/src/runs.rs` 的 `Together::join` 中，凡是 `change.attempt` 为 `Some(next)` 且 `byok_kernel::approval::should_close(&next)` 为 `true`，在同一提交事务内调用 `approval::decide(&next, &state, Command::Close)` 并写入 `Closed` 行（同时清空 `request`、`asked_at`、`history`、`verdicts`）。

当该 attempt 尚无 `approvals` 行时，`Idle + Close` 仍会写入一行极小的 `Closed` 墓碑（`expected: None`）。这样并发的 `await_approval(A1)`（同样以 `expected: None` 写入）在 SQLite 和 Postgres 上都必然撞上 `StoreError::Conflict` 并重试看到 `Cancelling`/`Settled`，从根上消除“在已取消的 attempt 上残留幽灵 `PendingApproval`”的竞态窗口。`events.rs` 看到 `head.is_closed()` 时跳过尚未投递的 `Mail::Row` 并推进游标，与 `Message::Offer` 在取消后的处理一致。

## 没有选

- **修改 `byok-store` 新增 `approvals` 表与升级 `Format::version = 9`**：现有 `extension_rows` + `runs::tell` + `Together::join` 已提供跨 SQLite/Postgres 的严格乐观并发与同事务消息投递，升级 schema 版本没有额外收益。
- **只在存在打开审批行时关闭**：无行时 `await_approval` 与 `cancel`/`retire`/`settle` 之间没有共享版本号，在 Postgres/SQLite 上都会留下并发窗口。
- **在 Host 侧只保留单个最新裁决而不保留 `verdicts` 映射**：如果 `Host Decide(A1)` 后设备在轮询到 `A1` 前已本地裁决 `A1` 并推进到 `A2`，`events.rs` 将无法确定性渲染 `Mail::Row(A1)`。

## 代价与限制

- 每个进入 `Cancelling`/`Settled` 的 attempt 会多写一行极小的 `Closed` 墓碑。
- `history` 与 `verdicts` 各有上限 `128`：单次 attempt 上若有超过 `128` 次连续审批且未轮询，最老记录按 FIFO 淘汰（`events.rs` 对被淘汰的 `Mail::Row` 返回 `Ok(None)` 避免卡死游标）。
- 仅覆盖 `tool_gate: true` 的工具调用；`codex`/`claude` 原生内置工具和 `RemoteApprover` 不经 Host 审批。
