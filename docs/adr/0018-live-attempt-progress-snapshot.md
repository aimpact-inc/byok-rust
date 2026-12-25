# ADR-0018 Live 进度快照按 AttemptId 隔离并设全局 LRU 上限

[spec.md](../spec.md) · [architecture.md](../architecture.md) · [ADR-0014](0014-salesko-native-host.md)

## 背景

`task.progress` 不落库，只在 `byok-host` 的 `Live` 中转发给当前进程里的 `Watch`。此前没有短期快照：产品端的 SSE 或 `Watch` 在任务中途断开重连、或者在首个进度发出之后才打开时，只能收到 `Seen::Run` 和重连之后的增量事件，此前已经发出的最近进度和最新的 `todo_progress` 状态会丢失。

## 决定

在 `byok-host` 进程内的 `Live` 中增加有界内存快照缓存，仍不写入数据库：

1. **按 `(TenantId, RunId)` 建键，只保留一个活跃 `AttemptId`**：
   - 每个 `(TenantId, RunId)` 最多保存一份 `AttemptId` 的缓冲。
   - 收到同一个 Run 的另一个 `AttemptId` 的进度（Run 重试）时，立即淘汰旧 `AttemptId` 的整个缓冲，禁止旧 attempt 的进度混入新 attempt。
   - `Watch` 建连或刷新时，若观察到 `run.conclusion().is_some()`，立即移除该 `(TenantId, RunId)` 的快照；若观察到 `run.attempt()` 已变化且快照里的 `AttemptId` 属于 `run.attempts()` 中的旧尝试，同样立即移除（避免滞后读库误删更新的 attempt 快照）。
2. **单 attempt 环形缓冲上限**：
   - 最多保留最近 `16` 条 `(size, Arc<Step>)` 记录，且 wire 字节数（取 `envelope.payload().len()`）不超过 `64 KiB`（同时受进程上限截断）。
   - 按 `seq <= last_seq` 去重，与 `Waiting::push` 一致。
   - 被环形缓冲挤出的更早条目累加到该 attempt 的 `dropped: u64` 计数。
3. **进程级字节上限与 LRU 淘汰**：
   - 在 `byok_host::http::Settings` 新增 `live_snapshot_bytes: usize`，默认为 `Live::DEFAULT_SNAPSHOT_BYTES`（`16 MiB`）；同时提供 `Live::with_snapshot_bytes(usize)`。
   - 所有 `(TenantId, RunId)` 快照的合计 wire 字节数严格不超过 `live_snapshot_bytes`。写入新步骤更新该键的 LRU 顺序，超限时按最久未写入整条淘汰 `(TenantId, RunId)` 快照。
   - 单条步骤或单一快照自身超过 `live_snapshot_bytes` 时，不保留该超限内容，不破坏总字节不变量，也不因此无谓清空其他租户或 Run 的快照。
4. **明文 `todo_progress` 保留与密文不透明（I10）**：
   - `Progress::Plain`：复用 `byok-wire::v9::event::is_readable_todo_result` 与 `HARNESS_TODO_TOOLS` 检查 `ReceivedEvent`（`Unrecognized` 忽略），单独保留最新一次可读的 harness todo 调用结果（Pi `todo` 只保留结果步骤；`TodoWrite` / `update_plan` 若匹配的 `ToolUse` 仍在当前步骤或当前 16 条窗口中，一并保留原步骤而不改写 `seq` 或载荷）。可读的空列表清除也会覆盖旧快照；若新 todo 自身超过预算则清空旧 todo，避免保留已过期进度。
   - 保留的 `todo_progress` 计入该 attempt 的 `64 KiB` 字节预算；如果其 `seq` 仍在 16 条环形窗口内，既不重复计字节，也不重复回放。
   - `Progress::Sealed`：绝不解析或检查密文（[I10](../spec.md)），仅按不透明 `Step` 与 `seq` 进入 16 条 / `64 KiB` 环形缓冲，不做 `todo_progress` 单独保留。
5. **重连回放与现有 SSE 协议兼容**：
   - `App::watch` 附加新的 `Watch` 时，若快照的 `AttemptId` 与当前 `run.attempt()` 一致，则在持锁期间将快照种子写入该 `Watch` 的 `Waiting` 队列，同时把 `Waiting::last` 设为快照的 `last_seq`，保证后续实时步骤无缝衔接且不重复 `seq`。
   - `Watch::next()` 先发出 `Seen::Run`（`Shown::Nothing -> Last`），随后依次发出 `Seen::Missed(dropped)`（若 `dropped > 0`，复用既有 `event: missed`）、被环形窗口挤出但仍保留的 `todo_progress` 原步骤、环形窗口内的最近步骤，最后无缝继续实时 `Seen::Step`。

## 非持久性与客户端重同步

该缓存纯属单进程内存，**不承诺跨 Host 重启或跨实例切换持久化**：

- Host 重启、滚动发版、或负载均衡将设备与产品端路由到不同 Host 实例时，内存快照会丢失（参见 [ADR-0014](0014-salesko-native-host.md)）。
- 快照缺失、被 `live_snapshot_bytes` LRU 淘汰、或收到 `Seen::Missed` / `event: missed` 时，客户端以 `Seen::Run` 作为持久状态锚点，并通过产品的 `Views` 查询接口重同步权威状态；需要完整历史进度的产品仍应自行持久化。

## 权衡与不做

- **不写库**：避免高频 `task.progress` 触发写放大，保持 `Live` 在单次进度上报时零数据库写入。
- **不合成事件或篡改 `seq`**：跨步骤的 `TodoWrite` / `update_plan` 若需回放 `ToolUse`，原样回放原 `Step`，保证 wire 上的 `seq` 和载荷与设备发出的字节一致；若 `ToolUse` 在 `ToolResult` 到达前已被挤出 16 条窗口，则不单独维护无界 pending 表，保留上一份有效的 `todo_progress`。
- **不做多进程共享缓存**：不在本决策中引入 Redis 或 Relay；进程间仍只依赖数据库状态通知和客户端重同步。

## 验证

由 `crates/byok-host/tests/live.rs` 覆盖：

- 中途断线重连回放且与后续实时步骤不重复 `seq`；
- Run 重试切换 `AttemptId` 后旧 attempt 快照立即隔离/淘汰；
- `16` 条与 `64 KiB` 窗口淘汰、`Seen::Missed` 计数、`PlainProgress` `todo_progress` 保留（含窗口内不重复、跨步 `TodoWrite` 配对、空列表清除）；
- 跨多租户与多 Run 的 `live_snapshot_bytes` 全局 LRU 淘汰与超限单条不缓存；
- 终态（`run.conclusion().is_some()`）清理快照；
- `SealedProgress` 密文不透明且不触发 `todo_progress` 特留。
