# ADR-0021 Unified Outbox、三维输出决策与线程 `WorkingState`

状态：已批准（owner，2026-12-26），代码已合入。对应 [ADR-0020](0020-chief-outbox-routing-and-memory.md) 的首期工作包 `P1–P3`。

遵守 [docs/spec.md](../spec.md) `I1–I12`、[architecture.toml](../../architecture.toml) 依赖方向与 [ADR-0008](0008-bot-collaboration-crate.md)、[ADR-0010](0010-postgres-store.md)、[ADR-0019](0019-host-head-tool-approval.md)。

## 1. 硬边界

1. **不升级存储格式与线协议**：保持 `byok-store` `Format::version = 8` 与 `byok-wire` v9。所有新增记录复用 `extension_rows`、`Place` 索引与 `RunStore::commit_runs`。
2. **保持单向依赖与 WASM 兼容**：`byok-kernel`、`byok-store`、`byok-host`、`byok-bot-collaboration` 均保持 `wasm = true`；`byok-host` 不认识 Bot、Outbox 或 `Delivery`。
3. **不存业务正文副本**：Outbox 只保存路由、注意力级别、状态与单调变更序号，正文仍以 `Answer`、`Card`、`Question`、`Thread` 与 `ADR-0019` `approvals` 行作为唯一权威。
4. **SDK 不引入产品群组概念**：`byok-bot-collaboration` 不出现 `Group` 或 `Topic` 类型，仅通过正交枚举 `Audience` 接收产品层表达的协同语境。
5. **不破坏 `I12`**：`WorkingState` 仅在 `Plan::Fresh` 的新原生 Session 首条用户消息前注入，绝不改动 `introduction`、`Opening::digest` 或工具定义。

---

## 2. `P1`：三维正交输出决策

在 `crates/byok-bot-collaboration/src/rules/messaging.rs` 中，将对人输出拆分为三个正交维度（纯函数，不碰 I/O），取代“只要 `thread.is_main()` 就无条件产出 `Content::Answer`”的现有规则：

- **`Audience`**（入站时持久化在 `Turn` / `Root`，产品层写入；直聊默认 `DirectOwner`）：
  - `DirectOwner`：用户直接与该 Bot 对话。
  - `Coordinated { is_lead: bool }`：多 Bot 协同语境（如 BBS 事项）；`is_lead = true` 表示当前 Bot 对该事项负最终交付责任。
- **`Attention`**（事件本身的重要程度）：
  - `L0`：静默记录（Worker 进度、普通协同专家回复、Dream 维护回执）。仅写业务行，**不进入 Outbox、不触碰 `bot.outbox_head`、不产生 `Delivery`**。
  - `L1`：可见但非紧急（直聊常规答复、`Coordinated { is_lead: true }` 的最终汇总回复、非紧急阶段完成）。
  - `L2`：需用户关注或介入（待回答 `Question`、待确认 `Card`、`ToolGate` 队头工具审批、不可恢复 `Failed`、线程 `Blocked`）。
- **`DeliveryPolicy`**（是否以及如何投递，与 `Attention` 解耦）：
  - `InSessionReply`：存在未过期的 `Route::Reply` 时原路回复该渠道会话。
  - `ProactivePush`：无可用 `Route::Reply` 但用户启用了主动推送（`Route::Push`）时外推。
  - `RecordOnly`：仅入 Outbox 供客户端读取，不发外部渠道消息。

### 判定矩阵

| 场景 | `Audience` | `Attention` | 存在有效 `Route::Reply` | 无 `Route::Reply`（有 `Route::Push`） |
| --- | --- | --- | --- | --- |
| 常规成功回复（主线程） | `DirectOwner` | `L1` | `InSessionReply` | `RecordOnly`（产品开启完成推送除外） |
| 常规成功回复（主线程） | `Coordinated { is_lead: true }` | `L1` | `InSessionReply` | `ProactivePush`（按用户偏好） |
| 常规成功回复（主线程） | `Coordinated { is_lead: false }` | `L0` | `RecordOnly`（不入 Outbox） | `RecordOnly`（不入 Outbox） |
| Dream 维护回合文本 | 任意 | `L0` | `RecordOnly`（不入 Outbox） | `RecordOnly`（不入 Outbox） |
| `Question` / `Card` / `ToolGate` / `Blocked` / 不可恢复 `Failed` | 任意 | `L2` | `InSessionReply` | `ProactivePush` |

注：当用户当前在桌面端/移动端前台聚焦该会话时，产品层可按终端在线态抑制重复的手机 `ProactivePush`，但 Outbox 条目与 `change_seq` 照常提交，确保跨端状态一致。

---

## 3. 非回合结束的 `L2` 触发点与跨 crate 同事务机制

现有 `messaging::queue` 仅在回合结束时执行（`crates/byok-bot-collaboration/src/turns/ear.rs:511`），漏掉了线程阻塞与 `byok-host` `ToolGate` 队头工具审批。按以下两个机制补齐：

### 3.1 线程阻塞（`BudgetExhausted` / `NoOffer`）

1. 扩展 `rules/messaging.rs:182-186` 的 `Waits`（与 `views.rs:94-96` 的 `Listed::NeedsYou` 口径对齐）：
   - `Waits::Question`
   - `Waits::Card`
   - `Waits::ToolApproval`
   - `Waits::Blocked(BlockKind)`（`BudgetExhausted`、`NoOffer`）
   - `Waits::Failed`（不可恢复回合失败）
2. 触发事务：在 `Command::Start` 命中 `root.exhausted`（`rules/mod.rs:751-754`）与 `Command::Block`（`rules/mod.rs:782-792`）提交的同一事务中，写入 `L2` Outbox 条目与对应 `Delivery`（幂等键按 `(thread_id, root_id, block_kind)` 派生，重复重试不产生双倍提醒）。
3. 解除事务：在 `SetLimits`、`Retarget`、`next.unblock()`（`rules/mod.rs:755-760`）、`Withdraw`、`CancelTurn`、`CloseThread` 消除阻塞的同一事务中，将该 Outbox 条目迁移至 `Resolved`（或 `Superseded`）并撤销关联未发 `Delivery`。

### 3.2 `byok-host` `ToolGate` 队头工具审批（对接 `ADR-0019`）

`byok-host` 不能依赖 `byok-bot-collaboration`（`architecture.toml`），仿照现有 `Follower::home`（`crates/byok-host/src/runs.rs:78` 与 `crates/byok-host/src/runs/homes.rs:455`）增加零侵入的同事务钩子：

1. 在 `byok_store::runs` 新增 `tell_with(store, tenant, installation, row, version, checks, extra_rows)`，与现有 `tell`（`crates/byok-store/src/runs.rs:425`）共用 `Commit::new`，使审批行、设备 `Mail::Row` 和协作层 Outbox/`Delivery` 行在同一个 `commit_runs` 事务中提交（`I4`）。
2. 在 `byok_host::runs::Follower` 增加带默认空实现的方法：
   ```rust
   async fn approval(
       &self,
       _store: &dyn RunStore,
       _tenant: &TenantId,
       _attempt: &AttemptId,
       _event: ApprovalEvent<'_>,
       _now: u64,
   ) -> Result<Added, StoreError> {
       Ok(Added::default())
   }
   ```
   其中 `ApprovalEvent` 覆盖 `Waiting { approval_id, asked_at }`、`Decided { approval_id }`、`ResolvedLocal { approval_id }`、`Closed`。
3. `crates/byok-host/src/runs/approvals.rs` 的 `await_approval`、`decide_approval`、`resolve_approval_local` 与 `closing` 各自合并 `self.follower.approval(...)` 返回的 `checks` 与 `rows`：
   - 不接入 Bot 协作的产品（如 Salesko）沿用默认空实现，零行为变化；
   - 接入 `byok-bot-collaboration` 的 Host 在 `Waiting` 时同事务写入 `L2` Outbox 条目（`subject = ToolApproval { attempt, approval_id }`）及对应 `Delivery`；在 `Decided` / `ResolvedLocal` / `Closed` 时同事务迁移至 `Resolved`（`Closed` 为 `Superseded`）并撤销关联未发 `Delivery`。
4. 若 `decide_approval` 在 `commit_runs` 前因乐观锁冲突重试，重新调用 `follower.approval` 读取最新状态，与现有 `Follower::follow` / `Follower::home` 契约一致。

---

## 4. `P2`：Unified Outbox 存储、单调变更游标与撤销收敛

### 4.1 两类持久化行（`extension_rows`）

- **`bot.outbox_head`（`key = owner_id`）**：
  - 公开字段为 `owner: PersonId`、`next_seq: u64`。存储层另记归档进度 `through` 和下一次维护时间 `next_scan`。
  - 仅在 `L1 / L2` 条目首次写入或状态迁移时，以 `expected: Some(revision)` 在同一事务递增 `next_seq`（`L0` 不读写此行）。
  - 依据 [ADR-0010](0010-postgres-store.md) §4–§5，该行锁至事务提交为止，保证 SQLite 与 Postgres 上的 `change_seq` 无空洞且严格按提交顺序可见；**严禁使用裸数据库 `SEQUENCE`**，防止先拿小号的事务后提交导致客户端游标永久跳过。
  - 多个 `OutboxItem` 在同一事务变更时，每个条目各取一个递增 `change_seq`，`bot.outbox_head` 只写一次。
- **`bot.outbox_item`（`key = subject_key`）**：
  - 字段：`subject: Subject`（`Answer { turn }` | `Question { question }` | `Card { card }` | `ToolApproval { attempt, approval_id }` | `Blocked { thread, root, kind }` | `Failed { turn }` | `Review { thread, result }`）、`owner: PersonId`、`bot: BotId`、`thread: ThreadId`、`audience: Audience`、`attention: Attention`、`state: OutboxState`、`created_seq: u64`、`change_seq: u64`、`created_at: u64`、`updated_at: u64`。
  - 索引 `Place`：
    1. `Place { index: "owner_seq", group: owner_id, at: change_seq }`：**每次状态迁移分配新的 `change_seq` 并原子替换该索引位置**，彻底解决原地修改 `state` 导致另一台设备请求 `seq > cursor` 漏收 `Open -> Seen | Resolved | Superseded` 的问题，同时保持总行数按主题有界。
    2. `Place { index: "owner_open", group: owner_id, at: created_at }`：仅在 `state == Open` 时保留，供桌面角标、托盘与移动端待办页 O(1) 读取活跃项，无需全表扫历史。
    3. 可选唤醒时间：`OutboxState::Deferred { until }` 时写入 `wake = Some(until)`，到期未处理时由 Host 定时驱动推进新 `change_seq` 回到 `Open`。

客户端按 `owner_seq` 从 `cursor`（不含）向后分页读取。读取索引和数据行前后核对该 owner 的 `bot.outbox_head` revision。revision 有变化就从原游标重读，避免刚移到后页的条目使游标跳过本页之后的其他条目。返回的 `next_cursor` 取该页扫描到的最后一个索引序号。首次拉取时以最新快照建立 `cursor`，不把历史已终态事项当作新通知弹出；桌面端彻底移除 `asksSeen` / `finishedSeen` 进程内差分逻辑。

#### 终态归档和增量清理

业务终态和渠道送达是两件事。只有 `Resolved`、`Superseded` 可以在最后一次变更满 `Keep` 后归档。默认保留 7 天，`Turns` 使用 Host 配置的更长保留期。未读、已读、推迟的事项都保持原状。归档不改 `Delivery`，等待送达、结果未知、等待撤回的消息仍由渠道处理。

每个租户内按 owner 独立推进。`advance` 每轮最多处理 4 个到期 owner，每个最多检查 64 个主题。维护游标只越过已归档或仍活跃的事项。活跃事项以后进入终态时会取得新序号。尚未到期的终态会安排下一次唤醒，整页处理后仍有积压则立即续排。已有 owner 若没有维护进度，在下一次 Outbox 状态变更时开始安排扫描。静默期间不全表回填。

归档在原主题键上把具名 JSON 记录压缩为同一结构的有序字段序列，保留身份、路由、终态、创建和变更信息。字段顺序属于持久化契约。终态只在 `owner_seq` 中供历史和离线同步读取，沿用 `sync` 的分页契约。原行版本和 owner 头版本一起校验，压缩、清理索引、维护进度同事务提交。归档不分配新序号，重开仍保留最初的创建序号。

客户端读取游标不代表所有设备都已确认。`RunStore` 也不允许删除后复用同一行的版本号。因此这里回收冗余存储并保留每个主题的一条最新记录，不承诺按天删除历史或限制主题总数。若将来要彻底删除，须先定义设备确认水位、过期离线端的全量重建和不可复用的去重凭据。

### 4.2 状态区分与撤销触发条件

严格区分三个事实，禁止互相替代：

1. **已投递（`Delivery` 状态）**：外部渠道是否送达。
2. **已读（`OutboxState::Seen`）**：用户看过这条可见信息，不代表已批准或已解决。
3. **已处理 / 失效（`OutboxState::Resolved | Superseded`）**：待办不再等待用户。

精确状态迁移触发点：

| 业务事件 | Outbox 迁移 | 约束说明 |
| --- | --- | --- |
| `Card` / `Question` 创建 | `-> Open (L2)` | 同事务入队 |
| **`Ask::is_pending()` 从 `true` 变为 `false`**（`crates/byok-bot-collaboration/src/rules/ask.rs:43-48`） | `-> Resolved` | **严禁等到 `CardEnd`**：`Proposal::Action` 批准进入 `Step::Approved`（`rules/card.rs:370`）即应立刻撤销待审批提醒，避免最长 15 分钟动作执行期内继续催促 |
| `Card` / `Question` 过期或回合取消 | `-> Superseded` | 同事务撤销未发 `Delivery` |
| `ReviewThread`（`rules/mod.rs:274`）之 `Close` / `Park` / `Resume` | `-> Resolved` | 结束待审阅提醒 |
| `ReviewThread` 之 `Later` | `-> Deferred { until }` | 暂缓提醒（非永久结案），到期后分配新 `change_seq` 回到 `Open` |
| `ToolGate` `Decided` / `ResolvedLocal` / `Closed` | `-> Resolved` / `Superseded` | 经 `Follower::approval` 同事务提交 |
| 线程阻塞解除 / `Withdraw` / `CancelTurn` / `CloseThread` | `-> Resolved` / `Superseded` | 同事务提交 |

### 4.3 第三方 IM `Delivery` 的三态诚实保证

在 `crates/byok-bot-collaboration/src/rules/messaging.rs` 与 `messaging/out.rs` 上扩展取消语义，不伪造无法兑现的平台承诺：

| `Delivery` 状态 | 撤销发生时的系统行为与保证 |
| --- | --- |
| 尚未发送（`Waiting`） | 同事务置为 `State::Superseded { at }`；`Messaging::due` 与 `Messaging::send` 跳过，**保证绝不再发出** |
| 正在发送（`Sending`，`SEND_MS = 15_000` 在途） | 置取消标记（`superseded_at: Some(at)`）；若平台回调返回失败/拒收，直接收敛为 `Superseded` **不重试**；若平台回调返回已接受与 `message_id`，转入下一行处理 |
| 平台已接受（`Arrived`） | 有平台消息 ID 时，已处理标记和撤回的唤醒时间一起提交。渠道调度器通过现有 Action 领取一次撤回尝试，适配器支持时才调用平台。投递历史始终保留，第三方平台可能仍然显示原通知 |

---

## 5. `P3`：线程级 `WorkingState` 工作账本

### 5.1 存储结构与预算

复用 `extension_rows`：

- `area = "bot.working_state"`，`key = thread_id`。
- 字节上限：**`MAX_WORKING_STATE_BYTES = 4 * 1024`（4 KiB UTF-8 字节）**，按 UTF-8 字节而非字符计数，避免中文 3 字节/字符膨胀。
- 字段（全部有界且可确定性序列化）：
  - `goal: String`：当前任务目标（单句）。
  - `completed: Vec<String>`：已完成的里程碑。
  - `pending: Vec<String>`：尚未完成的步骤或等待项。
  - `constraints: Vec<String>`：用户纠正与硬约束（优先级最高，截断时不得优先丢弃）。
  - `artifacts: Vec<String>`：关键产物、Topic 或文档引用。
  - `updated_turn: TurnId`、`updated_at: u64`。

### 5.2 零额外调用更新与 `I12` 注入边界

- **更新时机**。本轮可在 `bot-turn-outcome.v4` 中提交完整的 `working_state` 快照。省略时保留上一份，提交时随 `Command::End` 一起替换。结构或空白文本未通过 offer 的校验会拒绝整份结果。通过后再由协作规则检查内容和序列化后的 4 KiB UTF-8 上限，违规只拒绝本次状态更新并保留旧值。
- **注入位置**。`Plan::Fresh` 将状态作为带来源标记的数据放在 `history(earlier)` 之前。`Plan::Resume` 不注入。状态值不参与 `Opening::digest`。工具或结果 schema 变更须重新计算 opening，不能在原会话中途替换（I12）。

### 5.3 生命周期边界（区分故障恢复与主动清空）

| 事件 | `WorkingState` 处理 |
| --- | --- |
| `Retarget`（切换账号、切换模型） | **保留**（新 Session 通过 `Plan::Fresh` 恢复） |
| `session_lost`（设备丢失原生 Session） | **保留**（新 Session 通过 `Plan::Fresh` 恢复） |
| 上下文压缩换段 | **保留**（新 Session 通过 `Plan::Fresh` 恢复） |
| 用户主动 `ClearContext`（`Thread::clear`，`crates/byok-bot-collaboration/src/rules/thread.rs:960`） | **同一事务彻底删除**，防止已清空的旧目标和约束幽灵复生 |
| 用户显式要求删除相关记忆 | 产品/工具清除受影响字段或整条 `WorkingState`，并使后续派生摘要同步失效 |

---

## 6. 测试要求

1. **`rules` 纯函数穷举测试**：
   - `Audience × Attention × Route × TurnKind` 全组合判定矩阵；
   - `Card` `Pending -> Approved -> Acting -> CardEnd` 转换在 `Approved` 瞬间（`Ask::is_pending()` 变为 `false`）立即产生撤销语义；
   - `ReviewThread` 全部四分支（`Close` / `Park` / `Resume` / `Later`）与 `Deferred` 到期回到 `Open`；
   - `Delivery` 三态（`Waiting` / `Sending` / `Sent`）与取消竞态收敛；
   - `WorkingState` 在 `Retarget` / `session_lost` 保留、在 `ClearContext` 清空、超 `4 KiB` 拒收且保旧值。
2. **双后端 store 一致性测试（`crates/byok-store/tests`）**：
   - SQLite 与 Postgres 上并发提交多个 `bot.outbox_item` 变更时，`bot.outbox_head.next_seq` 锁行串行化，客户端以任意 `cursor` 分页读取不漏任何状态变更（包括 `Open -> Seen -> Resolved`）；
   - `tell_with` 与 `Follower::approval` 原子提交：注入冲突后重试不产生孤儿 Outbox 行或双倍 `Delivery`；
   - `Command::Start` 预算耗尽 / `Command::Block` 与 `OutboxItem` 同事务提交且按 `(thread, root, block_kind)` 幂等。

---

## 7. 没有选

- **在 `bot.outbox_item` 原地更新 `state` 并只保留创建时 `seq`**：客户端按 `seq > cursor` 增量拉取时会永久错过 `Open -> Seen | Resolved | Superseded`，无法保证跨端收起一致。
- **使用数据库原生 `SEQUENCE` 分配 `change_seq`**：违反 [ADR-0010](0010-postgres-store.md) §5，并发事务提交乱序会导致客户端跳过晚提交的小号变更。
- **额外追加一张只增不减的 `bot.outbox_event` 历史表作为主同步源**：相比原地更新 `bot.outbox_item` 并迁移 `owner_seq` 索引位置，会无界膨胀行数且需要额外垃圾回收；而状态变更在 `owner_seq` 原子移位既保证不漏最新状态，又将行数严格限制为活跃与近期主题数。
- **让 `byok-host` 直接依赖 `byok-bot-collaboration` 以处理 `ToolGate` 通知**：违反 `architecture.toml` 分层边界，且会拖累不启用 Bot 的下游。
- **在 `CardEnd` 时才撤销审批提醒**：动作执行期可达十数分钟，用户在手机批准后仍会被重复催促。
- **在 `ClearContext` 时保留 `WorkingState`**：违背用户主动清空上下文的明确预期。

---

## 8. 代价与限制

- 同一 `owner` 的所有 `L1 / L2` Outbox 变更需串行争用 `bot.outbox_head` 行锁；单用户场景下并发极低，`L0` 不触碰该行，吞吐影响可忽略。
- `owner_seq` 原子移位保留每个主题的最新状态变更，不保留同一主题的完整历史审计流水（若客户端长期离线，直接收到最新终态 `Resolved`，这对跨端收敛恰恰更高效）。
- 第三方 IM 对已接受消息（`Sent`）不保证物理撤回，前端/适配器需按各平台能力诚实呈现。
- `working_state` 只在声明该字段的 offer 中有效。Rust 和 TS `@byok-sdk/protocol` 0.57.0 都按本次 offer 冻结的 schema 校验，再运行 v4 的通用规则。旧 schema 继续拒绝额外字段。切换到未知的 `bot-turn-outcome.v5` 会被现有设备拒绝。这项扩展无需改变 wire v9，也不要求设备接受未知字段。
