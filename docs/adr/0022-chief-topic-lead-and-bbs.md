# ADR-0022 可选 `Chief Role`、`Topic Lead` 直接交付与有界 BBS 态势投影

状态：已批准（owner，2026-12-26）。对应 [ADR-0020](0020-chief-outbox-routing-and-memory.md) 的工作包 `P4`，由产品仓实现，本仓只提供配套接口。

遵守 [docs/spec.md](../spec.md) `I1–I12`、[architecture.toml](../../architecture.toml) 依赖方向与 [ADR-0006](0006-sdk-and-product-boundary.md)、[ADR-0008](0008-bot-collaboration-crate.md)、[ADR-0020](0020-chief-outbox-routing-and-memory.md)、[ADR-0021](0021-unified-outbox-and-working-state.md)。

## 1. 问题与背景

多 Bot 协作在产品层（参考 AiphaBee `desktop/src/host/groups/service.ts` 与 `desktop/src/host/groups/synthesis.ts`）以共享黑板（Group / Topic）承载，而 `byok-bot-collaboration` 按 [ADR-0008](0008-bot-collaboration-crate.md) 不感知 Group、Topic 或 Chief。现有实现仍有三项结构缺口：

1. **缺乏可指派的全局协调角色**：AiphaBee `service.ts:91-94` 以“最早创建的未归档 Bot”充当隐式 `mainBotId()`，没有显式可指派、可关闭的 `Chief Role`；无多 Bot 协同的产品也不应被迫挂载总管单点。
2. **汇总冗余与轮询开销**：若每个 Topic 完成后都强制经总管转述一次，既多花一轮模型调用与等待延迟，也容易丢失领域 Bot 的一手证据；反之若靠总管向各专家发 `@分管家` 问询全局进度，则会引发无效回合放大与刷屏。
3. **缺少有界态势注入与快照水位**：没有确定性差量预算和只读查询工具时，全局协调要么把整块黑板全量塞进上下文（浪费 Token 并破坏 `I12` 前缀缓存），要么在并发写入窗口内推进水位导致事件被永久跳过。

注：按 `AGENTS.md` 第 9 条，AiphaBee TS 代码仅作行为证据，不作结构范本。本 ADR 落定产品协调层与 SDK 契约的硬边界、数据结构、状态迁移与测试要求。

## 2. 硬边界

1. **SDK 不引入 `Group`、`Topic` 或 `Chief` 概念**：`byok-kernel`、`byok-store`、`byok-host`、`byok-bot-collaboration` 均不新增群组、话题或总管表/枚举，保持 `wasm = true`（`architecture.toml`）。协同语境继续只通过 [ADR-0021](0021-unified-outbox-and-working-state.md) §2 的 `Audience::{DirectOwner, Coordinated { is_lead: bool }}` 传递。
2. **零轮询态势感知**：严禁为了查询全局进度向专家 Bot 发送 `@分管家` 问询消息或自动唤醒休眠 Bot。态势更新由产品 Host 确定性读取 BBS 存储状态生成。
3. **严守 `I12` 缓存前缀稳定**：BBS 态势差量作为独立数据块附在当轮模型输入末尾，排在用户原话后面。原始 `Source::Owner`、`Message.text`、`introduction`、`Opening::digest` 和工具定义保持原样。
4. **权限不提升**：专家 Bot 通过 BBS 转发或 `@` 调用的回合继续沿用 `Authority::Bot` 上限（对齐 `crates/byok-bot-collaboration/src/rules/deed.rs:267`），绝不伪装为 `Source::Owner`。单帖 Bot 间转发上限延续 `BOT_CALLS_PER_POST = 2`（行为参考 `service.ts:29`），Topic 自动归档窗口参考 `TOPIC_STALE_DAYS = 14`（`service.ts:31`）。
5. **不改变存储格式与线协议**：保持 `byok-store` `Format::version = 8` 与 `byok-wire` v9。BBS 实体与 `chief_cursor` 由产品 Host 存储管理（或经独立产品命名空间表维护）。

## 3. 决定

### 3.1 角色模型与可选 `Chief Role`

产品层定义三类业务角色（全部是产品表上的可指派属性，不改 Bot 身份或 SDK 枚举）：

```rust
// 产品协调层模型（非 byok-bot-collaboration 类型）
pub struct ChiefAssignment {
    pub tenant: TenantId,
    pub scope: BoardScope,          // 全局或单个 Group
    pub bot_id: Option<BotId>,      // None 表示该产品/空间不启用总管
    pub revision: u64,              // 乐观并发版本号
    pub assigned_by: PersonId,
    pub assigned_at: u64,
}
```

| 角色 | 归属与指派规则 | `Audience` 映射 | 对人交付权 |
| --- | --- | --- | --- |
| `Chief` | 可选；用户显式指定 `bot_id: Some(id)`，可随时改派或设为 `None`（不依赖“最早创建 Bot”隐式假设） | 全局问询为 `DirectOwner`；跨 Topic 仲裁为 `Coordinated { is_lead: true }` | 跨事项汇总、冲突仲裁与全局进度回答 |
| `Topic Lead` | 单个 Topic 必填唯一负责人；默认取首帖 `targets[0]`（行为证据：`synthesis.ts:175-183`），用户或 `Chief` 可按 `revision` 改派 | `Coordinated { is_lead: true }` | 单领域事项满足完成条件后**直接结案交付**（经 ADR-0021 产出 `L1`），无需 `Chief` 再跑一轮复述 |
| `Specialist` | 参与该 Topic 的其余 Bot | `Coordinated { is_lead: false }` | 默认仅向 BBS 与 `Topic Lead` 输出（ADR-0021 判 `L0`，不入 Outbox、不打扰用户） |

改派 `Chief` 时不迁移旧 Bot 的原生 Session，也不清空既有 Topic；新 `Chief` 的 `chief_cursor` 从 `0` 或 owner 选定的起点建立（默认从当前 `latest_seq` 建基线，避免把历史已结案事项当作未读洪峰推送）。

### 3.2 `Topic Lead` 直接交付与可选独立核验

单领域事项（仅一个工作 Bot，或所有参与专家均已回报且 `Topic Lead` 完成综合）遵守以下交付规则：

1. **直接交付**：`Topic Lead` 在最终回合以 `Audience::Coordinated { is_lead: true }` 收口，按 [ADR-0021](0021-unified-outbox-and-working-state.md) §2 产出 `L1` Outbox 项，直接返回原会话或按用户偏好通知。产品 Host **不得**默认再转发给 `Chief` 做二次转述。
   - 派工时记录 Topic、接单 Bot 和 Lead `revision`。交付事务核对当前 Lead 及版本，按同一结案 ID 幂等提交。SDK 使用通用事务检查。
   - 改派后，旧回合完成时仅保留 BBS 证据。交付与改派竞争时以事务提交顺序为准，已提交交付作为历史保留。
2. **需要 `Chief` 介入的唯一触发集合**：
   - 用户直接向 `Chief` 发问（跨 Topic 进度、优先级、总览）；
   - 两个或以上 Topic 存在显式依赖或结论冲突；
   - `Topic Lead` 已归档/不可用且未完成改派；
   - 用户或策略显式要求跨事项周报/日报汇总。
3. **可选置顶核验（防死循环）**：若产品为置顶 Topic 启用独立核验（行为证据：`synthesis.ts:46-52` `pickVerifier` 与 `synthesis.ts:243-359` `maybeVerify`），必须维护转发根来源映射（参考 `synthesis.ts:60-88` `topicForwardOriginMap`），确保 `synthesis` 与 `verify` 回合不再触发 `@` 调用扫描，也不反向触发二次 `synthesis`。

### 3.3 零轮询确定性 BBS 态势差量投影

每条 BBS 变更写入时，产品 Host 在同一存储事务内分配单调递增 `bbs_seq: u64`（遵循 [ADR-0010](0010-postgres-store.md) §5 锁行分配，禁用裸 DB `SEQUENCE`，避免并发提交乱序导致跳过事件）。

#### 输入快照与硬预算

当 `Chief` 即将发起回合时，Host 确定性执行 `build_bbs_delta(tenant, scope, chief_observed_seq, queried_topics, budget)`：

- **双硬上限**：`MAX_DELTA_TOKENS = 2_000` **且** `MAX_DELTA_BYTES = 8 * 1024`（8 KiB UTF-8 字节），先到者触发截断。Token 估算采用保守确定性公式（Host 提供目标模型 tokenizer 或已验证的保守上界，计入 JSON 和数据块标题等开销），禁止依赖网络或外部模型调用。
- **不拆分单条记录**：按 UTF-8 字节计量，单条 Topic 摘要若超出本页余量，留待下一页。仍超出整页预算时，以受限大小的完整 Topic 引用和 `changed_seq` 占一条，完整内容经 `bbs_inspect` 分页取回。
- **快照内固定优先级排序（同档按 `changed_seq` 和 Topic ID 排序）**：

| 优先级 | 类别 | 纳入内容 |
| --- | --- | --- |
| `P0` | `NeedsYou` | 存在待处理 `Question` / `Card` / `ToolApproval` / `Blocked` 的 Topic（与 `views` `NeedsYou` 同口径） |
| `P1` | `FailedBlocked` | 不可恢复失败、预算耗尽、跨 Topic 冲突或待改派异常 |
| `P2` | `Queried` | 用户本轮消息显式点名/询问的 Topic |
| `P3` | `Delivered` | `bbs_seq > chief_observed_seq` 内刚完成的重要交付 |
| `P4` | `Routine` | 普通状态流转、归档、新回复计数变化 |

- **溢出摘要**：可展示剩余计数和有限 Topic ID 列表。未交付的条目保留在同一快照中，可通过 `omitted.cursor` 读取完整的剩余清单。

```json
{
  "kind": "bbs_delta",
  "snapshot_seq": 1842,
  "since_seq": 1810,
  "items": [
    {
      "topic_id": "t_01",
      "priority": "needs_you",
      "status": "needs_you",
      "lead_bot_id": "b_fin",
      "changed_seq": 1839,
      "summary": "Waiting for card approval before publishing report"
    }
  ],
  "omitted": {
    "total": 9,
    "by_priority": { "delivered": 2, "routine": 7 },
    "topic_ids": ["t_08", "t_09"],
    "topic_ids_truncated": 7,
    "cursor": "opaque-snapshot-continuation"
  }
}
```

- **注入位置**：在用户原话后附上单独标识的 BBS 数据块。BBS 摘要和工具输出保持来源标签，不写入 `Message.text` 或持久化为用户原话，记忆蒸馏也不得使用这类内容作为 Owner 引文。

### 3.4 `chief_observed_seq` 快照水位状态机

水位行按 `(tenant, scope, chief_bot_id)` 存储：

```rust
pub struct ChiefCursor {
    pub tenant: TenantId,
    pub scope: BoardScope,
    pub chief_bot_id: BotId,
    /// 最近一个全部输入页交付成功的快照上界。
    pub observed_seq: u64,
    /// 在途快照及消费位置。
    pub pending: Option<PendingSnapshot>,
    pub revision: u64,
}

pub struct PendingSnapshot {
    pub snapshot_seq: u64,
    pub snapshot: SnapshotRef,
    pub next_page: u32,
    pub in_flight_turn_id: Option<TurnId>,
}
```

状态迁移不变量（CAS 更新，必须检查 `revision`）：

1. **构造快照**：同一读快照固定 `(observed_seq, current_bbs_seq]`，生成授权范围内的完整差量清单。持久化不可变快照引用及页序，后续回合继续交付该快照的剩余页。
2. **提交消费**：每页最多绑定一个在途回合。该回合成功且其持久输入确实包含这一页后，CAS 推进 `next_page`。全部页确认后才将 `observed_seq` 推进到 `snapshot_seq` 并清空 `pending`。计数或省略 ID 的展示、水位更大的已读条目、工具查询均不确认尚未交付的整页。
3. **并发变更**：`snapshot_seq` 之后提交的变化进入下一份快照，当前回合的结束时间不参与计算。
4. **失败与重试**：失败或取消释放在途绑定并保留当前页。相同 `turn_id` 重试读取同一页的原始输入，不从已变化的 BBS 重建。
5. **改派与禁用**：改派时检查当前指派版本，新 Bot 使用独立 `ChiefCursor`。禁用时停止生成差量。旧回合不能确认新指派的输入。
6. **空差量**：当范围内无新变更时，不追加空数据块，也不启动协调回合。

### 3.5 只读工具契约：`bbs_inspect` 与 `bbs_search`

当 `omitted.total > 0` 或 `Chief` 需要追溯某 Topic 的一手证据时，通过设备/Host 注册的只读工具按需拉取。两个工具均为纯只读（`only_reads: true`、`is_harmless: true`），严禁写入黑板、发起 `@` 调用、触发转发或推进 `chief_observed_seq`。

#### 权限边界

- 每个调用绑定当前已认证的 `(tenant, caller_bot_id, authorized_scopes)`；越权 `group_id` / `topic_id` 返回 `not_found`（不泄露存在性）。
- 所有返回正文带数据边界声明（视作不可信数据，不构成指令）；不返回 provider key 或跨租户标识。

#### `bbs_inspect`

- **用途**：读取单个 Topic 的元数据、负责人、参与 Bot 状态、关联决定与分页帖子/回复。
- **输入 Schema**：

```json
{
  "type": "object",
  "properties": {
    "topic_id": { "type": "string" },
    "since_seq": { "type": "integer", "minimum": 0 },
    "cursor": { "type": "string" },
    "max_bytes": { "type": "integer", "minimum": 512, "maximum": 16384 }
  },
  "required": ["topic_id"],
  "additionalProperties": false
}
```

- **输出**：`{ topic, lead_bot_id, workers[], decisions[], items[], snapshot_seq, next_cursor?, truncated }`。按 UTF-8 字节分页，不拆开单条帖子/回复；`cursor` 绑定 `(tenant, topic_id, snapshot_seq)`，与现有只读分页不变量一致。

#### `bbs_search`

- **用途**：按关键词、状态、负责人或标签检索授权范围内的 Topic 摘要。提供 `omitted.cursor` 时，按原快照顺序继续读取未展示条目，覆盖未列出 ID 或已归档的条目。普通搜索仍按各自过滤条件运行，详情交由 `bbs_inspect` 读取。
- **输入 Schema**：

```json
{
  "type": "object",
  "properties": {
    "query": { "type": "string" },
    "scope": { "type": "string" },
    "status": {
      "type": "array",
      "items": { "type": "string", "enum": ["needs_you", "failed", "blocked", "working", "waiting", "ready_for_review", "resolved", "archived"] }
    },
    "lead_bot_id": { "type": "string" },
    "include_archived": { "type": "boolean" },
    "limit": { "type": "integer", "minimum": 1, "maximum": 20 },
    "cursor": { "type": "string" }
  },
  "additionalProperties": false
}
```

- **输出**：`{ matches: [{ topic_id, title, status, lead_bot_id, changed_seq, snippet, archived }], snapshot_seq, next_cursor?, truncated }`。普通搜索默认不包含已归档 Topic（行为对照 `service.ts:157`）。快照游标绑定租户、Bot、授权范围与快照，续页沿用原查询条件。单次响应上限 `16 KiB` UTF-8 字节，无向量模型依赖（词法/CJK 双字切片即可工作，对齐 [ADR-0025](0025-layered-memory-and-consolidation.md)）。

## 4. 模块归属（对齐 `architecture.toml`）

| 模块 | 职责 |
| --- | --- |
| `byok-bot-collaboration`（`wasm = true`） | 不变；继续仅接收 `Audience::{DirectOwner, Coordinated { is_lead }}` 与 `Authority::Bot` 封顶规则 |
| `byok-host` / `byok-kernel` / `byok-store` | 不变；保持 `Format::version = 8` 与 `byok-wire` v9 |
| 产品协调层（如桌面 Host / SaaS 协调服务） | `ChiefAssignment`、`Topic Lead` 归属与改派、`bbs_seq` 事务分配、`build_bbs_delta` 预算投影、`ChiefCursor` 水位 CAS、`bbs_inspect` / `bbs_search` 只读工具实现与防死循环核验映射 |
| 授权与网关挂载 | 将 `bbs_inspect` / `bbs_search` 注册为只读工具集，按 `caller_bot_id` 注入授权范围 |

## 5. 测试要求

1. **预算与截断穷举测试**：
   - `2,000 Tokens` 与 `8 KiB` UTF-8 字节各自先触发时的截断行为（含纯中文 3 字节/字符场景，断言绝不出现非法 UTF-8 切片或半条记录）；
   - 五档优先级（`NeedsYou > FailedBlocked > Queried > Delivered > Routine`）全组合排序与 `omitted.by_priority` 计数守恒；
   - 单条记录超过整页预算时返回可查询的完整 Topic 引用。续页覆盖全部省略项，包括 `omitted.topic_ids` 没有列出的 ID。
2. **`chief_observed_seq` 水位与并发测试**：
   - 快照超预算并且回合期间写入 `snapshot_seq + 1, +2` 时，首轮成功仅推进页序。后续回合按原快照补齐省略项，最后一页确认后水位才推进到 `snapshot_seq`。下一快照包含 `+1, +2`；
   - 回合在输入提交前后失败或取消均保留未确认页，同 `turn_id` 重试的输入逐字节一致；
   - 双并发 `Chief` 回合争用 `ChiefCursor.revision`：CAS 收敛且不倒退水位。
3. **交付与角色边界测试**：
   - `ChiefAssignment.bot_id = None` 时产品正常运行、无差量注入；
   - 单领域 Topic 完成后 `Topic Lead` 直接产出 `L1` 交付，断言 `Chief` 回合数增加 `0`；
   - 专家 Bot（`is_lead = false`）普通完成不产生 Outbox；
   - 运行中的 Lead 改派后，旧回合完成只留 BBS 证据。验证改派和交付两种提交顺序，以及同版本重试只交付一次；
   - 置顶核验回合（`verify`）与综合回合（`synthesis`）不触发 `@` 调用，也不反向触发二次 `synthesis`。
4. **只读工具与权限隔离测试**：
   - 跨租户或未授权 `group_id` 调用 `bbs_inspect` / `bbs_search` 返回 `not_found`；
   - 调用后 `bbs_seq` 与 `chief_observed_seq` 零变化，无任何转发回合产生；
   - `bbs_inspect` 分页结果拼接与一次读取完整一致。
5. **`I12` 回归测试**：
   - 连续两轮 `Chief` 回合之间 BBS 新增变化，断言 `Opening::digest`、`introduction` 与工具定义逐字节不变，差量只出现在第二轮模型输入的独立数据块中，原始 `Message.text` 与归档内容保持逐字节一致。

## 6. 没有选

- **把 `Chief`、`Group`、`Topic` 放进 `byok-bot-collaboration`**：违背 [ADR-0008](0008-bot-collaboration-crate.md) 与 [ADR-0006](0006-sdk-and-product-boundary.md)，强迫不需要黑板的产品承担群组复杂度。
- **沿用“最早创建的未归档 Bot”作为隐式总管**：无法关闭总管、删除/重构顺序影响语义，也不支持多空间独立指派。
- **让 `Chief` 对每个已完成 Topic 都再复述一轮**：增加延迟和 Token 成本，且容易弱化一手领域证据。
- **通过 `@分管家` 问询来收集全局状态**：会触发多 Bot 回合风暴、重复消耗订阅额度，并污染主题记录。
- **回合结束时把 `chief_observed_seq` 推进到 `latest_seq`**：会永久吞掉回合执行窗口内新产生的 `NeedsYou` 或失败事件。
- **把 BBS 态势放进系统提示前缀**：每有黑板变动就击穿 Prompt Cache，违反 `I12`。

## 7. 代价与限制

- `build_bbs_delta`、`ChiefCursor` 和只读 BBS 工具落在产品协调层，不同宿主（桌面端与 SaaS 端）需各自实现持久化适配，但共享本 ADR 的预算、水位与 Schema 契约。
- `8 KiB` / `2,000 Tokens` 是实验起点上限；活跃 Topic 多时，后续正常回合继续交付快照剩余页。需要立即查阅时，可用只读工具补读。
- 词法/CJK 双字检索不识别同义词改写，但在零模型依赖、离线确定性与防误漏上最稳妥。
