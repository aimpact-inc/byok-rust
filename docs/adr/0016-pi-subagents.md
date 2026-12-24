# ADR-0016 内置 Pi 并行子 Agent：worker 侧编排独立 `pi-runtime` 子进程

状态：已实现（[M4-9](../plan.md#m4-下游切换)，全部留在 `byok-worker` 内）。

## 问题

内置 Pi 现在一次任务只有一个 `pi-runtime` 会话和一条执行线，无法把多个独立的调研、读文件或修改子任务并行派出去再汇总结果。owner 已在 [ADR-0012](0012-placement-of-remaining-features.md) 定下内置 Pi 要支持同时派几个子 Agent（[M4-9](../plan.md#m4-下游切换)），但不能破坏已有的几条硬约束：不能把 `pi-runtime` 链接进进程（[ADR-0004](0004-runtime-contract-and-worker.md)），不能走 OAuth 或订阅登录，不能绕过 `ToolGate`、`Launch::read_only`、`Launch::file_scope` 和 `Gateway` 权限，不能在取消或强杀后留下残留进程（[I8](../spec.md)），不能漏算或重复算用量，也不能泄露 provider key（[I9](../spec.md)）或破坏前缀缓存（[I12](../spec.md)）。

## 决定

全部实现留在 `byok-worker` 内，不改 `pi-runtime`（已固定 `v0.1.1`）、`byok-wire`（wire v9）、`byok-runtime`、`byok-device`、`byok-platform` 和 `api.tsv`。

### 1. 工具接口、并行方式与嵌套深度限制

1. **在 `byok-worker/src/pi/` 增加内置工具 `subagent`**（放进 `pi/` 而不是 `tools.rs`，保证 `pi-runtime` RPC 仍只出现在 `pi/`，不污染通用本地工具层；`HostTools::connect` 计算 128 个工具上限时把 `subagent` 算在内）。名字不与 `pi-runtime` 保留的 `web_search`、`web_read` 冲突。
2. **单任务工具，靠 `pi-runtime` 的 `parallel: true` 并行。** 父会话向 `pi-runtime` 注册 `subagent` 时声明 `"parallel": true` 和 `timeoutMs = ready["externalTools"]["maxTimeoutMs"]`（`PiTools` 将“可并行调度”与“是否只读”分开表达，不把可写子 Agent 标成 `reads_only: true`）。模型在同一个 assistant 回复里发出 1 个或多个 `subagent` 调用，`pi-runtime v0.1.1` 的 `execute_tool_calls_parallel`（`src/agent/agent_loop.rs`）会同时下发所有 `external_tool_request`（上限 64），按完成顺序发 `tool_execution_end`，再按调用顺序把结果交回模型。工具说明明确提示：需要并行时在同一轮里只发多个 `subagent`（或只读工具），不要与 `bash`/`edit`/`write`/`todo` 等顺序工具混在同一回复里，因为 `pi-runtime` 遇到任一非 `parallel` 工具会把整批退化为顺序执行。
3. **参数契约（`additionalProperties: false`，严格校验、非法值即拒绝，守住 [I11](../spec.md)）：**

   | 字段 | 类型 | 规则 |
   | --- | --- | --- |
   | `task` | `string`（必填） | 去空白后非空，最多 64 KiB。写清子任务的全部目标与上下文 |
   | `label` | `string`（可选） | 1–64 字节，不含控制字符，用于事件与结果标识 |
   | `readOnly` | `boolean`（可选） | 省略时继承父任务 `Launch::read_only`；父任务为 `read_only = true` 时传 `false` 一律拒绝；父任务可写时传 `true` 可收窄本次子 Agent 为只读 |
   | `maxTurns` | `integer`（可选） | `1..=32`，默认 `16`，直接写入子进程 `host-config.json` 的 `maxTurns` |
   | `timeoutSeconds` | `integer`（可选） | `1..=900`，默认 `300`，从拿到并发名额并启动子进程后开始计时 |

4. **最大嵌套深度固定为 1（结构性禁止嵌套）。** `PiTools` 仅在父会话上挂载 `SubagentRunner`，子 Agent 的 `PiTools` 不持有它，也不向子 `pi-runtime` 注册 `subagent`；即使模型幻觉调用 `subagent`，也在分发入口直接拒绝。子 Agent 永远不能再派孙 Agent。
5. **结果回传与失败隔离。**
   - 成功（`agent_settled.outcome == "completed"`）：取子 Agent 最后一次工具调用之后的最终回复文本（若为空则退回整轮累计助手文本，仍空则返回占位说明），先经 `Redactor::text` 脱敏，再按与 `read`/`bash` 相同的上限截断（50 KiB 或 2000 行）；超长时把**脱敏后**的完整内容写入 `<scratch>/pi-subagent-<id>.log` 并在结果末尾给出路径，避免撑爆 `pi-runtime` 4 MiB RPC 帧或 `byok-runtime` 1 MiB `MAX_TOOL_TEXT`。
   - 失败（模型失败、达到 `maxTurns`、超时、取消、队列超限、参数非法或子 `pi-runtime` 异常退出）：向父模型返回 `isError: true` 和脱敏后的结构化原因（含 `FailureClass`），**不中断同批兄弟子 Agent，也不直接让父任务失败**，由父模型决定重试或降级。
   - 预先准备输入（[ADR-0015](0015-prepared-input.md) 第 8 条）隐藏内置 Pi 工具时，`subagent` 一并隐藏。

### 2. 并发上限与确定性超限行为

- **同时运行上限：`MAX_CONCURRENT_SUBAGENTS = 4`。** 父会话持有一个容量为 4 的 `Arc<tokio::sync::Semaphore>`。
- **许可释放点在进程确认结束之后。** 每个子 Agent 在 `spawn` 之前获取 `OwnedSemaphorePermit`，直到其 `pi-runtime` 的 `OwnedTree::end()` 返回 `Ok(())` 之后才释放许可。因此任意时刻同一个父任务下存活的子 `pi-runtime` 进程严格不超过 4 个。
- **超限行为：有界 FIFO 排队 + 超过在途总量上限即 fail-closed（`MAX_IN_FLIGHT_SUBAGENTS = 16`）。**
  - 父模型在一次回复里发出 5–16 个 `subagent` 调用时，前 4 个立即启动，其余按 FIFO 排队等许可；任一运行中的子 Agent 结束并释放许可后立即启动下一个。
  - 因为深度固定为 1，正在运行的子 Agent 绝不会再申请 `subagent` 许可，FIFO 排队不可能死锁。
  - 在途总数（运行中 + 排队中）已达 16 时，后续调用经原子计数检查后立即返回工具错误（`subagent queue limit exceeded: at most 16 in-flight (4 concurrent)`），不排队也不启动进程。
  - 排队期间 `timeoutSeconds` 不计时；父任务中断、取消或关闭时，`tokio::select!` 立即取消排队等待，绝不补启子进程。
  - `ToolGate` 对父级 `subagent` 调用的审批在入队之前完成，被拒绝的调用不占用并发或排队名额。

### 3. `ToolGate`、只读继承、工作目录边界与工具暴露

1. **全链路强制过父任务 `ToolGate`。**
   - 父模型调用 `subagent` 本身先经过父 `Link::run` 的 `ToolGate`（Host/用户可审核或拒绝派发子 Agent）。
   - 每个子 Agent 的 `Link` 持有父任务同一个 `Arc<dyn ToolGate>`（即包装同一个 `Arc<PipeGate>` 的 `DeviceGate`）。子 Agent 的每一次内置工具和 MCP 工具调用都经过 `Link::run` → `gate.authorize(call).await`，被拒绝的调用绝不执行，拒绝原因作为 `external_tool_response.error` 返回子模型。
   - 父与全部子 Agent 共用同一把容量为 `byok_runtime::pipe::QUESTIONS`（32）的 `PipeGate` 信号量，保证发往 `byok-device` 的未决 `ToDevice::Ask` 并发数永不超过 32，不会触发 `byok-device/src/worker.rs` 的 `"too many questions"` 断连。
2. **禁止暴露父任务独占的生命周期工具。** 子 Agent 永不获得以下四类工具：
   - `subagent`（守住深度 = 1）；
   - `todo`（父任务的内存清单与 wire v9 `TodoProgress` 进度条只属于父任务，子 Agent 不得改写）；
   - `mcp__byokagentresult__*`（`submit_result` 是一次性写入的父任务结构化结果）；
   - `mcp__byokagentmessage__*`（`send_agent_message` 是一次性写入的父任务对外消息）。
3. **只读继承与安全收窄（守住 [ADR-0013](0013-plugin-package.md) 第 4 条）。**

   | 父任务 `Launch::read_only` | 调用参数 `readOnly` | 子 Agent 内置工具 | 子 Agent MCP 工具 |
   | --- | --- | --- | --- |
   | `true` | 省略或 `true` | `read`、`web_fetch` | 继承父 `HostTools`（`Gateway::serve` 已按 `trusts_read_only_hint` 剔除写工具与全部远端 MCP），再剔除上述父独占工具 |
   | `true` | `false` | 拒绝调用（fail-closed） | — |
   | `false` | `true` | `read`、`web_fetch` | **不暴露任何 MCP 工具**（见下方说明） |
   | `false` | 省略或 `false` | `read`、`bash`、`edit`、`write`、`web_fetch` | 继承父 `HostTools`，剔除上述父独占工具 |

   当父任务可写而模型显式传 `readOnly: true` 收窄单个子 Agent 时，不暴露 MCP 工具：因为 `byok-worker` 只看到 `tools/list` 里的 `readOnlyHint`，无法区分本地可信 server 与远端插件 MCP server，按 ADR-0013 第 4 条不得相信远端自称的只读标记。需要时可在后续版本给 `byok_runtime::McpServer` 补信任标记，本阶段不做不安全的猜断。
4. **复用父 `HostTools` 与 `Gateway` 权限。** 子 Agent 复用父会话已建立的 `HostTools`（`pi/tools.rs` 中的 `Server` 为 `Clone + Send + Sync`，内部用 `AtomicU64` 分配 JSON-RPC id 复用同一个 `reqwest::Client`），不再重新做 `initialize`/`tools/list`，工具定义与父会话一致（I12）。子 Agent 的 MCP 调用依然经过 `byok-device` `Gateway` 的允许名单、确认卡、吊销 `Grant` 和并发上限（`Limits::calls = 64`）。
5. **共享工作目录、`file_scope` 与写串行锁。** 子 Agent 共享父 `Tools` 的 `cwd`、`Files`（含 `Launch::file_scope` 的目录句柄、只读根和禁止符号链接规则）、`changes: Mutex<()>`（配合 `FileVersion` 串行化并检测并发 `edit`/`write` 冲突）、清洗后的 `env` 以及同一个 `Arc<ProcessTrees>`。
6. **子 Agent 关闭 `pi-runtime` 内置 `search`。** 子 `pi.json` 固定写 `"search": false`，不传 `--rpc-startup-search-credential`，也不交付 `SearchKeys`。这样既不会把父任务的 `max_searches` 硬上限（W5）放大为 `N` 倍，也不丢 `search_sources`/`search_citations` 归因，同时减少密钥副本；子 Agent 仍可使用过 `ToolGate` 的 `web_fetch` 与产品提供的搜索 MCP 工具集。
7. **系统提示与技能隔离（守住 I12）。** 子 Agent 不继承父任务面向用户的 `Launch::instructions` 和 `Launch::skills`，而使用固定、静态的子 Agent 系统提示（说明其临时子任务身份、工作目录、是否只读以及只向父 Agent 返回简洁事实结果），并分配独立的 `sessionId`（`Uuid::new_v4()`）。子 Agent 在自己多轮工具循环内的工具清单、系统提示与历史保持不变，且 `prompt_cache_key` / `x-session-id` 不与父会话或兄弟子 Agent 冲突；父会话自身的工具清单、系统提示与历史也一字不变（I12）。

### 4. 生命周期、取消与强杀清理（[I8](../spec.md)）

```
byok-device (ProcessTrees, shared `records` dir)
  └── OwnedTree: byok-worker (opens ProcessTrees on the same `records` dir)
        ├── OwnedTree: parent pi-runtime
        ├── OwnedTree: subagent #1..#4 pi-runtime  (<= 4 live)
        └── OwnedTree: parent & subagent bash trees
```

1. **全部纳入同一个 `ProcessTrees`。** 每个子 `pi-runtime`（通过 `trees.spawn`）以及子 Agent 发起的每条 `bash` 命令（通过 `trees.spawn_without_input`）都经由 `byok-worker` 打开在 `launch.records` 上的同一个 `Arc<ProcessTrees>` 启动，禁止任何裸 `Command::spawn`。
2. **临时会话目录隔离。** 子 Agent 的 `pi.json` 与 SQLite 会话文件放在 `<scratch>/subagents/<subagent-uuid>/`（绝不写进 `Launch::cwd`，也不污染父会话的持久化 `Launch::state`）。父 `pi.json` 在 `<scratch>/pi.json`，各子 Agent 路径互不冲突。子 Agent `OwnedTree::end()` 证明结束后立即删掉该子目录，避免长会话撑满磁盘；异常退出时由 `byok-device` 随整个 `Launch::scratch` 一并清理。
3. **单子 Agent 结束或取消。** 收到 `agent_settled`、超时或父取消信号后：立刻拉高该子 Agent 所有运行中工具的 `stopped` 通道、关闭其 `pi-runtime` `stdin`（EOF 触发中止退出）、最多等 1 秒自然退出后调用 `subagent_tree.end(END_WITHIN)` 确认退出，并等该子 Agent 所有工具线程归零；该子 Agent 留下的 `bash` 后台树优先随子 Agent 结束，若在 Linux 上因兄弟树同时退出出现 `contested` 孤儿，则并入父 `Tools::leftovers` 留待父关闭时统一并发收割。确认结束后再释放 `OwnedSemaphorePermit`。
4. **父任务取消与关闭必须并发收割。**
   - `Control::interrupt`：父 `Link::interrupt` 触发 `stop(&state.calls)`，所有排队和运行中的 `subagent` 调用同时收到取消信号并终止各自 `pi-runtime` 与 `bash` 树，父会话在 `idle()` 等它们全部收尾后再发 `Event::TurnEnded`。
   - `PiControl::close`：父 `pi-runtime` 树、所有活跃子 `pi-runtime` 树以及所有 `bash` 残留树必须**并发**调用 `end()`（放进 `CLOSE_WITHIN = 4s < pipe::CLOSE_WITHIN = 5s` 的同一预算内）。并发结束有两个硬原因：一是避免 `4 * 1.5s > 4s` 超时；二是 Linux `ProcessTrees` 在同一 owner 持有多个树且出现归属不明孤儿时，要求所有候选树同时处于 `ending == true` 才能证明结束（`byok-platform/src/process_tree/posix.rs:157`）。任一树未证明结束，`PiControl::close` 必须返回 `Err(StillRunning)`，阻止 `byok-device` 提前释放 workspace（I8）。
5. **强杀 `byok-worker` 或 `byok-device` 零孤儿。**
   - **Windows**：`byok-worker` 位于 `byok-device` 的 `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` Job 中，`byok-worker` 为子 `pi-runtime` 和 `bash` 创建的嵌套 Job 均受父 Job 计数与连带终止约束（`windows.rs`），强杀 `byok-worker` 或 `TerminateJobObject` 由内核原子杀掉全部子 `pi-runtime` 与孙 `bash`。
   - **Linux / macOS**：`ProcessTrees::spawn` 在 `exec` 前通过 `pre_exec` 管道把每个子 `pi-runtime` 和 `bash` 写入与 `byok-device` 共享的 `launch.records` 目录。强杀 `byok-worker` 后 `byok-device` 的 `worker.tree.end()` 会按 `records` 杀光所有子 `pi-runtime` 和 `bash`；连 `byok-device` 一起强杀后，重启时的 `ProcessTrees::end_orphans()` 在解锁 workspace 之前清掉全部存活树（受 `docs/spec.md` I8 记录的同一 POSIX 边界约束）。
6. **父崩溃后恢复（[I7](../spec.md)）。** `subagent` 不声明 `replaySafe`。若父任务在子 Agent 运行中被杀，下次恢复父会话时 `Link::recover` 调用 `discard_turn` 丢弃未决的 `subagent` 操作，绝不自动重跑。

### 5. 用量归集（不重算、不漏算、部分失败和取消也入账）

- **按真实模型请求实时转发 `Event::Usage`。** `pi-runtime v0.1.1` 在每次物理 HTTP 请求结束时通过数据库事务确保只发一次 `request_usage`（`src/usage.rs::finish_request`），包括重试、压缩以及随后失败或中止前已完成的请求。
- 每个子 Agent 收到一条 `request_usage` 后，立即复用父会话同一份协议换算函数 `pi::session::usage(protocol, &frame["usage"])` 转为 `byok_runtime::Event::Usage`，实时发进父 `Link` 的事件通道；**忽略 `turn_usage`**，彻底杜绝重复计数。
- **实时转发而非结束汇总的保证：**
  1. **部分失败 / 超时 / 取消 / 强杀不丢用量**：子 Agent 跑完 3 次请求后第 4 次失败或被取消，前 3 次（及第 4 次若厂商已回传用量）的 `Event::Usage` 早已进入 `byok-device` 的 `turn.usages`；即使 `byok-worker` 被强杀，已发出的请求用量也已落入父任务。
  2. **保留缺失语义与 `StepGranularity::Step`**：`byok-runtime::Event::Usage` 区分 `None`（厂商未报）与 `Some(0)`，每条 `Event::Usage` 精确对应一次物理请求，不合成伪总和。`byok-wire` 的 `InferenceUsage::tokens()` 会自动累加 `steps` 中全部父与子请求的 token。
  3. **不破坏事件时序和父回复**：子 Agent 只向父通道转发 `Event::Usage`（在 `byok-device/src/executions.rs` 里权重为 0，且不会清空 `turn.reply`），不向父通道转发子 Agent 的 `Text` 或内部 `ToolStarted`/`ToolEnded`；且子 Agent 必须在自己的工具调用 future 返回前结束所有 `Event::Usage` 发送，因此所有子用量必然严格早于父会话的 `Event::TurnEnded`。

### 6. 密钥隔离（[I9](../spec.md)）与禁止 OAuth

1. **禁止 OAuth / 订阅登录。** 子 Agent 只能复用父任务的 `Launch::provider`（由 `pi/service.rs` 校验过的直连 API-key、API 套餐、本地模型或本地网关路由）和固定 SHA-256 的 `pi-runtime`（`Descriptor::subscription == false`），绝不调用外部 CLI，不读取用户目录凭据或发起浏览器登录。
2. **明确核实后的真实密钥交付路径（不虚构不存在的回环代理）。** 核查源码确认：`crates/byok-worker/src/pi/service.rs` 是非敏感配置投影与预设校验模块，不是 HTTP 代理，`byok-worker` 的生产依赖中也没有 HTTP 服务器（`hyper` 仅在 `dev-dependencies`）。父 `pi-runtime` 守住 I9 的方式是 `byok-worker` 经子进程私有 `stdin` 管道通过 `--rpc-startup-credential` 交付 `ProviderKey`（4 字节大端长度 + UTF-8 原始字节，无换行；匿名本地端点不传该参数），见 [docs/spec.md](../spec.md) I9 与 [ADR-0004](0004-runtime-contract-and-worker.md) 第 4 条。
3. **子 Agent 沿用同一条 `--rpc-startup-credential` 私有 `stdin` 握手。**
   - 父会话在内存中通过 `ProviderKey`（内部为 `Zeroizing<String>`，会话关闭时自动清零；`Link::secrets` 和 `Redactor` 目前已是同一生命周期）持有凭据，仅在启动每个子 `pi-runtime` 时写入其私有 `stdin`。
   - **静态零落盘与零暴露**：`ProviderKey` 永不进入子进程 `env`、命令行 `args`、`<scratch>/subagents/<id>/pi.json`、子会话 SQLite 日志、截断后的 `pi-subagent-*.log`、stderr 或任何 RPC/wire 帧；同时在 `Tools::open` 清洗子进程 `env` 时把 `launch.search_keys` 一并纳入清洗名单（与 `provider_key`、`mcp_servers` 对齐）。
   - **三道脱敏防线 + 网关参数拦截**：
     1. 子 `pi-runtime` 的 `RpcWriter` 在写出任何 stdout 帧前检查启动凭据（`contains_any_secret`），命中即拦截；
     2. `byok-worker` 的 `Link::send` 拒绝发出包含凭据的 stdin 帧（`quotes`）；
     3. `byok-worker` 的 `Redactor` 对每一份子 Agent 返回文本/错误（进入父对话和写入截断文件前）、每一次 `DeviceGate` 审批请求（`ToolCall`）以及每一条发往 `byok-device` 的 `Event`，统一脱敏 `ProviderKey`、`SearchKeys` 和 `mcp_servers` 能力 URL；
     4. 子 Agent 经父 `HostTools` 发出的每次 MCP 调用同样经过 `byok-device` 侧 `Discreet` 包装器拦截含密钥参数的请求。
   - **可执行文件防篡改**：每次派生子 `pi-runtime` 前复用主路径的 `release::check_executable`（SHA-256）与 `release::verify_ready`（`version`/`target`/`commit`/`dirty == false`/`contractVersion`/`sessionId`）。

### 7. wire v9、`byok-runtime` 与 `pi-runtime` 边界

| 边界 | 本次变更 | 核实依据 |
| --- | --- | --- |
| `pi-runtime`（已固定 `v0.1.1`，`8ecb9244`） | **零改动**，继续以独立可执行文件运行 | `pi-runtime/docs/prd.md` 明确写明首版由宿主为子 Agent 启动独立进程；`v0.1.1` 已具备 `parallel: true` 并行工具调度、`maxTurns`、`--rpc-startup-credential`、`RpcWriter` 脱敏、逐请求 `request_usage` 和独立 `sessionDir`/`sessionId` 锁 |
| `byok-wire`（wire v9） | **零改动** | 父会话每次 `subagent` 调用自然产生标准 `ToolUse`/`ToolResult`，子 Agent 每次请求产生标准 `Usage` 并计入 `InferenceUsage.steps`。wire v9 已预留 `UsageScope::Subagent`、`SubagentStart`/`SubagentEnd` 和 `agentPath`，未来若界面需要展开子 Agent 内部进度，无需开 v10 |
| `byok-runtime` / `byok-device` / `byok-platform` / `api.tsv` | **零改动** | 与 [plan.md](../plan.md#m4-下游切换) 将 M4-9 划归 `byok-worker` 一致，不扩大公共 API 变更面 |

## 理由

- **复用 `pi-runtime v0.1.1` 独立子进程 + 现有 RPC，零上游阻塞。** `pi-runtime` 的定位是不承载宿主策略的精简运行时，每个子 Agent 独立进程天然隔离上下文窗口、压缩、SQLite 锁和 `maxTurns`，崩溃时也不带走父会话和兄弟子 Agent。
- **单任务 `subagent` 工具（`parallel: true`）优于批量数组工具。** 每个子 Agent 拥有独立的 `toolCallId`、独立的 `ToolGate` 审批与拒绝、独立的完成顺序 `ToolResult` 流式可见性和独立的 50 KiB 输出上限，不会因为一个慢子任务拖住整个批次的可见性或拼出超长单帧。
- **有界 FIFO 排队（上限 16）+ 硬并发上限（4）优于满 4 即拒。** 避免模型一次派发 5–8 个合理子任务时因微秒级调度或人工点击 `ToolGate` 顺序不同而随机失败，同时保证存活子进程永不超 4、在途请求永不超 16、取消立即可打断，且深度 = 1 保证绝无死锁。
- **复用 `--rpc-startup-credential` 私有 `stdin` 而非在 `byok-worker` 里另建回环 HTTP 代理。** 既遵循 ADR-0004 对同用户进程边界的既有裁定，又避免把 `hyper` 引入 `byok-worker`、重复实现 4 套协议鉴权与 30+ 厂商 TLS/代理/缓存/重放细节，还保留了 `pi-runtime` 自身 `RpcWriter` 对回显凭据的拦截能力。
- **实时转发每条 `request_usage` 而不是子 Agent 结束后汇总。** 保证 `StepGranularity::Step` 语义一致、缺失字段不被伪造，并在部分失败、取消或 worker 被杀时也不丢已发生的模型费用。

## 没有选

- **在 `byok-worker` 内新建回环 HTTP 模型代理来隐藏原始 API key。** `byok-worker` 与子 `pi-runtime` 属于同一系统用户，无 OS 隔离边界（ADR-0004 已否决）；反而要引入 HTTP 服务器依赖、重造四协议鉴权/TLS/`caCertPath`/`useSystemProxy`/流式 SSE 转发，并让 `pi-runtime` 失去 `RpcWriter` 的凭据回显检查。
- **在 `pi-runtime` 进程内部做多会话 / 子 Agent。** 违反 `pi-runtime` 单会话单锁设计与 `docs/prd.md` P2 边界，且 `pi-runtime/src/external_tools.rs:254` 明确拒绝子执行态调用外部工具；还会阻塞等待上游发版。
- **做成带 `tasks: [...]` 的单次批量工具。** `ToolGate` 只能整批批/拒，无法单条审核；wire v9 在全部完成前只看到一个黑盒调用，单个结果截断和局部失败语义也更差。
- **允许子 Agent 嵌套派生（深度 > 1）。** 会引发指数级进程扇出、预算失控，且会让共享并发信号量出现死锁（4 个父槽位全被等待孙 Agent 的子 Agent 占满）。
- **在 M4-9 里同时改 `byok-runtime::Event` 和 `byok-device` 去发 `SubagentStart`/`SubagentEnd`/`UsageScope::Subagent`。** 会改动冻结中的公共 API（`api.tsv`）并越出 `plan.md` 对 M4-9 仅改 `byok-worker` 的范围；wire v9 已具备相关字段，待下游 UI 明确需要子 Agent 内部流式折叠时再做增量扩展。
- **把子 Agent 用量在 worker 内先求和再在结束时发一次 `Event::Usage`。** 会破坏 `StepGranularity::Step`、在混合 `Some`/`None` 时丢失缺失语义，且在子 Agent 中途超时或 worker 被强杀时丢失之前已完成请求的用量。
- **允许 `readOnly: true` 收窄后的子 Agent 继续调用父任务的 MCP 工具。** 当父任务可写时，`byok-worker` 无法分辨哪些 MCP server 是远端插件（其 `readOnlyHint` 按 ADR-0013 第 4 条不可信），宁可收窄到纯内置只读工具（`read`、`web_fetch`）也不留绕过口。

## 验收与边界

### 验收标准（须全部以真实 `pi-runtime` 进程 + 本机回环模拟模型实测，编译通过不算）

1. **并行执行与结果回传：** 父会话一次回复发出 3 个 `subagent` 调用，回环模拟模型用屏障确认 3 个子 Agent 请求确实并发到达，最终 3 份结果全部按调用顺序回到父模型并汇总输出；父会话再执行第二轮和重开会话，请求前缀仍逐字节守住 [I12](../spec.md)。
2. **并发上限与确定性排队/拒收：**
   - 一次发出 6 个 `subagent` 调用，模拟模型记录的并发峰值严格等于 4（永不超 4），且 6 个最终全部完成；
   - 一次发出超过 16 个 `subagent` 调用，超出部分立即返回确定性工具错误且不启动多余进程；
   - 任一子 Agent 尝试调用 `subagent`（或 `todo`、`submit_result`、`send_agent_message`）均被拒绝（深度 = 1）。
3. **`ToolGate`、只读与范围守恒：**
   - 子 Agent 内的 `read`、`bash`、`edit`、`write`、`web_fetch` 与 `mcp__*` 每次调用都触发父 `ToolGate`；被 `ToolGate` 拒绝的调用未实际执行（文件未改、命令未跑、HTTP 未发出）；
   - `Launch::read_only = true` 的父会话派出的子 Agent 拿不到 `bash`/`edit`/`write`，传 `readOnly: false` 被拒绝；
   - `Launch::file_scope` 下的子 Agent 越界读写或经符号链接逃逸被拒绝。
4. **取消与强杀零残留（[I8](../spec.md)）：**
   - 多个子 Agent 正在跑长时间模型请求和 `bash` 孙进程时触发 `Control::interrupt` 与 `Control::close`，所有子 `pi-runtime` 与 `bash` 进程在返回前全部结束；
   - 运行中对 `byok-worker`（以及对 `byok-device`）执行真实 `SIGKILL` / 强杀后，按 `ProcessTrees` 收尾并验证无任何子 `pi-runtime` 或 `bash` 残留进程，且重启恢复父会话不重跑被打断的子 Agent（[I7](../spec.md)）。
5. **用量归集无漏无重：**
   - 正常场景：父 2 次请求 + 3 个子 Agent 各 2 次请求 = 8 条 `Event::Usage`，与模拟模型实收请求逐条一致；
   - 局部失败/取消场景：一个子 Agent 完成 2 次请求后第 3 次失败或被取消，前 2 次用量已计入父任务，且无重复计数。
6. **I9 密钥隔离实测：** 带标记 `ProviderKey` 启动父会话和多个子 Agent（含子 Agent 执行 `bash` 检查 `env`、进程命令行和 `<scratch>` 目录），以及模拟模型/工具报错回显该标记 key，确认标记 key 在环境变量、命令行、`<scratch>` 和 `<state>` 文件、日志、`ToolGate` 请求、子 Agent 返回给父模型的文本和发往设备的 wire 事件中全部为 0 次出现。

### 代价与限制

- **升级 `byok-worker` 后旧 Pi 会话会换新一次。** `subagent` 加入父工具清单会改变 `began.json` 里的工具定义，旧会话恢复时按既有规则返回 `OpenError::NotResumable` 并开新会话，以守住 I12。
- **单任务步骤数组上限 256。** `byok-device` 与 wire v9 的 `InferenceUsage.steps` 最多保留 256 条物理请求；单次任务若因大量子 Agent 超过 256 次模型请求，后续步骤标记 `stepsTruncated: true`（既有 wire v9 行为）。
- **子 Agent 内部过程暂不流式展开到 UI。** wire v9 当前只看到每个 `subagent` 工具调用的开始/结束和实时 `Usage`；`UsageStep.scope` 暂为 `root`，子 Agent 内部的工具流与 `SubagentStart`/`SubagentEnd`/`agentPath` 留待后续增量扩展。
- **混合顺序工具时退化为串行。** 受 `pi-runtime` 批执行规则约束，父模型若把 `subagent` 与 `todo`/`write`/`bash` 混在同一回复里，该批次会顺序执行；需靠工具描述引导模型分开派发。
- **单子 Agent 进程启动开销。** 每个子 Agent 启停一次独立的 `pi-runtime`（含 SHA-256 校验与独立 SQLite 日志），只适合真正独立的粗粒度子任务，不适合替代单次 `read`。

依据：`byok-rust` `f8823171`（`crates/byok-worker/src/pi*`、`tools.rs`、`gate.rs`、`redact.rs`、`crates/byok-platform/src/process_tree.rs`、`crates/byok-device/src/executions.rs`、`tasks.rs`、`worker.rs`、`gateway/`、`crates/byok-wire/src/v9/`）与 `pi-runtime` `8ecb9244`（`v0.1.1`，`docs/prd.md`、`docs/rpc.md`、`src/agent/agent_loop.rs`、`src/config.rs`、`src/external_tools.rs`、`src/host.rs`、`src/usage.rs`、`src/writer.rs`）。
