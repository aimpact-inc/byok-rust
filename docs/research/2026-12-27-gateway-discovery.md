# Gateway 按需发现 MCP 工具的离线测量

**建议继续默认关闭。** 两个各有 96 个工具的 server 折叠后只展示 4 个入口，schema 从 44,590 字节降至 1,268 字节。代价是每次先查再调多一次往返，且在本组离线任务中，选错工具从 4/20 增到 6/20。样本不足以证明真实模型的净收益。

## 复现

在仓库根目录用已缓存的依赖执行。测量用 Rust 1.100.1、macOS arm64、默认 test profile。

```sh
CARGO_NET_OFFLINE=true cargo test --package byok-device --locked --lib measure_gateway_discovery -- --ignored --nocapture
```

[测量程序](../../crates/byok-device/src/executions/servers/discovery.rs) 用一个 Gateway 的不同 Serving 分别充当合成的上游和客户端入口。它经回环 HTTP 握手，由 `RemoteMcpStore` 和 `Toolsets::of_task` 建立真实的远端工具集。没有外网请求、模型调用或系统密钥库访问。每种规模的两种模式使用同一份上游目录，调用时已知目标 server。

## 可重复的结果

| 目录 | 模式 | 展示工具数 | schema 字节 | 估算 token | 选错 / 调用 | 额外往返 / 调用 | 平均命中列表字节 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 直接 | 8 | 1,621 | 406 | 2/9 (22.2%) | 0/9 | 0 |
| 8 | 折叠 | 2 | 634 | 159 | 2/9 (22.2%) | 9/9 | 348 |
| 64 | 直接 | 64 | 14,775 | 3,694 | 2/10 (20%) | 0/10 | 0 |
| 64 | 折叠 | 2 | 634 | 159 | 3/10 (30%) | 10/10 | 720 |
| 96 + 96 | 直接 | 192 | 44,590 | 11,148 | 4/20 (20%) | 0/20 | 0 |
| 96 + 96 | 折叠 | 4 | 1,268 | 317 | 6/20 (30%) | 20/20 | 720 |

- **前缀与 I12**。六组均在调用前后按字节比较同一请求的 `tools/list` 回包，并检查每个 `Serving::digest`，全部相同。schema 计各 server 的紧凑 JSON `tools` 数组 UTF-8 长度之和。token 粗估取总字节数除以 4 向上取整，未使用厂商 tokenizer。命中列表单独计紧凑 JSON 数组，未计 JSON-RPC 封装。没有测量厂商缓存命中率、账单或完整模型上下文。
- **选错率**。每个 server 有 9 条带目标工具名的中英文查询，含歧义查询。较大目录增加一条带末尾序号的查询。两种模式的客户端都选描述覆盖不同查询词最多的工具，同分取名字典序最小者。直接模式看全部定义，折叠模式只看前 5 个命中。用实际执行回传的名字与目标比较。两个 96 工具的 server 重复同组任务，结果只衡量这种确定性选择策略，不能外推到模型。
- **额外往返**。直接调用一次，折叠先 `tool_search` 再 `tool_call`。每次按冷查询计算，已知名字时可直接用 `tool_call`。单个远端或 stdio server 仍受 [128 个工具的握手限制](../../crates/byok-device/src/gateway/mcp.rs)。大目录同时挂载两个 server。直接模式是 Gateway 基准，[pi 的总上限](../../crates/byok-worker/src/pi/tools.rs) 会挡住这组直接展示。

## 本机计时

一次运行中，8、64、192 工具的额外搜索往返均值依次为 2,054、1,433、2,990 微秒。计时从本地客户端发起搜索到解析命中列表结束，含回环 HTTP、排队和解析。机器负载会改变数值。直接模式没有该步骤。此处没有测量模型推理、真实网络或人工审批时延。

## 发现和执行的边界

- `Gateway::serve_tracked` 的折叠参数仅在 crate 内可选，所有产品入口继续直出。[Gateway](../../crates/byok-device/src/gateway.rs) 先按会话过滤，之后才建立索引。只读会话即便收到远端的 `readOnlyHint` 也没有远端条目，两个本地入口不能调用被过滤的工具。
- [搜索](../../crates/byok-device/src/gateway/discovery.rs) 复用 ADR-0025 的 NFKC、ASCII 小写和 CJK 双字分词。按完整名称、拆开的名称和描述中各查询词的出现次数之和降序排列，同分按名称升序。只读会话快照，返回完整定义。搜索无上游请求，也不登记为成功执行。
- [调用](../../crates/byok-device/src/gateway/server.rs) 只解一层，核对准入名单后将完整内层名字与原始 JSON 参数交给原有的 `Permission`。远端仍先走 `ToolGate`，再查地址绑定的允许名单并按需问 `RemoteApprover`。原有 `Discreet` 检查输入和输出，只有成功且未超限的内层结果才进入该 Attempt 的观察记录，保留 `structuredContent`。

较大目录中，查询 `read historical stock` 时，`quote_history` 的描述命中 3 个词。月度序列工具的名字和描述各命中 `read` 和 `stock`，共得 4 分，挤掉了历史查询工具。下一轮可在相同任务上比较去重覆盖率与词频排序，先验证能否消除这次漏召回，再考虑扩大试验范围。
