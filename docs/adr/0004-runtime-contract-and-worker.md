# ADR-0004 自有运行时合约，agent 跑在独立进程

## 决定

1. `byok-runtime` 定义 byok 自己的合约：`Descriptor`、`Launch`、`Event`、`Runtime`、`Control`。`oar` 和 `rpi-*` 的类型不出现在合约里。
2. 两个 driver 都在 `byok-worker` 里。`oar` 负责外部 CLI（Claude Code、Codex 等），`rpi-harness` 负责原生 Pi。不用 `oar` 驱动 `rpi --mode rpc`，它的 Pi 适配器不支持 Host 的 MCP 工具。
3. 每个 session 一个 worker 进程，由设备启动。启动参数和 provider key 经私有管道交付。
4. 环境变量由设备算好后整份传入，driver 不读自己的环境。默认继承用户环境，去掉 `CLAUDECODE` 和 `BYOK_*`，临时目录指向受管目录。
5. 工具审批默认交给 agent 和用户自己的配置。Host 可以选择接管，接管后每次调用都要过 `ToolGate`；做不到的 runtime 直接拒绝启动。
6. `close()` 返回成功，等于证明这个 session 的进程全部结束。证明不了就返回错误，workspace 继续锁住。
7. 失败要注明证据来自结构化信号还是文本。模型能写出来的文本不算证明。

第 4、5 条沿用 TS 仓 ADR-0037 的裁定。

## 依赖规则

- `oar` 用 git rev 固定。它 12 月 20 日才建仓，唯一的 tag 之后还在改 API。
- `rpi-*` 从 crates.io 用 `=1.4.0` 固定，每个 crate 都要写，因为它们之间的依赖是范围版本。只有要带补丁时才用 `aimpact-inc/pi-rust` fork。
- 不启用 `oar/dsh-sqlite` 和 `rpi-harness/durable-sqlite`，不依赖 `rpi-cli`。它们用的 rusqlite 是 0.37 和 0.31，都链接 `sqlite3`。

2026-12-23 实测（`oar` 45f67fd，`pi-rust` f8ac681）：同一个 crate 依赖 `oar` 默认特性、`rpi-harness` 和 `rpi-runtime`，`cargo check` 通过；两个 SQLite 特性都打开时，cargo 报 `links = "sqlite3"` 冲突，无法解析。

## 理由

- shell 工具和 agent 跑在一起。放进 daemon，agent 就和设备密钥、账本处在同一个进程。
- 两个库都默认读宿主环境：`oar` 的 `Launch.clean` 默认是 `false`，也没有对外的开关；`rpi-tools` 的 `OsExecutionEnv` 要显式传入环境才不继承。独立进程只带我们给的环境，两边的问题一次解决。
- `oar` 对 ACP 类 agent 没设审批策略时，默认选 `allow_always`（`src/runtimes/acp/approvals.rs`）。byok 在合约里把“谁来批”写清楚，不依赖上游默认值。

## 没有选

- **模型请求都经 daemon 转发，worker 拿不到 key。** 要让它真正有保护作用，还得用系统隔离挡住同用户的进程，这与 ADR-0037 的裁定相反。
- **只用 `oar`，把 Pi 做成它的自定义 backend。** 事件流能统一，但 byok 的核心合约会依赖一个没发布、刚建仓的库。

## 要向上游提的

`oar`：整份环境模式；带类型的清理结果；失败来源；去掉 CLI 和语音依赖的特性；发布到 crates.io。

`rpi`：审批 hook 与取消并行等待；公开轮次上限的设置；关闭 `jsonschema` 0.18 默认开启的 `resolve-http` 和 `resolve-file`；升级 rusqlite。
