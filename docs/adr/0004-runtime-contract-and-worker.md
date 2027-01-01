# ADR-0004 自有运行时合约，直接用 OAR，内置 Pi 走 RPC

> SDK 执行引擎名称、协议版本和聊天范围的后续决定见 [ADR-0029](0029-brain-and-chat.md)。

## 决定

1. `byok-runtime` 定义 byok 自己的合约：`Descriptor`、`Launch`、`Event`、`Runtime`、`Control`。上游的类型不出现在合约里。
2. 外部 CLI（Claude Code、Codex 等）以及本机已安装 CLI 的路径扫描都由 `byok-worker` 直接依赖 `oar` crate 来驱动和发现（`Workers::detect_agents`）。产品和 Host 进程不链接 `oar`，也不在产品仓复制第二套 ACP 驱动。不维护 fork，需要的改动提回上游。
3. 内置 Pi 用 [pi-runtime](https://github.com/aimpact-inc/pi-runtime)。它是独立的可执行文件，`byok-worker` 用 [RPC](https://github.com/aimpact-inc/pi-runtime/blob/main/docs/rpc.md)（标准输入输出）驱动它，不编进 byok 的程序。需求提到它的仓库，那里不收任何一个产品的专用逻辑。
4. 每个 session 一个 worker 进程，由设备启动。它是单独的可执行文件 `byok-worker`，和 `byok` 放在同一个目录，一起发布。启动参数和 provider key 经私有管道交付。worker 再经标准输入把 key 交给 pi-runtime。
5. pi-runtime 没有自带的读写和命令工具，只使用 byok 注册的工具。文件、命令和 Host 的 MCP 工具都由 worker 执行。
6. 环境变量由设备算好后整份传入，driver 不读自己的环境。默认继承用户环境，去掉 `CLAUDECODE` 和 `BYOK_*`，临时目录指向受管目录。
7. 工具审批默认交给 agent 和用户自己的配置。用户没有另外规定时，agent 可以写自己的工作目录，也可以查网页；其他要问的事没有人回答，当场算拒绝，任务接着做。Host 可以选择接管，接管后每次调用都要过 `ToolGate`；做不到的 runtime 直接拒绝启动，除非产品另外点名（见下）。
   用户可以在设备上打开“不问直接执行”（`Launch::without_asking`），也随时可以收回。打开以后，Codex 不问，也不用沙箱；Claude Code 跳过询问。用户自己写的规则仍然有效：禁止的照样禁止，Claude Code 的 `ask` 规则没有人回答就拒绝。只读的主对话和 `ToolGate` 都不受它影响。内置 Pi 没有自己的询问，开关对它的作用见第 10 条。它只在设备上，不进 wire：Host 不能设，offer 带了没见过的字段一律在认领前拒绝。产品要给用户这个开关，得先让用户明确同意。
   开关可以按 agent 打开（`Consent::Only`），同意一个不等于同意别的。问不了又关不住的 runtime 在 `Descriptor` 里写 `only_without_asking`，用户没有对它打开开关时，它不接任务；它也做不了只读的主对话。
   Host 接管审批时，产品可以让指定的 runtime 照样按用户自己的规则管它自带的工具（`Runtimes::with_own_rules`），用在做不到 `ToolGate` 的 Codex 和 Claude Code 上。只有 offer 点名了这个 runtime 才算数，`auto` 仍然只选做得到 `ToolGate` 的。设备给它的工具（Host 的、插件的、搜索的）照旧每次先问 Host，由设备自己的 MCP 网关来问；等回答的时间算在网关的 120 秒里，超时就算没有执行，问题随之撤回。这个名单由产品在设备上写死或让用户选，Host 设不了。
   除了 Codex 和 Claude Code，worker 还驱动用户自己装的 Grok、OpenCode 和 Antigravity（`agy`）（走 `oar` ACP），以及 DeepSeek Harness（`dsh`）、Hermes（`hermes`）和 Oh My Pi（`omp`）（走 worker 内建的轻量 ACP 通道，共用同一套 `ProcessTrees`、`Redactor` 和工作目录钩子检查）。Grok 会问，所以和 Codex、Claude Code 一样按用户的规则跑，不需要额外开关：worker 替用户回答，放行设备给的工具和工作目录里的文件（范围和内置 agent 一样，`.git` 和 `.agents` 除外），其余当场拒绝；Grok 一被拒绝就结束整个回合，这个回合算失败，并写明是哪个工具。OpenCode、Antigravity、DeepSeek Harness、Hermes 和 Oh My Pi 不把问题交给宿主，也没有沙箱，所以写了 `only_without_asking`：默认关闭，用户确认打开后即可使用，再关即撤回。
   对个人助理产品，Host 可以在 `Product::main_uses_task_tools` 中允许已授权的主 Agent 在正常对话（`Authority::Owner` / `Authority::Bot` 且非夜间整理）里直接使用任务工具并同时保留 `open_thread` 委派能力，此时不再要求 `read_only`（由设备网关继续审批设备提供的外部/插件工具）；外部不可信输入（`Authority::Outside`）和夜间整理（`Dream`）仍强制保持 `read_only`（`coordinator: true`），拒绝 `read_only = false` 的 runtime。
8. `close()` 返回成功，等于证明这个 session 的进程全部结束。证明不了就返回错误，workspace 继续锁住。
9. 失败要注明证据来自结构化信号还是文本，并归到 wire v9 的一个失败分类。模型能写出来的文本不算证明，也不能用来分类；没有结构化原因就写“未知”。Antigravity 1.6.5 连失败本身都不说：模型服务拒绝请求时，它把错误当成回答的文字发出来，回合照样算完成，只能等它改。
10. 内置 agent 的 `read` 和 `web_fetch` 不受限制，命令和写文件由第 7 条的开关决定。关着时命令一律当场拒绝，`write` 和 `edit` 只能写工作目录和用户共享出来可写的目录，任务接着做；Rust 版还没有这种共享，所以现在只有工作目录。这些目录里任何一层的 `.git` 和 `.agents` 都不能写。打开以后，这些工具有用户的全部权限。任务点名了范围，文件工具就拒绝范围之外的路径。命令不受范围限制，所以有范围的任务必须由 Host 接管审批。

第 2、3 条是 owner 在 2026-12-23 的裁定。第 3 条原来写的是 pi-rust，同一天改为从它分出来的 pi-runtime：没有终端界面、插件和自带工具，只给宿主用。第 6 条沿用 TS 仓 ADR-0037 的裁定。第 7 条是 owner 在 2026-12-24 的裁定，和那一份不同：TS 版默认就不问，要改成和这里一样。第 10 条在 2026-12-23 给了内置 agent 用户的全部权限，因为 Codex 和 Claude Code 也是这样；第 7 条改了那两个的默认值，所以 owner 在 2026-12-24 让开关同样管内置 agent（[byok-sdk#3557](https://github.com/aimpact-inc/byok-sdk/issues/3557) 第 2 点）。按 agent 分开的开关和 `with_own_rules` 是 owner 在 2026-12-29 批准的：Boki 的 Host 接管审批，本机已经装好、登录好的 Claude Code 和 Codex 因此一个都用不了。

## 依赖规则

- `oar` 固定到上游的一个提交。它 12 月 20 日才建仓，唯一的 tag 之后还在改 API。发布到 crates.io 后改用版本号。
- 不依赖 `pi-runtime` 和任何 `rpi-*` crate。`cargo xtask arch` 按包名前缀检查每个 crate 的直接依赖，起别名也拦得下；`deny.toml` 按名单检查整棵依赖树。
- pi-runtime 按版本和 SHA-256 固定，摘要对不上就拒绝启动。
- 许可证白名单是 pi-rust 的那一份，加上 ISC 和 CDLA-Permissive-2.0。`oar` 通过 rustls 引入 `ring`、`rustls-webpki`、`untrusted` 和 `webpki-roots`，要用到这两种。owner 在 2026-12-23 批准。再放宽也要 owner 批准。发布可执行文件时附上第三方许可证文本。

## 理由

- worker 单独成一个文件，`byok` 里就没有任何 agent 库，它持有的设备密钥和账本也不和这些代码在一起。crate 的依赖方向不变，照样由 `cargo xtask arch` 检查。两个文件版本不一致时，管道的第一帧就对不上，设备拒绝启动它。
- `byok` 只在自己的真实路径旁边找 worker，不查 `PATH`，所以别的同名程序不会被启动。
- shell 工具和 agent 跑在一起。放进 daemon，agent 就和设备密钥、账本处在同一个进程。
- `oar` 默认读宿主环境：`Launch.clean` 默认是 `false`，也没有对外的开关。独立进程只带我们给的环境，问题一次解决。
- `oar` 对 ACP 类 agent 没设审批策略时，默认选 `allow_always`（`src/runtimes/acp/approvals.rs`）。byok 在合约里把“谁来批”写清楚，不依赖上游默认值。
- 默认就能写工作目录，因为写不了的话，定时整理记忆这类任务什么也没写却算成功，用户也会为了得到一个文件就打开开关。Codex 在用户没有信任过的目录里默认只读，所以用户没有写 `sandbox_mode` 时，worker 给它 `workspace-write`：命令在沙箱里跑，除了工作目录和设备给的临时目录都写不了，也不能联网。Windows 上用的是 `unelevated` 沙箱，挡不住联网；这是 owner 在 2026-12-24 接受的代价，换来不用用户自己先去配置 Codex。Claude Code 用 `acceptEdits`。能读文件又能开网页的 agent 可以把内容发出去，这一点和以前一样。
- 工作目录是 Agent home，写它的只有 agent，所以里面的 `.claude` 和 `.codex` 不算用户的配置，两个 agent 都不读。读的话，前一个 agent 留下的 hook 或 MCP 服务会在后一个 agent 的沙箱外面跑，只读的主对话也不例外（2026-12-24 实测）。代价是 Claude Code 也不读 home 里的 `CLAUDE.md` 和技能；要长期带着的说明走 `Launch::instructions`。
- 后来的 ACP agent 同样不跑工作目录里留下的东西（2026-12-29 实测）。Grok 不信任的目录里的配置它自己就不读；OpenCode 靠 `OPENCODE_CONFIG_PROJECT_DISABLE` 关掉；Antigravity 以及通用 ACP 驱动（DeepSeek Harness、Hermes、Oh My Pi）在工作目录里存在 `.agents`/`.agent`/`_agents`/`_agent` 下的 `hooks.json`、`mcp_config.json`、`plugins` 或 `plugins.json` 时拒绝启动，并写明是哪个。
- 恢复会话时，规则以用户现在的配置为准。Codex 自己会沿用会话开始时的规则，用户后来收紧了也不管（同一天实测）。
- 打开开关后 Codex 必须连沙箱一起去掉。用户没有配置过沙箱时，只关掉询问的 Codex 写不了 Agent home，也调不了设备的工具，等于没有开（Codex 0.179.0，2026-12-24 实测）。代价是用户自己写的 `sandbox_mode` 这时也不生效。
- 会话记得自己开始时有没有打开开关，不一样就换新会话。Codex 恢复会话时沿用存下来的权限：实测收回以后恢复旧会话，它照样写文件。
- 开关关着时，内置 agent 的命令一条都不放行。要放行“无害”的命令，就得按文本判断一条 shell 命令，而 `bash` 没有沙箱，判断错了没有东西接住。代价是 agent 这时不能搜索、移动和删除文件；要看目录里有什么，就 `read` 这个目录。记忆可以删：任务带着设备的记忆工具时，`memory_save` 存空内容就是删除。设备给的临时目录也不能写，因为任务的技能在里面，而除了命令没有别的要用它。`write` 和 `edit` 也不写工作目录里任何一层的 `.git` 和 `.agents`（owner，2026-12-27）：留在 `.git` 里的钩子和设置，会在以后有人在这个目录里运行 `git` 时生效，那时开关管不到；Codex 会读 `<cwd>/.agents/skills`，留在那里的文件会以文字的形式进入同一个 home 以后的 Codex 会话。Codex 自己也把这两个目录设成只读，Claude Code 对这类路径仍然要问。检查只看名字，所以挡不住 agent 在工作目录里拼出一个 `git` 会当成裸仓库的目录。Codex 还把 `.codex` 设成只读，内置 agent 能写它。
- pi-runtime 的每次工具调用都是一条发给 worker 的请求，所以 `ToolGate` 对它天然成立。
- `oar` 自带的 Pi 适配器不支持 Host 的 MCP 工具，所以 pi-runtime 的 RPC 由 byok 自己的 driver 来说。

## 没有选

- **模型请求都经 daemon 转发，worker 拿不到 key。** 要让它真正有保护作用，还得用系统隔离挡住同用户的进程，这与 ADR-0037 的裁定相反。
- **把 pi-runtime 链接进 worker。** 它的 PRD 要求以独立可执行文件交付，它崩溃时也不会带走 worker。
- **两个都支持。** pi-rust 是带界面的完整程序，协议和 pi-runtime 不同，多接一个只会多一份 driver。
- **`byok` 自己换个角色当 worker。** 只发布一个文件，但 `oar`、图片和压缩库都会链接进持有密钥的程序，`byok-cli` 也要依赖 `byok-worker`。
- **fork `oar`。** TS 仓的 OAR fork 带着 66 处改动，每次升级都要重放，现在正在删除（TS 仓 #3433）。
