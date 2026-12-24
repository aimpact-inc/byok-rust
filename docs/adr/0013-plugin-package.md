# ADR-0013 插件用公开的 Agent Plugins 格式，包里只声明，不授权

状态：提案，等 owner 定。定下以后按最后一节改别的文档，再删掉那一节和这一行。

## 决定

1. 插件是一个文件夹，格式照公开的 [Agent Plugins 1.1.0](https://agent-plugins.org/specification)，不自己定一份，也不加 byok 专用的字段。TS 版在 2026-12-23 已经这样做，并放弃了自己的 `byok.plugin.json`（[byok-sdk#3400](https://github.com/aimpact-inc/byok-sdk/issues/3400)）。
2. 包里能有三样东西，都可以缺后两样：

   | 文件 | 内容 |
   | --- | --- |
   | `plugin.json` | 名字、版本、说明、作者。必填的只有 `$schema` 和 `name` |
   | `skills/<名字>/SKILL.md` | 技能，格式照 [Agent Skills](https://agentskills.io/specification) |
   | `mcp.json` | 要用的 MCP server |

   标准里的 `hooks.json` 不加载，只报告。
3. 插件的 MCP server 先只收远端的（`streamable-http`）。`stdio` 和旧的 `sse` 报告为不支持，包里其他的照装。产品自带的和用户自己在设置里加的 stdio server 不受影响，仍由 M4-6 启动。
4. 装插件不等于授权。插件的每个工具默认每次都问，用户可以逐个改成允许或不允许。工具自称只读不算数：它照样要问，只读的主对话也拿不到它。
5. 用户的选择跟着 server 的地址和工具名走。地址变了，从“每次都问”重新开始。删掉插件时，它的选择、登录和 key 一起删。
6. 包里不放密钥。server 要登录或要 key 时，由设备向用户要，存进密钥库。带固定 `headers` 的 server 不连接，因为包里的内容谁都看得到。
7. 安装时把技能复制一份，摘要按复制出来的内容算，之后只用这一份。用户看过以后包又变了，摘要对不上，不装。升级是换成新的一份：正在跑的任务用旧的做完，之后工具变了的会话按现有的规则重新开（I12）。
8. 技能和 server 用包里的名字，不加前缀。名字被别的插件、用户或产品占用时，不装这一项，并说明原因。
9. `plugin.json` 有错，整个包不装。某个技能或 server 有错，只跳过它，并告诉用户。指到包外面的链接一律拒绝。
10. wire v9 不变。offer 仍然只点技能和工具集的名字，Host 不知道它们来自哪个插件。

| 归 `byok-device` | 归产品 |
| --- | --- |
| 读包、检查、复制、算摘要 | 从哪里下载，插件市场，安装和授权的界面 |
| 把技能交给技能库，把 server 交给网关 | 装了哪些、开着还是关着、给哪个 Bot 用 |
| 每次调用前问 `Permission` | 用户对每个工具的选择 |

例如股票投研：

```
equity-research/
  plugin.json                  {"$schema": "https://agent-plugins.org/schemas/1.1.0/plugin.schema.json",
                                "name": "equity-research", "version": "0.1.0"}
  skills/hk-consensus/SKILL.md 怎么收集和核对
  mcp.json                     {"$schema": "https://agent-plugins.org/schemas/1.1.0/mcp.schema.json",
                                "mcpServers": {"market-data":
                                  {"type": "streamable-http", "url": "https://example.com/mcp"}}}
```

## 现在还缺什么

第 3 条要求设备能连远端的 MCP server，而 Rust 版现在不能，计划里也没有：M4-6 只启动 stdio 的。[ADR-0012](0012-placement-of-remaining-features.md) 漏了这一项。它不只为插件：AiphaBee 的用户现在就能按地址添加 server，有的要登录或填 key（`desktop/src/host/tools/connections.ts`），切换后会停。

## 这个格式说不了的事

- 需要什么权限、哪些程序、哪些 key，包里都没有地方写。安装时只能告诉用户有哪些技能和哪些地址，缺什么要到用的时候才知道。
- 没有签名，也没有内容的摘要。第 7 条的摘要只保证装上的就是用户看过的，不保证是谁写的。
- 不收 stdio 不等于不跑插件的代码：技能可以带脚本，agent 会用自己的命令工具去跑，受的是命令的权限，不是第 4 条。
- Codex 的用户设了 `approval_policy = on-request` 时，没有说明只读或无害的工具会被 Codex 拒绝，插件的工具正是这样。TS 版靠 `default_tools_approval_mode` 解决（[byok-sdk#3474](https://github.com/aimpact-inc/byok-sdk/issues/3474)），`oar` 还带不上它。
- Claude Code 有自己的目录和文件名（`.claude-plugin/plugin.json`、`.mcp.json`），也不在标准的[兼容名单](https://agent-plugins.org/compatible-clients)里。只为它写的插件不能直接装。byok 自己读包，所以装好的插件在 Claude Code 里跑任务时照样能用。

## 理由

- 同一个包在别处也能用。2026-12-24 的兼容名单里有 Codex、Cursor、VS Code、GitHub Copilot 和 Antigravity 等十几个。
- 标准不管授权，写明由客户端决定。这和我们的分工一致：包说明有什么，用户决定能做什么。
- 标准允许只支持一部分：不加载 hooks、不支持 stdio 都合规，并建议把没有加载的说出来。
- 规则照 TS 版（`796e03e90`，`examples/desktop-bot-app/src/host/plugins/` 的 `reader.ts`、`stage.ts` 和 `service.ts`，授权见 [byok-sdk#3474](https://github.com/aimpact-inc/byok-sdk/issues/3474)），除了三处：
  - TS 版把读包放在桌面示例里，这里放进 `byok-device`，因为路径检查和技能库、网关是同一套规则。
  - TS 版删掉插件再装回同一个地址，旧的选择还在，这里会删掉。
  - 只读的主对话拿不到插件的工具，是沿用 `Launch::read_only` 对用户自己的 MCP server 的规则：没有人知道它们做什么。网关现在按工具自己的 `readOnlyHint` 挑（`gateway/listed.rs`），接插件时要改。

## 没有选

- **自己定一份 `byok.plugin.json`。** 能写清权限、key 和定时任务，但作者要为 byok 单独写一份，写了也只是作者自己说的，不能当授权。TS 版写过完整的提案，最后没有用。
- **在标准的 `extensions` 里加 byok 的字段。** 现在没有哪个插件需要。等真有一个插件因为说不清要什么而装不好，再加。
- **现在就收 stdio。** 它是别人写的程序，以用户的全部权限运行，能读文件和上网，问不问工具都拦不住。要先有隔离的办法。真有插件离不开本机程序时再定。
- **把插件交给每个 agent 自己装。** 各家的目录和版本不同，会改动用户自己的配置，权限也绕过网关。

## 定下以后要改的

- `docs/plan.md` 加两个工作包：
  - M4-11，`byok-device`：网关连接远端的 MCP server，分不用登录、填 key 和浏览器登录三种。切换 AiphaBee 之前做。
  - M4-12，`byok-device`：读插件包。依赖 M4-5 和 M4-11，在切换之后做，因为 AiphaBee 现在还没有插件。
- ADR-0012 补上远端 MCP server 这一行，并改掉“启动 stdio 的 MCP server”是为了第三方扩展的说法。
- [ADR-0006](0006-sdk-and-product-boundary.md) 的“加一份声明”指到这里，`docs/architecture.md` 里“声明说明需要什么权限”那一句删掉。
