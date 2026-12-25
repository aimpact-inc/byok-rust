# ADR-0013 插件用公开的 Agent Plugins 格式，包里只声明，不授权

## 决定

owner 在 2026-12-24 定下，并在 2026-12-25 补充兼容说明。

1. 插件是一个文件夹，格式优先照公开的 [Agent Plugins 1.1.0](https://agent-plugins.org/specification)，不自己定一份，也不加 byok 专用的字段。根 `plugin.json` 的 `$schema` 可以省略；如果写了，仍必须等于 `https://agent-plugins.org/schemas/1.1.0/plugin.schema.json`。TS 版在 2026-12-23 已经这样做，并放弃了自己的 `byok.plugin.json`（[byok-sdk#3400](https://github.com/aimpact-inc/byok-sdk/issues/3400)）。

   根 `plugin.json` 不存在时，依次检查 `.claude-plugin/plugin.json`、`.codex-plugin/plugin.json` 和 `.cursor-plugin/plugin.json`。优先级更高的 manifest 存在但无效或越界时直接失败，不回退到下一个目录。
2. 包里能有三样东西，都可以缺后两样：

   | 文件 | 内容 |
   | --- | --- |
   | `plugin.json`（或 `.claude-plugin/`、`.codex-plugin/`、`.cursor-plugin/` 下的 `plugin.json`） | 名字、版本、说明、作者。必填只有 `name`；`$schema` 可选（写时须为 1.1.0） |
   | `skills/<名字>/SKILL.md`（vendor manifest 可用 `skills` 指定相对路径） | 技能，格式照 [Agent Skills](https://agentskills.io/specification) |
   | `mcp.json`（vendor manifest 也认 `.mcp.json` 或内联 `mcpServers`） | 要用的 MCP server |

   `hooks.json`、`hooks/hooks.json` 和 vendor manifest 里的 `hooks` 字段都不加载，只报告。vendor manifest 里其他未知元数据字段会被忽略，不授予任何权限；`byok` 和 `permissions` 字段仍然拒绝。
3. 插件的 MCP server 先只收远端的（`streamable-http`；vendor 布局里把 `"type": "http"` 按 `streamable-http` 处理）。`stdio` 和旧的 `sse` 报告为不支持，包里其他的照装。产品自带的和用户自己在设置里加的 stdio server 不受影响，仍由 M4-6 启动。
4. 装插件不等于授权。设备有一份允许名单：名单上的工具直接跑，不在上面的先问用户。刚装的插件没有一个工具在名单上。工具自称只读不算数：它照样要问，只读的主对话也拿不到它。用户按地址添加的 server 用同一份名单。
5. 确认卡上有三个选择：允许这一次、一直允许、拒绝这一次。“一直允许”就是把这个工具加进名单，以后不管参数是什么都不再问；在设置里可以从名单上拿掉。只有用户能改名单，Host 不能经 wire 加。少了“一直允许”，定时任务这类没有人看着的任务会停在询问上：等的时间算在这次调用里，到了时间就失败（网关默认 120 秒）。
6. 名单上的一项是 server 的地址加工具名。地址变了就不再算数，重新问。删掉插件时，它在名单上的工具、登录和 key 一起删。
7. 包里不放密钥。server 要登录或要 key 时，由设备向用户要，存进密钥库。带固定 `headers` 的 server 不连接，因为包里的内容谁都看得到。
8. 安装时把技能复制一份，摘要按复制出来的内容算，之后只用这一份。用户看过以后包又变了，摘要对不上，不装。升级是换成新的一份：正在跑的任务用旧的做完，之后工具变了的会话按现有的规则重新开（I12）。
9. 技能和 server 用包里的名字，不加前缀。名字被别的插件、用户或产品占用时，不装这一项，并说明原因。
10. `plugin.json` 有错，整个包不装。某个技能或 server 有错，只跳过它，并告诉用户。指到包外面的链接一律拒绝。
11. wire v9 不变。offer 仍然只点技能和工具集的名字，Host 不知道它们来自哪个插件。

| 归 `byok-device` | 归产品 |
| --- | --- |
| 读包、检查、复制、算摘要 | 从哪里下载，插件市场，安装和授权的界面 |
| 把技能交给技能库，把 server 交给网关 | 装了哪些、开着还是关着、给哪个 Bot 用 |
| 存允许名单，每次调用前查，不在上面就问 | 确认卡，和查看、修改名单的界面 |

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

## 什么时候做

第 3 条要求设备能连远端的 MCP server，Rust 版现在还不能。这是 [M4-11](../plan.md#m4-下游切换)，在切换 AiphaBee 之前做，因为它不只为插件：AiphaBee 的用户现在就能按地址添加 server，有的要登录或填 key（`desktop/src/host/tools/connections.ts`）。读插件包是 M4-12，在切换之后做，AiphaBee 现在还没有插件。它要是在切换之前先跟进了 TS 版的插件，M4-12 就要提前。

## 这个格式说不了的事

- 需要什么权限、哪些程序、哪些 key，包里都没有地方写。安装时只能告诉用户有哪些技能和哪些地址，缺什么要到用的时候才知道。
- 没有签名，也没有内容的摘要。第 8 条的摘要只保证装上的就是用户看过的，不保证是谁写的。
- 名单不看参数。一个工具上了名单，模型给它什么内容都会发给那个 server。
- 不收 stdio 不等于不跑插件的代码：技能可以带脚本，agent 会用自己的命令工具去跑，受的是命令的权限，不是第 4 条。
- Codex 的用户设了 `approval_policy = on-request` 时，没有说明只读或无害的工具会被 Codex 拒绝，插件的工具正是这样。TS 版靠 `default_tools_approval_mode` 解决（[byok-sdk#3474](https://github.com/aimpact-inc/byok-sdk/issues/3474)），`oar` 还带不上它。
- Claude Code、Codex 和 Cursor 各自有目录布局（`.claude-plugin/plugin.json` + `.mcp.json`、`.codex-plugin/plugin.json`、`.cursor-plugin/plugin.json`），不在标准的[兼容名单](https://agent-plugins.org/compatible-clients)内也照样按上述规则读取；但各家专有的 hooks、agents、commands 等字段不会执行，只保留技能和受支持的远端 MCP server。

## 理由

- 同一个包在别处也能用。2026-12-24 的兼容名单里有 Codex、Cursor、VS Code、GitHub Copilot 和 Antigravity 等十几个。
- 标准不管授权，写明由客户端决定。这和我们的分工一致：包说明有什么，用户决定能做什么。
- 标准允许只支持一部分：不加载 hooks、不支持 stdio 都合规，并建议把没有加载的说出来。
- 规则照 TS 版（`796e03e90`，`examples/desktop-bot-app/src/host/plugins/` 的 `reader.ts`、`stage.ts` 和 `service.ts`，授权见 [byok-sdk#3474](https://github.com/aimpact-inc/byok-sdk/issues/3474)），除了三处：
  - TS 版把读包放在桌面示例里，这里放进 `byok-device`，因为路径检查和技能库、网关是同一套规则。
  - TS 版删掉插件再装回同一个地址，旧的选择还在，这里会删掉。
  - TS 版选了“一直允许”以后，参数像命令或碰到敏感路径的调用仍然会问（`packages/client/src/tool-authorization.ts:424` 的 `classifyToolCall`），还能永久禁止单个工具。这里只看名单，规则简单，没有人看着的任务也不会被某一次的参数卡住。不想用的 server 整个关掉。
- 只读的主对话拿不到插件的工具，和 TS 版一样。TS 版的主回合带 `coordinator: true`，在 tools-off 的 runtime 上只露出 Host 标为 `read` 的工具（`packages/client/src/daemon/task-runner/host-mcp-permissions.ts:59` 的 `expose`），而插件的工具没有这个标记。这里的网关现在按工具自己的 `readOnlyHint` 挑（`gateway/listed.rs`），接插件时要改成同样的规则。

## 没有选

- **自己定一份 `byok.plugin.json`。** 能写清权限、key 和定时任务，但作者要为 byok 单独写一份，写了也只是作者自己说的，不能当授权。TS 版写过完整的提案，最后没有用。
- **在标准的 `extensions` 里加 byok 的字段。** 现在没有哪个插件需要。等真有一个插件因为说不清要什么而装不好，再加。
- **现在就收 stdio。** 它是别人写的程序，以用户的全部权限运行，能读文件和上网，问不问工具都拦不住。要先有隔离的办法。真有插件离不开本机程序时再定。
- **把插件交给每个 agent 自己装。** 各家的目录和版本不同，会改动用户自己的配置，权限也绕过网关。
