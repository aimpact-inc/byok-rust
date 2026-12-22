# ADR-0006 SDK 只收执行机制，产品功能留在产品仓

## 决定

| 归 SDK | 归产品仓 |
| --- | --- |
| Run 的重试、排队和恢复 | 群组、话题、对话界面 |
| 认证、投递、任务和审批接口 | 具体连接器、IM 机器人 |
| 工具与动作的注册、授权和回执 | 报告、图表、行情、网页 |
| 密钥存放、进程管理、Agent home | 品牌、权益、通知文案 |
| 供扩展作者使用的检查 | 模型和厂商的展示目录 |

一段逻辑进 SDK 的条件是：两个真实下游都能因此删掉自己的那一份。

扩展分两层：

1. 第一方和 SaaS 产品在编译期实现 Rust trait。工具、有外部效果的动作和连接各有一个 trait。有外部效果的动作共用一套回执流程。
2. 用户和第三方用进程外的 MCP server，加一份声明。

连接器的名字是普通字符串，由注册表校验，不进数据库约束。

Host 只有一个数据库，按聚合分行。扩展的数据放在按扩展命名的区域里。

## 理由

- TS 版的桌面示例里有 5.6 万行 TypeScript，其中 `src/host` 占 4.4 万行。AiphaBee 桌面版是把这个目录整份复制过去再改的。
- `openPersonalHost` 是 SDK 提供的组合入口，仓内只有测试在调用。
- 连接器名单写进了 SQL 的 `CHECK`（`src/host/store/store.ts:179`），加一个连接器就要改数据库结构。
- 一家厂商的 CLI 参数 `cloudflareCli` 进了设备端的准入代码。
- Host 账本把一个租户的全部状态存成一份 JSON，每次事务都整份读、改、写（`packages/server/src/execution-core/ledger.ts:293`）。

## 没有选

- **动态库插件。** Rust 没有稳定 ABI，插件还会进入 Host 的信任域。
- **所有扩展都走 MCP。** 卡片、回执和恢复要参加 Host 的事务，MCP 表达不了。

## 还没定

Bot 协作规则（TS 的 `packages/bot-collaboration`）只有 AiphaBee 一个使用方，按上面的条件先不进 SDK。M4 开工前由 owner 决定，见 [plan.md](../plan.md#要-owner-定的事)。
