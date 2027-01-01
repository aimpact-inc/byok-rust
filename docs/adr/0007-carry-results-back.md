# ADR-0007 重构成果带回 TS 版

> SDK 执行引擎名称、协议版本和聊天范围的后续决定见 [ADR-0029](0029-brain-and-chat.md)。

## 决定

1. 技术债在 Rust 版里先还。Rust 版通过下游验收后，用同样的结构重构 TS 版。这是 owner 在 2026-12-23 的裁定。
2. 带回去的是规则、边界和检查，不是翻译过去的代码。每一项都要有不依赖语言的证据，TS 版跑同一份：
   - 状态规则：由 `byok-kernel` 导出全部“状态 × 命令 → 结果”，存成一份数据文件。
   - wire：现有的 v9 golden 和加密向量。
   - runtime：合约检查的场景清单。
3. 每份数据只有一个来源。状态规则以 `byok-kernel` 为准。wire v9 的帧和 HTTP golden 以 TS 仓为准，密封内容第 2 版的向量以本仓的 [`sealed-content-v2.json`](../../crates/byok-wire/tests/golden/sealed-content-v2.json) 为准，由 `crates/byok-wire/examples/sealed_vectors.rs` 生成。另一边整份引用并记下 SHA-256，不手改。
4. TS 版一次重构一项，行为保持不变。要改行为的，先在两个版本里定成同一条规则。
5. 只因为 Rust 或操作系统而存在的部分不带回，例如 worker 的进程布局。
6. 其余各项做完后，在 TS 原仓库里把包重新整理，边界、名字、职责和依赖方向对齐 Rust 版，以 [architecture.toml](../../architecture.toml) 为准，做法见[新旧对照](../module-map.md)。这一步只移动代码，行为不变，公开入口会变。这是 owner 在 2026-12-23 的决定。
7. 两个版本都长期维护，用户自己选。公开 API 和 ADR 也尽量对齐，以 Rust 版为准：模块、名字、概念和接口的形状向 Rust 版靠，只有语言本身决定的写法可以不同。同一个问题两边只有一个决定。这是 owner 在 2026-12-24 的决定，TS 仓记在 [ADR-0094](https://github.com/aimpact-inc/byok-sdk/blob/main/docs/adr/ADR-0094-align-with-rust.md)。

哪些带回去，写在 [TS 版基线](../research/2026-12-23-ts-baseline.md#不移植的结构)的最后一列。

## 理由

TS 版有真实用户，提交也很密。直接在里面改状态规则，对错只能靠现有测试判断，而那些测试是跟着旧结构写的。Rust 版先通过 [M4 桌面验收](0027-desktop-cutover.md)，再把同一份数据文件交给 TS 版，重构的每一步就有现成的对照。

## 没有选

- **两边同时重构。** 规则还没被下游验证就写两遍，改一次要改两处。
- **另建一个 TS 仓库再搬。** 原仓库每天都在修缺陷和发版，搬的过程中每个修复都要做两遍，CI、发版和 issue 也要重建。
- **TS 版退役。** 两个版本都长期维护，由用户选。TS 版能在 Cloudflare Workers 上经 Hyperdrive 用 Postgres，Rust 版的 `PostgresStore` 不能，见 [ADR-0010](0010-postgres-store.md)。

## 代价

- 两套实现会长期并存。防止走样靠共同的数据文件，不靠对照代码。
- 从现在到 M5，TS 版继续带着这些技术债。期间 TS 仓对状态规则的修改，要同步到 `byok-kernel`。
