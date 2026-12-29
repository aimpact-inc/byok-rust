# ADR-0002 按依赖和安全边界拆 crate

## 决定

crate 清单和依赖方向写在 [architecture.toml](../../architecture.toml)，`cargo xtask arch` 在 CI 里检查。拆出一个 crate 必须满足至少一条：

- 它要挡住一类依赖或能力。`byok-kernel` 挡 I/O，`byok-platform` 圈住 `unsafe`，`byok-worker` 圈住 `oar` 和 pi-runtime 的 RPC，`byok-relay-wire` 让中继服务端碰不到解密，见 [ADR-0026](0026-remote-crates.md)。
- 它有两个以上真实使用方。`byok-store`、`byok-wire` 和 `byok-runtime` 属于这类。
- 它是一个可以单独部署的组合：`byok-device`、`byok-host`、`byok-cli`。
- 它是一块只有部分产品要用的核心功能：`byok-bot-collaboration`，见 [ADR-0008](0008-bot-collaboration-crate.md)；`byok-remote`，见 [ADR-0026](0026-remote-crates.md)；`byok-channels`，见 [ADR-0028](0028-telegram-and-discord.md)。

TS 版最后按这套边界重新整理成对应的包，见[新旧对照](../module-map.md)。

其余划分用模块。还没开工的 crate 在清单里标 `planned`，不建空壳。

`byok-kernel`、`byok-wire`、`byok-store` 的端口部分、`byok-host` 和 `byok-bot-collaboration` 必须能编译到 `wasm32-unknown-unknown`。这项可移植性要求独立于具体产品的部署选择。

## 理由

设备端下游只用到 TS 版公开面的一小部分：在 3661 个（入口，名字）对里，两个下游的产品代码用到 482 个，约 13%。公开面按实际用到的来开，不按 TS 的包来开。

`oar` 没有发布到 crates.io，依赖它的 crate 也就不能发布。把它关在 `byok-worker` 里，其他 crate 不受影响。

## 没有选

- **每个 TS 包对应一个 crate。** TS 的包边界混着历史原因，`protocol` 包里就有 watch、报告布局等产品功能。对齐的方向是反过来的：Rust 版验证之后，TS 的包按 crate 整理。
- **五个 crate，driver 放进 device。** 更少，但 daemon 会链接整套 agent 库（`oar` 默认特性就带来 261 个包），也失去“只有 worker 认识上游类型”这条编译期保证。
- **拆得更细。** 把密钥库、加密、OAR driver、Pi driver 各拆一个 crate。它们目前都只有一个使用方，先做模块。
