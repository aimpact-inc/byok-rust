# byok-rust

byok SDK 的 Rust 版：产品把任务派给用户设备上的 coding agent，agent 用用户自己的账号和模型 key 干活。

它重写 [TypeScript 版 byok-sdk](https://github.com/aimpact-inc/byok-sdk)，并在重写时清掉技术债。完成后，这里验证过的结构再带回 TS 版。目前只有架构骨架，不能用于产品。

| 想知道 | 看 |
| --- | --- |
| 产品边界和不可破坏的约束 | [docs/spec.md](docs/spec.md) |
| crate 怎么分、一次任务怎么走 | [docs/architecture.md](docs/architecture.md) |
| 为什么这样定 | [docs/adr/](docs/adr/) |
| 先做什么、什么时候停 | [docs/plan.md](docs/plan.md) |
| TS 版的技术债和去向 | [docs/research/2026-12-23-ts-baseline.md](docs/research/2026-12-23-ts-baseline.md) |

## 现在有什么

| crate | 内容 |
| --- | --- |
| `byok-kernel` | 一次派发的全部状态规则，纯函数，对所有可达状态做了穷举测试 |
| `byok-store` | 状态和消息一次提交，SQLite 实现 |
| `byok-wire` | wire v9 信封帧，562 行 TS golden 逐字节往返；全部 payload 和 46 行 HTTP body 都有类型 |
| `byok-runtime` | 与 coding agent 的合约，每个 driver 都要过的检查，以及设备与 worker 之间的帧 |
| `byok-worker` | 每个 session 一个的 worker 进程，能驱动 Codex、Claude Code 和 pi-runtime |
| `byok-device` | 目前只有启动 worker 的部分 |

## 开发

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo xtask arch
```

真实 CLI 的测试默认不跑，要给出程序的绝对路径。测试用本机的假模型、假 key 和临时 HOME，不碰你的登录：

```bash
BYOK_TEST_CODEX=/path/to/codex BYOK_TEST_CLAUDE=/path/to/claude \
  cargo test --package byok-worker --test cli -- --ignored --test-threads=1
BYOK_TEST_PI=/path/to/pi-runtime \
  cargo test --package byok-worker --test pi -- --ignored --test-threads=1
```

`cargo xtask arch` 按 [architecture.toml](architecture.toml) 检查 crate 依赖方向，并确认纯 crate 能编译到 WASM。
