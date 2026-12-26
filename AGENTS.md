# byok-rust · Agent 工作约束

byok SDK 的 Rust 版，重写 TypeScript 版 `aimpact-inc/byok-sdk`。完成后，验证过的结构带回 TS 版（[ADR-0007](docs/adr/0007-carry-results-back.md)）。

## 权威

- [docs/spec.md](docs/spec.md)：产品边界和不可破坏的约束。
- [architecture.toml](architecture.toml)：crate 清单和依赖方向，CI 强制执行。
- [docs/adr/](docs/adr/)：已定的决定。被取代的 ADR 在同一个提交里删除或加回链。
- [docs/plan.md](docs/plan.md)：里程碑、验收和停止条件。任务进度记在 GitHub issue，不写进这里。

## 规则

1. 一次执行的状态能不能变，只由 `byok-kernel` 决定。Bot 协作自己的状态由 `byok-bot-collaboration` 的 `rules` 决定（[ADR-0008](docs/adr/0008-bot-collaboration-crate.md)）。store、HTTP handler 和 worker 都不得比较 phase 来做判断。
2. 改变 Run 和它的 attempt 只有 `byok_store::runs::apply`，以及它的简写 `submit`、`execute` 和 `report`。不属于 Run 的 attempt 只有 `byok_store::offer` 和 `byok_store::execute`。
3. `oar` 的类型和 pi-runtime 的 RPC 只能出现在 `byok-worker`。不 fork `oar`，不依赖 `pi-runtime` 和 `rpi-*` crate。对 pi-runtime 的需求提到它的仓库。
4. 任何代码都不按 runtime 名字分支。差异写进 `Descriptor`。
5. `unsafe` 只能出现在 `byok-platform`。
6. 一个构建只说一个 wire major。不做双读、别名或旧格式回退。
7. golden 文件整份替换，不改单行。来源记在 `crates/byok-wire/tests/golden/README.md`。
8. 新 crate 先在 `architecture.toml` 从 `planned` 改成 `active`。清单之外的 crate 要先有 ADR。
9. TS 版的实现只当行为的证据，不当结构的范本。写得不好的地方在这里直接改好，把原来的问题、新的做法和理由记进 [TS 版基线](docs/research/2026-12-23-ts-baseline.md)，TS 版重整时照用。会改变用户看到的行为或 wire v9 的，先问 owner。移植一条规则时，在 PR 里写出它在 TS 版的 `file:line` 和它保护的东西；说不出保护什么的规则不移植。

## TypeScript 阶段 E 的 API 冻结

从 [#270](https://github.com/aimpact-inc/byok-rust/issues/270) 的 API 冻结标签创建起，到 [byok-sdk 阶段 E](https://github.com/aimpact-inc/byok-sdk/issues/3526) 合入其 `main` 为止，修改 Rust 公开 API 前，先在 [byok-sdk#3499](https://github.com/aimpact-inc/byok-sdk/issues/3499) 留言说明受影响的 Rust 路径和 TS 名称映射。冻结基线取自 [byok-sdk#3510](https://github.com/aimpact-inc/byok-sdk/issues/3510) 记录的标签提交及其 `api.tsv`。

## 测试

- 状态规则用穷举，不用举例。
- 新的 store 后端要通过 `crates/byok-store/tests` 里的同一组检查。
- 新的 driver 要通过 `byok_runtime::testing::check_runtime`。
- 安全和崩溃恢复的结论要有真实进程的证据，编译通过不算。

## 提交前

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --package <改到的 crate> --locked
cargo xtask arch
```

改了公开接口，先跑 `cargo xtask api`，把生成的 `api.tsv` 一起提交，否则 `cargo xtask arch` 失败。

PR 和 main 都不自动跑 CI。全量测试在里程碑手动触发 `CI` 工作流。

提交信息和 PR 不写 AI 署名。
