# Golden fixtures of wire v9

Copied unchanged from `packages/protocol/src/__tests__/golden/` in
[aimpact-inc/byok-sdk](https://github.com/aimpact-inc/byok-sdk) at commit `ed772a78ef022ee0a330516a0c6e88235be3a189` (Apache-2.0).
The TypeScript SDK is the authority. Replace the files as a whole; never edit a line.

| File | SHA-256 | Used by |
| --- | --- | --- |
| `v9.envelopes.ndjson` | `b550aae26b88e95929cc94e4ec422c24dcf7fdd2a139b64a62b0ea7ffd4a7955` | `golden_v9.rs` |
| `v9.http.ndjson` | `d266c84a91805691101494e1a705d0f83a0190f91329a9f94bc9a95ac98a6451` | M1, not read yet |
| `wire-v9.schema.json` | `8d2429ae4610a2f9ae4ed2ea45c77626853ac42e549b285c2aa0156abb847c7c` | M1, not read yet |

## Task payloads

`generate-task-payloads.ts` writes these files from the TypeScript decoder at the same commit, with zod 4.6.7 and Bun 1.4.5.

| File | SHA-256 | Used by |
| --- | --- | --- |
| `v9.task-outputs.ndjson` | `346ec123cd7f2f31e7fcb4d1b05f7a88828dd40fd0de516c41f6f9989a39c67d` | `task_payloads.rs` |
| `v9.task-cases.ndjson` | `493de35798ae99b9a8b5ce41d05386e959204f91525040482170874ac4978736` | `task_payloads.rs` |

- `v9.task-outputs.ndjson` has the payload that the TypeScript codec writes for each `task.*` golden line. Of 472 lines, 174 are `unchanged` and 298 have the same values in schema key order.
- `v9.task-cases.ndjson` has valid payloads, edits of them, and the verdict or output for each edit. `typescript: accepted` marks input that this crate refuses on purpose: a lone surrogate, which a Rust string cannot hold, and JSON deeper than 130 levels, where TypeScript has no limit but the stack.

To replace both files, export the TypeScript sources, link their packages, and run the script:

```bash
git -C <byok-sdk> archive ed772a78e packages/protocol | tar x -C <export>
ln -s <byok-sdk>/packages/protocol/node_modules <export>/packages/protocol/node_modules
bun crates/byok-wire/tests/golden/generate-task-payloads.ts <export>
```
