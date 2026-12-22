# Cases of the TypeScript task reducer

Recorded from [aimpact-inc/byok-sdk](https://github.com/aimpact-inc/byok-sdk) at commit
`ed772a78ef022ee0a330516a0c6e88235be3a189` (Apache-2.0). Each line holds the arguments and the result
of one distinct call of `reduce` in `packages/client/src/daemon/task-runner/reducer.ts`:
`{"event", "result", "snapshot"}`, with sorted keys.

The calls are those that the tests of that commit make: all of `task-runner-reducer-table.test.ts`,
then `task-runner-reducer.test.ts` without its fuzz test, whose random walk states no results, and
without its test that only reads source files. The files under test ran unchanged on Bun 1.4.5,
behind a wrapper that writes down every call.

The TypeScript SDK is the authority for these results. Replace the file as a whole; never edit a
line.

| File | Cases | SHA-256 | Used by |
| --- | --- | --- | --- |
| `reducer-cases.ndjson` | 604 | `b728fbae6f90ece1a3f47d88177a36c2131723c5996a3436c0518e98327bf02e` | `device_ts_cases.rs` |
