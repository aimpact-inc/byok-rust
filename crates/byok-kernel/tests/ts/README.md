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

## What the 604 cases cover

[The comparison](../device_ts_cases.rs) checks the state, report and common effects of one
reducer call. The owners below are the [work packages](../../../../docs/plan.md) that verify
each behavior. The test fixes all three totals and checks each exception group.

| Category | Cases | Reason | Verification |
| --- | ---: | --- | --- |
| Match | 229 | Same observations after mapping the TS phases and events | M2-2 |
| Documented difference | 79 | Rust makes a different decision or combines steps | See `DIFFERENCES` below |
| No direct comparison | 296 | No separate kernel input for this step | See `NOT_PORTED` below |

### NOT_PORTED

| Event group | Cases | Reason | Verification |
| --- | ---: | --- | --- |
| admission | 42 | Admission passes only its result to the kernel | M2-3a |
| startup and session binding | 49 | Worker lifetime replaces JS object ownership | M2-3c |
| terminal, retry and finish | 93 | Persist once, resend the report and retry cleanup separately | M2-3a, M2-3b, M2-3c |
| approval dispatch and stale decisions | 25 | Advance the queue in the decision and ignore stale answers | M2-2, M2-5 |
| steer failure | 12 | Leave the message unacknowledged | M2-3b |
| Agent messages | 37 | Delivery belongs to the product | M2-3d checks rejection of unsupported offers only |
| shutdown | 38 | The device stops work across executions | M2-3c |

### DIFFERENCES

Look up a case by TS row ID, event and starting phase in the test. The test also checks the
exact Rust outcomes and their frequencies.

| Row and context | Cases | Reason | Verification |
| --- | ---: | --- | --- |
| X1 | 2 | The coordinator refuses a later claim after early cancellation | M2-3b |
| X2, X2a, X2b, X3, X3b | 11 | Persist cancellation before acknowledgement | M2-3a, M2-3b |
| C7, C8 after claim | 5 | Wait for proof of shutdown even after a failed start | M2-3c |
| C7 before claim | 1 | Decline before a claim | M2-3a |
| A7 | 1 | Denial applies to one call | M2-5 |
| A9 | 1 | The Host always sees the first request | M2-5, M2-3d |
| T1 | 1 | The kernel has no required Agent message | M2-3d checks rejection of unsupported offers only |
| T10 | 2 | Cleanup needs no second report commit | M2-3a, M2-3c |
| F-TURN, turn ended during approval | 1 | The turn ended while the approval was pending | M2-5, M2-3d |
| F-CLAIM, received or admitting | 2 | Received covers the steps before a durable claim | M2-3a |
| F-CLAIM, declined or finished | 4 | Late admission releases its own lock | M2-3c, M2-4 |
| F-ADMISSION, F-CLAIM, F-RUNTIME, F-TURN, F-TERMINAL failure events | 43 | Nine failures map to one input | M2-3a |
| F-APPROVAL | 2 | Missing request ID in the TS table | M2-3d, M2-5 |
| F-OFFER | 1 | Missing offer in the TS table | M2-3d |
| WRONG-TASK, STALE-GENERATION | 2 | Route the input to its execution before deciding | M2-3a, M2-3b |

Finishing with a dispatched approval spans several calls. TS withdraws it and sends the Host
a rejection. The Rust kernel ends without that extra notification. This difference adds no
case to the totals above. M2-5 and M2-3d cover the approval and its wire effects.
