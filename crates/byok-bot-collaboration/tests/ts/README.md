# Cases of the TypeScript Bot collaboration rules

Recorded from [aimpact-inc/byok-sdk](https://github.com/aimpact-inc/byok-sdk) at commit
`ed772a78ef022ee0a330516a0c6e88235be3a189` (Apache-2.0). Each line holds one distinct call of a rule
in `packages/bot-collaboration/src/rules`: `rule`, `args`, the rows `before` and `after`, and `result`
or `error`, with sorted keys. A case holds only the rows of its thread or root, and turns without
their request text. A case about what a turn does to other threads (`applyOpenThread` and the like)
has in `notes` what became of each item. A case about reports to the main thread holds the reports
without their text.

The calls are those that the tests of that commit make: `coalesce`, `thread-lifecycle-contract`, and
`autonomy`, `coalesce`, `commands`, `outcome`, `priority`, `sync`, `terminal-facts` and `threads` in `rules`; and
for cards and questions only, `commit-contract`, `card-call-contract` and `rules/questions`. The
fuzz test of `coalesce` is left out, because its random walk states no single results. The files ran
unchanged on Bun 1.5.0, with a clock that stands still, behind a wrapper that writes down every call
from outside. To record again:

```bash
bun export.ts <byok-sdk checkout>
```

The TypeScript SDK is the authority for these results. Replace the file as a whole; never edit a
line.

| File | Cases | SHA-256 | Used by |
| --- | ---: | --- | --- |
| `rule-cases.ndjson` | 800 | `fb1e4f8a1dee5d98bdf270740e8dc6c75977d575bdd35809544abd1df98a0265` | `ts_cases.rs` |

[The comparison](../ts_cases.rs) builds the rows of Rust from the tables of a case, asks `decide`
and compares what a user or the Host can observe. It counts each group.

| Category | Cases | List in the test |
| --- | ---: | --- |
| Same result | 728 | |
| Documented difference | 22 | `DIFFERENCES`, with both results and the reason |
| No rule here | 50 | `NOT_PORTED`, with the place where the behavior belongs |
