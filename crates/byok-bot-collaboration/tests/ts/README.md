# Cases of the TypeScript Bot collaboration rules

Recorded from [aimpact-inc/byok-sdk](https://github.com/aimpact-inc/byok-sdk) at commit
`fdd4c9408b564af30d7a8f8a6a8c76541d118c67` (Apache-2.0). Each line holds one distinct call of a rule
in `packages/bot-collaboration/src/rules`: `rule`, `args`, the rows `before` and `after`, and `result`
or `error`, with sorted keys. A case holds only the rows of its thread or root, and turns without
their request text. A case about what a turn does to other threads (`applyOpenThread` and the like)
has in `notes` what became of each item. A case about reports to the main thread holds the reports
without their text.

The calls are those that the tests of that commit make: `coalesce`, `thread-lifecycle-contract`, and
`autonomy`, `coalesce`, `commands`, `outcome`, `priority`, `sync`, `terminal-facts` and `threads` in `rules`; and
for cards and questions only, `commit-contract`, `card-call-contract` and `rules/questions`. Four
tests of `coalesce` are left out: the fuzz test, because its random walk states no single results,
and three that start a Host, because the recording runs where no Host may start. So no case is about
`coalescePolicy`, whose limits `messages_join_only_within_the_limits` in [`rules.rs`](../rules.rs)
checks. The files ran unchanged on Bun 1.5.0, with a clock that stands still, behind a wrapper that
writes down every call from outside. To record again:

```bash
bun export.ts <byok-sdk checkout>
```

The TypeScript SDK is the authority for these results. Replace the file as a whole; never edit a
line.

| File | Cases | SHA-256 | Used by |
| --- | ---: | --- | --- |
| `rule-cases.ndjson` | 769 | `1f69ef5fbe1c1cffaae46f19260f5e6e4397a57e513d21f2d5166bd7b5bb083f` | `ts_cases.rs` |

[The comparison](../ts_cases.rs) builds the rows of Rust from the tables of a case, asks `decide`
and compares what a user or the Host can observe. It counts each group.

| Category | Cases | List in the test |
| --- | ---: | --- |
| Same result | 698 | |
| Documented difference | 24 | `DIFFERENCES`, with both results and the reason |
| No rule here | 47 | `NOT_PORTED`, with the place where the behavior belongs |
