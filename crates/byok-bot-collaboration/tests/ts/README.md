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
and three that start a Host, because the recording runs where no Host may start. The calls of those
three come from [`without-host.test.ts`](without-host.test.ts), which asks the same rules on plain
objects, and two more limits of `coalescePolicy`. The files ran unchanged on Bun 1.5.0, with a clock
that stands still, behind a wrapper that writes down every call from outside. To record again:

```bash
bun export.ts <byok-sdk checkout>
```

The TypeScript SDK is the authority for these results. Replace the file as a whole; never edit a
line.

| File | Cases | SHA-256 | Used by |
| --- | ---: | --- | --- |
| `rule-cases.ndjson` | 813 | `b1995ab8b9df3e739c3d8a4243a81b7d8af33ad58d7fccbb243552f18e6a4eaf` | `ts_cases.rs` |

[The comparison](../ts_cases.rs) builds the rows of Rust from the tables of a case, asks `decide`
and compares what a user or the Host can observe. It counts each group.

| Category | Cases | List in the test |
| --- | ---: | --- |
| Same result | 741 | |
| Documented difference | 24 | `DIFFERENCES`, with both results and the reason |
| No rule here | 48 | `NOT_PORTED`, with the place where the behavior belongs |
