# The tools of Pi

`generate.mjs` runs its cases through `read`, `bash`, `edit` and `write` of the TypeScript version of Pi,
`@earendil-works/pi-coding-agent` 1.9.1 (MIT), which is the version that byok-sdk pins at
`ed772a78ef022ee0a330516a0c6e88235be3a189`. Run it on macOS or Linux with Bun or Node:

```bash
bun crates/byok-worker/tests/pi_golden/generate.mjs <byok-sdk>/packages/client/node_modules/@earendil-works
```

| File | What it is |
| --- | --- |
| `cases.json` | For each case its files and arguments, and what Pi answered and left in the changed file. `tests/tools.rs` compares |
| `../../src/tools/definitions.json` | Names, descriptions and schemas, which the worker sends to the model as they are |

Replace both files as a whole; never edit a line. A text of more than 1000 characters is kept as its length, its start and its end.
