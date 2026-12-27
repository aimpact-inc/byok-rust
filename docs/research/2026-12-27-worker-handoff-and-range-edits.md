# Bash handoff and whole-range edits

Issue #381 evaluates two Worker behaviors through local fixtures.

## Bash handoff

The fixture sends a prompt to a real byok-worker process. Its Pi subprocess speaks the RPC using scripted replies. It accepts the steer into its queue and waits for the Bash tool receipt before applying it.

The Worker acknowledges the tool while keeping the original process, stdout and stderr readers, and cancellation and timeout attached to the same call. Pi closing the satisfied external request leaves the call under the Worker until it ends. A refused early receipt stops the command. Interrupt, turn settlement and session close still stop active commands and use the existing process-tree cleanup. A new turn waits for the previous turn's work to stop.

The trial requires the test-only unpinned driver and its explicit fixture flag. It uses the same approval path as a regular Bash call. After capture, Overflow redacts and stores the UTF-8 transcript in the current attempt. Capture omits an incomplete or over-limit transcript and never persists unredacted trial output. Raw invalid UTF-8 is rendered using the normal Bash decoder. Captured text and its path are only evaluation evidence at present. A user-facing background task would need an identity and completion report that outlive the early receipt.

Run from the repository root with Bash available. Windows uses Git for Windows Bash. The Unix hard-kill case uses a separate real Worker and the ordinary RPC recovery path. The fake Pi fixture persists session state across restarts.

```sh
cargo test --locked -p byok-worker --test pi experimental_steer -- --nocapture
```

The tests verify a single spawn and a 120,000-byte exact comparison of ASCII output written before and after applying steer. Other cases verify cleanup after the unchanged Bash deadline, cancel and close, an accepted steer while approval is pending, a denied scoped call, and worker death and resume without replay. The lock witnesses prove the test actors have exited. The platform guarantees and limitations for unrelated descendants remain those of I8.

## Whole-range edits

The baseline is the existing exact and simplified edit matcher. The trial gives each range its first and last line and a digest of the original range bytes. The apply step rereads the current file from the scoped directory, compares the range bytes, and calls the same platform replacement primitive with its observed FileVersion. Changed interior lines and trailing whitespace both invalidate the digest. The existing FileVersion has the documented file-system granularity limit for same-length writes. The test covers a length-changing write between re-read and replacement.

The measurements below use the UTF-8 byte length of each serialized edit request. Estimated tokens use bytes divided by four, rounded up. They omit any read request or response, digest acquisition, provider tokenization and tool instructions. They are a size proxy for these fixtures.

| Lines replaced | Baseline bytes | Whole-range bytes | Estimated tokens, baseline / whole range |
|---:|---:|---:|---:|
| 3 | 137 | 154 | 35 / 39 |
| 30 | 731 | 155 | 183 / 39 |
| 300 | 6,671 | 156 | 1,668 / 39 |

Each row uses the same four scenarios. Both approaches apply the unchanged unique range and reject the changed interior. The baseline accepts the trailing-whitespace change through its existing simplification and rejects duplicated old text. The whole-range trial rejects the trailing-whitespace change and resolves an identical duplicated block using explicit coordinates. This represents two refusals for each approach across four cases, with different semantics. Wall-clock measurements in the test output describe a single run of four in-memory cases.

```sh
cargo test --locked -p byok-worker --lib hashline -- --nocapture
```

Keep the existing edit behavior as the default. Before adding a tool contract, measure the cost of obtaining an authoritative range from a file read and the retries required after legitimate concurrent edits. The prototype compares whole-range contents, so it makes no claim about an identical block moved to the same coordinates by an external editor.
