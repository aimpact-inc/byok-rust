# Rust and TypeScript interoperability

`stage.sh` checks out one immutable TypeScript SDK revision and builds its workspaces with the frozen lockfile. For development set `BYOK_TS_SDK` to an absolute path to an already built checkout. Use Node 24.22.3 and Bun 1.5.0.

| Command | Coverage |
| --- | --- |
| `sh interop/run.sh` | The original 22 bidirectional cryptographic checks against published core 0.57.0, then four signed v2 cases through the staged v10 codec. The latter use the SDK source for the test-only injection of ephemeral scope-key bytes, and public wire functions for the frames. |
| `sh crates/byok-host/tests/ts/run.sh` | Rust Host with a TypeScript device and a fake Brain on a real loopback socket |
| `sh crates/byok-device/tests/ts/run.sh` | Staged TypeScript embedded Host with a Rust device, including pairing, agent-home projection, submit, progress, completion and revocation |
| `sh crates/byok-device/tests/ts/cloud.sh` | Both devices on the same TypeScript Host backed by real PostgreSQL and a loopback object store, including cancellation and recovery. Requires initdb and postgres on PATH. |

For each direction, a wire v10 `task.steer` carries inline ciphertext or a `ciphertextRef` with the
bytes supplied separately. The receiver checks the chain head and scope, selects the signing key
from the verified chain, and checks the sender and plaintext. Changing the signature, sender
(another member of the same scope), salt, nonce or ciphertext must fail before scope-key lookup.
The original message must still open. The check does not exercise a live relay or separately
encrypted attachments.
