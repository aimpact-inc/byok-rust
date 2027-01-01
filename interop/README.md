# Interop: Rust and TypeScript read each other

Rust now requires wire v10. The pinned TypeScript revision below still uses v9. The sealed envelope check must remain blocked until a v10 TypeScript revision is available. The standalone cryptographic vectors do not establish frame interoperability.

The `interop` job runs `crates/byok-wire/examples/interop.rs` against two isolated TypeScript
installs. Both use public SDK entry points and fresh, throwaway identities.

- `interop.ts` keeps the published `@byok-sdk/core` 0.57.0 checks, including the chain and key packages.
- `sealed-v2.ts` tests signed v2 content in both directions. The npm 0.57.1 core still exports
  `SEALED_CONTENT_VERSION = 1`. The runner checks out the exact public byok-sdk revision in
  `run.sh`, builds core and protocol with its frozen lockfile, and unpacks the two package archives
  into a temporary consumer. It checks the exported version because the candidate and release can
  share the same package version. Once a v2 release is available, pin both packages to that release
  and retire the source build.

For each direction, a wire v9 `task.steer` carries inline ciphertext or a `ciphertextRef` with the
bytes supplied separately. The receiver checks the chain head and scope, selects the signing key
from the verified chain, and checks the sender and plaintext. Changing the signature, sender
(another member of the same scope), salt, nonce or ciphertext must fail before scope-key lookup.
The original message must still open. The check does not exercise a live relay or separately
encrypted attachments.

## Run it

Use Bun 1.5.0, Node.js matching the SDK build, Git, tar and the Rust toolchain in
`rust-toolchain.toml`. The temporary build needs access to GitHub and the package registry.

```sh
interop/run.sh
```

The Rust example exchanges one JSON request and answer per line. A failure reports the case,
a bounded transcript and `INTEROP_SEED`. Run `INTEROP_SEED=<value> interop/run.sh` to repeat
the Rust random stream. WebCrypto generates fresh keys and randomness on each run.
