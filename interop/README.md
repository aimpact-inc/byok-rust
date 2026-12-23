# Interop: Rust and TypeScript read each other

This check runs the Rust crate `byok-wire` against `@byok-sdk/core` and `@byok-sdk/protocol` 0.57.0
from npm. Every kind runs in both directions with new keys, and each direction changes one byte that
the other side must refuse. CI runs it in the `interop` job.

## Run it

It needs Bun 1.5.0 and the toolchain of `rust-toolchain.toml`.

```bash
interop/run.sh
```

A failure prints the requests and answers of the failed case and `INTEROP_SEED`. With
`INTEROP_SEED=<value> interop/run.sh` the Rust side draws the same random bytes again. WebCrypto takes
no seed, so take the TypeScript values from the printed lines. All keys are throwaway test keys.

The Rust side is `crates/byok-wire/examples/interop.rs`, one JSON request and answer per line.

## Not covered

Sealed blob fields (`Sealer::seal_blob` and `Opened::open_blob`). The package has `sealBlob` and
`openSealedBlob` in its type declarations, but no entry point exports them. A sealed task content that
is too long for a message is covered: it travels by `ciphertextRef`.
