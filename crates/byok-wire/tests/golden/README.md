# Golden fixtures of wire v9

Copied unchanged from `packages/protocol/src/__tests__/golden/` in
[aimpact-inc/byok-sdk](https://github.com/aimpact-inc/byok-sdk) at commit `ed772a78ef022ee0a330516a0c6e88235be3a189` (Apache-2.0).
The TypeScript SDK is the authority. Replace the files as a whole; never edit a line.

| File | SHA-256 | Used by |
| --- | --- | --- |
| `v9.envelopes.ndjson` | `b550aae26b88e95929cc94e4ec422c24dcf7fdd2a139b64a62b0ea7ffd4a7955` | `golden_v9.rs` |
| `v9.http.ndjson` | `d266c84a91805691101494e1a705d0f83a0190f91329a9f94bc9a95ac98a6451` | `payloads.rs` |
| `wire-v9.schema.json` | `8d2429ae4610a2f9ae4ed2ea45c77626853ac42e549b285c2aa0156abb847c7c` | M1, not read yet |

## Payloads and HTTP bodies

`generate-payloads.ts` writes these files from the TypeScript decoder at the same commit, with zod 4.6.7 and Bun 1.5.0.

| File | SHA-256 | Used by |
| --- | --- | --- |
| `v9.outputs.ndjson` | `bcd69e6bbaed8b98ab25812dc935f739f5d34340b142ae9fd32027e244e88de0` | `payloads.rs` |
| `v9.http-outputs.ndjson` | `a0a0755fccef5a2b3a8be379d6640fc6d1f156942ae9af2ed789415f3f5b257f` | `payloads.rs` |
| `v9.cases.ndjson` | `041a5727795daad4ef4193285c7871e56c875552b9e434b6c92ee201390271b0` | `payloads.rs` |

- `v9.outputs.ndjson` has the payload that the TypeScript codec writes for each golden envelope. Of 562 lines, 233 are `unchanged` and 329 have the same values in schema key order.
- `v9.http-outputs.ndjson` has the same for each golden HTTP body. Of 46 lines, 38 are `unchanged` and 8 are in schema key order.
- `v9.cases.ndjson` has valid payloads and bodies, edits of them, and the verdict or output for each edit. `typescript: accepted` marks input that this crate refuses on purpose: a lone surrogate, which a Rust string cannot hold; JSON deeper than 130 levels, where TypeScript has no limit but the stack; and a number outside the double range, which TypeScript reads as `Infinity`.

Two more inputs that TypeScript takes and this crate refuses have no row in the file:

- A `MessagesSendRequest` in which one entry has a lone surrogate in a key is refused as a whole batch, not as that one entry.
- The frame is stricter: `"seq":1.0`, `"seq":-0` and `"v":9.0` are refused, and so is a top-level frame field that appears twice.

An envelope inside `EventsPollResponse` or `MessagesSendRequest` is not rewritten: it keeps the received bytes. TypeScript writes such an entry from its parsed value, and in `MessagesSendRequest` it puts `v` and `id` first and drops a `__proto__` member. The bytes differ only when the sender did not write them that way.

To replace these files, export the TypeScript sources, link their packages, and run the script:

```bash
git -C <byok-sdk> archive ed772a78e packages/protocol | tar x -C <export>
ln -s <byok-sdk>/packages/protocol/node_modules <export>/packages/protocol/node_modules
bun crates/byok-wire/tests/golden/generate-payloads.ts <export>
```

These files hold sealed members of version 1, which this crate refuses. `payloads.rs` reads them as
version 2: it changes `v` and adds a `sig` of 64 zero bytes in memory, and the files stay as they are.
Only the shape of the member is checked there.

# Golden fixtures of the signed bytes

Copied unchanged from `packages/core/src/__tests__/golden/` at the same commit.

| File | SHA-256 | Used by |
| --- | --- | --- |
| `device-proof-v1.canonical.json` | `d0a7b8c553e294fac2d101c29ada437345cdc6e36c63f942a5ce9155011ae4d7` | `proof.rs` |
| `device-assertion-v1.canonical.json` | `61b696877e565c970e0bf9d98e7432af6483762336c0edaf8d9b1c3f51a6bcd0` | `proof.rs` |
| `task-assertion-v1.canonical.json` | `c83ed2da4c0e380c687234f815929d1adb376c79ca087be4bf203e08e1c4741d` | `proof.rs` |

# Encryption vectors

Copied unchanged from `packages/core/src/__tests__/` at the same commit.

| File | Source folder | SHA-256 | Used by |
| --- | --- | --- | --- |
| `direct-channel-v1.json` | `golden/` | `46abb07fcf49a07082af51c2c0a49b6349e393b048f73907c35048b6c4c51a8e` | `direct_channel.rs` |
| `rfc9180-a3-1-base.json` | `fixtures/` | `f9b1c97b26380502960f2a10286672c034dde51f5bacc7f6ddf81ce415b044a8` | `hpke.rs` |
| `rust-hpke-interop-vectors.json` | `fixtures/` | `73f88ef304ac47f47d554655db5b4c02971066816821d1be71ad959620238c66` | `hpke.rs` |
| `sealed-payload-v1.json` | `golden/` | `433828b096f6ec5cb9ec247774e1806d65ddeca3a9bb8a347e6317dd0af1b27b` | `sealed.rs` |
| `member-rules-v1.json` | `golden/` | `161310ce3e81574c3230c126cd4c0e9420b551b7d1d927a02b5975182c3ae9c4` | `sealed.rs` |
| `provider-secret-v1.canonical.json` | `golden/` | `cca2dad16dbda7451311e906a5f34c60946f9a24a354e0ad8cc901f3cd90ca54` | `sealed.rs` |
| `wycheproof-ecdh-secp256r1-ecpoint.json` | `fixtures/` | `648f16d077caf2400d02331ca51f44744c72c799830c8d0595d0b18b6dd9f886` | `hpke.rs` |
| `wycheproof-aes-gcm.json` | `fixtures/` | `985e5ecc172e181eaf49e89508b9470dcf478002eb7e8559c707eb42dc97dfe7` | `hpke.rs` |

The Wycheproof files are third-party: [Project Wycheproof](https://github.com/C2SP/wycheproof) at commit
`c0cfeee0654850a5f407628a00381e6e685227cd`, `testvectors_v1/ecdh_secp256r1_ecpoint_test.json` and
`testvectors_v1/aes_gcm_test.json`, Apache-2.0. The RFC 9180 file transcribes Appendix A.3.1 of the RFC.
The rust-hpke file was made by the TypeScript SDK with the `hpke` crate 0.15.2.

# Sealed cases

`generate-sealed-cases.ts` writes this file from the TypeScript SDK at the same commit, with zod 4.6.7 and Bun 1.4.5.

| File | SHA-256 | Used by |
| --- | --- | --- |
| `sealed-cases-v1.json` | `e44f13aa180689d5464b4e44cc3a999149211d18f3d42c137381da925b06b271` | `sealed.rs` |

It has inputs that the TypeScript SDK made and takes, and inputs that break one rule each, with the TypeScript verdict.
Every other part of such an input is signed and sealed like a valid one, so only that rule can refuse it.
The test names the three inputs that TypeScript takes and this crate refuses.
The keys come from public labels. The signatures and HPKE keys are random, so another run gives another file with the same verdicts.

To replace the file, export the TypeScript sources, link their packages, and run the script:

```bash
git -C <byok-sdk> archive ed772a78e packages/core | tar x -C <export>
ln -s <byok-sdk>/packages/core/node_modules <export>/packages/core/node_modules
bun crates/byok-wire/tests/golden/generate-sealed-cases.ts <export>
```

# Sealed contents, version 2

A sealed content carries the signature of the member that wrote it, and a receiver checks it with the
key from the verified chain. TypeScript follows this version later, so this crate owns its vectors.

| File | SHA-256 | Used by |
| --- | --- | --- |
| `sealed-content-v2.json` | `328a55846c99c2f9cc818f82e4f636e7cc5687c948d3d991da6912b4ff3ba39d` | `sealed.rs` |

`examples/sealed_vectors.rs` writes it. It takes the plaintexts, salts, nonces and defects of
`sealed-payload-v1.json` and `sealed-cases-v1.json`, and seals and signs them with the primitives alone.
The keys are the test keys of those files, and the signatures are deterministic, so every run gives the
same bytes. To replace the file, run this in the root of the repository:

```bash
cargo run --locked --package byok-wire --example sealed_vectors > sealed-content-v2.json
mv sealed-content-v2.json crates/byok-wire/tests/golden/
```

Of the version 1 files the tests still use what did not change: the padding, the canonical JSON, the
content MAC, the members, the chain, the key packages, and the edits and verdicts of the sealed cases.
The suite keeps its name, because the key derivation and the cipher are the same.
