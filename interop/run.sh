#!/bin/sh
# Builds the Rust side and runs the check. See README.md.
set -eu
cd "$(dirname "$0")"
bun install --frozen-lockfile
cargo build --locked --package byok-wire --example interop
# A cargo config may move the target directory, so cargo has to name it.
target=$(cargo metadata --locked --no-deps --format-version 1 | bun -e 'console.log((await Bun.stdin.json()).target_directory)')
exec bun interop.ts "$target/debug/examples/interop"
