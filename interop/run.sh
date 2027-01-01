#!/bin/sh
set -eu
cd "$(dirname "$0")"
. ./stage.sh
cargo build --locked --package byok-wire --example interop
target=$(cargo metadata --locked --no-deps --format-version 1 | bun -e 'console.log((await Bun.stdin.json()).target_directory)')
binary="$target/debug/examples/interop"
bun install --frozen-lockfile
ln -s "$PWD/node_modules/@byok-sdk/core" "$stage/node_modules/@byok-sdk/core"
ln -s "$sdk/packages/wire/src/sealed-payload" "$stage/sealed-source"
cp interop.ts sealed-v2.ts "$stage/"
bun "$stage/interop.ts" "$binary"
bun "$stage/sealed-v2.ts" "$binary"
