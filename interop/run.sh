#!/bin/sh
# Builds the Rust side and runs the check. See README.md.
set -eu
cd "$(dirname "$0")"
bun install --frozen-lockfile
cargo build --locked --package byok-wire --example interop
# A cargo config may move the target directory, so cargo has to name it.
target=$(cargo metadata --locked --no-deps --format-version 1 | bun -e 'console.log((await Bun.stdin.json()).target_directory)')
binary="$target/debug/examples/interop"
bun interop.ts "$binary"

# The published core still writes v1. Run the v2 suite against both public
# packages from one immutable source revision, outside the published install.
rev=a7f189dcb9faa6fbfd75790e2356c493d2ad5c46
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
git init -q "$stage"
git -C "$stage" fetch -q --depth=1 https://github.com/aimpact-inc/byok-sdk.git "$rev"
git -C "$stage" checkout -q --detach "$rev"
(
  cd "$stage"
  bun ci --ignore-scripts --linker hoisted --filter byok-sdk-workspace --filter @byok-sdk/core --filter @byok-sdk/protocol
  bun run --filter @byok-sdk/core --filter @byok-sdk/protocol build
  for package in core protocol; do
    dest="consumer/node_modules/@byok-sdk/$package"
    mkdir -p "$dest"
    (cd "packages/$package" && bun pm pack --ignore-scripts --filename "../../$package.tgz" >/dev/null)
    tar -xzf "$package.tgz" --strip-components=1 -C "$dest"
  done
)
cp interop.ts sealed-v2.ts "$stage/consumer/"
bun "$stage/consumer/sealed-v2.ts" "$binary"
