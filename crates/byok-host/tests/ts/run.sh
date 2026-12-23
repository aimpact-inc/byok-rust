#!/bin/sh
# Runs the device of the published TypeScript client against this application, on this machine only.
# Needs Node and the npm registry. Leaves nothing in the repository.
set -eu

here=$(cd "$(dirname "$0")" && pwd)
place=$(mktemp -d)
trap 'rm -rf "$place"' EXIT

cp "$here/device.mjs" "$place"
printf '{"private":true}' >"$place/package.json"
npm install --prefix "$place" --ignore-scripts --no-audit --no-fund --save-exact \
  @byok-sdk/client@0.57.0

cd "$here/../.."
BYOK_TS_DEVICE="$place/device.mjs" \
  cargo test --locked --test ts_device -- --ignored --nocapture
