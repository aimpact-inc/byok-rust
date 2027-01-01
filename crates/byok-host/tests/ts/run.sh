#!/bin/sh
# Runs the device of the staged TypeScript client against this application, on this machine only.
# Needs Node and the npm registry. Leaves nothing in the repository.
set -eu

here=$(cd "$(dirname "$0")" && pwd)
. "$here/../../../../interop/stage.sh"
cp "$here/device.mjs" "$stage/"

cd "$here/../.."
BYOK_TS_DEVICE="$stage/device.mjs" \
  cargo test --locked --test ts_device -- --ignored --nocapture
