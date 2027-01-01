#!/bin/sh
# Runs the same tasks on this device and on the staged TypeScript device, against the staged
# hosted Host with a real Postgres and an object store with signed addresses, on this machine only.
# Needs Node 24.22.3 or newer, the npm registry, and `initdb` and `postgres` 18 in the PATH. Leaves
# nothing in the repository. A word selects the scenes with that word in their name.
set -eu

here=$(cd "$(dirname "$0")" && pwd)
. "$here/../../../../interop/stage.sh"
cp "$here/cloud.mjs" "$here/../../../byok-host/tests/ts/device.mjs" "$stage"
ln -s "$sdk/packages/store/node_modules/aws4fetch" "$stage/node_modules/aws4fetch"

cd "$here/../../../byok-worker"
BYOK_TS_CLOUD="$stage" cargo test --locked --test cloud -- "$@"
