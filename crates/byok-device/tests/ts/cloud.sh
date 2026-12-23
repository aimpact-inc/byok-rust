#!/bin/sh
# Runs the same tasks on this device and on the published TypeScript device, against the published
# hosted Host with a real Postgres and an object store with signed addresses, on this machine only.
# Needs Node 24.22.3 or newer, the npm registry, and `initdb` and `postgres` 18 in the PATH. Leaves
# nothing in the repository. A word selects the scenes with that word in their name.
set -eu

here=$(cd "$(dirname "$0")" && pwd)
place=$(mktemp -d)
trap 'rm -rf "$place"' EXIT

cp "$here/cloud.mjs" "$here/../../../byok-host/tests/ts/device.mjs" "$place"
printf '{"private":true}' >"$place/package.json"
npm install --prefix "$place" --ignore-scripts --no-audit --no-fund --save-exact \
  @byok-sdk/cloud@0.57.0 @byok-sdk/cloud-dataplane@0.57.0 @byok-sdk/client@0.57.0 \
  @hono/node-server@2.1.13 aws4fetch@1.0.20

cd "$here/../../../byok-worker"
BYOK_TS_CLOUD="$place" cargo test --locked --test cloud -- "$@"
