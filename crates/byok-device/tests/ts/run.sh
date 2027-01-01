#!/bin/sh
# Pairs, renews, works and revokes against the staged TypeScript server, on this machine only.
# Needs Node 24.22.3 or newer and the npm registry. Leaves nothing in the repository.
set -eu

here=$(cd "$(dirname "$0")" && pwd)
. "$here/../../../../interop/stage.sh"
cp "$here/server.mjs" "$stage/"

cd "$here/../.."
BYOK_TS_SERVER="$stage/server.mjs" \
  cargo test --locked --test identity -- --ignored ts::
