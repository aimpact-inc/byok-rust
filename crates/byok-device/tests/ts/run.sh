#!/bin/sh
# Pairs, renews and revokes against the published TypeScript server, on this machine only.
# Needs Node 24.22.3 or newer and the npm registry. Leaves nothing in the repository.
set -eu

here=$(cd "$(dirname "$0")" && pwd)
place=$(mktemp -d)
trap 'rm -rf "$place"' EXIT

cp "$here/server.mjs" "$place"
printf '{"private":true}' >"$place/package.json"
npm install --prefix "$place" --ignore-scripts --no-audit --no-fund --save-exact \
  @byok-sdk/server@0.57.0

cd "$here/../.."
BYOK_TS_SERVER="$place/server.mjs" \
  cargo test --locked --test identity -- --ignored --exact ts::the_typescript_server_agrees
