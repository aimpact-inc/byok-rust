# Stage the same TypeScript checkout for every cross-language test.
set -eu
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
sdk=${BYOK_TS_SDK:-}
if [ -z "$sdk" ]; then
  sdk="$stage/sdk"
  git init -q "$sdk"
  git -C "$sdk" fetch -q --depth=1 https://github.com/aimpact-inc/byok-sdk.git 311872f7b1b5a32078a0964d7d309d7c2b0a3e01
  git -C "$sdk" checkout -q --detach FETCH_HEAD
  (cd "$sdk" && bun ci --ignore-scripts && bun run build)
fi
sdk=$(cd "$sdk" && pwd -P)
mkdir -p "$stage/node_modules/@byok-sdk"
for pkg in wire kernel brain worker device host platform store cli; do
  test -f "$sdk/packages/$pkg/dist/index.js"
  ln -s "$sdk/packages/$pkg" "$stage/node_modules/@byok-sdk/$pkg"
done
ln -s "$sdk/packages/host/node_modules/@hono" "$stage/node_modules/@hono"
