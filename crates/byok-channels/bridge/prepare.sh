#!/bin/sh
# Only the transport modules, never the Mingle service, store or agent.
set -eu
cd "$(dirname "$0")"
revision=1b2e52afb4cc20fba4f67230e8e1b063d6267e15
if [ "$#" -gt 0 ]; then
  source_dir=$1
else
  source_dir=$(mktemp -d)
  trap 'rm -rf "$source_dir"' EXIT
  git init -q "$source_dir"
  git -C "$source_dir" fetch --depth=1 https://github.com/earayu/Mingle.git "$revision"
fi
destination=adapters
mkdir -p "$destination"
git -C "$source_dir" archive -o "$PWD/$destination/source.tar" "$revision" LICENSE src/channels/channel.ts src/channels/mention.ts \
  src/channels/wechat src/channels/wecom src/channels/feishu src/channels/dingtalk src/channels/qq \
  src/channels/slack src/channels/discord src/channels/telegram src/channels/imessage src/channels/local
tar -xf "$destination/source.tar" -C "$destination"
# Preserve the Host's distinction between instructions and quoted third-party material.
patch -d "$destination" -p1 < forwarded.patch
