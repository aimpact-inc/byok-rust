#!/bin/sh
# Stands in for Codex, Claude Code and Grok Build as long as nobody opens a session. The files next to the link
# to it say what it answers. For why it is no script of a single test, see `start.sh`.
here="${0%/*}"
case "$*" in
--version) cat "$here/version" ;;
"agent stdio --help") echo "Usage: grok agent stdio" ;;
"models") cat "$here/account" ;;
"app-server --help") echo "Usage: codex app-server" ;;
"--setting-sources=user auth status --json") cat "$here/account" ;;
*"app-server --listen stdio://")
    while read -r line; do
        id=$(printf '%s' "$line" | sed -n 's/.*"id":\([^,}]*\).*/\1/p')
        case "$line" in
        *'"method":"model/list"'*) result=$(cat "$here/models") ;;
        *) result='{}' ;;
        esac
        [ -z "$id" ] || printf '{"id":%s,"result":%s}\n' "$id" "$result"
    done
    ;;
*app-server)
    read -r _
    echo '{"id":0,"result":{}}'
    read -r _
    read -r _
    cat "$here/account"
    ;;
esac
