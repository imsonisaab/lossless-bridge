#!/bin/bash
# One-command gate:  unit tests + build + deploy + live E2E.
# Run after ANY edit. Fails fast, prints what broke.
set -euo pipefail
cd "$(dirname "$0")/.."

echo "== 1/5 build =="
cargo build --release 2>&1 | grep -E "^error|warning: unused|Finished" | head -10

echo "== 2/5 unit tests =="
cargo test --release 2>&1 | grep -E "^test result"

echo "== 3/5 deploy =="
cp target/release/lossless-core "$HOME/.config/spicetify/lossless-core"
launchctl kickstart -k "gui/$(id -u)/com.losslessbridge.daemon" || true
sleep 8
curl -s --max-time 5 http://127.0.0.1:19840/health
echo

echo "== 4/6 live e2e (shell) =="
# The e2e step really plays a track. On a machine where that must not happen
# (someone asleep, a shared room), skip it explicitly instead of trusting mute.
if [ "${LOSSLESS_SKIP_E2E:-0}" = "1" ]; then
  echo "   skipped (LOSSLESS_SKIP_E2E=1)"
else
  bash tests/e2e_daemon.sh
fi

echo "== 5/6 live e2e (extension contract, node) =="
node tests/contract_node.mjs

echo "== 6/6 extension behaviour (offline, stubbed Spicetify) =="
node tests/extension_behaviour.mjs
