#!/bin/bash
# One-command gate:  unit tests + build + deploy + live E2E.
# Run after ANY edit. Fails fast, prints what broke.
set -euo pipefail
cd "$(dirname "$0")/.."

echo "== 1/4 build =="
cargo build --release 2>&1 | grep -E "^error|warning: unused|Finished" | head -10

echo "== 2/4 unit tests =="
cargo test --release 2>&1 | grep -E "^test result"

echo "== 3/4 deploy =="
cp target/release/lossless-core "$HOME/.config/spicetify/lossless-core"
launchctl kickstart -k "gui/$(id -u)/com.losslessbridge.daemon" || true
sleep 8
curl -s --max-time 5 http://127.0.0.1:19840/health
echo

echo "== 4/4 live e2e =="
bash tests/e2e_daemon.sh
