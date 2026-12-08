#!/bin/bash
# Install (or reinstall) the lossless bridge daemon.
#
# Everything the daemon needs lives in ~/.config/spicetify so launchd never
# trips a ~/Documents TCC prompt, and the Spicetify extension is the same file
# the app loads.
#
# Usage:  bash scripts/install.sh [--no-restart]
set -euo pipefail
cd "$(dirname "$0")/.."

BIN_DEST="$HOME/.config/spicetify/lossless-core"
PLIST_LABEL="com.losslessbridge.daemon"
PLIST="$HOME/Library/LaunchAgents/$PLIST_LABEL.plist"
EXT_SRC="$HOME/.config/spicetify/Extensions/lossless-bridge.js"
APP_EXT="/Applications/Spotify.app/Contents/Resources/Apps/xpui/extensions/lossless-bridge.js"

echo "== build =="
cargo build --release

echo "== install binary =="
mkdir -p "$(dirname "$BIN_DEST")"
cp target/release/lossless-core "$BIN_DEST"
echo "   $BIN_DEST"

echo "== install LaunchAgent =="
if [ ! -f "$PLIST" ]; then
  cat > "$PLIST" <<PLIST_EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key><string>$PLIST_LABEL</string>
    <key>ProgramArguments</key><array><string>$BIN_DEST</string></array>
    <key>WorkingDirectory</key><string>$(dirname "$BIN_DEST")</string>
    <key>EnvironmentVariables</key>
    <dict>
        <key>RUST_LOG</key><string>info</string>
        <key>LOSSLESS_LIBRARY_MAX_GB</key><string>2</string>
    </dict>
    <key>RunAtLoad</key><true/>
    <key>KeepAlive</key><dict><key>SuccessfulExit</key><false/></dict>
    <key>ThrottleInterval</key><integer>5</integer>
    <key>LimitLoadToSessionType</key><string>Aqua</string>
    <key>StandardOutPath</key><string>$HOME/Library/Logs/lossless-bridge-rs.log</string>
    <key>StandardErrorPath</key><string>$HOME/Library/Logs/lossless-bridge-rs.err.log</string>
</dict>
</plist>
PLIST_EOF
  echo "   wrote $PLIST"
else
  echo "   $PLIST exists (left untouched)"
fi

echo "== sync extension into Spotify =="
if [ -f "$EXT_SRC" ] && [ -f "$APP_EXT" ]; then
  if [ "$(md5 -q "$EXT_SRC")" != "$(md5 -q "$APP_EXT")" ]; then
    cp "$EXT_SRC" "$APP_EXT"; echo "   copied (restart Spotify)"
  else
    echo "   already in sync"
  fi
else
  echo "   skipped: extension file missing"
fi

if [ "${1:-}" = "--no-restart" ]; then echo "== restart skipped =="; exit 0; fi

echo "== restart Spotify (it loads the extension at start) =="
if pgrep -x Spotify >/dev/null; then
  osascript -e 'quit app "Spotify"' 2>/dev/null || true
  sleep 3
  open -a Spotify 2>/dev/null || true
  echo "   reopened"
else
  echo "   not running"
fi

echo "== restart daemon =="
launchctl bootout "gui/$(id -u)/$PLIST_LABEL" 2>/dev/null || true
sleep 1
launchctl bootstrap "gui/$(id -u)" "$PLIST"
sleep 8
echo "   health: $(curl -s --max-time 5 http://127.0.0.1:19840/health || echo 'NOT RESPONDING')"
echo
echo "Verify with: bash scripts/verify.sh"
