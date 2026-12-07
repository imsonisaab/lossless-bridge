#!/bin/bash
# End-to-end daemon gate: real HTTP calls against the live daemon on :19840.
#
# Contract under test (what the Spicetify extension relies on):
#   /health        -> plain "ok"
#   /status        -> JSON: daemon name, playback block, current.track_uri echo
#   /play  {}      -> 200 + {status:"error"}   (never 4xx: the extension throws)
#   /play  <track> -> {status:"playing", tier:<quality>, ...}
#   tier           -> "NN bit / 44.1 kHz [Hi-Res ]Lossless" or "JioSaavn 320 kbps"
#   responses      -> never contain a provider name, URL, or "HI-RES"
#   /control stop  -> audio actually stops
set -u
PORT="${LOSSLESS_PORT:-19840}"
BASE="http://127.0.0.1:$PORT"
pass=0; fail=0

chk() { # name, expected, actual
  if [ "$2" = "$3" ]; then pass=$((pass+1)); echo "  ok   $1";
  else fail=$((fail+1)); echo "  FAIL $1 (want=$2 got=$3)"; fi
}
jget() { python3 -c "import json,sys;d=json.load(sys.stdin);print($1)" 2>/dev/null; }
play() { curl -s --max-time 90 -X POST "$BASE/play" -H 'content-type: application/json' -d "$1"; }
stop() { curl -s --max-time 4 -X POST "$BASE/control" -H 'content-type: application/json' -d '{"action":"stop"}' -o /dev/null; }

echo "== health =="
chk "health 200" "ok" "$(curl -s --max-time 5 "$BASE/health")"

echo "== status shape =="
st=$(curl -s --max-time 5 "$BASE/status")
chk "daemon name" "spotify-lossless-bridge" "$(echo "$st" | jget "d['daemon']")"
chk "has playback" "True" "$(echo "$st" | jget "'playback' in d")"

echo "== bad request stays readable =="
code=$(curl -s -o /tmp/e2e_body.json -w "%{http_code}" --max-time 5 -X POST "$BASE/play" \
  -H 'content-type: application/json' -d '{}')
chk "empty play is 200" "200" "$code"
chk "error shape" "error" "$(jget "d['status']" < /tmp/e2e_body.json)"

echo "== a real track plays with a quality label =="
# The lossless host misses intermittently; one bounded retry keeps this gate
# about the CONTRACT (a playable answer) rather than about host luck.
r=$(play '{"title":"Tum Hi Ho","artist":"Arijit Singh","duration_ms":261000,"track_uri":"spotify:track:e2e1"}')
if [ "$(echo "$r" | jget "d.get('status')")" != "playing" ]; then
  sleep 1
  r=$(play '{"title":"Tum Hi Ho","artist":"Arijit Singh","duration_ms":261000,"track_uri":"spotify:track:e2e1"}')
fi
chk "status playing" "playing" "$(echo "$r" | jget "d.get('status')")"
tier=$(echo "$r" | jget "d.get('tier','')")
case "$tier" in
  *Lossless*|*lossless*|*320*) chk "tier is a quality label" "ok" "ok";;
  *) chk "tier is a quality label" "ok" "got:$tier";;
esac
stop

echo "== no provider identity in the response =="
# "JioSaavn 320 kbps" is an allowed label. What must never appear is a
# provider HOST, the other providers' names, or the old marketing prefix.
leak=$(printf '%s' "$r" | grep -ciE "monochrome|saavncdn|jiosaavn\.com|soulseek|slskd|HI-RES" || true)
chk "no provider leak" "0" "$leak"

echo "== current.track_uri echoed (extension sameUri check) =="
# Needs a track that actually starts; retry a couple of times because the
# lossless host misses intermittently and a failed play leaves current null.
echoed=""
for attempt in 1 2 3; do
  play '{"title":"Panga","artist":"Diljit Dosanjh","duration_ms":282000,"track_uri":"spotify:track:e2e2"}' > /dev/null
  curl -s --max-time 5 "$BASE/status" > /tmp/e2e_status.json
  echoed=$(jget "d['current']['track_uri']" < /tmp/e2e_status.json)
  [ "$echoed" = "spotify:track:e2e2" ] && break
  sleep 1
done
chk "track_uri echoed" "spotify:track:e2e2" "$echoed"
stop

echo "== control surface answers every action =="
play '{"title":"Tum Hi Ho","duration_ms":261000}' > /dev/null
for action in pause resume; do
  code=$(curl -s -o /dev/null -w "%{http_code}" --max-time 6 -X POST "$BASE/control" \
    -H 'content-type: application/json' -d "{\"action\":\"$action\"}")
  chk "control $action 200" "200" "$code"
done
code=$(curl -s -o /dev/null -w "%{http_code}" --max-time 6 -X POST "$BASE/control" \
  -H 'content-type: application/json' -d '{"action":"seek","position_ms":5000}')
chk "control seek 200" "200" "$code"
SAVED_VOL=$(curl -s --max-time 5 "$BASE/status" | jget "d['playback']['volume']")
code=$(curl -s -o /dev/null -w "%{http_code}" --max-time 6 -X POST "$BASE/control" \
  -H 'content-type: application/json' -d '{"action":"volume","volume":1.0}')
chk "control volume 200" "200" "$code"
# Restore the listener's volume: this test used to leave the daemon at 100%
# even when the user had set it to 10%.
if [ -n "$SAVED_VOL" ]; then
  curl -s -o /dev/null --max-time 6 -X POST "$BASE/control" \
    -H 'content-type: application/json' -d "{\"action\":\"volume\",\"volume\":$SAVED_VOL}"
fi
stop

echo "== nothing left playing =="
sleep 1
chk "state stopped" "stopped" "$(curl -s --max-time 5 "$BASE/status" | jget "d['playback']['state']")"

echo
echo "E2E: $pass passed, $fail failed"
[ "$fail" -eq 0 ]
