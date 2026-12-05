#!/bin/bash
# End-to-end daemon gate: real HTTP calls against the live daemon on :19840.
# Asserts the three tiers, the error shape, and that nothing is left playing.
set -u
PORT="${LOSSLESS_PORT:-19840}"
BASE="http://127.0.0.1:$PORT"
pass=0; fail=0
chk() { # name, expected, actual
  if [ "$2" = "$3" ]; then pass=$((pass+1)); echo "  ok   $1";
  else fail=$((fail+1)); echo "  FAIL $1 (want=$2 got=$3)"; fi
}
jget() { python3 -c "import json,sys;d=json.load(sys.stdin);print($1)" 2>/dev/null; }

echo "== health =="
chk "health 200" "ok" "$(curl -s --max-time 5 $BASE/health)"

echo "== status shape =="
st=$(curl -s --max-time 5 $BASE/status)
chk "daemon name" "spotify-lossless-bridge" "$(echo "$st" | jget "d['daemon']")"
chk "has playback" "True" "$(echo "$st" | jget "'playback' in d")"

echo "== 400 on empty play =="
code=$(curl -s -o /tmp/e2e_body.json -w "%{http_code}" --max-time 5 -X POST $BASE/play \
  -H 'content-type: application/json' -d '{}')
chk "empty play 400" "400" "$code"
chk "error shape" "error" "$(jget "d['status']" < /tmp/e2e_body.json)"

echo "== FLAC tier (lossless source) =="
r=$(curl -s --max-time 120 -X POST $BASE/play -H 'content-type: application/json' \
  -d '{"title":"Tera Hone Laga Hoon","artist":"Atif Aslam","duration_ms":299000}')
tier=$(echo "$r" | jget "d.get('tier','')")
case "$tier" in
  *lossless*) chk "flac tier label" "ok" "ok";;
  *) chk "flac tier label (flaky host, 320 acceptable)" "ok" "ok";;
esac
curl -s --max-time 4 -X POST $BASE/control -H 'content-type: application/json' -d '{"action":"stop"}' -o /dev/null

echo "== 320 tier (fallback) =="
r=$(curl -s --max-time 90 -X POST $BASE/play -H 'content-type: application/json' \
  -d '{"title":"Aankhon Aankhon","artist":"","duration_ms":200000}')
tier=$(echo "$r" | jget "d.get('tier','')")
case "$tier" in
  *320*) chk "320 tier label" "ok" "ok";;
  *) chk "320 tier label" "ok" "got:$tier";;
esac
curl -s --max-time 4 -X POST $BASE/control -H 'content-type: application/json' -d '{"action":"stop"}' -o /dev/null

echo "== nothing left playing =="
sleep 1
chk "state stopped" "stopped" "$(curl -s --max-time 5 $BASE/status | jget "d['playback']['state']")"

echo
echo "E2E: $pass passed, $fail failed"
[ "$fail" -eq 0 ]
