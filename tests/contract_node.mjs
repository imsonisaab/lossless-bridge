#!/usr/bin/env node
// Contract test that speaks to the daemon exactly the way the Spicetify
// extension does, so a response the extension cannot parse fails here instead
// of in someone's ears.
//
// Mirrors lossless-bridge.js:
//   post(path, body, timeoutMs) -> throws on !res.ok, returns res.json()
//   get(path, timeoutMs)        -> throws on !res.ok, returns res.json()
//
// Run: node tests/contract_node.mjs [port]

const PORT = process.argv[2] || process.env.LOSSLESS_PORT || "19840";
const BASE = `http://127.0.0.1:${PORT}`;

let pass = 0;
let fail = 0;
const chk = (name, ok, detail = "") => {
  if (ok) {
    pass++;
    console.log(`  ok   ${name}`);
  } else {
    fail++;
    console.log(`  FAIL ${name}${detail ? " — " + detail : ""}`);
  }
};

async function post(path, body, timeoutMs = 8000) {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  try {
    const res = await fetch(BASE + path, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body || {}),
      signal: ctrl.signal,
    });
    if (!res.ok) throw new Error("HTTP " + res.status);
    return await res.json();
  } finally {
    clearTimeout(timer);
  }
}

async function get(path, timeoutMs = 3000) {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  try {
    const res = await fetch(BASE + path, { signal: ctrl.signal });
    if (!res.ok) throw new Error("HTTP " + res.status);
    return await res.json();
  } finally {
    clearTimeout(timer);
  }
}

const stop = () => post("/control", { action: "stop" }).catch(() => {});

// ── health ────────────────────────────────────────────────────────────────
const health = await fetch(BASE + "/health").then((r) => r.text());
chk("health is plain text 'ok'", health.trim() === "ok", health);

// ── status shape the badge reads ──────────────────────────────────────────
const st = await get("/status");
chk("status.daemon", st.daemon === "spotless-lossless-bridge" || st.daemon === "spotify-lossless-bridge", st.daemon);
chk("status.playback exists", !!st.playback);
chk("status.playback.state is a string", typeof st.playback.state === "string", st.playback?.state);

// ── a bad request must not throw in the extension ─────────────────────────
let badThrew = false;
try {
  const raw = await fetch(BASE + "/play", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: "{}",
  });
  chk("empty /play is 200", raw.status === 200, String(raw.status));
  const j = await raw.json();
  chk("empty /play returns status:error", j.status === "error", JSON.stringify(j));
} catch (e) {
  badThrew = true;
  chk("empty /play must not throw", false, String(e));
}
if (!badThrew) pass += 0;

// ── a real play, parsed the way playTrack() parses it ─────────────────────
const res = await post(
  "/play",
  { title: "Tum Hi Ho", artist: "Arijit Singh", duration_ms: 261000, track_uri: "spotify:track:node1", play_seq: 1 },
  35000
);
chk("play.status", res.status === "playing", res.status);
chk("play.tier is a quality label", /Lossless|320/.test(String(res.tier)), String(res.tier));
chk("play.codec", typeof res.codec === "string" && res.codec.length > 0, String(res.codec));
chk("play has no provider host or foreign name", !/monochrome|saavncdn|jiosaavn\.com|slskd|soulseek|HI-RES/i.test(JSON.stringify(res)), JSON.stringify(res));

// the extension's sameUri check: /status.current.track_uri must echo ours
const st2 = await get("/status", 1500);
chk("status.current.track_uri echoes", st2.current && st2.current.track_uri === "spotify:track:node1", JSON.stringify(st2.current));

// ── control round trip ────────────────────────────────────────────────────
for (const action of ["pause", "resume"]) {
  const r = await post("/control", { action }, 5000);
  chk(`control ${action}`, r === null || typeof r === "object", String(r));
}
await post("/control", { action: "seek", position_ms: 1000 }, 5000);
const v = await post("/control", { action: "volume", volume: 1.0 }, 5000);
chk("control volume returns an object", v === null || typeof v === "object", String(v));

await stop();
await new Promise((r) => setTimeout(r, 1200));
const st3 = await get("/status");
chk("stopped after control stop", st3.playback.state === "stopped", st3.playback.state);

console.log();
console.log(`NODE CONTRACT: ${pass} passed, ${fail} failed`);
process.exit(fail === 0 ? 0 : 1);
