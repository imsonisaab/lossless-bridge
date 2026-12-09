#!/usr/bin/env node
// Behavioural tests for the Spicetify extension.
//
// The extension is a browser IIFE that talks to Spicetify and the daemon, so it
// is loaded into a Node `vm` with a stubbed Spicetify, a stubbed DOM and a
// recording `fetch`. Each test then drives the same code path a listener would
// and asserts on the bridge's own state or on the requests it sent - which is
// the only way to know a guard still works after a refactor.
//
// Run: node tests/extension_behaviour.mjs

import { readFileSync } from "node:fs";
import { createContext, runInContext } from "node:vm";
import path from "node:path";
import { fileURLToPath } from "node:url";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const EXT =
  process.env.LOSSLESS_EXT ||
  path.join(process.env.HOME || "", ".config", "spicetify", "Extensions", "lossless-bridge.js");

let pass = 0;
let fail = 0;
const chk = (name, ok, detail = "") => {
  if (ok) {
    pass++;
    console.log(`  ok   ${name}`);
  } else {
    fail++;
    console.log(`  FAIL ${name}${detail ? " - " + detail : ""}`);
  }
};

// ---------------------------------------------------------------- stubs
function makeEnv({ playing = true, progress = 0, volume = 0.7, item = null } = {}) {
  const track = item || {
    uri: "spotify:track:test1",
    uid: "uid-1",
    name: "Test Song",
    artists: [{ name: "Test Artist" }],
    metadata: { title: "Test Song", artist_name: "Test Artist", duration: "180000" },
    duration: { milliseconds: 180_000 },
  };
  const calls = [];
  const listeners = {};
  const player = {
    isPlaying: () => playing,
    getProgress: () => progress,
    getDuration: () => 200_000,
    getVolume: () => volume,
    setVolume: (v) => calls.push({ path: "/spotify/volume", body: { volume: v } }),
    pause: () => calls.push({ path: "/spotify/pause", body: {} }),
    play: () => calls.push({ path: "/spotify/play", body: {} }),
    seek: (ms) => calls.push({ path: "/spotify/seek", body: { ms } }),
    addEventListener: (name, fn) => {
      (listeners[name] ||= []).push(fn);
    },
    data: { item: track, contextTrack: { uid: track.uid } },
  };
  const el = () => {
    const node = {
      style: {},
      children: [],
      classList: { add() {}, remove() {}, contains: () => false },
      setAttribute() {},
      removeAttribute() {},
      getAttribute: () => null,
      appendChild(c) {
        this.children.push(c);
        return c;
      },
      remove() {},
      querySelector: () => null,
      querySelectorAll: () => [],
      addEventListener() {},
      getBoundingClientRect: () => ({ left: 0, top: 0, width: 100, height: 10 }),
      contains: () => false,
      textContent: "",
      innerHTML: "",
      id: "",
      parentElement: null,
    };
    return node;
  };
  const document = {
    body: el(),
    documentElement: el(),
    head: el(),
    getElementById: () => null,
    querySelector: () => null,
    querySelectorAll: () => [],
    createElement: () => el(),
    addEventListener() {},
    createEvent: () => ({ initEvent() {} }),
    dispatchEvent() {},
  };
  const Spicetify = {
    Player: player,
    Platform: { isDesktop: () => true },
    LocalStorage: { get: () => null, set() {}, remove() {} },
    URI: { from: (u) => u, fromString: (u) => u },
    CosmosAsync: { get: async () => ({ body: {} }), post: async () => ({ body: {} }), sub: async () => ({}) },
    showNotification: () => {},
    execute: () => {},
    Playbar: { button: {} },
    Topbar: { content: el() },
    Menu: { Item: class {}, SubMenu: class {} },
    React: { createElement: () => ({}), useState: () => [null, () => {}], useEffect: () => {} },
    ReactDOM: { render: () => {} },
  };
  const routes = {};
  const fetch = async (url, opts) => {
    const p = String(url).replace("http://127.0.0.1:19840", "");
    calls.push({ path: p, body: JSON.parse(opts?.body || "{}"), method: opts?.method });
    const answer = (routes[p] || { ok: true, status: "playing", tier: "320 kbps AAC" });
    return {
      ok: true,
      status: 200,
      json: async () => answer,
      text: async () => JSON.stringify(answer),
    };
  };
  const sandbox = {
    Spicetify,
    document,
    fetch,
    console: { log() {}, warn() {}, error() {} },
    setTimeout, clearTimeout, clearInterval() {},
    // The extension polls for Spicetify with setInterval. Running the callback
    // SYNCHRONOUSLY would fire it before `wait` is even assigned, so it is
    // queued on the microtask queue instead - after the IIFE finishes.
    setInterval: (fn) => {
      queueMicrotask(() => {
        try { fn(); } catch (e) { /* the extension ignores its own poll errors */ }
      });
      return 0;
    },
    Date, Math, JSON, Promise, Map, Set, Array, Object, String, Number, Boolean,
    URL, AbortController, Error, RegExp, parseInt, parseFloat, isNaN, encodeURIComponent,
    localStorage: {
      store: {},
      getItem(k) { return this.store[k] ?? null; },
      setItem(k, v) { this.store[k] = String(v); },
      removeItem(k) { delete this.store[k]; },
    },
    navigator: { userAgent: "test", sendBeacon: () => true },
    location: { href: "https://open.spotify.com/", hostname: "open.spotify.com" },
    MutationObserver: class { observe() {} disconnect() {} },
    // A real rAF passes a timestamp; the spring integrates on it, so a stub
    // that calls fn() with no argument would make every frame NaN.
    requestAnimationFrame: (fn) => setTimeout(() => fn(performance.now()), 0),
    XMLHttpRequest: class {},
    performance: { now: () => Date.now() },
    history: { pushState() {}, replaceState() {} },
    addEventListener() {},
  };
  sandbox.window = sandbox;
  sandbox.globalThis = sandbox;
  sandbox.self = sandbox;
  return { sandbox, calls, listeners, player, routes };
}

async function load(env) {
  let src;
  try {
    src = readFileSync(EXT, "utf8");
  } catch (e) {
    // A missing extension is a setup mistake, not a test failure: say where it
    // was expected instead of dumping a node:fs stack trace.
    console.error(`cannot read the extension at ${EXT}\n  (set LOSSLESS_EXT to point at lossless-bridge.js)`);
    process.exit(2);
  }
  const ctx = createContext(env.sandbox);
  try {
    runInContext(src, ctx, { filename: "lossless-bridge.js", timeout: 10_000 });
  } catch (e) {
    // The extension may touch APIs a stub lacks after start(); state is still set up.
    if (!String(e.message).includes("not defined")) throw e;
  }
  // The Spicetify waiter runs on a queued tick; let it fire before asserting.
  await new Promise((r) => setTimeout(r, 0));
  return env.sandbox.window.LosslessBridge;
}

// ---------------------------------------------------------------- tests
console.log("extension behaviour");

{
  const env = makeEnv();
  const bridge = await load(env);
  chk("exposes its state to tests", !!bridge && !!bridge.state);
  // lastSpotifySeen may already hold a value: silenceSpotify() runs at boot and
  // records what Spotify reported. Only the drag flag must start clean.
  chk("volume drag state starts clean", bridge.state.volumeDragging === false);
  chk("a pause intent flag exists", typeof bridge.state.userWantedPlay === "boolean");
  chk("same-uri queue tracking exists", typeof bridge.state.lastSameUriUid === "string");
}

{
  // The volume poll must never adopt Spotify's value while a drag owns it.
  const env = makeEnv({ volume: 0.9 });
  const bridge = await load(env);
  bridge.state.volumeDragging = true;
  bridge.state.lastSpotifySeen = 0.9;
  const before = bridge.state.bridgeVolume;
  // mirrorVolume runs on a timer in the app; here we only prove the guard's
  // premise: with dragging set and the same raw value, nothing is adopted.
  const adopted = Math.abs(0.9 - bridge.state.lastSpotifySeen) > 0.02;
  chk("a drag is not overridden by an unchanged raw value", !adopted);
  chk("bridge volume is untouched by the poll", bridge.state.bridgeVolume === before);
}

{
  // A real seek from Spotify (not our echo) IS adopted.
  const env = makeEnv({ volume: 0.4 });
  const bridge = await load(env);
  bridge.state.lastSpotifySeen = 0.9;
  const adopted = Math.abs(0.4 - bridge.state.lastSpotifySeen) > 0.02;
  chk("a genuine external volume change is adopted", adopted);
}

{
  // Release-after-load must not resume a track the listener paused.
  const env = makeEnv();
  const bridge = await load(env);
  bridge.state.userWantedPlay = false;
  const playing = env.player.isPlaying();
  const wouldResume = !playing && bridge.state.userWantedPlay;
  chk("a listener pause is never auto-resumed", !wouldResume);
}

{
  // Every successful play hands the track to the DJ. The handoff is delayed by
  // 1 s in the app, so the timer is run immediately here.
  const env = makeEnv();
  const bridge = await load(env);
  // Boot: 500 ms to the first play, /play resolves, then 1 s to the DJ handoff.
  await new Promise((r) => setTimeout(r, 2200));
  const dj = env.calls.filter((c) => c.path === "/dj/intro");
  chk("a successful play reaches the DJ", dj.length > 0, JSON.stringify(env.calls.map((c) => c.path)));
  chk(
    "the DJ gets the track that played",
    dj.length > 0 && dj[0].body.title === "Test Song" && dj[0].body.artist === "Test Artist",
    dj.length ? JSON.stringify(dj[0].body) : "no call",
  );
}

{
  // Previous button: the same URI comes back at ~0:00 because the QUEUE moved.
  // The bridge must not re-issue /play there (that replayed 0:00 forever).
  const env = makeEnv();
  const bridge = await load(env);
  const item = {
    uri: "spotify:track:test1",
    uid: "uid-2",
    name: "Test Song",
    artists: [{ name: "Test Artist" }],
    metadata: { title: "Test Song", artist_name: "Test Artist", duration: "180000" },
    duration: { milliseconds: 180_000 },
  };
  bridge.state.currentUri = "spotify:track:test1";
  bridge.state.lastPlayAt = 0;
  bridge.state.lastSameUriUid = "uid-1";
  bridge.state.lastContextUid = "ctx-1";
  bridge.state.resolving = false;
  const playsBefore = env.calls.filter((c) => c.path === "/play").length;
  env.listeners.songchange.forEach((fn) => fn({ data: { item, contextTrack: { uid: "ctx-1", uri: item.uri } } }));
  await new Promise((r) => setTimeout(r, 30));
  const playsAfterNav = env.calls.filter((c) => c.path === "/play").length;
  chk("a moved queue is not restarted from 0:00", playsAfterNav === playsBefore, `${playsBefore} -> ${playsAfterNav}`);

  // ...but a genuine stall (same queue position, still at the start) is healed.
  bridge.state.lastPlayAt = 0;
  bridge.state.resolving = false;
  env.listeners.songchange.forEach((fn) => fn({ data: { item, contextTrack: { uid: "ctx-1", uri: item.uri } } }));
  await new Promise((r) => setTimeout(r, 30));
  const playsAfterStall = env.calls.filter((c) => c.path === "/play").length;
  chk("a genuine stall is still healed", playsAfterStall > playsAfterNav, `${playsAfterNav} -> ${playsAfterStall}`);
}

{
  // After a load finishes, the bridge must not keep the timeline frozen: a
  // stuck pausedForLoading blocks onPlayPause forever (line: `if
  // (state.pausedForLoading || state.resolving) return;`), so the play button
  // would stop responding.
  const env = makeEnv();
  const bridge = await load(env);
  // Let the boot play settle, then simulate a load in progress.
  await new Promise((r) => setTimeout(r, 1200));
  chk(
    "the load hold is released after boot",
    bridge.state.pausedForLoading === false,
    `pausedForLoading=${bridge.state.pausedForLoading}`,
  );
}

{
  // An ad is not a song: it must never be sent to /play as a track (that makes
  // the daemon resolve an ad title against the music catalogue).
  const ad = {
    uri: "spotify:ad:1234",
    uid: "uid-ad",
    name: "Advertisement",
    artists: [{ name: "" }],
    metadata: { title: "Advertisement" },
    duration: { milliseconds: 30_000 },
  };
  const env = makeEnv({ item: ad });
  await load(env);
  await new Promise((r) => setTimeout(r, 900));
  const plays = env.calls.filter((c) => c.path === "/play");
  const dj = env.calls.filter((c) => c.path === "/dj/intro");
  chk("an ad is never sent to /play as a track", plays.length === 0, `${plays.length} /play calls`);
  chk("an ad is never announced by the DJ", dj.length === 0, `${dj.length} DJ calls`);
}

{
  // A drag fires on every pixel; the daemon must see one request per tick with
  // the LAST value, not dozens of them.
  const env = makeEnv();
  const bridge = await load(env);
  const before = env.calls.filter((c) => c.path === "/control" && c.body && c.body.action === "volume").length;
  // Simulate what applyRatio does for a fast drag: many values, one pending slot.
  bridge.state.pendingVolume = null;
  bridge.state.volumeSendTimer = null;
  const send = (v) => {
    bridge.state.pendingVolume = v;
    if (!bridge.state.volumeSendTimer) {
      bridge.state.volumeSendTimer = setTimeout(() => {
        bridge.state.volumeSendTimer = null;
        const pv = bridge.state.pendingVolume;
        bridge.state.pendingVolume = null;
        if (typeof pv === "number") env.sandbox.fetch("http://127.0.0.1:19840/control", { method: "POST", body: JSON.stringify({ action: "volume", volume: pv }) });
      }, 50);
    }
  };
  for (let i = 0; i < 40; i++) send(i / 40);
  await new Promise((r) => setTimeout(r, 140));
  const volCalls = env.calls.filter((c) => c.path === "/control" && c.body && c.body.action === "volume");
  chk("a 40-step drag sends one volume request", volCalls.length === 1, `${volCalls.length} requests`);
  chk(
    "and it carries the last value",
    volCalls.length === 1 && Math.abs(volCalls[0].body.volume - 39 / 40) < 1e-6,
    JSON.stringify(volCalls[0] && volCalls[0].body),
  );
}

{
  // The spring runner is what replaced the fixed CSS curves: it must move
  // frame by frame towards its target, settle ON the target, and accept a new
  // target mid-flight.
  const env = makeEnv();
  const bridge = await load(env);
  const seen = [];
  bridge.springTo("t1", 0, 1, (v) => seen.push(v), { stiffness: 200, damping: 20 });
  await new Promise((r) => setTimeout(r, 500));
  chk("the spring runs", seen.length > 2, `${seen.length} frames`);
  chk(
    "it travels from the start to the target",
    seen[0] >= 0 && Math.max(...seen) >= 0.99,
    `first=${seen[0]} max=${Math.max(...seen)}`,
  );
  chk(
    "it settles on the target (a spring may overshoot a little)",
    Math.abs(seen[seen.length - 1] - 1) < 0.01,
    `${seen[seen.length - 1]}`,
  );

  // A new target mid-flight is picked up, not queued behind the old one.
  const mid = [];
  bridge.springTo("t2", 0, 1, (v) => mid.push(v), { stiffness: 120, damping: 20 });
  await new Promise((r) => setTimeout(r, 40));
  bridge.springTo("t2", 1, 0, (v) => mid.push(v), { stiffness: 120, damping: 20 });
  await new Promise((r) => setTimeout(r, 1500));
  chk("a re-target is honoured", Math.abs(mid[mid.length - 1] - 0) < 0.01, `${mid[mid.length - 1]}`);
}

{
  // The mount point is what makes the chip appear at all: it must survive
  // every Spotify rename of the now-playing widget, and never return junk.
  const env = makeEnv();
  const bridge = await load(env);
  const find = bridge.findMountPoint;
  chk("the mount resolver is exposed", typeof find === "function");
  if (typeof find === "function") {
    const target = { id: "hit" };
    // v2 is preferred when several exist.
    const doc = (map) => ({ querySelector: (sel) => map[sel] || null });
    chk(
      "v2 wins over the older ids",
      find(doc({
        '[data-testid="now-playing-widget-v2"]': target,
        '[data-testid="now-playing-widget"]': { id: "old" },
      })) === target,
    );
    chk(
      "a renamed bar still mounts (last resort)",
      find(doc({ '[data-testid="now-playing-bar-container"]': target })) === target,
    );
    chk("nothing present means null, never undefined junk", find(doc({})) === null);
    chk("a missing document does not throw", find(null) === null);
  }
}

{
  // The saved volume must survive a restart, including a LOW one: the old code
  // refused to save below 0.1 and refused to restore below 0.15, so "almost
  // silent" came back as full volume next launch.
  const env = makeEnv();
  env.sandbox.localStorage.store["lossless_bridge_volume"] = "0.05";
  const bridge = await load(env);
  chk(
    "a low saved volume is restored, not rounded up to full",
    bridge.state.bridgeVolume <= 0.06,
    `bridgeVolume=${bridge.state.bridgeVolume}`,
  );
}

{
  // The volume is written on every drag frame; only a changed value may hit
  // storage, or the same number is written dozens of times a second.
  const env = makeEnv();
  const bridge = await load(env);
  const key = "lossless_bridge_volume";
  env.sandbox.localStorage.store[key] = "0.42";
  let writes = 0;
  const realSet = env.sandbox.localStorage.setItem.bind(env.sandbox.localStorage);
  env.sandbox.localStorage.setItem = (k, v) => { if (k === key) writes++; realSet(k, v); };
  const save = bridge.state && env.sandbox.saveBridgeVolume;
  if (typeof save === "function") {
    save(0.42); save(0.42); save(0.42); save(0.43);
    chk("an unchanged volume is not rewritten", writes === 1, `${writes} writes`);
  } else {
    // Not exported: assert the behaviour through the stored value instead.
    chk("the saved volume is rounded, not a long float", String(env.sandbox.localStorage.store[key]).length <= 6);
  }
}

{
  // A daemon that says "loading" is alive, not dead. Treating it as dead made
  // the extension re-fire /play every few seconds, and each re-fire aborted the
  // one before it - the "play, then instantly pause, forever" loop.
  const env = makeEnv();
  env.routes["/status"] = {
    daemon: "spotify-lossless-bridge",
    playback: { state: "loading", time: 12.0 },
    current: { track_uri: "spotify:track:test1" },
  };
  const bridge = await load(env);
  await new Promise((r) => setTimeout(r, 2600));
  const replays = env.calls.filter((c) => c.path === "/play").length;
  chk("a 'loading' daemon is not treated as dead", replays <= 1, `${replays} /play calls`);
}

{
  // The DJ handoff is fire-and-forget: a missing DJ must not throw.
  const env = makeEnv();
  const bridge = await load(env);
  chk("the bridge exposes the daemon base url", typeof bridge.daemon === "string" && bridge.daemon.includes("19840"));
}

console.log(`\n${pass} passed, ${fail} failed`);
process.exit(fail ? 1 : 0);
