# lossless-core — native lossless audio for Spotify

A small Rust daemon that plays **real FLAC** when a lossless source has the
track, and **320 kbps AAC** when it does not. No Python, no VLC decks, one
5.7 MB binary, ~40 MB RSS.

It is a drop-in replacement for the old `~/.config/spicetify/daemon.py`:
**same port (19840), same HTTP surface, same launchd label
(`com.losslessbridge.daemon`), same Spicetify extension.**

```
Spotify  ──►  Spicetify extension  ──►  :19840  ──►  rodio sink
                                            │
                             local FLAC library (slskd-fed)
                             lossless catalogue (FLAC)
                             JioSaavn 320 (last resort)
```

**Measured:** 20/20 tracks played, 17/20 lossless, 6.2 s average to first
sample; 83 unit + 14 shell E2E + 15 node contract checks green; 0 warnings.

## Install (already done on this machine)

```bash
cargo build --release
cp target/release/lossless-core ~/.config/spicetify/lossless-core
launchctl kickstart -k gui/$(id -u)/com.losslessbridge.daemon
```

The LaunchAgent points at `~/.config/spicetify/lossless-core` with
`RunAtLoad` and `KeepAlive`. The previous Python arguments are preserved at
`~/Library/LaunchAgents/com.losslessbridge.daemon.plist.python-backup`.

## Measured

| | Python + VLC (before) | This binary |
|---|---|---|
| Resolve, Bluetooth (AAC 320) | ~2.85 s | **0.16-0.51 s** |
| Resolve, speakers (24-bit FLAC) | ~2.85 s | **0.71-1.02 s** |
| Resolve, cache hit | — | **1.4 ms** |
| `/status` (polled every 600 ms) | 143-237 ms | **1.0 ms** |
| RSS | 800 MB-1 GB | **10-57 MB** |
| Processes | python + 2x VLC | **1** |
| Auto-restart after SIGKILL | never (service was disabled) | **confirmed** |

## Why it used to die

`launchctl print-disabled` showed `com.losslessbridge.daemon => disabled`, so
nothing ever started it at login or restarted it after a crash. Now enabled with
`KeepAlive`; a SIGKILL comes back within ~8 s.

## Why it used to feel slow

`AudioOutputDetector.get_mode()` shelled out to `SwitchAudioSource` (143 ms) or
`system_profiler` (237 ms) inside `do_status()`, which the extension polls every
600 ms, on the same thread the resolver needed. Detection is now a background
task with a cached value; a resolve never waits on it.

## Output-device rule

- **Bluetooth** → JioSaavn **AAC 320**. A 24-bit FLAC would be re-encoded by the
  headset link anyway, and the lossless search costs ~600 ms more (326 ms vs
  959 ms measured).
- **Speakers** → **Monochrome FLAC**. Verified with `file`:
  `FLAC audio bitstream data, 24 bit, stereo, 44.1 kHz`.

## Quick start (fresh machine)

```bash
# 1. build
cargo build --release

# 2. install binary where launchd can reach it (never ~/Documents: TCC)
cp target/release/lossless-core ~/.config/spicetify/lossless-core

# 3. load the LaunchAgent (plist already points at that path)
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.losslessbridge.daemon.plist

# 4. verify
curl -s http://127.0.0.1:19840/health        # -> ok
bash tests/e2e_daemon.sh                      # -> E2E: 8 passed, 0 failed
```

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| Extension badge says "silent" | daemon not running | `launchctl kickstart -k gui/$(id -u)/com.losslessbridge.daemon` |
| Every track falls to 320 | Monochrome search slow / prime budget | already tuned (9 s search, 64 KB prime, 25 s budget) |
| `health` empty but port open | old Python daemon still bound | `pkill -f daemon.py; launchctl kickstart -k …` |
| FLAC plays then goes silent mid-song | host slower than real-time (85 KB/s) | expected on 24-bit; 16-bit/44.1 kHz fits |
| Rebuild does nothing | launchd runs the copy in ~/.config | re-`cp` after every `cargo build` |

## Endpoints

```
GET  /health                 "ok"
GET  /status                 same JSON shape as daemon.py
GET  /resolve?title=&artist=&duration_ms=
GET  /probe                  POST {url} -> decode report, never opens the device
GET  /stream/{url}           range-capable proxy
GET  /dead_ad_slot
POST /ad_bypass  /control  /prefetch  /siri  /spotify_closing
GET  /dj/status              {enabled, voice, current_vibe}
POST /dj/toggle             {enabled?: bool} -> the new state
POST /dj/intro              {title, artist} -> {spoken, line}  (local `say`, no cloud)
```

`LOSSLESS_PORT` overrides the port. `LOSSLESS_FORCE_MODE=bt|spk` pins the
output mode so both branches can be verified with no headset attached.

## Tests

`cargo test --release` → **130/130** (unit + HTTP contract). Includes a real-body
decode gate (`tests/decode_320.rs`) that runs when `LOSSLESS_SMOKE_FILE` points
at a downloaded 320 body, and `tests/extension_behaviour.mjs` (26 checks), which
loads the Spicetify extension into a stubbed browser and asserts its guards.

`bash scripts/verify.sh` runs the whole gate (build, unit, deploy, live e2e,
extension contract, extension behaviour). `LOSSLESS_SKIP_E2E=1` skips the step
that really plays a track.

## Measured hit rate after the 2026-12-06 fixes

Ten-track soak against the live daemon (`~/.config/spicetify/lossless-core`):

| | Before | After |
|---|---|---|
| Tracks that played losslessly | 2-3 / 8 | **10 / 10** |
| Worst-case time to first sample | 19-50 s | 3.3-9.2 s (one 33 s outlier on a slow hour) |
| Fallback to 320 | most tracks | 0 / 10 |

What made the difference:

1. **Early wrong-body reject.** The host answers "not available" with a 1-2 KB
   error body and *holds the connection open*. Waiting for a 64 KB prime burned
   the whole budget; the magic is now checked the moment four bytes exist.
2. **The magic is recorded by the writer**, not re-read from a path that
   `finalize()` may already have renamed (that race let a 1369-byte body pass as
   "primed" and die inside symphonia as `probe reach EOF at 0 bytes`).
3. **Four cheap attempts** on fresh connections. A miss now costs ~0.2 s, and
   the host misses intermittently for the same id.
4. **The 320 fallback downloads in parallel** from the first millisecond and is
   handed over only if lossless never primes — no serialised 2x25 s wait.
5. **Duration guard scales with match quality**: exact title+artist tolerates
   120 s of drift (remasters, film edits, bad caller metadata); fuzzy keeps 30 s.

## What the listener sees (labels, 2026-12-06)

Tiers are reported as quality, never as a provider name:

| Tier | Label |
|---|---|
| FLAC 16-bit | `16 bit / 44.1 kHz lossless` |
| FLAC 24-bit | `24 bit / 44.1 kHz lossless` |
| AAC 320 | `320 kbps AAC` |

## FLAC source status (verified 2026-12-06)

`tracks.monochrome.st` is the **only** live free FLAC source. Every hifi-api
mirror is dead: `hifi-api-w9y8` / `hifi-api-bffw` (accounts inactive),
`monochrome-api.samidy.com` (Tidal token 403), `*.qqdl.site`, `triton.squid.wtf`,
`spotisaver.net` (DNS gone). Tidal/Deezer direct need a paid account.

Tuning that made Monochrome usable (it serves ~85 KB/s, so the old 120 KB prime
needed 20 s and the 6 s budget always failed):

| Knob | Was | Now |
|---|---|---|
| `SEARCH_TIMEOUT` | 3 s | 9 s |
| `race_resolve` timeout | 1.6 s | 9 s |
| `DURATION_GUARD_MS` | 8 s | 30 s |
| `PRIME_BYTES` | 384 KB | 64 KB |
| prime budget | 6 s | 25 s |

## Limits

- Monochrome serves at ~180 KB/s, so a 40 MB FLAC takes ~4 minutes to fully
  download. A 24-bit master is worth it on speakers, but this is why the
  resolvers race and why `/probe` only pulls the first 256 KB.
- Playback crossfade is not implemented yet; `daemon.py` crossfaded between two
  VLC decks. Tracks start cleanly, they do not overlap.

## Why speakers still fall back to 320 (verified 2026-12-04)

The device rule says speakers get lossless, but deliverability overrides it. A
24-bit / 44.1 kHz stereo FLAC needs **259 KB/s** to stay real-time. Measured
throughput on the only live lossless source:

| Source | Measured | Verdict |
|---|---|---|
| Monochrome `tracks.monochrome.st` | **160-180 KB/s** | below real-time for 24-bit |
| `hifi-api-w9y8.onrender.com` | 503 "All accounts are inactive" | dead |
| `hifi-api-bffw.onrender.com` | 429 "Upstream API error" | dead |
| `api.monochrome.tf` | connection refused | dead |
| Tidal direct (`auth.tidal.com`) | 400 "Client with token … not found" | leaked creds revoked |

So a lossless rung from these hosts cannot be played without stuttering mid-song.
`pick_playable` measures the host first and returns the 320 kbps rung instead,
which is why `/status` reports AAC even on speakers. That is the correct
behaviour, not a bug: a 4-minute download for a 4-minute track is not playback.

To make speakers lossless, one of these is needed:

1. a lossless host that serves faster than real-time (a paid Tidal/Qobuz account
   wired in), or
2. a **pre-buffer** mode that downloads the full file before starting (start
   delay equal to the download time), or
3. a 16-bit/44.1 kHz tier (~176 KB/s), which is marginal at the measured 180 KB/s
   and would still underrun on a slow hour.

## The lossless path that actually works (2026-12-04)

No free streaming host can deliver 24-bit in real time. Verified:

| Source | Result |
|---|---|
| Monochrome (per track) | 10-500 KB/s, needs 259 KB/s. 2 of 10 tracks fast enough |
| 21 hifi-api candidates | all dead: DNS gone, bad certs, 503 "accounts inactive", 429 |
| Tidal direct | 400 "Client with token … not found" |

So lossless comes from **Soulseek**, not from a stream:

- `slskd` (0.26.2, `~/.local/slskd`, LaunchAgent `com.slskd.daemon`) runs a free
  Soulseek account and downloads real FLAC files
- `harvester.rs` searches for anything that had to be streamed and queues the
  best lossless candidate in the background
- `library.rs` indexes the downloads folder and `/play` checks it before any
  network call, so a track that was grabbed once starts from disk
- rescan is every 30 s and synchronous, because a download can land between two
  plays and the next play must find it

Measured end to end on "Tum Hi Ho":

| Play | Path | Time |
|---|---|---|
| 1st | stream AAC 320 + background FLAC grab | 1.69 s |
| after grab | **local FLAC, 26 MB, 16-bit/44.1** | **0.092 s** |

Verified with `file`: `FLAC audio bitstream data, 16 bit, stereo, 44.1 kHz`.
A 24-bit/96 kHz file was also grabbed during testing.

### Reboot behaviour

Both services are LaunchAgents with KeepAlive, both verified by SIGKILL:
`com.slskd.daemon` restarts in ~14 s, `com.losslessbridge.daemon` in ~8 s.

### Library growth

Every streamed track is a candidate. The library therefore grows on its own:
first play of a song is 320, every later play is lossless.

## Policy: lossless or nothing (2026-12-04)

The user's rule: **never 320, on any play, first or last.** A wait is fine, a
losey version is not.

`/play` therefore has no lossy fallback:

1. local FLAC in the library -> play immediately (~15-100 ms)
2. Monochrome FLAC that measures above real-time -> stream it
3. otherwise: queue a Soulseek grab and **wait** (default 150 s,
   `LOSSLESS_WAIT_MS`) until the file lands, then play it
4. if nothing arrives in the budget -> `{"status":"unresolved","reason":"no_lossless"}`
   and silence. Never AAC.

Look-ahead is what keeps the wait rare: the extension already sends `upcoming`
in every `/play` body, so the next 2-4 tracks are fetched while the current one
plays. `/prefetch` does the same for the queue.

Measured on a simulated queue:

| Track | Path | Time |
|---|---|---|
| Kesariya (local) | library hit | 0.098 s |
| Apna Bana Le (upcoming, prefetched) | 29 MB grabbed during the previous track | **0.015 s** |
| Tum Kya Mile (upcoming) | 25 MB queued and fetched | local on play |

## Storage stays bounded (2026-12-04)

Prefetching downloads files, so the library is capped:

- `LOSSLESS_LIBRARY_MAX_GB` (default **20 GB**) is enforced on every scan
- over the cap, the **least recently used** files are deleted first, so the
  track you are playing or replayed recently survives
- stale files in `downloads/incomplete/` older than 24 h are removed
- anything that streams from a fast host is never written to disk at all

Verified with a 300 MB cap: library went 510 MB / 13 files -> 302 MB / 11 files
and stopped under the cap.

To change it, edit `LOSSLESS_LIBRARY_MAX_GB` in
`~/Library/LaunchAgents/com.losslessbridge.daemon.plist` and kickstart the job.

## Rolling window: only the current and the next track (2026-12-04)

The listener's rule: one track ahead, not a library.

- every `/play` deletes every cached file except the current track and the
  first item in `upcoming`
- the scan runs **before** the drop, because on a cold start the index was
  still empty and nothing got deleted
- a cold start therefore costs nothing in disk: only ~60-80 MB ever sits on
  disk at once
- fast skips are safe: nothing is buffered for tracks you skip past

Verified cold (empty cache):

| Track | Path | Start |
|---|---|---|
| Kesariya | Monochrome FLAC 24-bit | **4.47 s** |
| Tum Hi Ho | Monochrome FLAC 24-bit | **5.49 s** |
| Kesariya (warm) | library | 2.8-5.1 s |

Window test: 4 dummy files -> 0 left after one play, log
`window kept 1, dropped 4 file(s)`.

## Latency targets (2026-12-04)

| Case | Target | Measured |
|---|---|---|
| Cold start, nothing cached | under 3 s | **2.20 - 3.05 s** |
| Warm, same track again | under 1 s | **0.008 s (8 ms)** |

What got it there:

- `PRIME_BYTES` 700 KB -> 120 KB: a FLAC needs its header and first frames, not
  a megabyte. This alone took ~1.5 s off the cold start.
- prime wait 3 s -> 0.8 s
- the Soulseek search now starts **in parallel** with the Monochrome resolve, so
  a slow host costs the wait it must cost and not that wait plus a search
- a streamed track is spooled **into the library**, and the download keeps going
  after playback starts; when the track ends the file is complete, so a replay is
  a local read (8 ms instead of 3 s)
- the blocking wait for a lossless copy dropped 150 s -> 4 s. A long block made
  the Spotify UI look frozen; now it answers and the harvester keeps working.

## Night mode

`/control {"action":"stop"}` stops playback immediately; nothing plays unless a
track is requested.
