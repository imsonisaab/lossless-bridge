# lossless-core — Rust replacement for the Spotify Lossless Bridge daemon

Drop-in replacement for `~/.config/spicetify/daemon.py`.

**Same port (19840). Same HTTP surface. Same launchd label
(`com.losslessbridge.daemon`). Same Spotify account. Same Spicetify extension.**
Only the engine changed: no Python runtime, no two VLC decks, one 5.7 MB binary.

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

## Endpoints

```
GET  /health                 "ok"
GET  /status                 same JSON shape as daemon.py
GET  /resolve?title=&artist=&duration_ms=
GET  /probe                  POST {url} -> decode report, never opens the device
GET  /stream/{url}           range-capable proxy
GET  /dead_ad_slot
POST /ad_bypass  /control  /prefetch  /siri  /spotify_closing
```

`LOSSLESS_PORT` overrides the port. `LOSSLESS_FORCE_MODE=bt|spk` pins the
output mode so both branches can be verified with no headset attached.

## Tests

`cargo test --release` → 10/10.

## Limits

- Monochrome serves at ~180 KB/s, so a 40 MB FLAC takes ~4 minutes to fully
  download. A 24-bit master is worth it on speakers, but this is why the
  resolvers race and why `/probe` only pulls the first 256 KB.
- Playback crossfade is not implemented yet; `daemon.py` crossfaded between two
  VLC decks. Tracks start cleanly, they do not overlap.
