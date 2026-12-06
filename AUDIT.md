# Audit (baseline 8f6391efe376b7ba2d9740ca71c8abb46ac1a236)

This is a source audit, not a verified repair. No runtime code was changed. The findings below are inferred from control flow and require regression tests and validation on a compatible machine. Line numbers refer to the baseline commit.

## P0

- **Library pruning can permanently delete user files** — `src/server.rs:110-114`, `src/server.rs:369-384`, `src/library.rs:255-299`. The configured library root, defaulting to the downloads tree, is indexed; after a successful play, `retain_only` unlinks indexed tracks outside the current/next title window. This is not limited to bridge-owned cache files, and there is no recovery mechanism. `src/library.rs:108-109,162-190` also evicts indexed files to enforce a cap. Test using separate temporary user-library and cache directories, and verify unrelated user files survive both pruning and eviction. Do not test against real user files.

## P1

- **Playback timeout is reported as success** — `src/player.rs:222-235`, `src/server.rs:1198-1205,1231-1243`. If decoder/device work takes over 900 ms, `play_source_with_gen` returns `Ok(())` before the audio thread acknowledges it; `/play` reports `playing` and `pcm_ready` even if decoding later fails or the request was superseded. Local and fallback paths also treat this as success. Test with a controlled blocking reader/ack and a delayed decode failure, without an audio device.
- **A stale request can stop newer playback** — `src/server.rs:1049-1166`. A failed older play calls the unconditional `player.stop()` after asynchronous work without checking that its generation is still current; this increments the generation and stops a newer play. The stop path at `src/server.rs:895` also needs the same ownership review. Test two controlled interleavings: old failure after new play starts, and a genuinely current failure.
- **Cancellation and command ordering are not atomic** — `src/server.rs:586-596` updates the generation separately from installing and then rereading the cancellation flag. Two concurrent requests can install flags in reverse generation order or clone the other request's flag. `src/player.rs:245-247` enqueues Stop before bumping the generation, allowing a new Play between those operations to be incorrectly invalidated; `src/player.rs:363-388` checks freshness before further device operations and sink replacement, leaving another race. Test deterministic barriers around both operations, including stop/new-play and delayed device initialization.
- **The warm cache does not identify the recording** — `src/server.rs:446-455,466-488`. The cache key is only a sanitized title, and the optional duration check does not distinguish two artists/recordings with the same title and similar duration; missing/zero sample counts also skip the check. A request may play a different recording. Test two same-title, same-duration tracks from different artists and punctuation collisions.
- **Fallback matching accepts unrelated or empty candidate identities** — `src/jiosaavn.rs:127-139,174-183`. An empty normalized candidate title passes substring containment, and a wrong or missing artist is merely scored lower, not rejected. If it is the only candidate, it wins. The reverse-direction version check at `src/jiosaavn.rs:204-219` also permits the original when a remix was requested. Add offline candidate fixtures, including empty title, wrong artist, and requested remix.
- **Lossless resolver ranks before filtering** — `src/monochrome.rs:156-199`. An invalid high-artist-score candidate can outrank a valid candidate and then fail the final title gate, causing the entire result to be `None`. For example, a different title by the exact artist can outrank the wanted title by an artist with partial token overlap. Filter eligibility before choosing the winner; test the two-candidate case. Version checking at `src/monochrome.rs:293-298` likewise only rejects unrequested versions, not missing requested versions.
- **Invented or unverified quality reaches responses** — `src/monochrome.rs:170-175,319-328` assigns a default bit depth and 44.1 kHz without reading the stream; `src/library.rs:371` and `src/server.rs:474` invent 16/44.1 on parse failure; `src/resolver.rs:77-87` invents 320 kbps for zero depth/zero bitrate and 44.1 kHz for unknown rate. `src/jiosaavn.rs:55-58,186-195` accepts an unchanged URL when it contains no recognized bitrate suffix, yet asserts 320 kbps. These values propagate through `src/server.rs:251-258,1233-1240`. The fallback label is also `320 kbps`, not the requested `JioSaavn 320 kbps`. Tests should cover unknown values, an unrecognized URL, and actual FLAC STREAMINFO; do not replace unknowns with other invented values.

## P2

- **Resolve cache conflates recordings** — `src/server.rs:217-231`: its key omits ISRC and duration even though both affect resolution, so a later `/resolve` for the same title and artist can receive the earlier recording. Test distinct ISRCs/durations with a deterministic resolver seam.
- **Default output detection does not detect a changed default** — `src/player.rs:281-297,366-378`: opening a new default stream successfully is treated as evidence that the old cached stream still targets the default, without comparing devices. Requires a device-change test on macOS or an injectable device seam.
- **Generic temporary spool name can collide** — `src/stream.rs:323-333`: `Instant::now().elapsed()` is not a unique sequence. Although distinct `.part` names use a counter (`src/stream.rs:408-421`), two spools can still target the same final path and overwrite one another. Test concurrent final destinations.

## Stream and privacy observations

`src/stream.rs:423-443` opens independent reader and writer file descriptions, so the specific `try_clone` shared-offset defect described in the module-level comment is not present in that path; the comment at `src/stream.rs:13-15` is stale. Unique `.part` names and promotion by rename exist, but the final-name collision above remains. `src/stream.rs:659` stores the formatted HTTP error, potentially including a URL, in shared failure state; `src/stream.rs:210-212` forwards that as an I/O error and `src/server.rs:1219-1222` returns decoder errors. Whether the decoder preserves the underlying URL in its displayed error needs an end-to-end test before claiming a response leak. Ordinary success responses use generic source values; `Resolved` skips URL and provider fields in serialization. Logs do include upstream URLs (`src/stream.rs:666-667`), which is separate from the response contract.

## Reproduction and limitations

Baseline commands, executed in the Linux sandbox before changes:

```text
$ cargo build --release
/bin/bash: line 1: cargo: command not found
exit 127

$ cargo test --release
/bin/bash: line 1: cargo: command not found
exit 127
```

No test count or warning count can be determined. `cargo`, `rustup`, `pkg-config`, and ALSA development libraries were not installed. Installing from the normal Rust distribution host and Debian package mirrors was blocked by the sandbox network policy. No daemon was running on 127.0.0.1:19840, and no daemon could be built here; `tests/e2e_daemon.sh` and `tests/contract_node.mjs` were not run. No upstream audio probes were made. macOS audio, live resolvers, and the extension contract remain unverified. The requested before-fail/after-pass evidence is absent, so no fixes are claimed.
