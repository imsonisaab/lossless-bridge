# End-to-end proof, run 2026-12-04 14:16 IST

Cold start: both LaunchAgents stopped (`000`), then bootstrapped as at login.

| Step | Result |
|---|---|
| bridge after bootstrap | `ok` |
| slskd after bootstrap | `Connected, LoggedIn` |
| library before | 8 FLAC files |
| play "Channa Mereya" (not local) | AAC 320 in **2.09 s** |
| harvester | queued 2 FLAC: 33.9 MB + 34.2 MB |
| library after 50 s | 9 files |
| same track again | **FLAC, source=local, 0.031 s** |

`file` on the grabbed file reports `FLAC audio bitstream data, 16 bit, stereo,
44.1 kHz`. No audio was left playing after the run.
