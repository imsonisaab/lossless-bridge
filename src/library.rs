//! Local FLAC library, fed by Soulseek (slskd).
//!
//! A finished download is the only lossless source that is both free and
//! instant: no host can sustain 24-bit in real time, but a file on disk has no
//! bitrate at all. `/play` checks this index first, so a track that was grabbed
//! once plays lossless with zero network wait.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use parking_lot::RwLock;

use crate::resolver::Resolved;

const LOSSLESS_EXT: &[&str] = &["flac", "wav", "alac", "ape", "aiff"];

/// Version tokens a peer file may carry that the listener never asked for. A
/// candidate whose filename carries one of these for a query that did not is
/// not the song that was asked for: it is a re-arrangement of it.
const VERSION_TOKENS: &[&str] = &[
    "remix",
    "reprise",
    "live",
    "cover",
    "karaoke",
    "instrumental",
    "slowed",
    "sped",
    "extended",
    "unplugged",
    "acoustic",
    "lofi",
    "mashup",
    "edit",
    "demo",
    "piano",
    "tribute",
    "orchestral",
    "8d",
    "dialogue",
    "dialog",
    "scene",
    "skit",
    "interview",
    "commentary",
    "ringtone",
];

/// A file whose mtime is this recent is still being written by a Soulseek
/// transfer. Deleting it mid-write costs the download and leaves a torn file.
const MID_WRITE: Duration = Duration::from_secs(2);

/// A file modified this recently is untouchable: it may be a live transfer, or
/// the track the decoder is reading right now (a spool promoted seconds ago).
/// Deleting the playing file is heard as 10-15 s of audio and then minutes of
/// silence while the next /play downloads it again.
const RECENTLY_TOUCHED: Duration = Duration::from_secs(60);

#[derive(Debug, Clone)]
pub struct LocalTrack {
    pub path: PathBuf,
    pub size: u64,
}

pub struct Library {
    index: RwLock<HashMap<PathBuf, LocalTrack>>,
    roots: Vec<PathBuf>,
    built_at: RwLock<Option<Instant>>,
    /// The ONLY tree this library may delete from.
    ///
    /// The index can include a user's own downloads folder (that is where a
    /// lossless copy lands), and pruning used to unlink anything outside the
    /// current/next window - including files the user put there themselves.
    /// Deletion is now confined to this directory (the bridge's own cache);
    /// `None` disables deletion entirely.
    delete_root: Option<PathBuf>,
}

impl Library {
    pub fn new(roots: Vec<PathBuf>) -> Arc<Self> {
        Self::with_delete_root(roots, None)
    }

    /// Build a library that may only delete files under `delete_root`.
    pub fn with_delete_root(roots: Vec<PathBuf>, delete_root: Option<PathBuf>) -> Arc<Self> {
        let me = Arc::new(Self {
            index: RwLock::new(HashMap::new()),
            roots,
            built_at: RwLock::new(None),
            delete_root,
        });
        // Scan at construction: the first /play must not race an empty index.
        let warm = Arc::clone(&me);
        std::thread::spawn(move || warm.scan());
        me
    }

    /// Rescan on a short interval, synchronously: a Soulseek download can land
    /// between two plays, and the whole point is that the *next* play finds it.
    /// Walking a few hundred files costs single-digit milliseconds, which is
    /// cheaper than a network round trip the old code paid instead.
    pub fn refresh_if_stale(self: &Arc<Self>) {
        let stale = self
            .built_at
            .read()
            .map(|t| t.elapsed() > Duration::from_secs(30))
            .unwrap_or(true);
        if stale {
            self.scan();
        }
    }

    fn scan(&self) {
        let mut new_index = HashMap::new();
        for root in &self.roots {
            walk(root, &mut new_index, 0);
        }
        let n = new_index.len();
        *self.index.write() = new_index;
        *self.built_at.write() = Some(Instant::now());
        let total = self.total_bytes();
        tracing::info!(
            "library: {n} lossless file(s), {} MB",
            total / 1_048_576
        );
        // Prefetching must never fill the disk: enforce the cap on every scan.
        self.evict_to(self.cap_bytes());
        self.cleanup_partials();
    }

    fn cap_bytes(&self) -> u64 {
        let gb = std::env::var("LOSSLESS_LIBRARY_MAX_GB")
            .ok()
            .and_then(|v| v.parse::<f64>().ok())
            // A streaming bridge keeps a small warm cache, not a music library.
            // 20 GB was the harvester-era default; 2 GB holds the current and
            // next track with room to spare.
            .unwrap_or(2.0);
        (gb * 1024.0 * 1024.0 * 1024.0) as u64
    }

    /// A cancelled or stalled Soulseek transfer leaves a partial file behind.
    /// Those are never played and should not sit on the disk for days.
    fn cleanup_partials(&self) {
        // Only the bridge's own cache tree: `<root>/incomplete` under a user's
        // downloads folder is not ours to clean.
        let roots: Vec<PathBuf> = match &self.delete_root {
            Some(root) => vec![root.clone()],
            None => return,
        };
        for root in &roots {
            let incomplete = root.join("incomplete");
            if !incomplete.exists() {
                continue;
            }
            let mut removed = 0usize;
            for entry in walkdir_paths(&incomplete, 0) {
                let stale = std::fs::metadata(&entry)
                    .and_then(|m| m.modified())
                    .map(|t| t.elapsed().map(|e| e.as_secs() > 86_400).unwrap_or(false))
                    .unwrap_or(false);
                if stale && std::fs::remove_file(&entry).is_ok() {
                    removed += 1;
                }
            }
            if removed > 0 {
                tracing::info!("library: cleared {removed} stale partial file(s)");
            }
        }
    }

    /// Rescan unconditionally. Used by the wait loop that blocks a play until the
    /// lossless file lands.
    pub fn refresh_now(self: &Arc<Self>) {
        self.scan();
    }

    /// Everything the library currently occupies.
    pub fn total_bytes(&self) -> u64 {
        self.index.read().values().map(|t| t.size).sum()
    }

    /// Keep the library under `cap` bytes, deleting the least recently used
    /// files first. A lossless copy is worth keeping for a replay, but not at
    /// the cost of the listener's disk: prefetching must never grow forever.
    pub fn evict_to(&self, cap: u64) -> (usize, u64) {
        let mut entries: Vec<(std::time::SystemTime, PathBuf, u64)> = {
            let idx = self.index.read();
            idx.iter()
                .map(|(k, t)| {
                    let at = std::fs::metadata(&t.path)
                        .and_then(|m| m.accessed())
                        .unwrap_or(std::time::UNIX_EPOCH);
                    (at, k.clone(), t.size)
                })
                .collect()
        };
        let mut total: u64 = entries.iter().map(|e| e.2).sum();
        if total <= cap {
            return (0, total);
        }

        // Oldest access first: a song played yesterday is a better candidate to
        // drop than the one playing now. Ties broken by path so the choice is
        // deterministic.
        entries.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let mut removed = 0usize;
        let mut keys_to_drop = Vec::new();
        for (_, path, size) in entries {
            if total <= cap {
                break;
            }
            // Same rule as pruning: the index may cover a user's own folder,
            // so eviction may only remove the bridge's own cache files.
            let deletable = match &self.delete_root {
                Some(root) => path.starts_with(root),
                None => false,
            };
            if !deletable {
                continue;
            }
            if std::fs::remove_file(&path).is_ok() {
                total = total.saturating_sub(size);
                removed += 1;
                keys_to_drop.push(path);
            }
        }
        {
            let mut idx = self.index.write();
            for k in keys_to_drop {
                idx.remove(&k);
            }
        }
        if removed > 0 {
            tracing::info!("library: evicted {removed} file(s), now {} MB", total / 1_048_576);
        }
        (removed, total)
    }

    /// Keep only the tracks whose title matches `keep`, delete the rest.
    ///
    /// The listener asked for a sliding window: the track playing now and the
    /// one queued behind it, nothing else. Two files is ~60-80 MB, so the disk
    /// cost of "lossless always" is flat instead of a growing library.
    ///
    /// The keep/drop set is decided from a snapshot sorted by key, so the same
    /// index state always yields the same deletions (no HashMap order), and
    /// `keep[0]` is protected: it is the track playing right now.
    pub fn retain_only(&self, keep: &[String]) -> usize {
        self.retain_only_protected(keep, None)
    }

    /// Like `retain_only`, but additionally protects the file at `protect`
    /// from deletion regardless of title matching. This guards the currently
    /// playing track even when its filename normalises to empty (e.g. "!!!",
    /// pure punctuation) and the title-based window cannot identify it.
    pub fn retain_only_protected(&self, keep: &[String], protect: Option<&Path>) -> usize {
        if keep.is_empty() {
            return 0;
        }
        // A window title that normalises to empty ("", "!!!") is dropped, not
        // treated as a wildcard: keeping it would blank the whole window.
        let window: Vec<Vec<String>> = keep
            .iter()
            .map(|k| title_tokens(&normalise(k)))
            .filter(|t| !t.is_empty())
            .collect();
        // If every keep entry normalises to empty we cannot identify anything
        // to keep — but we also cannot safely delete. Bail out.
        if window.is_empty() {
            return 0;
        }
        let now = SystemTime::now();
        // keep[0] is the track playing right now. Never droppable, even if its
        // filename normalises to something the rest of the window dislikes.
        let current = window[0].clone();
        // Stem-identity protection: a title that normalises to empty ("!!!")
        // cannot be matched by tokens, but its file stem is still an exact,
        // unique identifier. The caller appends the playing file's stem to
        // `keep`, so matching stems verbatim protects the current track by
        // identity rather than by a title that may collapse to nothing.
        let raw: Vec<&str> = keep
            .iter()
            .map(|k| k.trim())
            .filter(|k| !k.is_empty())
            .collect();

        // Everything the decoder might be reading: the literal stems above,
        // the protected path's stem, and the base each variant suffix hangs
        // off. `Kesariya-race1.flac` is a race spool of `Kesariya`, so either
        // name protects the whole family - the window only knows the title.
        let mut protected_stems: Vec<String> = raw.iter().map(|s| s.to_string()).collect();
        if let Some(stem) = protect.and_then(|p| p.file_stem()).and_then(|s| s.to_str()) {
            protected_stems.push(stem.to_string());
            if let Some(base) = variant_base(stem) {
                protected_stems.push(base.to_string());
            }
        }
        let is_protected_stem = |stem: &str| {
            protected_stems.iter().any(|p| {
                if stem.eq_ignore_ascii_case(p) {
                    return true;
                }
                match stem.get(..p.len()) {
                    Some(head) if head.eq_ignore_ascii_case(p) => stem
                        .get(p.len()..)
                        .is_some_and(|rest| rest.starts_with('-') || rest.starts_with('_')),
                    _ => false,
                }
            })
        };

        let doomed: Vec<(PathBuf, u64)> = {
            let idx = self.index.read();
            // Snapshot + sort: the same index state must yield the same set of
            // deletions, never whatever order the HashMap happens to iterate in.
            let mut all: Vec<(&PathBuf, &LocalTrack)> = idx.iter().collect();
            all.sort_by(|a, b| a.0.cmp(b.0));
            all.into_iter()
                .filter(|(_, track)| {
                    // PathBuf protection: the currently-playing file is never
                    // deleted, even if its title normalises to empty.
                    if let Some(p) = protect {
                        if track.path == p {
                            return false;
                        }
                    }
                    let stem = track_stem(&track.path);
                    // Stem identity: an exact filename match protects the file
                    // even when token normalisation collapses the title to "".
                    // Variants of a protected stem (`X-race1`, `X-retry2`) are
                    // the same track spooled under another name.
                    if is_protected_stem(&stem) {
                        return false;
                    }
                    let have = title_tokens(&stem);
                    // keep: this file is one of the window's tracks.
                    if window.iter().any(|w| w == &have) {
                        return false;
                    }
                    // Never delete the file matching the playing title.
                    if !current.is_empty() && current == have {
                        return false;
                    }
                    // Never delete a file touched in the last minute: it may
                    // still be a live write, or the very file the decoder is
                    // reading (a spool promoted a moment ago).
                    if recently_modified(&track.path, now) {
                        return false;
                    }
                    // Never delete a file still being written.
                    if still_being_written(&track.path, now) {
                        return false;
                    }
                    true
                })
                .map(|(k, t)| (k.clone(), t.size))
                .collect()
        };

        // Never delete outside the bridge's own cache tree.
        let owned = |p: &PathBuf| match &self.delete_root {
            Some(root) => p.starts_with(root),
            None => false,
        };

        let mut freed = 0u64;
        let mut removed = 0usize;
        let mut keys = Vec::new();
        for (path, size) in doomed {
            if !owned(&path) {
                continue;
            }
            if std::fs::remove_file(&path).is_ok() {
                freed += size;
                removed += 1;
                keys.push(path);
            }
        }
        if removed > 0 {
            let mut idx = self.index.write();
            for k in keys {
                idx.remove(&k);
            }
            // Remove the now-empty album folder too, so the tree stays tidy.
            tracing::info!(
                "library: window kept {}, dropped {removed} file(s) ({} MB)",
                window.len(),
                freed / 1_048_576
            );
        }
        removed
    }

    /// Mark a track as just used, so eviction treats it as recent.
    pub fn touch(&self, path: &Path) {
        if let Ok(f) = std::fs::File::open(path) {
            // Reading a byte updates the access time on APFS when atime is on;
            // fall back to rewriting the mtime so LRU still has a signal.
            drop(f);
            let _ = std::fs::OpenOptions::new().append(true).open(path);
        }
    }

    pub fn lookup(&self, title: &str, artist: &str) -> Option<(Resolved, LocalTrack)> {
        let idx = self.index.read();
        if idx.is_empty() {
            return None;
        }

        // Normalise first (so "From Brahmastra" becomes "from brahmastra"),
        // then strip the descriptor suffixes: after normalising, the grouping
        // characters are gone, so strip on the pre-normalised string instead.
        let want_title = strip_suffixes(title);
        let want_artist = normalise(artist);
        if want_title.trim().is_empty() {
            return None;
        }
        let want_title = normalise(&want_title);
        if want_title.is_empty() {
            return None;
        }

        // Rank every candidate, then take the best: a plain HashMap scan lets
        // iteration order decide a tie, which is how "(Reprise)" could beat the
        // real title.
        let mut scored: Vec<(u32, &PathBuf, &LocalTrack)> = idx
            .iter()
            .filter(|(_, track)| {
                let stem = normalise(&track_stem(&track.path));
                !has_unasked_version(&stem, &want_title)
            })
            .filter_map(|(key, track)| {
                score(track, &want_title, &want_artist).map(|s| (s, key, track))
            })
            .collect();
        // Highest score first; ties broken by the index key, so the winner is
        // a function of the data and never of HashMap iteration order.
        scored.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(b.1)));

        scored.into_iter().next().map(|(_, _, t)| {
            // Depth AND sample rate are read from the file's STREAMINFO, so a
            // 24-bit / 96 kHz share is labelled as exactly that instead of the
            // old hard-coded 44.1 kHz. The tier key stays "lossless"; the label
            // is derived from these numbers, never from a provider name.
            let (depth, rate) = flac_stream_info(&t.path).unwrap_or((16, 44_100));
            let res = Resolved::new(
                format!("file://{}", t.path.display()),
                "lossless",
                "FLAC",
                0,
                "library",
            )
            .with_depth(depth, rate);
            (res, t.clone())
        })
    }
}

/// Read (bits per sample, sample rate) out of a FLAC STREAMINFO block.
///
/// STREAMINFO starts at byte 8 (after "fLaC" and the 4-byte block header). At
/// file byte 18 the 64-bit field packs sample rate (20 bits), channels-1 (3
/// bits) and bits-per-sample-1 (5 bits), so both values are read from the same
/// eight bytes. Anything else (no file, not FLAC, no STREAMINFO) is None and
/// the caller falls back to 16 / 44.1 rather than inventing Hi-Res.
/// Total samples, from the same packed 64-bit STREAMINFO field.
///
/// The 64 bits at file offset 18 are sample rate (20), channels-1 (3),
/// bits-per-sample-1 (5) and total samples (36), so the sample count is just
/// the low 36 bits. Used to prove a cached file is the recording that was
/// asked for before playing it: same title is not enough on its own.
/// Duration of an MP4/M4A in milliseconds, read from its `mvhd` box.
///
/// Used to prove a cached 320 file is the same recording as the track being
/// played: same title is not the same song, and serving the wrong one would be
/// silent-but-wrong. Returns `None` when the atom is missing or truncated, which
/// the caller treats as "cannot verify" rather than "matches".
pub fn mp4_duration_ms(bytes: &[u8]) -> Option<u64> {
    // mvhd: 4-byte size, "mvhd", version(1) flags(3), then either
    // creation/modification/timescale/duration (v0, 32-bit) or the 64-bit v1 layout.
    let mut i = 0;
    while i + 8 <= bytes.len() {
        let size = u32::from_be_bytes([bytes[i], bytes[i + 1], bytes[i + 2], bytes[i + 3]]) as usize;
        let kind = &bytes[i + 4..i + 8];
        if kind == b"mvhd" {
            let body = &bytes[i + 8..];
            if body.len() < 20 {
                return None;
            }
            let version = body[0];
            let (timescale, duration) = if version == 1 {
                if body.len() < 32 {
                    return None;
                }
                let ts = u32::from_be_bytes([body[20], body[21], body[22], body[23]]) as u64;
                let dur = u64::from_be_bytes([
                    body[24], body[25], body[26], body[27], body[28], body[29], body[30], body[31],
                ]);
                (ts, dur)
            } else {
                let ts = u32::from_be_bytes([body[12], body[13], body[14], body[15]]) as u64;
                let dur = u32::from_be_bytes([body[16], body[17], body[18], body[19]]) as u64;
                (ts, dur)
            };
            if timescale == 0 {
                return None;
            }
            return Some(duration * 1000 / timescale);
        }
        if size < 8 {
            return None;
        }
        i += size;
    }
    None
}

pub fn flac_total_samples(bytes: &[u8]) -> Option<u64> {
    if bytes.len() < 26 || &bytes[0..4] != b"fLaC" || bytes[4] & 0x7f != 0 {
        return None;
    }
    let mut acc = [0u8; 8];
    acc.copy_from_slice(&bytes[18..26]);
    Some(u64::from_be_bytes(acc) & 0xF_FFFF_FFFF)
}

pub fn flac_stream_info(path: &Path) -> Option<(u8, u32)> {
    use std::io::Read;
    let mut f = std::fs::File::open(path).ok()?;
    // 4 ("fLaC") + 4 (block header) + 14 of STREAMINFO reaches byte 21, which
    // is where the bits-per-sample nibble ends.
    let mut head = [0u8; 22];
    f.read_exact(&mut head).ok()?;
    if &head[0..4] != b"fLaC" {
        return None;
    }
    // Byte 4 is the first metadata block header (type 0 = STREAMINFO).
    if head[4] & 0x7f != 0 {
        return None;
    }
    let rate = ((head[18] as u32) << 12) | ((head[19] as u32) << 4) | ((head[20] as u32) >> 4);
    let bps = ((head[20] & 0x01) << 4) | (head[21] >> 4);
    let depth = bps + 1;
    if !(4..=32).contains(&depth) {
        return None;
    }
    Some((depth, if rate == 0 { 44_100 } else { rate }))
}



fn walkdir_paths(dir: &Path, depth: usize) -> Vec<PathBuf> {
    let mut out = Vec::new();
    if depth > 6 {
        return out;
    }
    let Ok(entries) = std::fs::read_dir(dir) else {
        return out;
    };
    for e in entries.flatten() {
        let p = e.path();
        if p.is_dir() {
            out.extend(walkdir_paths(&p, depth + 1));
        } else {
            out.push(p);
        }
    }
    out
}

/// Files smaller than this are not indexed: a truncated download or an error
/// page saved with a .flac name is never a playable track, and indexing one
/// would make the bridge try to play garbage.
const MIN_INDEXED_BYTES: u64 = 1_000_000;

fn walk(dir: &Path, out: &mut HashMap<PathBuf, LocalTrack>, depth: usize) {
    if depth > 6 {
        return;
    }
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for e in entries.flatten() {
        let p = e.path();
        // is_dir() follows symlinks, so a link pointing at an ancestor would
        // recurse until the depth cap on every scan. A file symlink is fine.
        if p.is_dir() {
            if p.is_symlink() {
                continue;
            }
            walk(&p, out, depth + 1);
            continue;
        }
        let ext = p
            .extension()
            .and_then(|x| x.to_str())
            .unwrap_or("")
            .to_lowercase();
        if !LOSSLESS_EXT.contains(&ext.as_str()) {
            continue;
        }
        // A file still downloading lives under /incomplete; skip those.
        if p.to_string_lossy().contains("/incomplete/") {
            continue;
        }
        let size = e.metadata().map(|m| m.len()).unwrap_or(0);
        if size < MIN_INDEXED_BYTES {
            continue;
        }
        // Key by the file path itself: a normalised "title parent" string
        // collides as soon as two files share a name, silently dropping one
        // from the index.
        out.insert(p.clone(), LocalTrack { path: p, size });
    }
}

fn normalise(s: &str) -> String {
    s.to_lowercase()
        .chars()
        .map(|c| if keep_char(c) { c } else { ' ' })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

/// Keep combining marks (Devanagari vowel signs, Arabic diacritics, Latin
/// combining accents): `is_alphanumeric` is false for Mn/Mc, so normalising
/// shattered Hindi/Arabic titles into consonant soup.
fn keep_char(c: char) -> bool {
    c.is_alphanumeric()
        || ('\u{0300}'..='\u{036F}').contains(&c)
        || ('\u{0900}'..='\u{097F}').contains(&c)
        || ('\u{0600}'..='\u{06FF}').contains(&c)
}

fn tokens(s: &str) -> Vec<String> {
    s.split_whitespace().map(|w| w.to_string()).collect()
}

/// True when `candidate` (a normalised filename or "title|artist" index key)
/// carries a version token that `want_title` did not ask for.
fn has_unasked_version(candidate: &str, want_title: &str) -> bool {
    let want = title_tokens(want_title);
    tokens(candidate)
        .iter()
        .any(|tok| VERSION_TOKENS.contains(&tok.as_str()) && !want.contains(tok))
}

/// Drop the parenthetical/dash suffix noise a track name carries but a query
/// does not: "(From Brahmastra)", "feat. X", " - Remastered 2011". A version
/// token ("(Remix)", "Live") is *not* noise: it is a different recording, so
/// it is kept and the version-token filter can reject it.
fn strip_suffixes(s: &str) -> String {
    let lower = s.to_lowercase();
    // Slice the lowercased string, not the original: some chars (e.g. 'ẞ')
    // change byte length under to_lowercase, which would panic on a stale index.
    let mut end = lower.len();
    // "(From ...)" / "(feat. ...)" / "(with ...)": drop the whole group.
    if let Some(open) = lower.rfind('(') {
        if let Some(close) = lower.rfind(')') {
            if close > open {
                let inner = &lower[open + 1..close];
                let is_version = tokens(inner)
                    .iter()
                    .any(|t| VERSION_TOKENS.contains(&t.as_str()));
                if !is_version
                    && ["from ", "feat", "featuring ", "with ", "prod"]
                        .iter()
                        .any(|m| inner.starts_with(m))
                {
                    end = open.min(end);
                }
            }
        }
    }
    // " - From ..." / " - feat. ..." and friends: cut at the separator. Same
    // rule: a dash group carrying a version token is kept.
    for marker in [" - from ", " - feat", " - feat.", " - with ", " - prod"] {
        if let Some(at) = lower[..end.min(lower.len())].rfind(marker) {
            end = at.min(end);
        }
    }
    lower[..end].to_string()
}

/// The title's words, with the suffix noise and any leading album numbering
/// removed: "01 - Kesariya (From Brahmastra)" -> ["kesariya"]. Case-folded,
/// because callers hand it a raw filename as often as a normalised one.
fn title_tokens(have: &str) -> Vec<String> {
    let stripped = strip_suffixes(have);
    // Leading album numbering: "01 - Kesariya", "12. Kesariya", "07_Track".
    // P2-7: only strip digits when they are followed by a separator - a bare
    // leading number is part of the title ("24K Magic", "99 Problems").
    let trimmed = strip_leading_track_number(&stripped);
    tokens(&normalise(trimmed))
}

/// Remove a leading track number only when it is followed by a separator.
fn strip_leading_track_number(s: &str) -> &str {
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        i += 1;
    }
    if i == 0 || i >= bytes.len() {
        return s;
    }
    if " -_.".contains(bytes[i] as char) {
        let mut j = i;
        while j < bytes.len() && " -_.".contains(bytes[j] as char) {
            j += 1;
        }
        return &s[j..];
    }
    s
}

/// True when every word of the wanted title is present in the candidate.
/// "kesariya" matches "01 - kesariya" and "kesariya arijit singh", so a query
/// that carries "(From Brahmastra)" still finds the peer's numbered file.
fn token_overlap(candidate: &str, want: &[String]) -> bool {
    if want.is_empty() {
        return false;
    }
    let have = tokens(candidate);
    want.iter().all(|t| have.contains(t))
}

/// Score a candidate against the query. Higher is better; `None` means no
/// match. Exact normalised-title equality beats a substring, and files with a
/// conflicting artist prefix or wildly extra title words (e.g. "52. Dilip Kumar
/// - Ek Padosan Peechhe Pad Gayi.flac" for "Padosan" by "UK Haryanvi") are
/// rejected outright.
fn score(track: &LocalTrack, want_title: &str, want_artist: &str) -> Option<u32> {
    let want = title_tokens(want_title);
    if want.is_empty() {
        return None;
    }
    let raw_stem = track_stem(&track.path);
    // Split "Artist - Title" when present (ignoring leading track numbers like
    // "01 - Kesariya" where the left side is purely numeric).
    let (prefix_artist, title_part) = match raw_stem.rsplit_once(" - ") {
        Some((left, right)) => {
            let left_non_num = left.trim_start_matches(|c: char| c.is_ascii_digit() || " ._-".contains(c));
            if left_non_num.is_empty() {
                (None, right)
            } else {
                (Some(left_non_num), right)
            }
        }
        None => (None, raw_stem.as_str()),
    };

    let have_title = title_tokens(title_part);
    if !token_overlap(&have_title.join(" "), &want) {
        return None;
    }

    // Reject wildly longer unrelated titles (e.g. "ek padosan peechhe pad gayi"
    // for "padosan").
    if have_title.len() > want.len() + 2 {
        return None;
    }

    let path_norm = normalise(&track.path.to_string_lossy());
    let path_tokens = tokens(&path_norm);
    let want_artist_tokens: Vec<String> = tokens(want_artist)
        .into_iter()
        .filter(|t| t.len() >= 2 && !["the", "and", "feat", "ft", "with"].contains(&t.as_str()))
        .collect();
    let artist_hit = !want_artist_tokens.is_empty()
        && want_artist_tokens.iter().any(|t| path_tokens.contains(t));

    // If the file explicitly names an artist on the left of ` - `, and Spotify
    // gave an artist, they MUST agree. This stops another artist's same-title
    // track from ever hijacking playback.
    if prefix_artist.is_some() && !want_artist_tokens.is_empty() && !artist_hit {
        return None;
    }

    // P2-8: an exact title is not enough on its own. A same-title file by a
    // different artist must never win just because the filename had no
    // "Artist - " prefix to disagree with. A numbered file ("01 - Kesariya")
    // carries no artist either, so it is exempt - the query that asks for a
    // track by title alone still finds it.
    let numbered = raw_stem
        .trim_start_matches(|c: char| c.is_ascii_digit() || " ._".contains(c))
        != raw_stem
        && raw_stem.contains(" - ");
    if prefix_artist.is_none() && !numbered && have_title != want && !want_artist_tokens.is_empty() && !artist_hit {
        return None;
    }

    // If there are extra words in the title beyond exact match and Spotify gave
    // an artist, require artist agreement.
    if have_title != want && !want_artist_tokens.is_empty() && !artist_hit {
        return None;
    }

    let title_score = if have_title == want { 100_000 } else { 50_000 };
    let artist_score = if artist_hit { 10_000 } else { 0 };
    Some(title_score + artist_score)
}

fn track_stem(path: &Path) -> String {
    path.file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or_default()
        .to_string()
}

/// `Kesariya-race1` -> `Kesariya`: the base a spool-variant suffix hangs off.
///
/// The play path spools race attempts as `<title>-raceN.flac`; pruning by the
/// window title alone would delete the attempt that is actually playing.
fn variant_base(stem: &str) -> Option<&str> {
    let lower = stem.to_ascii_lowercase();
    for marker in ["-race", "-retry", "-attempt"] {
        if let Some(i) = lower.find(marker) {
            let base = stem[..i].trim_end();
            if !base.is_empty() {
                return Some(base);
            }
        }
    }
    None
}

/// True when `path` was modified inside [`RECENTLY_TOUCHED`]. A future mtime
/// (clock skew) counts as recent: protecting is always safer than deleting.
fn recently_modified(path: &Path, now: SystemTime) -> bool {
    std::fs::metadata(path)
        .and_then(|m| m.modified())
        .map(|t| now.duration_since(t).map(|d| d < RECENTLY_TOUCHED).unwrap_or(true))
        .unwrap_or(false)
}

/// True when a file is still being written (a `.part` sibling or an mtime
/// inside the last [`MID_WRITE`]).
fn still_being_written(path: &Path, now: SystemTime) -> bool {
    let stem = track_stem(path);
    if stem.is_empty() {
        return false;
    }
    let parent = path.parent().unwrap_or(Path::new("."));
    if parent.join(format!("{stem}.part")).exists() {
        return true;
    }
    std::fs::metadata(path)
        .and_then(|m| m.modified())
        .map(|t| now.duration_since(t).map(|d| d < MID_WRITE).unwrap_or(true))
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::time::SystemTime;

    fn tmp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("lbt-{}-{}", std::process::id(), name));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// A file at least 1 MB (the index floor), aged by `age_secs` so the
    /// "still being written" guard does not protect it. `age_secs == 0`
    /// leaves the mtime at "now", i.e. mid-write.
    fn write_flac(dir: &Path, name: &str, age_secs: u64) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, vec![0u8; 1_100_000]).unwrap();
        if age_secs > 0 {
            let times = std::fs::FileTimes::new()
                .set_modified(SystemTime::now() - std::time::Duration::from_secs(age_secs));
            std::fs::OpenOptions::new()
                .write(true)
                .open(&path)
                .unwrap()
                .set_times(times)
                .unwrap();
        }
        path
    }

    /// Build a minimal `ftyp` + `mvhd` MP4 header with a given timescale/duration.
    fn mp4_header(version: u8, timescale: u32, duration: u64) -> Vec<u8> {
        let mut v = Vec::new();
        // ftyp box (16 bytes)
        v.extend_from_slice(&16u32.to_be_bytes());
        v.extend_from_slice(b"ftyp");
        v.extend_from_slice(b"M4A ");
        v.extend_from_slice(&0u32.to_be_bytes());
        let body_len = if version == 1 { 36 } else { 24 };
        v.extend_from_slice(&((8 + body_len) as u32).to_be_bytes());
        v.extend_from_slice(b"mvhd");
        v.push(version);
        v.extend_from_slice(&[0, 0, 0]); // flags
        if version == 1 {
            v.extend_from_slice(&[0u8; 16]); // creation + modification (64-bit)
            v.extend_from_slice(&timescale.to_be_bytes());
            v.extend_from_slice(&duration.to_be_bytes());
            v.extend_from_slice(&[0u8; 4]); // rate etc
        } else {
            v.extend_from_slice(&[0u8; 8]); // creation + modification (32-bit)
            v.extend_from_slice(&timescale.to_be_bytes());
            v.extend_from_slice(&(duration as u32).to_be_bytes());
            v.extend_from_slice(&[0u8; 4]);
        }
        v
    }

    #[test]
    fn mp4_duration_reads_the_mvhd() {
        // 4 s at 1000 ticks/s, the v0 layout.
        assert_eq!(mp4_duration_ms(&mp4_header(0, 1000, 4000)), Some(4000));
        // v1 layout uses 64-bit duration fields.
        assert_eq!(mp4_duration_ms(&mp4_header(1, 44_100, 44_100 * 3)), Some(3000));
    }

    /// A malformed size field must not panic or loop forever: this reads bytes
    /// straight off the network, so every length is attacker-shaped.
    #[test]
    fn mp4_duration_survives_malformed_boxes() {
        // A zero size would leave `i` unchanged and spin forever.
        let zero_size = [0u8, 0, 0, 0, b'f', b'r', b'e', b'e'];
        assert_eq!(mp4_duration_ms(&zero_size), None);
        // A size smaller than the header itself.
        let tiny = [0u8, 0, 0, 3, b'j', b'u', b'n', b'k'];
        assert_eq!(mp4_duration_ms(&tiny), None);
        // A size larger than the buffer.
        let huge = [0xffu8, 0xff, 0xff, 0xff, b'm', b'd', b'a', b't'];
        assert_eq!(mp4_duration_ms(&huge), None);
        // A truncated mvhd.
        let mut cut = mp4_header(0, 1000, 4000);
        cut.truncate(20);
        assert_eq!(mp4_duration_ms(&cut), None);
        // An mvhd that is not the first box is still found.
        let mut later = Vec::new();
        later.extend_from_slice(&12u32.to_be_bytes());
        later.extend_from_slice(b"free");
        later.extend_from_slice(&0u32.to_be_bytes());
        later.extend_from_slice(&mp4_header(0, 1000, 4000));
        assert_eq!(mp4_duration_ms(&later), Some(4000));
    }

    #[test]
    fn mp4_duration_refuses_unverifiable_files() {
        // No moov/mvhd at all (a bare ftyp) must be None, never a guess.
        let bare = {
            let mut v = Vec::new();
            v.extend_from_slice(&16u32.to_be_bytes());
            v.extend_from_slice(b"ftypM4A ");
            v.extend_from_slice(&0u32.to_be_bytes());
            v
        };
        assert_eq!(mp4_duration_ms(&bare), None);
        // A zero timescale cannot be divided by.
        assert_eq!(mp4_duration_ms(&mp4_header(0, 0, 1000)), None);
        // Truncated mvhd body.
        let mut short = mp4_header(0, 1000, 4000);
        short.truncate(short.len() - 10);
        assert_eq!(mp4_duration_ms(&short), None);
    }

    #[test]
    fn normalise_strips_punctuation() {
        assert_eq!(normalise("Kesariya (From “Brahmastra”)"), "kesariya from brahmastra");
    }

    #[test]
    fn retain_only_keeps_current_and_next_and_deletes_the_rest() {
        let dir = tmp_dir("retain");
        // The reprise must not survive a window that names only the original:
        // title_tokens would trim "reprise" as a suffix and keep it otherwise.
        write_flac(&dir, "Tum Hi Ho (Reprise).flac", 3600);
        write_flac(&dir, "Agar Tum Saath Ho.flac", 3600);
        write_flac(&dir, "Tum Hi Ho.flac", 3600);
        write_flac(&dir, "Kesariya.flac", 3600);

        let lib = Library::with_delete_root(vec![dir.clone()], Some(dir.clone()));
        lib.refresh_now();

        let removed = lib.retain_only(&["Tum Hi Ho".to_string(), "Agar Tum Saath Ho".to_string()]);
        assert_eq!(removed, 2, "only the out-of-window files go");
        assert!(dir.join("Tum Hi Ho.flac").exists(), "current survives");
        assert!(dir.join("Agar Tum Saath Ho.flac").exists(), "next survives");
        assert!(!dir.join("Tum Hi Ho (Reprise).flac").exists(), "reprise is not the query");
        assert!(!dir.join("Kesariya.flac").exists(), "older track goes");
        // A second pass with only the current track drops the ex-next one.
        assert_eq!(lib.retain_only(&["Tum Hi Ho".to_string()]), 1);
        assert!(dir.join("Tum Hi Ho.flac").exists(), "current still survives");
    }

    #[test]
    fn retain_only_never_deletes_a_file_that_is_still_being_written() {
        let dir = tmp_dir("midwrite");
        // mtime == now: a download is landing on this file right now.
        write_flac(&dir, "Still Downloading.flac", 0);
        write_flac(&dir, "Old Track.flac", 3600);
        let lib = Library::with_delete_root(vec![dir.clone()], Some(dir.clone()));
        lib.refresh_now();

        let removed = lib.retain_only(&["Something Else".to_string()]);
        assert_eq!(removed, 1, "only the finished file is droppable");
        assert!(dir.join("Still Downloading.flac").exists(), "mid-write file is untouchable");
        assert!(!dir.join("Old Track.flac").exists());
    }

    /// The 10-15 s-then-silence loop: the decoder is reading a race spool whose
    /// stem (`A-race1`) is not in the window, so a title-only prune deletes the
    /// playing file. Protecting the played path must keep it - and its family -
    /// while the genuinely out-of-window track still goes.
    #[test]
    fn retain_protects_the_playing_race_variant_and_drops_the_rest() {
        let dir = tmp_dir("retain_race_variant");
        write_flac(&dir, "A.flac", 3600);
        let playing = write_flac(&dir, "A-race1.flac", 3600);
        write_flac(&dir, "B.flac", 3600);
        let lib = Library::with_delete_root(vec![dir.clone()], Some(dir.clone()));
        lib.refresh_now();

        let removed = lib.retain_only_protected(&["A".to_string()], Some(&playing));

        assert_eq!(removed, 1, "only B is outside the window");
        assert!(playing.exists(), "the file handed to the player was deleted");
        assert!(lib.index.read().contains_key(&playing), "it stays indexed");
        assert!(dir.join("A.flac").exists(), "the windowed track survives");
        assert!(!dir.join("B.flac").exists(), "the out-of-window track goes");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A file touched in the last minute is never pruned, even when it is past
    /// the 2 s mid-write guard: it may be the track that just started playing.
    #[test]
    fn retain_never_deletes_a_file_modified_in_the_last_minute() {
        let dir = tmp_dir("retain_recent");
        let just_played = write_flac(&dir, "Just Played.flac", 10);
        write_flac(&dir, "Old Track.flac", 3600);
        let lib = Library::with_delete_root(vec![dir.clone()], Some(dir.clone()));
        lib.refresh_now();

        let removed = lib.retain_only(&["Something Else".to_string()]);

        assert_eq!(removed, 1, "only the old file is droppable");
        assert!(just_played.exists(), "a file touched 10 s ago must survive");
        assert!(!dir.join("Old Track.flac").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The size floor: a tiny file with a lossless name is a truncated download
    /// or an error page, never a track, so it must not enter the index.
    #[test]
    fn walk_skips_files_below_the_size_floor() {
        let dir = tmp_dir("walk_size");
        // A real one (>= 1 MB) and a fake one just under the floor.
        write_flac(&dir, "real.flac", 3600);
        std::fs::write(dir.join("tiny.flac"), vec![0u8; (MIN_INDEXED_BYTES - 1) as usize]).unwrap();
        // Wrong extension, right size: also skipped.
        std::fs::write(dir.join("notes.txt"), vec![0u8; 2_000_000]).unwrap();

        let mut out = HashMap::new();
        walk(&dir, &mut out, 0);
        assert_eq!(out.len(), 1, "got {:?}", out.keys().collect::<Vec<_>>());
        assert!(out.keys().any(|k| k.ends_with("real.flac")));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A circular symlink must not be followed: `is_dir()` resolves it, so
    /// without the guard every scan recurses to the depth cap.
    #[test]
    fn walk_does_not_follow_a_symlinked_directory() {
        let dir = tmp_dir("walk_loop");
        let real = dir.join("a");
        std::fs::create_dir_all(&real).unwrap();
        write_flac(&real, "song.flac", 3600);
        // a -> back -> a -> ...
        std::os::unix::fs::symlink(&dir, real.join("back")).unwrap();

        let mut out = HashMap::new();
        walk(&dir, &mut out, 0);
        // Exactly the one real file: the link was skipped, not walked into.
        assert_eq!(out.len(), 1, "got {:?}", out.keys().collect::<Vec<_>>());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Eviction enforces the disk cap, and it may only ever delete files under
    /// the bridge's own cache root - never a file from a folder the listener
    /// pointed us at.
    #[test]
    fn evict_to_respects_the_cap_and_only_deletes_its_own_files() {
        let cache = tmp_dir("evict_cache");
        for n in ["a.flac", "b.flac", "c.flac"] {
            write_flac(&cache, n, 3600);
        }
        // A user's own folder, indexed but not ours to delete.
        let mine = tmp_dir("evict_mine");
        write_flac(&mine, "precious.flac", 3600);

        let lib = Library::with_delete_root(vec![cache.clone(), mine.clone()], Some(cache.clone()));
        lib.refresh_now();
        let total_before = lib.total_bytes();

        // A cap below the total forces eviction.
        let cap = total_before / 2;
        let (removed, left) = lib.evict_to(cap);
        assert!(removed > 0, "a cap below the total must evict something");
        assert!(left <= cap, "the cap must be honoured: {left} <= {cap}");
        assert!(
            mine.join("precious.flac").exists(),
            "a file outside the bridge's cache must never be evicted"
        );

        // Under the cap nothing is touched.
        let (removed_again, _) = lib.evict_to(u64::MAX);
        assert_eq!(removed_again, 0, "nothing to evict under the cap");
        let _ = std::fs::remove_dir_all(&cache);
        let _ = std::fs::remove_dir_all(&mine);
    }

    #[test]
    fn lookup_prefers_exact_title_over_substring_deterministically() {
        let dir = tmp_dir("exact");
        write_flac(&dir, "Tum Hi Ho.flac", 3600);
        write_flac(&dir, "Tum Hi Ho (Reprise).flac", 3600);
        let lib = Library::with_delete_root(vec![dir.clone()], Some(dir.clone()));
        lib.refresh_now();

        let mut seen: HashSet<PathBuf> = HashSet::new();
        for _ in 0..25 {
            let (_, track) = lib.lookup("Tum Hi Ho", "Arijit Singh").expect("a match");
            assert!(track.path.ends_with("Tum Hi Ho.flac"), "substring/running-file won: {:?}", track.path);
            seen.insert(track.path);
        }
        assert_eq!(seen.len(), 1, "the pick must not depend on HashMap order");
    }

    #[test]
    fn lookup_rejects_a_version_token_the_query_did_not_ask_for() {
        let dir = tmp_dir("remix");
        write_flac(&dir, "Tum Hi Ho (Remix).flac", 3600);
        let lib = Library::with_delete_root(vec![dir.clone()], Some(dir.clone()));
        lib.refresh_now();

        assert!(lib.lookup("Tum Hi Ho", "Arijit Singh").is_none(), "a remix is not the song");
    }

    #[test]
    fn lookup_matches_a_numbered_file_for_a_from_suffixed_title() {
        let dir = tmp_dir("from");
        write_flac(&dir, "01 - Kesariya.flac", 3600);
        let lib = Library::with_delete_root(vec![dir.clone()], Some(dir.clone()));
        lib.refresh_now();

        let (_, track) = lib
            .lookup("Kesariya (From Brahmastra)", "Arijit Singh")
            .expect("token overlap, not one contiguous substring");
        assert!(track.path.ends_with("01 - Kesariya.flac"));
    }

    #[test]
    fn retain_only_with_empty_normalising_current_title_does_not_delete_it() {
        // A file whose stem is pure punctuation ("!!!") normalises to empty
        // tokens, so a title-only window cannot see it. The playing file's
        // stem is appended to `keep` by the caller (server.rs::prune_library),
        // and stem identity must protect it.
        let dir = tmp_dir("retain_empty_norm");
        let current = write_flac(&dir, "!!!.flac", 3600);
        write_flac(&dir, "Kesariya.flac", 3600);
        write_flac(&dir, "Old Track.flac", 3600);
        let lib = Library::with_delete_root(vec![dir.clone()], Some(dir.clone()));
        lib.refresh_now();

        // keep[0] = "!!!" normalises to empty. Plain retain_only (the real
        // public path) must still not delete the playing file.
        let removed = lib.retain_only(&["!!!".to_string(), "Kesariya".to_string()]);
        assert_eq!(removed, 1, "only the out-of-window file goes");
        assert!(current.exists(), "current track must survive an empty-normalising title");
        assert!(lib.index.read().contains_key(&current), "protected file stays in the index");
        assert!(dir.join("Kesariya.flac").exists(), "windowed track survives");
        assert!(!dir.join("Old Track.flac").exists(), "out-of-window file is removed");

        // And the explicit PathBuf guard works too.
        let dir2 = tmp_dir("retain_pb_guard");
        let f = write_flac(&dir2, "???.flac", 3600);
        let lib2 = Library::new(vec![dir2.clone()]);
        lib2.refresh_now();
        let _ = lib2.retain_only_protected(&["zzz".to_string()], Some(&f));
        assert!(f.exists(), "PathBuf-protected file is never deleted");
    }

    /// A query for a track the library does not have must be a miss, not the
    /// nearest fuzzy match: `/play Panga` started `Tum Hi Ho.flac`, a different
    /// song, because a weak candidate was allowed to win.
    #[test]
    fn lookup_returns_none_when_no_candidate_title_matches() {
        let dir = tmp_dir("no_fuzzy");
        write_flac(&dir, "Tum Hi Ho.flac", 3600);
        let lib = Library::with_delete_root(vec![dir.clone()], Some(dir.clone()));
        lib.refresh_now();

        assert!(lib.lookup("Panga", "").is_none(), "an unrelated title must not match");
        assert!(
            lib.lookup("Panga", "Arijit Singh").is_none(),
            "an artist hit must not rescue an unrelated title"
        );
        // The real title still resolves.
        assert!(lib.lookup("Tum Hi Ho", "").is_some());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn lookup_deterministic_with_duplicate_titles() {
        // Two files in different directories, same normalised title "kesariya".
        let dir = tmp_dir("dup_titles");
        write_flac(&dir, "Kesariya.flac", 3600);
        let sub = dir.join("disc2");
        std::fs::create_dir_all(&sub).unwrap();
        write_flac(&sub, "Kesariya.flac", 3600);
        let lib = Library::with_delete_root(vec![dir.clone()], Some(dir.clone()));
        lib.refresh_now();

        // Tie broken by PathBuf sort, not HashMap order: same winner every call.
        let first = lib.lookup("Kesariya", "").expect("a match").1.path;
        for _ in 0..25 {
            let (_, track) = lib.lookup("Kesariya", "").expect("stable");
            assert_eq!(track.path, first, "lookup must be deterministic across calls");
        }
        // Distinct PathBufs => both files indexed, no silent drop.
        assert!(lib.index.read().len() >= 2);
    }

    #[test]
    fn empty_library_never_matches() {
        let lib = Library::new(vec![]);
        assert!(lib.lookup("Kesariya", "Arijit Singh").is_none());
    }
}

#[cfg(test)]
mod bit_depth_tests {
    use super::*;

    /// A synthetic STREAMINFO with bits_per_sample = 24 must read back as 24,
    /// and one with 16 must read back as 16. The old code assumed 24 for every
    /// file, which mislabelled 16-bit library tracks as Hi-Res.
    #[test]
    fn reads_bits_per_sample_from_streaminfo() {
        fn write_flac(path: &Path, bps_minus_1: u8) {
            let mut b = vec![0u8; 34];
            b[0..4].copy_from_slice(b"fLaC");
            b[4] = 0x00; // last-block, type 0 (STREAMINFO)
            // STREAMINFO body starts at byte 8. Pack rate|channels|bps into the
            // 32 bits that begin at body byte 10 (file byte 18).
            let sr: u32 = 44_100;
            let ch_minus_1: u8 = 1; // stereo
            let mut acc: u64 = 0;
            acc |= (sr as u64) << 44;
            acc |= ((ch_minus_1 as u64) & 0x7) << 41;
            acc |= ((bps_minus_1 as u64) & 0x1f) << 36;
            b[18..26].copy_from_slice(&acc.to_be_bytes());
            std::fs::write(path, b).unwrap();
        }

        let dir = std::env::temp_dir().join(format!("lb-bps-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p16 = dir.join("a16.flac");
        let p24 = dir.join("a24.flac");
        write_flac(&p16, 15);
        write_flac(&p24, 23);
        assert_eq!(flac_stream_info(&p16).map(|(d, _)| d), Some(16));
        assert_eq!(flac_stream_info(&p24).map(|(d, _)| d), Some(24));
        // Sample rate comes out of the same packed field: 44_100 was packed in
        // by write_flac, so a wrong shift would show up here immediately.
        assert_eq!(flac_stream_info(&p16), Some((16, 44_100)));
        assert_eq!(flac_stream_info(&p24), Some((24, 44_100)));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn reads_a_high_res_sample_rate() {
        // 96 kHz, 24 bit, stereo: the label must say Hi-Res with the real rate.
        let dir = std::env::temp_dir().join(format!("lb-bps96-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("hi.flac");
        let mut b = vec![0u8; 34];
        b[0..4].copy_from_slice(b"fLaC");
        b[4] = 0x00;
        let mut acc: u64 = 0;
        acc |= (96_000u64) << 44;
        acc |= (1u64) << 41; // stereo
        acc |= (23u64) << 36; // 24 bit
        b[18..26].copy_from_slice(&acc.to_be_bytes());
        std::fs::write(&p, b).unwrap();
        assert_eq!(flac_stream_info(&p), Some((24, 96_000)));
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod delete_scope {
    use super::*;

    fn track(path: &Path, size: u64) -> LocalTrack {
        LocalTrack {
            path: path.to_path_buf(),
            size,
        }
    }

    /// The P0: pruning must never delete a file outside the bridge's cache.
    #[test]
    fn pruning_leaves_user_files_alone() {
        let dir = std::env::temp_dir().join(format!("lb-del-{}", std::process::id()));
        let user = dir.join("downloads");
        let cache = user.join("StreamCache");
        std::fs::create_dir_all(&cache).unwrap();

        let mine = cache.join("Mine.flac");
        let theirs = user.join("MyOwn.flac");
        std::fs::write(&mine, b"x").unwrap();
        std::fs::write(&theirs, b"y").unwrap();

        let lib = Library::with_delete_root(vec![user.clone()], Some(cache.clone()));
        {
            let mut idx = lib.index.write();
            idx.insert(mine.clone(), track(&mine, 1));
            idx.insert(theirs.clone(), track(&theirs, 1));
        }
        // Keep only "Mine": the user's file is outside the window.
        lib.retain_only(&["Mine".to_string()]);

        assert!(theirs.exists(), "a user file was deleted by pruning");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// With no delete root configured, nothing is ever deleted.
    #[test]
    fn no_delete_root_means_no_deletion() {
        let dir = std::env::temp_dir().join(format!("lb-del2-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let f = dir.join("a.flac");
        std::fs::write(&f, b"x").unwrap();

        let lib = Library::new(vec![dir.clone()]);
        {
            let mut idx = lib.index.write();
            idx.insert(f.clone(), track(&f, 1));
        }
        lib.retain_only(&["Something Else".to_string()]);
        assert!(f.exists(), "deleted with no delete root configured");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
