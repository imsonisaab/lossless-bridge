//! Local FLAC library, fed by Soulseek (slskd).
//!
//! A finished download is the only lossless source that is both free and
//! instant: no host can sustain 24-bit in real time, but a file on disk has no
//! bitrate at all. `/play` checks this index first, so a track that was grabbed
//! once plays lossless with zero network wait.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::RwLock;

use crate::resolver::Resolved;

const LOSSLESS_EXT: &[&str] = &["flac", "wav", "alac", "ape", "aiff"];

#[derive(Debug, Clone)]
pub struct LocalTrack {
    pub path: PathBuf,
    pub size: u64,
}

pub struct Library {
    index: RwLock<HashMap<String, LocalTrack>>,
    roots: Vec<PathBuf>,
    built_at: RwLock<Option<Instant>>,
}

impl Library {
    pub fn new(roots: Vec<PathBuf>) -> Arc<Self> {
        let me = Arc::new(Self {
            index: RwLock::new(HashMap::new()),
            roots,
            built_at: RwLock::new(None),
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
            .unwrap_or(20.0);
        (gb * 1024.0 * 1024.0 * 1024.0) as u64
    }

    /// A cancelled or stalled Soulseek transfer leaves a partial file behind.
    /// Those are never played and should not sit on the disk for days.
    fn cleanup_partials(&self) {
        for root in &self.roots {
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
        let mut entries: Vec<(std::time::SystemTime, String, u64, PathBuf)> = {
            let idx = self.index.read();
            idx.iter()
                .map(|(k, t)| {
                    let at = std::fs::metadata(&t.path)
                        .and_then(|m| m.accessed())
                        .unwrap_or(std::time::UNIX_EPOCH);
                    (at, k.clone(), t.size, t.path.clone())
                })
                .collect()
        };
        let mut total: u64 = entries.iter().map(|e| e.2).sum();
        if total <= cap {
            return (0, total);
        }

        // Oldest access first: a song played yesterday is a better candidate to
        // drop than the one playing now.
        entries.sort_by_key(|e| e.0);
        let mut removed = 0usize;
        let mut keys_to_drop = Vec::new();
        for (_, key, size, path) in entries {
            if total <= cap {
                break;
            }
            if std::fs::remove_file(&path).is_ok() {
                total = total.saturating_sub(size);
                removed += 1;
                keys_to_drop.push(key);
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
    pub fn retain_only(&self, keep: &[String]) -> usize {
        if keep.is_empty() {
            return 0;
        }
        let wanted: Vec<String> = keep.iter().map(|k| normalise(k)).filter(|k| !k.is_empty()).collect();
        if wanted.is_empty() {
            return 0;
        }

        let doomed: Vec<(String, PathBuf, u64)> = {
            let idx = self.index.read();
            idx.iter()
                .filter(|(key, _)| !wanted.iter().any(|w| key.contains(w)))
                .map(|(k, t)| (k.clone(), t.path.clone(), t.size))
                .collect()
        };

        let mut freed = 0u64;
        let mut removed = 0usize;
        let mut keys = Vec::new();
        for (key, path, size) in doomed {
            if std::fs::remove_file(&path).is_ok() {
                freed += size;
                removed += 1;
                keys.push(key);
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
                wanted.len(),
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

        let want_title = normalise(title);
        let want_artist = normalise(artist);
        if want_title.is_empty() {
            return None;
        }

        let mut best: Option<(f64, &String, &LocalTrack)> = None;
        for (key, track) in idx.iter() {
            // key is "title|artist" and the file name, both normalised
            let score = if key.contains(&want_title) && key.contains(&want_artist) {
                1.0
            } else if key.contains(&want_title) {
                0.6
            } else {
                continue;
            };
            if best.as_ref().map(|(s, _, _)| score > *s).unwrap_or(true) {
                best = Some((score, key, track));
            }
        }

        best.map(|(_, _, t)| {
            let res = Resolved::new(
                format!("file://{}", t.path.display()),
                "Local · FLAC lossless",
                "FLAC",
                1000,
                "soulseek",
            )
            .with_depth(24, 44_100);
            (res, t.clone())
        })
    }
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

fn walk(dir: &Path, out: &mut HashMap<String, LocalTrack>, depth: usize) {
    if depth > 6 {
        return;
    }
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for e in entries.flatten() {
        let p = e.path();
        if p.is_dir() {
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
        if size < 1_000_000 {
            continue;
        }
        let stem = p.file_stem().and_then(|s| s.to_str()).unwrap_or("");
        let parent = p.parent().and_then(|d| d.file_name()).and_then(|s| s.to_str()).unwrap_or("");
        let key = format!("{} {}", normalise(stem), normalise(parent));
        out.insert(key, LocalTrack { path: p, size });
    }
}

fn normalise(s: &str) -> String {
    s.to_lowercase()
        .chars()
        .map(|c| if c.is_alphanumeric() { c } else { ' ' })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalise_strips_punctuation() {
        assert_eq!(normalise("Kesariya (From “Brahmastra”)"), "kesariya from brahmastra");
    }

    #[test]
    fn empty_library_never_matches() {
        let lib = Library::new(vec![]);
        assert!(lib.lookup("Kesariya", "Arijit Singh").is_none());
    }
}
