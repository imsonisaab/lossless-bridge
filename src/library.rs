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
        tracing::info!("library: {n} lossless file(s) indexed");
    }

    /// Rescan unconditionally. Used by the wait loop that blocks a play until the
    /// lossless file lands.
    pub fn refresh_now(self: &Arc<Self>) {
        self.scan();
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
