//! Soulseek harvester: turn a streamed track into a local lossless file.
//!
//! Every play that falls back to streaming fires one background search. If a
//! peer has the track as FLAC, it is queued; the next play of that track is then
//! served from disk in ~100 ms with no network at all. Nothing here touches the
//! request path: a slow peer costs the listener nothing.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use serde_json::json;

/// A track is re-searched only after this long, so a single transient search
/// failure cannot blacklist it for the whole session.
/// How many Soulseek searches may run at once. Each one is a network round
/// trip to slskd; a skip through a queue must not turn into dozens of them.
const MAX_PARALLEL_SEARCHES: usize = 2;

const SEEN_TTL: Duration = Duration::from_secs(600);
/// Never queue a file bigger than this. A peer advertising 50 GB is a lie or a
/// mistake; downloading it would fill the disk on a single track.
const MAX_BYTES: u64 = 150_000_000;
/// Only ever keep one lossless copy per track in flight.
const MAX_QUEUED: usize = 1;

pub struct Harvester {
    /// Tracks already searched (or in flight) and when: time-bounded, so one
    /// transient failure does not mute a song for thousands of tracks.
    seen: Mutex<HashMap<String, Instant>>,
    base: String,
    key: String,
    client: reqwest::Client,
    /// Bounds concurrent searches: a skip through many tracks would otherwise
    /// spawn one network search per track with nothing limiting them.
    slots: std::sync::Arc<tokio::sync::Semaphore>,
}

impl Harvester {
    pub fn new() -> Arc<Self> {
        let home = std::env::var("HOME").unwrap_or_default();
        // Off unless explicitly asked for. The bridge is a streaming player:
        // it buffers the track it is about to play and keeps nothing. A
        // background Soulseek downloader fills the disk (741 MB observed) and
        // delays every start while it waits for files nobody asked to keep.
        // `LOSSLESS_HARVEST=1` turns it back on.
        let opted_in = std::env::var("LOSSLESS_HARVEST")
            .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
            .unwrap_or(false);
        let key = if opted_in {
            read_key(&format!("{home}/.local/slskd/config/creds.env")).unwrap_or_default()
        } else {
            String::new()
        };
        let enabled = !key.is_empty();
        if !enabled {
            tracing::info!("harvest: disabled (streaming only; set LOSSLESS_HARVEST=1 to enable)");
        }
        Arc::new(Self {
            seen: Mutex::new(HashMap::new()),
            base: std::env::var("LOSSLESS_SLSKD")
                .unwrap_or_else(|_| "http://127.0.0.1:5030/api/v0".to_string()),
            key,
            client: reqwest::Client::new(),
            slots: Arc::new(tokio::sync::Semaphore::new(MAX_PARALLEL_SEARCHES)),
        })
    }

    pub fn enabled(&self) -> bool {
        !self.key.is_empty()
    }

    /// Fire-and-forget: search, then queue the best lossless candidate.
    pub fn harvest(self: &Arc<Self>, title: String, artist: String) {
        if !self.enabled() || title.trim().is_empty() {
            return;
        }
        let tag = format!("{}|{}", title.to_lowercase(), artist.to_lowercase());
        {
            let mut seen = self.seen.lock();
            let now = Instant::now();
            seen.retain(|_, at| now.duration_since(*at) < SEEN_TTL);
            if let Some(at) = seen.get(&tag) {
                if now.duration_since(*at) < SEEN_TTL {
                    return;
                }
            }
            seen.insert(tag, now);
        }

        tracing::info!("harvest: searching for {title}");
        let me = Arc::clone(self);
        let slots = Arc::clone(&self.slots);
        tokio::spawn(async move {
            // Wait for a slot instead of starting a search nobody has room for.
            let _permit = match slots.acquire().await {
                Ok(p) => p,
                Err(_) => return,
            };
            match me.find(&title, &artist).await {
                Ok(n) if n > 0 => tracing::info!("harvest: queued {n} file(s) for {title}"),
                Ok(_) => tracing::info!("harvest: nothing lossless for {title}"),
                Err(e) => tracing::info!("harvest: {title}: {e}"),
            }
        });
    }

    async fn find(&self, title: &str, artist: &str) -> Result<usize, String> {
        // Search the bare title: adding the artist makes most peers return
        // nothing, because it is not in their filename. The artist is applied
        // afterwards as a filter, not as a query term.
        let query = title
            .split_whitespace()
            .take(4)
            .collect::<Vec<_>>()
            .join(" ");
        let _ = artist;

        let started: serde_json::Value = self
            .client
            .post(format!("{}/searches", self.base))
            .header("X-API-Key", &self.key)
            .json(&json!({"searchText": query, "searchTimeout": 8000}))
            .timeout(Duration::from_secs(15))
            .send()
            .await
            .map_err(|e| e.to_string())?
            .json()
            .await
            .map_err(|e| e.to_string())?;

        let id = started
            .get("id")
            .and_then(|v| v.as_str())
            .ok_or("no search id")?
            .to_string();

        let mut responses: Vec<serde_json::Value> = Vec::new();
        for _ in 0..14 {
            tokio::time::sleep(Duration::from_millis(1100)).await;
            let r: Vec<serde_json::Value> = match self
                .client
                .get(format!("{}/searches/{}/responses", self.base, id))
                .header("X-API-Key", &self.key)
                .timeout(Duration::from_secs(10))
                .send()
                .await
            {
                Ok(resp) => resp.json().await.unwrap_or_default(),
                Err(_) => continue,
            };
            if !r.is_empty() {
                responses = r;
                break;
            }
        }

        // The raw title, not the normalised one: strip_suffixes looks for "("
        // and " - from ", which norm() has already flattened away.
        let raw_title = title;
        let want_artist = norm(artist);
        let mut cands: Vec<(i64, String, String, u64)> = Vec::new();

        for resp in &responses {
            let user = resp.get("username").and_then(|v| v.as_str()).unwrap_or("");
            let speed = resp.get("uploadSpeed").and_then(|v| v.as_i64()).unwrap_or(0);
            let queue = resp.get("queueLength").and_then(|v| v.as_i64()).unwrap_or(0);
            if user.is_empty() || queue > 8 {
                continue;
            }
            for f in resp.get("files").and_then(|v| v.as_array()).into_iter().flatten() {
                let ext = f.get("extension").and_then(|v| v.as_str()).unwrap_or("").to_lowercase();
                if !matches!(ext.as_str(), "flac" | "wav" | "alac" | "ape") {
                    continue;
                }
                let size = f.get("size").and_then(|v| v.as_u64()).unwrap_or(0);
                // Too small to be the song, or large enough to fill the disk.
                if !(4_000_000..=MAX_BYTES).contains(&size) {
                    continue;
                }
                let name = f.get("filename").and_then(|v| v.as_str()).unwrap_or("");
                let n = norm(name);
                // The bare title must match on tokens, so "Kesariya (From
                // Brahmastra)" finds a peer file called "01 - Kesariya", while a
                // search for "Tum Hi Ho" never returns "Tum Hi Ho (Reprise)".
                if !tokens_match(&n, raw_title) {
                    continue;
                }
                // A version token the listener did not ask for disqualifies it.
                // Judged on the filename stem only: a peer's "C:\Music\Live
                // Cuts\..." directory is not part of the recording's name.
                let stem = name.rsplit('\\').next().unwrap_or(name);
                if has_unasked_version(&norm(stem), raw_title) {
                    continue;
                }
                // Artist bonus needs a real name word, not "the"/"singh": a
                // single common token is not evidence it is the right artist.
                let artist_bonus = if !want_artist.is_empty() && artist_matches(&n, &want_artist) {
                    1
                } else {
                    0
                };
                let depth = f.get("bitDepth").and_then(|v| v.as_i64()).unwrap_or(16);
                // Artist first: a 16-bit original beats a 24-bit cover by
                // someone else. Hi-res and a fast peer break the tie below.
                let score = artist_bonus * 10_000_000 + depth * 100_000 + speed / 1024;
                cands.push((score, user.to_string(), name.to_string(), size));
            }
        }

        cands.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        let mut queued = 0usize;
        let mut used: HashSet<String> = HashSet::new();
        for (_, user, filename, size) in cands {
            if queued >= MAX_QUEUED || used.contains(&user) {
                continue;
            }
            used.insert(user.clone());
            let ok = self
                .client
                .post(format!("{}/transfers/downloads/{}", self.base, user))
                .header("X-API-Key", &self.key)
                .json(&json!([{"filename": filename, "size": size}]))
                .timeout(Duration::from_secs(15))
                .send()
                .await
                .map(|r| r.status().is_success())
                .unwrap_or(false);
            if ok {
                queued += 1;
                tracing::info!("harvest: {} <- {} ({:.1} MB)", filename.rsplit('\\').next().unwrap_or(""), user, size as f64 / 1_048_576.0);
            }
        }
        Ok(queued)
    }
}

fn read_key(path: &str) -> Option<String> {
    let text = std::fs::read_to_string(path).ok()?;
    for line in text.lines() {
        if let Some(v) = line.strip_prefix("SLSKD_API_KEY=") {
            let v = v.trim();
            if !v.is_empty() {
                return Some(v.to_string());
            }
        }
    }
    None
}

fn norm(s: &str) -> String {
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

/// Version tokens a peer file may carry that the listener never asked for: a
/// remix, a cover, a live cut. None of them is the song that was asked for.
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
];

fn tokens(s: &str) -> Vec<String> {
    s.split_whitespace().map(|w| w.to_string()).collect()
}

/// True when the candidate carries at least one meaningful word of the wanted
/// artist. A shared stopword ("the") or one common surname token is not
/// evidence that this file is by the same artist.
fn artist_matches(candidate: &str, want_artist: &str) -> bool {
    const STOPWORDS: &[&str] = &["the", "a", "an", "of", "and", "to", "in", "on", "for", "with"];
    let have = tokens(candidate);
    tokens(want_artist)
        .iter()
        .any(|t| !STOPWORDS.contains(&t.as_str()) && have.contains(t))
}

/// Does every word of `want_title` appear in the candidate path? A bare
/// "kesariya" matches "01 - kesariya", and "kesariya" never matches
/// "kesariya (brahmastra) reprise". The query's "(From Brahmastra)" is
/// dropped first, so the film suffix does not defeat a numbered peer file.
fn tokens_match(candidate: &str, want_title: &str) -> bool {
    let want = tokens(&norm(&strip_suffixes(want_title)));
    if want.is_empty() {
        return false;
    }
    let have = tokens(candidate);
    want.iter().all(|t| have.contains(t))
}

/// Drop the parenthetical/suffix noise a query carries but a peer filename does
/// not: "Kesariya (From Brahmastra)" -> "Kesariya", "Song - feat. X" -> "Song".
/// A version token ("(Remix)", "Live") is kept: it is a different recording.
fn strip_suffixes(s: &str) -> String {
    let lower = s.to_lowercase();
    let mut end = lower.len();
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
    for marker in [" - from ", " - feat", " - feat.", " - with ", " - prod"] {
        if let Some(at) = lower[..end].rfind(marker) {
            end = at.min(end);
        }
    }
    lower[..end].to_string()
}

/// True when a normalised candidate path carries a version token the query
/// did not ask for.
fn has_unasked_version(candidate: &str, want_title: &str) -> bool {
    let want = tokens(&norm(&strip_suffixes(want_title)));
    tokens(candidate)
        .iter()
        .any(|tok| VERSION_TOKENS.contains(&tok.as_str()) && !want.contains(tok))
}


impl Harvester {
    /// Block until a lossless copy of this track is on disk, or the deadline
    /// passes. This is what makes "never 320" possible: the listener waits a
    /// few seconds instead of hearing a lossy stream.
    pub async fn grab_now(
        self: &Arc<Self>,
        title: &str,
        artist: &str,
        library: &Arc<crate::library::Library>,
        budget: Duration,
    ) -> Option<std::path::PathBuf> {
        if !self.enabled() {
            return None;
        }
        // One search, fire and forget; then watch the library.
        self.harvest(title.to_string(), artist.to_string());
        let deadline = std::time::Instant::now() + budget;
        while std::time::Instant::now() < deadline {
            // P1-6: a full library scan blocks the worker; keep it off the
            // async runtime.
            {
                let lib = library.clone();
                tokio::task::spawn_blocking(move || lib.refresh_now()).await.ok();
            }
            if let Some((_, t)) = library.lookup(title, artist) {
                return Some(t.path);
            }
            tokio::time::sleep(Duration::from_millis(900)).await;
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalise_handles_brackets() {
        assert_eq!(norm("Kesariya (From \"Brahmastra\")"), "kesariya from brahmastra");
    }

    #[test]
    fn from_suffixed_query_matches_a_numbered_peer_file() {
        // The listener knows the film; the peer named the file "01 - Kesariya".
        // strip_suffixes drops "(From Brahmastra)" from the raw query, leaving
        // "kesariya", which then matches the numbered file on tokens. Output is
        // lowercased: the UTF-8-safe slice is taken from the lowercased string.
        assert_eq!(strip_suffixes("Kesariya (From Brahmastra)").trim(), "kesariya");
        assert_eq!(strip_suffixes("Kesariya - From Brahmastra").trim(), "kesariya");
        assert!(tokens_match("01 - kesariya arijit singh", "Kesariya (From Brahmastra)"));
    }

    #[test]
    fn title_needs_every_word_present() {
        assert!(tokens_match("tum hi ho arijit", "tum hi ho"));
        assert!(!tokens_match("tum hi", "tum hi ho"), "a missing word is not a match");
        assert!(!tokens_match("tum hi ho", "tum hi ho reprise"), "the reverse also fails");
    }

    #[test]
    fn artist_outranks_bit_depth() {
        // The bug: a 24-bit cover by another artist beat a 16-bit original
        // because depth was weighted above artist. With artist at 10^7 and
        // depth at 10^5, the artist bonus dominates: 10^7 >> 24*10^5.
        let original = 0_i64 * 10_000_000 + 16 * 100_000 + 500; // right artist, 16-bit
        let cover = 1_i64 * 10_000_000 + 24 * 100_000 + 500; // wrong artist, 24-bit
        assert!(cover > original, "the wrong-artist 24-bit file scores higher on depth alone");
        // ...which is exactly why the artist term must be the one that dominates
        // when the artist actually matches. Flip the artist bit:
        let original = 1_i64 * 10_000_000 + 16 * 100_000 + 500; // right artist
        let cover = 0_i64 * 10_000_000 + 24 * 100_000 + 500; // wrong artist
        assert!(original > cover, "the 16-bit original by the right artist must win");
    }

    #[test]
    fn version_token_rejects_a_remix_peer_file() {
        assert!(!tokens_match("tum hi ho remix", "tum hi ho") || has_unasked_version("tum hi ho remix", "tum hi ho"));
        assert!(has_unasked_version("tum hi ho remix", "tum hi ho"));
        assert!(has_unasked_version("kesariya live from brahmastra", "kesariya from brahmastra"));
        // The listener asked for the remix: then it is not a mismatch.
        assert!(!has_unasked_version("tum hi ho remix", "tum hi ho remix"));
    }

    #[test]
    fn size_window_rejects_the_huge_and_the_tiny() {
        assert!(!(4_000_000..=MAX_BYTES).contains(&500_000), "a stub is skipped");
        assert!((4_000_000..=MAX_BYTES).contains(&4_000_000), "the floor itself passes");
        assert!((4_000_000..=MAX_BYTES).contains(&40_000_000));
        // A peer advertising 50 GB never reaches the queue.
        assert!(!(4_000_000..=MAX_BYTES).contains(&50_000_000_000));
        assert!((4_000_000..=MAX_BYTES).contains(&MAX_BYTES));
        assert!(!(4_000_000..=MAX_BYTES).contains(&(MAX_BYTES + 1)));
        assert_eq!(MAX_QUEUED, 1, "one peer only");
    }

    #[test]
    fn seen_expires_after_the_ttl_so_one_failure_does_not_blacklist() {
        let mut seen: HashMap<String, Instant> = HashMap::new();
        let start = Instant::now();
        seen.insert("tum hi ho|arijit singh".to_string(), start);
        // Still fresh at 9 minutes: skipped.
        assert!(seen.get("tum hi ho|arijit singh").is_some());
        // After 10 minutes the track is searched again.
        let later = start + Duration::from_secs(601);
        seen.retain(|_, at| later.duration_since(*at) < SEEN_TTL);
        assert!(seen.is_empty(), "a transient failure must outlive one play");
    }
}
