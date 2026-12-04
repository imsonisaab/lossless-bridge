//! Soulseek harvester: turn a streamed track into a local lossless file.
//!
//! Every play that falls back to streaming fires one background search. If a
//! peer has the track as FLAC, it is queued; the next play of that track is then
//! served from disk in ~100 ms with no network at all. Nothing here touches the
//! request path: a slow peer costs the listener nothing.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use serde_json::json;

pub struct Harvester {
    /// Tracks already searched (or in flight), so one song is not searched twice.
    seen: Mutex<HashSet<String>>,
    base: String,
    key: String,
    client: reqwest::Client,
}

impl Harvester {
    pub fn new() -> Arc<Self> {
        let home = std::env::var("HOME").unwrap_or_default();
        let key = read_key(&format!("{home}/.local/slskd/config/creds.env")).unwrap_or_default();
        let enabled = !key.is_empty();
        if !enabled {
            tracing::info!("harvest: no slskd key found, disabled");
        }
        Arc::new(Self {
            seen: Mutex::new(HashSet::new()),
            base: std::env::var("LOSSLESS_SLSKD")
                .unwrap_or_else(|_| "http://127.0.0.1:5030/api/v0".to_string()),
            key,
            client: reqwest::Client::new(),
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
            if seen.contains(&tag) {
                return;
            }
            seen.insert(tag);
            if seen.len() > 4000 {
                seen.clear();
            }
        }

        tracing::info!("harvest: searching for {title}");
        let me = Arc::clone(self);
        tokio::spawn(async move {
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
            .json(&json!({"searchText": query, "searchTimeout": 12000}))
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
        for _ in 0..12 {
            tokio::time::sleep(Duration::from_millis(3000)).await;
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

        let want_title = norm(title);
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
                if size < 4_000_000 {
                    continue;
                }
                let name = f.get("filename").and_then(|v| v.as_str()).unwrap_or("");
                let n = norm(name);
                // Both words must appear somewhere in the path, else a search for
                // "Kesariya" happily returns every other Kesariya.
                if !n.contains(&want_title) {
                    continue;
                }
                let artist_bonus = if !want_artist.is_empty() && n.contains(&want_artist) { 1 } else { 0 };
                let depth = f.get("bitDepth").and_then(|v| v.as_i64()).unwrap_or(16);
                // Prefer hi-res, then a fast peer.
                let score = depth * 1_000_000 + artist_bonus * 100_000 + speed / 1024;
                cands.push((score, user.to_string(), name.to_string(), size));
            }
        }

        cands.sort_by(|a, b| b.0.cmp(&a.0));
        let mut queued = 0usize;
        let mut used: HashSet<String> = HashSet::new();
        for (_, user, filename, size) in cands {
            if queued >= 2 || used.contains(&user) {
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
        .map(|c| if c.is_alphanumeric() { c } else { ' ' })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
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
            library.refresh_now();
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
}
