//! Monochrome / Tidal lossless tier.
//!
//! Endpoints taken from the working Python resolver (`daemon.py` v2.4.0) and
//! verified live 2026-12-04:
//!   GET {base}/search/tracks?q=<query>&limit=20
//!       -> { "tracks": [ { id, title, artistNames[], duration(ms), isrc,
//!                          playable } ] }
//!   GET {base}/track/<id>
//!       -> FLAC stream, HTTP 206 with Range. Verified `fLaC` magic at
//!          24-bit / 44.1 kHz / stereo.
//!
//! The Python version probed each host with a blocking call on a worker thread
//! before searching; here the search call itself proves the mirror is alive, so
//! the mirror costs one round trip instead of two.

use std::time::Duration;

use crate::resolver::Resolved;

const SEARCH_TIMEOUT: Duration = Duration::from_millis(1800);
/// A candidate more than this far from Spotify's duration is a lyric video or
/// a live cut, not the track.
const DURATION_GUARD_MS: i64 = 25_000;

/// Search Monochrome and return the best FLAC candidate for `query`.
pub async fn search(
    client: &reqwest::Client,
    query: &str,
    wanted_ms: u32,
    wanted_artist: &str,
    wanted_title: &str,
) -> Option<Resolved> {
    for base in crate::SOURCES.iter() {
        let url = format!(
            "{base}/search/tracks?q={}&limit=20",
            urlencoding::encode(query)
        );
        let resp = match client
            .get(&url)
            .header("User-Agent", crate::USER_AGENT)
            .timeout(SEARCH_TIMEOUT)
            .send()
            .await
        {
            Ok(r) if r.status().is_success() => r,
            _ => continue,
        };

        let data: serde_json::Value = match resp.json().await {
            Ok(v) => v,
            Err(_) => continue,
        };

        let Some(items) = data.get("tracks").and_then(|t| t.as_array()) else {
            continue;
        };

        let mut best: Option<(f64, Resolved)> = None;

        for t in items {
            if t.get("playable").and_then(|p| p.as_bool()) == Some(false) {
                continue;
            }
            let Some(id) = t.get("id").and_then(|i| i.as_str()) else {
                continue;
            };

            let title = t.get("title").and_then(|v| v.as_str()).unwrap_or("");
            let artists = t
                .get("artistNames")
                .and_then(|a| a.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                })
                .unwrap_or_default();

            // Monochrome reports duration in milliseconds.
            let dur_ms = t
                .get("duration")
                .and_then(|d| d.as_i64())
                .or_else(|| t.get("duration").and_then(|d| d.as_f64()).map(|f| f as i64))
                .unwrap_or(0);

            let dur_delta = if wanted_ms > 0 && dur_ms > 0 {
                (dur_ms - wanted_ms as i64).abs()
            } else {
                0
            };
            if wanted_ms > 0 && dur_ms > 0 && dur_delta > DURATION_GUARD_MS {
                continue;
            }

            let title_score = similarity(&normalise(title), &normalise(wanted_title));
            let artist_score = similarity(&normalise(&artists), &normalise(wanted_artist));
            let score = title_score * 60.0 + artist_score * 30.0
                - (dur_delta as f64 / 1000.0).min(30.0);

            let stream = format!("{base}/track/{id}");
            let res = Resolved::new(stream, "Monochrome · FLAC lossless", "FLAC", 1000, "monochrome")
                .with_depth(24, 44_100);

            if best.as_ref().map(|(s, _)| score > *s).unwrap_or(true) {
                best = Some((score, res));
            }
        }

        // A negative score means every candidate was a worse match than nothing.
        if let Some((score, r)) = best {
            if score > 0.0 {
                return Some(r);
            }
        }
    }
    None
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

/// Token-overlap score in 0.0..=1.0. Enough to rank candidates, no new dependency.
fn similarity(a: &str, b: &str) -> f64 {
    if a.is_empty() || b.is_empty() {
        return 0.0;
    }
    if a == b {
        return 1.0;
    }
    let aw: Vec<&str> = a.split_whitespace().collect();
    let bw: Vec<&str> = b.split_whitespace().collect();
    let mut hits = 0usize;
    for w in &aw {
        if bw.iter().any(|x| x == w) {
            hits += 1;
        }
    }
    hits as f64 / aw.len().max(bw.len()) as f64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_match_scores_one() {
        assert_eq!(similarity("kesariya", "kesariya"), 1.0);
    }

    #[test]
    fn partial_match_is_between() {
        let s = similarity("kesariya arijit singh", "kesariya");
        assert!(s > 0.0 && s < 1.0, "got {s}");
    }

    #[test]
    fn unrelated_scores_zero() {
        assert_eq!(similarity("abc", "xyz"), 0.0);
    }

    #[test]
    fn normalise_strips_punctuation() {
        assert_eq!(normalise("Starboy (feat. Daft Punk)"), "starboy feat daft punk");
    }
}
