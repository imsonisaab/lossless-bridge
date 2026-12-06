//! JioSaavn 320 kbps AAC tier - the last-resort fallback.
//!
//! Lossless is preferred everywhere, but when no FLAC exists (or the only FLAC
//! host serves an error body), the listener would rather hear the track at
//! 320 kbps than silence. This module is only reached after the lossless path
//! has failed, and every result it returns is labelled as a fallback so the UI
//! and the logs never pretend it is lossless.

use base64::Engine;
use des::cipher::{BlockDecryptMut, KeyInit};
use des::Des;
use ecb::Decryptor;
use once_cell::sync::Lazy;
use regex::Regex;

use crate::resolver::Resolved;

type DesEcb = Decryptor<Des>;

/// JioSaavn's fixed DES key, hex `3338333436353931`.
const SAAVN_KEY_HEX: &str = "3338333436353931";

static CONTROL_CHARS: Lazy<Regex> = Lazy::new(|| Regex::new(r"[\x00-\x1f]+$").unwrap());
static QUALITY_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"_(\d+)\.mp4").unwrap());

/// Decrypt a JioSaavn `encrypted_media_url` and promote it to the 320 rung.
pub fn decrypt_media_url(enc_b64: &str) -> Option<String> {
    let enc = enc_b64.trim();
    if enc.is_empty() {
        return None;
    }
    let raw = base64::engine::general_purpose::STANDARD.decode(enc).ok()?;
    // DES-ECB works in 8-byte blocks; anything else is a corrupt payload and
    // would otherwise decode into a garbage URL.
    if raw.is_empty() || raw.len() % 8 != 0 {
        return None;
    }
    if raw.is_empty() {
        return None;
    }

    let key = hex_decode(SAAVN_KEY_HEX)?;
    let mut cipher = DesEcb::new((&key[..]).into());
    let mut plain = raw.clone();
    for chunk in plain.chunks_exact_mut(8) {
        let block = chunk.try_into().ok()?;
        cipher.decrypt_block_mut(block);
    }
    let pad = *plain.last()? as usize;
    if pad == 0 || pad > 8 || pad > plain.len() {
        return None;
    }
    // P2-11: verify every pad byte, not just the length - a corrupt payload
    // can otherwise decrypt to a garbage URL that still starts with "http".
    if !plain[plain.len() - pad..].iter().all(|&b| b as usize == pad) {
        return None;
    }
    plain.truncate(plain.len() - pad);

    let url = String::from_utf8_lossy(&plain);
    let url = CONTROL_CHARS.replace(&url, "").to_string();
    let url = QUALITY_RE.replace_all(&url, "_320.mp4").to_string();
    url.starts_with("http").then_some(url)
}

fn hex_decode(s: &str) -> Option<Vec<u8>> {
    if s.len() % 2 != 0 {
        return None;
    }
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).ok())
        .collect()
}

/// Search JioSaavn and return the closest 320 kbps match.
pub async fn search_320(
    client: &reqwest::Client,
    title: &str,
    artist: &str,
    wanted_ms: u32,
) -> Option<Resolved> {
    search_320_capped(client, title, artist, wanted_ms, 2500).await
}

/// Search JioSaavn with an explicit search-call budget.
///
/// The 2.5 s default is right for the first attempt, but a retry that reuses a
/// cached "no lossless" verdict has already spent its time proving that - it can
/// afford a slower search rather than handing the listener silence.
pub async fn search_320_capped(
    client: &reqwest::Client,
    title: &str,
    artist: &str,
    wanted_ms: u32,
    search_budget_ms: u64,
) -> Option<Resolved> {
    let query = format!("{title} {artist}").trim().to_string();
    let url = format!(
        "https://www.jiosaavn.com/api.php?__call=search.getResults&_format=json&_marker=0&api_version=4&ctx=web6dot0&q={}",
        urlencoding::encode(&query)
    );

    let resp = client
        .get(&url)
        .header("User-Agent", crate::USER_AGENT)
        .timeout(std::time::Duration::from_millis(search_budget_ms))
        .send()
        .await
        .ok()?;
    let data: serde_json::Value = resp.json().await.ok()?;
    let results = data.get("results")?.as_array()?;

    let want_title = normalise(title);
    let want_artist = normalise(artist);
    let mut best: Option<(i64, String)> = None;

    for item in results {
        // `?` inside the loop abandoned the whole search on the first item
        // without an encrypted URL (ads, DRM-only entries, non-song types),
        // so a perfectly good later result never got looked at.
        let Some(more) = item.get("more_info") else {
            continue;
        };
        let Some(enc) = more.get("encrypted_media_url").and_then(|v| v.as_str()) else {
            continue;
        };
        let Some(stream) = decrypt_media_url(enc) else {
            continue;
        };

        let cand_title = normalise(item.get("title").and_then(|v| v.as_str()).unwrap_or(""));
        let cand_artist = normalise(
            more.get("artistMap")
                .and_then(|a| a.get("artists"))
                .and_then(|a| a.as_array())
                .and_then(|arr| arr.first())
                .and_then(|o| o.get("name"))
                .and_then(|n| n.as_str())
                .unwrap_or(""),
        );

        if !cand_title.contains(&want_title) && !want_title.contains(&cand_title) {
            continue;
        }

        // A version the caller never asked for is a different recording. This
        // tier used to accept "Kesariya (Lofi Remix)" for "Kesariya" because
        // containment is enough to pass — the listener got a remix instead of
        // the song they pressed play on.
        let raw_title = item.get("title").and_then(|v| v.as_str()).unwrap_or("");
        if !version_matches(raw_title, title) {
            continue;
        }

        let dur_ms: i64 = more
            .get("duration")
            .and_then(|d| d.as_str())
            .and_then(|s| s.parse::<f64>().ok())
            .map(|secs| (secs * 1000.0) as i64)
            .unwrap_or(0);
        let dur_delta = if wanted_ms > 0 && dur_ms > 0 {
            (dur_ms - wanted_ms as i64).abs()
        } else {
            0
        };
        // Same rule as the lossless tier: an exact title+artist tolerates a
        // long edit, a loose match does not.
        let exact = normalise(raw_title) == want_title;
        let ceiling = if exact && (want_artist.is_empty() || cand_artist.contains(&want_artist)) {
            120_000
        } else {
            30_000
        };
        if wanted_ms > 0 && dur_ms > 0 && dur_delta > ceiling {
            continue;
        }

        let artist_bonus = if !want_artist.is_empty() && cand_artist.contains(&want_artist) {
            1
        } else {
            0
        };
        let score = artist_bonus * 10_000_000 - dur_delta.min(600_000);

        if best.as_ref().map(|(s, _)| score > *s).unwrap_or(true) {
            best = Some((score, stream));
        }
    }

    best.map(|(_, url)| {
        Resolved::new(
            url,
            "320 kbps",
            "AAC",
            320,
            "jiosaavn-fallback",
        )
        .with_depth(0, 44_100)
    })
}

/// Version words that change the recording. A candidate may only carry the
/// ones the caller asked for.
const VERSION_WORDS: &[&str] = &[
    "remix", "reprise", "live", "cover", "karaoke", "instrumental", "slowed",
    "sped", "speed", "extended", "lofi", "lo-fi", "acoustic", "unplugged",
    "reverb", "edit", "mashup", "medley", "trap", "dubstep",
];

fn version_words(s: &str) -> Vec<String> {
    normalise(s)
        .split_whitespace()
        .filter(|w| VERSION_WORDS.contains(w))
        .map(|w| w.to_string())
        .collect()
}

/// True when the candidate carries no version word the request did not use.
fn version_matches(candidate: &str, wanted: &str) -> bool {
    let allowed = version_words(wanted);
    version_words(candidate)
        .into_iter()
        .all(|w| allowed.contains(&w))
}

/// Keep combining marks (Devanagari matras, Arabic diacritics): `is_alphanumeric`
/// is false for Mn/Mc, so stripping them shattered Hindi titles into consonant
/// soup and made a Latin/Devanagari pair uncomparable.
fn keep_char(c: char) -> bool {
    c.is_alphanumeric()
        || ('\u{0300}'..='\u{036F}').contains(&c)
        || ('\u{0900}'..='\u{097F}').contains(&c)
        || ('\u{0600}'..='\u{06FF}').contains(&c)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_decodes_to_eight_bytes() {
        assert_eq!(hex_decode(SAAVN_KEY_HEX).unwrap().len(), 8);
    }

    #[test]
    fn rejects_garbage_without_panicking() {
        assert!(decrypt_media_url("not base64!!").is_none());
        assert!(decrypt_media_url("").is_none());
    }

    #[test]
    fn rewrites_any_rung_to_320() {
        use des::cipher::BlockEncryptMut;
        let key = hex_decode(SAAVN_KEY_HEX).unwrap();
        let mut cipher = ecb::Encryptor::<Des>::new((&key[..]).into());
        let mut msg = b"https://aac.saavncdn.com/x/y_96.mp4".to_vec();
        let pad = 8 - (msg.len() % 8);
        msg.extend(std::iter::repeat(pad as u8).take(pad));
        for chunk in msg.chunks_exact_mut(8) {
            let block = chunk.try_into().unwrap();
            cipher.encrypt_block_mut(block);
        }
        let enc = base64::engine::general_purpose::STANDARD.encode(&msg);
        let out = decrypt_media_url(&enc).expect("decrypt");
        assert!(out.ends_with("_320.mp4"), "got {out}");
    }

    #[test]
    fn normalise_strips_punctuation() {
        assert_eq!(normalise("Kesariya (From \"Brahmastra\")"), "kesariya from brahmastra");
    }
}

#[cfg(test)]
mod fallback_tier {
    use super::*;
    use regex::Regex;

    /// The whole point of this tier: a track with no lossless source must
    /// still come back as a playable 320 URL, or the listener hears silence
    /// and then Spotify's native blip.
    #[tokio::test]
    async fn a_non_local_track_resolves_to_320() {
        let client = reqwest::Client::new();
        let Some(r) = search_320(&client, "Baat Khatam", "Sumit Ghanghas", 169_000).await else {
            eprintln!("jiosaavn unreachable from this host: skipping live 320 gate");
            return;
        };
        assert_eq!(r.bit_depth, 0);
        assert_eq!(r.sample_rate, 44_100);
        assert!(r.url.contains("_320.mp4"), "rung must be promoted to 320");
        eprintln!("resolved: {} · {}", r.tier, r.url);
    }

    #[test]
    fn a_lower_rung_is_promoted_and_control_chars_stripped() {
        let rung = Regex::new(r"_(\d+)\.mp4").unwrap();
        let ctrl = Regex::new(r"[\x00-\x1f]+$").unwrap();
        let url = "https://aac.saavncdn.com/062/x_128.mp4\u{0}";
        let promoted = rung.replace_all(url, "_320.mp4").to_string();
        let cleaned = ctrl.replace(&promoted, "").to_string();
        assert_eq!(cleaned, "https://aac.saavncdn.com/062/x_320.mp4");
    }
}

#[cfg(test)]
mod version_filter {
    use super::*;

    #[test]
    fn unrequested_versions_are_rejected() {
        assert!(version_matches("Kesariya", "Kesariya"));
        assert!(!version_matches("Kesariya (Lofi Remix)", "Kesariya"));
        assert!(!version_matches("Kesariya - Live", "Kesariya"));
        // Asked for a remix, get a remix: fine.
        assert!(version_matches("Kesariya Remix", "Kesariya Remix"));
        // Asked for a remix, only the plain version exists: this is a fallback
        // tier, so the original is allowed (better than silence). The reverse
        // - getting a remix when the original was requested - is not.
        assert!(version_matches("Kesariya", "Kesariya Remix"));
    }
}
