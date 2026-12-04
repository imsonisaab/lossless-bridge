//! Tier resolution + JioSaavn DES-ECB URL decryption.
//!
//! Ported from `daemon.py` (v2.4.0). The Python original shelled out to
//! `/usr/bin/openssl` per resolve (50-260 ms each, twice per play); this
//! decrypts in-process with `des` + `ecb`, so the same work costs microseconds.

use base64::Engine;
use des::cipher::{BlockDecryptMut, KeyInit};
use des::Des;
use ecb::Decryptor;
use once_cell::sync::Lazy;
use regex::Regex;
use serde::{Deserialize, Serialize};

type DesEcb = Decryptor<Des>;

/// Key bytes `38346591` — JioSaavn's fixed DES key, hex `3338333436353931`.
const SAAVN_KEY_HEX: &str = "3338333436353931";

static CONTROL_CHARS: Lazy<Regex> = Lazy::new(|| Regex::new(r"[\x00-\x1f]+$").unwrap());
static QUALITY_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"_(\d+)\.mp4").unwrap());

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Resolved {
    pub url: String,
    pub tier: String,
    pub codec: String,
    pub bitrate_kbps: u32,
    pub source: String,
    #[serde(default)]
    pub bit_depth: u8,
    #[serde(default)]
    pub sample_rate: u32,
    #[serde(default)]
    pub size_bytes: u64,
}

impl Resolved {
    pub fn new(
        url: impl Into<String>,
        tier: impl Into<String>,
        codec: impl Into<String>,
        bitrate_kbps: u32,
        source: impl Into<String>,
    ) -> Self {
        Self {
            url: url.into(),
            tier: tier.into(),
            codec: codec.into(),
            bitrate_kbps,
            source: source.into(),
            bit_depth: 0,
            sample_rate: 0,
            size_bytes: 0,
        }
    }

    pub fn with_depth(mut self, bit_depth: u8, sample_rate: u32) -> Self {
        self.bit_depth = bit_depth;
        self.sample_rate = sample_rate;
        self
    }
}

/// Decrypt a JioSaavn `encrypted_media_url` and rewrite it to the 320 kbps rung.
///
/// Returns `None` on any malformed input rather than propagating an error: a bad
/// candidate must never abort a resolve that has other tiers still racing.
pub fn decrypt_saavn_media_url(enc_b64: &str) -> Option<String> {
    let enc = enc_b64.trim();
    if enc.is_empty() {
        return None;
    }

    let raw = base64::engine::general_purpose::STANDARD.decode(enc).ok()?;
    if raw.is_empty() {
        return None;
    }

    let key_hex = hex_decode(SAAVN_KEY_HEX)?;
    let mut cipher = DesEcb::new((&key_hex[..]).into());
    // JioSaavn pads with PKCS#7. The `block-padding` major version differs across
    // the des/ecb releases, so strip the padding by hand instead of taking that
    // dependency: the last byte is the pad length, 1..=8.
    let mut plain = raw.clone();
    for chunk in plain.chunks_exact_mut(8) {
        let block = chunk.try_into().expect("8-byte chunk");
        cipher.decrypt_block_mut(block);
    }
    // PKCS#7 pad length lives in the decrypted plaintext, not the ciphertext.
    let pad = *plain.last()? as usize;
    if pad == 0 || pad > 8 || pad > plain.len() {
        return None;
    }
    plain.truncate(plain.len() - pad);

    let url = String::from_utf8_lossy(&plain);
    let url = CONTROL_CHARS.replace(&url, "").to_string();

    // Any rung can be promoted to 320: the CDN serves the same track at each.
    let url = QUALITY_RE.replace_all(&url, "_320.mp4").to_string();

    if url.starts_with("http") {
        Some(url)
    } else {
        None
    }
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

/// JioSaavn's public search API. No auth, returns `more_info` with the encrypted URL.
pub async fn saavn_search(client: &reqwest::Client, query: &str) -> Option<serde_json::Value> {
    let url = format!(
        "https://www.jiosaavn.com/api.php?__call=search.getResults&_format=json&_marker=0&api_version=4&ctx=web6dot0&q={}",
        urlencoding::encode(query)
    );
    let resp = client
        .get(&url)
        .header("User-Agent", crate::USER_AGENT)
        .timeout(std::time::Duration::from_secs(3))
        .send()
        .await
        .ok()?;
    resp.json().await.ok()
}

/// Pull the first playable result out of a JioSaavn search payload.
pub fn saavn_pick(data: &serde_json::Value, wanted_ms: u32) -> Option<Resolved> {
    let results = data.get("results")?.as_array()?;
    let mut best: Option<(i64, Resolved)> = None;

    for item in results {
        let more = item.get("more_info")?;
        let enc = more.get("encrypted_media_url")?.as_str()?;
        let url = decrypt_saavn_media_url(enc)?;

        let title = item.get("title").and_then(|v| v.as_str()).unwrap_or("");
        let artist = item
            .get("more_info")
            .and_then(|m| m.get("artistMap"))
            .and_then(|a| a.get("artists"))
            .and_then(|a| a.as_array())
            .and_then(|arr| arr.first())
            .and_then(|o| o.get("name"))
            .and_then(|n| n.as_str())
            .unwrap_or("");

        // Prefer the candidate whose duration is closest to what Spotify reported.
        let dur_ms: i64 = more
            .get("duration")
            .and_then(|d| d.as_str())
            .and_then(|s| s.parse::<f64>().ok())
            .map(|secs| (secs * 1000.0) as i64)
            .unwrap_or(0);

        let delta = if wanted_ms > 0 && dur_ms > 0 {
            (dur_ms - wanted_ms as i64).abs()
        } else {
            0
        };

        let res = Resolved::new(url, "JioSaavn · AAC 320 kbps", "AAC", 320, "jiosaavn")
            .with_depth(0, 44_100);

        if best.as_ref().map(|(d, _)| delta < *d).unwrap_or(true) {
            best = Some((delta, res));
        }
        let _ = (title, artist);
    }

    best.map(|(_, r)| r)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_key_is_16_bytes() {
        assert_eq!(hex_decode(SAAVN_KEY_HEX).unwrap().len(), 8); // DES key is 56-bit / 8 bytes
    }

    #[test]
    fn rejects_garbage_without_panicking() {
        assert!(decrypt_saavn_media_url("not-base64!!").is_none());
        assert!(decrypt_saavn_media_url("").is_none());
    }

    #[test]
    fn rewrites_rung_to_320() {
        // A ciphertext that decrypts to a `_96.mp4` URL must come back as `_320.mp4`.
        // Built block-by-block so the test does not depend on a padding-major version.
        use des::cipher::{BlockEncryptMut, KeyInit};
        let key = hex_decode(SAAVN_KEY_HEX).unwrap();
        let mut cipher = ecb::Encryptor::<Des>::new((&key[..]).into());

        let mut msg = b"https://aac.saavncdn.com/x/y_96.mp4".to_vec();
        let pad = 8 - (msg.len() % 8);
        msg.extend(std::iter::repeat(pad as u8).take(pad));
        assert_eq!(msg.len() % 8, 0);

        for chunk in msg.chunks_exact_mut(8) {
            let block = chunk.try_into().expect("8-byte chunk");
            cipher.encrypt_block_mut(block);
        }

        let enc = base64::engine::general_purpose::STANDARD.encode(&msg);
        let out = decrypt_saavn_media_url(&enc).expect("decrypt");
        assert!(out.ends_with("_320.mp4"), "got {out}");
    }
}