// allow-shrink: the JioSaavn/AAC/DES-ECB tier and its tests are intentionally removed.
//! Lossless tier resolution.
//!
//! Every candidate this module can produce is lossless (FLAC). The JioSaavn
//! AAC tier and its DES-ECB URL decryption are gone: they admitted 320 kbps
//! MP4/AAC under a `.flac` name, which the player accepted because rodio's
//! `mp4`/`mp3` decoders were enabled. Those decoders are disabled too, so a
//! lossy body can no longer masquerade as a lossless one.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Resolved {
    /// Provider stream URL. `#[serde(skip)]`: it is for the daemon's own
    /// fetch, never for the listener. Serializing it leaked the provider
    /// host into /resolve and /play responses.
    #[serde(skip)]
    pub url: String,
    pub tier: String,
    pub codec: String,
    pub bitrate_kbps: u32,
    /// Provider name. Kept internal; responses report a generic kind.
    #[serde(skip)]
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_zero_for_depthless_resolves() {
        let r = Resolved::new("https://x/y.flac", "tier", "FLAC", 1000, "monochrome");
        assert_eq!(r.bit_depth, 0);
        assert_eq!(r.sample_rate, 0);
        assert_eq!(r.codec, "FLAC");
    }

    #[test]
    fn with_depth_sets_fields() {
        let r = Resolved::new("https://x/y.flac", "tier", "FLAC", 1000, "monochrome")
            .with_depth(24, 44_100);
        assert_eq!(r.bit_depth, 24);
        assert_eq!(r.sample_rate, 44_100);
    }

    #[test]
    fn resolved_constructs_without_panic() {
        // The resolver carries no JioSaavn symbols; a Resolved builds cleanly.
        let r = Resolved::new("https://x/y.flac", "tier", "FLAC", 1000, "monochrome");
        assert_eq!(r.source, "monochrome");
        assert_eq!(r.url, "https://x/y.flac");
    }
}
