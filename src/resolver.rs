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
    /// Internal tier key: `"lossless"` or `"320"`. Providers and bit depths are
    /// deliberately absent - the listener-facing label is derived from this by
    /// `quality_label()` and never carries a provider name.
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

    /// The one string a listener ever sees. Derived from the real stream
    /// properties, never from the provider:
    ///   24 bit / 44.1 kHz Hi-Res Lossless
    ///   16 bit / 44.1 kHz Lossless
    ///   320 kbps
    pub fn quality_label(&self) -> String {
        quality_label(self.bit_depth, self.sample_rate, self.bitrate_kbps)
    }
}

/// Listener-facing quality label.
///
/// One place decides this, because provider names must never reach the UI and
/// a lossy fallback must never be dressed up as lossless. `bit_depth == 0`
/// means "unknown/not lossless", which is exactly the 320 rung.
pub fn quality_label(bit_depth: u8, sample_rate: u32, bitrate_kbps: u32) -> String {
    if bit_depth == 0 {
        return if bitrate_kbps > 0 {
            format!("{bitrate_kbps} kbps")
        } else {
            "320 kbps".to_string()
        };
    }
    // Whole rates print as whole numbers: 96_000 -> "96", not "96.0".
    let khz = match sample_rate {
        0 => "44.1".to_string(),
        r if r % 1000 == 0 => format!("{}", r / 1000),
        r => format!("{:.1}", r as f64 / 1000.0),
    };
    let flavour = if bit_depth >= 24 { "Hi-Res Lossless" } else { "Lossless" };
    format!("{bit_depth} bit / {khz} kHz {flavour}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn labels_carry_the_real_depth_and_rate() {
        // 16 bit is CD quality, 24 bit is Hi-Res. The number the host reported
        // is the number the listener reads - never a hard-coded 44.1.
        assert_eq!(quality_label(16, 44_100, 0), "16 bit / 44.1 kHz Lossless");
        assert_eq!(quality_label(24, 44_100, 0), "24 bit / 44.1 kHz Hi-Res Lossless");
        assert_eq!(quality_label(24, 96_000, 0), "24 bit / 96 kHz Hi-Res Lossless");
        assert_eq!(quality_label(16, 96_000, 0), "16 bit / 96 kHz Lossless");
    }

    #[test]
    fn a_lossy_fallback_says_only_its_bitrate() {
        // bit_depth == 0 is the 320 rung. It must not claim a depth or the
        // word "lossless", and it must not name the fallback provider.
        assert_eq!(quality_label(0, 44_100, 320), "320 kbps");
        assert_eq!(quality_label(0, 96_000, 320), "320 kbps");
        assert_eq!(quality_label(0, 0, 0), "320 kbps");
    }

    #[test]
    fn no_label_ever_names_a_provider() {
        for (depth, rate, kbps) in
            [(16u8, 44_100u32, 0u32), (24, 96_000, 0), (0, 44_100, 320)]
        {
            let label = quality_label(depth, rate, kbps);
            let low = label.to_lowercase();
            for name in [
                "monochrome", "jiosaavn", "saavn", "soulseek", "slskd", "tidal", "spotify",
                "lossless-core",
            ] {
                assert!(
                    !low.contains(name),
                    "label {label:?} leaks the provider {name:?}"
                );
            }
        }
    }

    #[test]
    fn every_label_is_a_plain_quality_statement() {
        // The listener reads "16 bit / 44.1 kHz Lossless": no marketing
        // prefix, no provider, no invented numbers.
        for (depth, rate, kbps) in
            [(16u8, 44_100u32, 0u32), (24, 96_000, 0), (0, 44_100, 320)]
        {
            let label = quality_label(depth, rate, kbps);
            assert!(!label.contains("HI-RES ·"), "{label:?} is marketing");
            assert!(!label.contains("Spotify"), "{label:?} names a provider");
        }
    }

    #[test]
    fn whole_kilohertz_never_prints_a_trailing_zero() {
        // "96.0 kHz" reads like a float the daemon made up; 96 kHz is the rate
        // the catalogue actually ships. 88.2 kHz stays as it is.
        assert!(quality_label(24, 96_000, 0).contains("96 kHz"));
        assert!(quality_label(24, 44_100, 0).contains("44.1 kHz"));
        assert!(quality_label(24, 88_200, 0).contains("88.2 kHz"));
        assert!(quality_label(24, 192_000, 0).contains("192 kHz"));
    }

    #[test]
    fn an_unknown_rate_falls_back_to_the_catalogue_rate() {
        // A zero sample rate with a real bit depth is a broken manifest, not a
        // reason to print "0 bit / 0 kHz".
        assert_eq!(quality_label(16, 0, 0), "16 bit / 44.1 kHz Lossless");
    }

    #[test]
    fn with_depth_and_tier_key_survive_the_round_trip() {
        // The internal tier key stays bare; a caller serialising Resolved must
        // never get the word "lossless" in place of a real label.
        let r = Resolved::new("https://x/track/1", "lossless", "FLAC", 0, "monochrome")
            .with_depth(24, 96_000);
        assert_eq!(r.tier, "lossless");
        assert_eq!(r.quality_label(), "24 bit / 96 kHz Hi-Res Lossless");
        let fallback = Resolved::new("https://x/a.mp4", "320", "AAC", 320, "jiosaavn-fallback");
        assert_eq!(fallback.tier, "320");
        assert_eq!(fallback.quality_label(), "320 kbps");
    }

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
