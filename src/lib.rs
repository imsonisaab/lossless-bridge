//! lossless-core: native Rust replacement for the Spotify Lossless Bridge daemon.
//!
//! Same HTTP surface as `daemon.py` v2.4.0 on 127.0.0.1:19840, so the existing
//! Spicetify extension loads against it without a change. Three things are gone:
//! the per-resolve `openssl` subprocess (50-260 ms x2 per play), the
//! 143-237 ms audio-device probe that the old `do_status()` ran on every 600 ms
//! poll, and the JioSaavn/AAC tier. Output mode is detected off the request path.
//!
//! Every candidate the resolver can produce is lossless: the `fLaC` gate in
//! `stream::finalize` promotes a body only when its first four bytes are the
//! FLAC magic, so an AAC body can never be served as a `.flac` file. The
//! JioSaavn 320 tier still exists as a fallback (see `server.rs` / `jiosaavn.rs`),
//! gated by that magic check rather than by the decoder set.

pub mod harvester;
pub mod jiosaavn;
pub mod library;
pub mod monochrome;
pub mod player;
pub mod resolver;
pub mod output;
pub mod server;
pub mod stream;

use once_cell::sync::Lazy;

pub const VERSION: &str = "0.1.0";

pub const USER_AGENT: &str = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36";

/// Monochrome mirrors, refreshed hourly by `refresh_sources`.
pub static SOURCES: Lazy<Vec<String>> = Lazy::new(|| {
    vec!["https://tracks.monochrome.st".to_string()]
});

pub fn http_client() -> reqwest::Client {
    // A builder failure (TLS backend missing) must not abort the daemon:
    // panic = "abort" in Cargo.toml, and there is nothing to recover from
    // here, so fall back to the default client and keep serving.
    match reqwest::Client::builder()
        .user_agent(USER_AGENT)
        .pool_idle_timeout(std::time::Duration::from_secs(30))
        .build()
    {
        Ok(c) => c,
        Err(e) => {
            tracing::warn!("http client build failed ({e}); using default");
            reqwest::Client::new()
        }
    }
}

/// Re-read the mirror list the Python daemon cached in `sources.cache.json`.
pub fn refresh_sources(path: &str) -> Vec<String> {
    let Ok(text) = std::fs::read_to_string(path) else {
        return SOURCES.clone();
    };
    let Ok(data) = serde_json::from_str::<serde_json::Value>(&text) else {
        return SOURCES.clone();
    };
    let Some(arr) = data.get("sources").and_then(|s| s.as_array()) else {
        return SOURCES.clone();
    };
    let bases: Vec<String> = arr
        .iter()
        .filter_map(|s| s.get("base").and_then(|b| b.as_str()).map(String::from))
        .collect();
    if bases.is_empty() {
        SOURCES.clone()
    } else {
        bases
    }
}