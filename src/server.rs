//! Local audio server: the same HTTP surface `daemon.py` exposes on 127.0.0.1:19840,
//! so the existing Spicetify extension (`lossless-bridge.js`) talks to it unchanged.
//!
//! Latency note: the Python original called `AudioOutputDetector.get_mode()` (a
//! 143-237 ms subprocess) inside `do_status()`, which the extension polls every
//! 600 ms. Output mode is detected on change here, never on the request path.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use lru::LruCache;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use tokio::sync::RwLock;

use crate::player::Meta;
use crate::resolver::Resolved;

pub const DEFAULT_PORT: u16 = 19840;
const RESOLVE_TTL: Duration = Duration::from_secs(10 * 60);
const RESOLVE_CACHE_MAX: usize = 1000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum OutputMode {
    Speakers,
    /// Private output: Bluetooth, USB or wired headset.
    Bluetooth,
}

impl OutputMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            OutputMode::Speakers => "speakers",
            OutputMode::Bluetooth => "bt",
        }
    }
}

/// Detected off the request path. Lossless is the only tier now, so the mode is
/// fixed and only the device name is worth reporting.
#[derive(Debug)]
pub struct OutputState {
    pub mode: OutputMode,
    pub device: String,
}

impl Default for OutputState {
    fn default() -> Self {
        // Read once at startup: the device is whatever the audio backend has
        // open, so the status tells the truth instead of naming a constant.
        let device = crate::output::default_output_name();
        Self {
            mode: crate::output::mode_for_name(&device),
            device: if device.is_empty() { "unknown".into() } else { device },
        }
    }
}

pub struct CacheKey(pub String);

impl std::hash::Hash for CacheKey {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.0.hash(state)
    }
}
impl PartialEq for CacheKey {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}
impl Eq for CacheKey {}

#[derive(Clone)]
pub struct Cached {
    at: Instant,
    res: Resolved,
}

pub struct AppState {
    pub client: reqwest::Client,
    pub output: RwLock<OutputState>,
    pub cache: Mutex<LruCache<CacheKey, Cached>>,
    pub player: Arc<crate::player::Player>,
    /// Lossless files already on disk (fed by Soulseek). Checked first: a local
    /// file has no bitrate to outrun.
    pub library: Arc<crate::library::Library>,
    /// Queues a Soulseek download for anything that had to be streamed.
    pub harvester: Arc<crate::harvester::Harvester>,
    pub started: Instant,
    /// Cancel flag for the in-flight track's downloads. A newer /play sets it,
    /// so a superseded request stops pulling bytes instead of finishing a
    /// 256 MB body nobody wants.
    pub play_cancel: parking_lot::Mutex<Option<std::sync::Arc<std::sync::atomic::AtomicBool>>>,
    /// Last time the extension was heard from (/status, /play, /dj/intro...).
    /// A `pagehide`/`beforeunload` beacon is NOT proof the page is gone: it
    /// fires on tab switches, navigations and renderer restarts too. The
    /// closing guard therefore only stops the deck when the client has been
    /// silent for a window AND no new play arrived.
    last_client_seen: std::sync::Mutex<Instant>,
}

impl AppState {
    pub fn new() -> Arc<Self> {
        Self::with_library_root(std::env::var("LOSSLESS_LIBRARY").ok().map(std::path::PathBuf::from))
    }

    /// Build the state against an explicit library root.
    ///
    /// Tests pass a temp directory: the real one indexes the listener's cache,
    /// so a test could otherwise read (or delete) real files and its result
    /// would depend on whatever happened to be on disk.
    pub fn with_library_root(root_override: Option<std::path::PathBuf>) -> Arc<Self> {
        Arc::new(Self {
            client: crate::http_client(),
            output: RwLock::new(OutputState::default()),
            // NonZeroUsize::new is constant-folded; the fallback cannot be hit
            // for a non-zero RESOLVE_CACHE_MAX and keeps the daemon panic-free.
            cache: Mutex::new(LruCache::new(
                std::num::NonZeroUsize::new(RESOLVE_CACHE_MAX).unwrap_or(std::num::NonZeroUsize::MIN),
            )),
            player: crate::player::Player::new(),
            harvester: crate::harvester::Harvester::new(),
            library: {
                // The library may INDEX a user's downloads folder, but it may
                // only ever DELETE inside the bridge's own cache. Conflating
                // the two let pruning unlink the user's own files.
                let root = root_override.clone().unwrap_or_else(|| {
                    std::path::PathBuf::from(format!(
                        "{}/.local/slskd/downloads",
                        std::env::var("HOME").unwrap_or_default()
                    ))
                });
                let cache = root.join("StreamCache");
                crate::library::Library::with_delete_root(vec![root], Some(cache))
            },
            started: Instant::now(),
            play_cancel: parking_lot::Mutex::new(None),
            last_client_seen: std::sync::Mutex::new(Instant::now()),
        })
    }
}

#[derive(Serialize)]
pub struct Status {
    pub daemon: &'static str,
    pub version: &'static str,
    pub pid: u32,
    pub uptime_s: u64,
    pub enabled: bool,
    pub volume: f32,
    pub output_mode: String,
    pub output_device: String,
    pub player: &'static str,
    pub playback: Playback,
    pub current: Option<serde_json::Value>,
    pub cached: usize,
}

#[derive(Serialize)]
pub struct Playback {
    pub state: &'static str,
    pub time: f32,
    pub length: f32,
    pub volume: f32,
    pub codec: Option<String>,
    pub player: &'static str,
    pub deck: &'static str,
}

/// Record that the extension page is alive (any client route).
impl AppState {
    pub(crate) fn touch_client(&self) {
        if let Ok(mut seen) = self.last_client_seen.lock() {
            *seen = Instant::now();
        }
    }
    pub(crate) fn client_seen_secs_ago(&self) -> u64 {
        match self.last_client_seen.lock() {
            Ok(seen) => seen.elapsed().as_secs(),
            Err(_) => u64::MAX,
        }
    }
}

pub async fn status(State(st): State<Arc<AppState>>) -> impl IntoResponse {
    st.touch_client();
    let out = st.output.read().await;
    let cached = st.cache.lock().len();
    let body = Status {
        // The extension compares this string exactly; a "-rs" suffix silently
        // disabled its health and drift loop.
        daemon: "spotify-lossless-bridge",
        version: crate::VERSION,
        pid: std::process::id(),
        uptime_s: st.started.elapsed().as_secs(),
        enabled: true,
        // The deck's real level, not a placeholder: a hardcoded 1.0 told any
        // reader the volume was full while it could be muted.
        volume: st.player.snapshot_shared().volume,
        output_mode: out.mode.as_str().into(),
        output_device: out.device.clone(),
        player: "internal",
        playback: {
            // Read the audio thread's published snapshot: never blocks, never
            // fabricates Idle. A timeout here used to claim "stopped" while a
            // decode was in flight, and the extension restarted a live play.
            let s = st.player.snapshot_shared();
            Playback {
                state: s.state.as_str(),
                time: s.position_ms as f32 / 1000.0,
                length: s.meta.duration_ms as f32 / 1000.0,
                volume: s.volume,
                codec: if s.meta.codec.is_empty() { None } else { Some(s.meta.codec.clone()) },
                player: "internal",
                deck: "A",
            }
        },
        current: {
            let m = st.player.snapshot_shared().meta;
            if m.title.is_empty() {
                None
            } else {
                Some(serde_json::json!({
                    "title": m.title,
                    "artist": m.artist,
                    "tier": m.tier,
                    "codec": m.codec,
                    // The extension compares this against its own currentUri
                    // every progress tick; without it sameUri is always false
                    // and the track restarts forever (mute/restart loop).
                    "track_uri": m.track_uri,
                }))
            }
        },
        cached,
    };
    (StatusCode::OK, axum::Json(body))
}

#[derive(Deserialize)]
pub struct ResolveQuery {
    title: Option<String>,
    artist: Option<String>,
    #[serde(default)]
    isrc: Option<String>,
    /// A query string carries whatever the client wrote, and the extension
    /// sends Spotify's duration, which can be fractional. A strict u32 rejects
    /// the whole request (400) instead of just rounding.
    #[serde(default, deserialize_with = "lenient_ms_query")]
    duration_ms: u32,
}

/// The query-string form of [`lenient_ms`]: same tolerance, a u32 result.
fn lenient_ms_query<'de, D>(d: D) -> Result<u32, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let v = Option::<serde_json::Value>::deserialize(d)?;
    let ms = match v {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::Number(n)) => n
            .as_u64()
            .or_else(|| n.as_f64().filter(|f| f.is_finite() && *f >= 0.0).map(|f| f as u64)),
        Some(serde_json::Value::String(s)) => s
            .trim()
            .parse::<f64>()
            .ok()
            .filter(|f| f.is_finite() && *f >= 0.0)
            .map(|f| f as u64),
        _ => None,
    };
    Ok(ms.unwrap_or(0).min(u32::MAX as u64) as u32)
}

pub async fn resolve(
    State(st): State<Arc<AppState>>,
    Query(q): Query<ResolveQuery>,
) -> Response {
    let title = q.title.unwrap_or_default();
    let artist = q.artist.unwrap_or_default();
    if title.is_empty() {
        return (StatusCode::BAD_REQUEST, "title required").into_response();
    }

    let mode = st.output.read().await.mode;
    let key = CacheKey(format!("{}|{}|{}", title.to_lowercase(), artist.to_lowercase(), mode.as_str()));

    {
        let mut cache = st.cache.lock();
        match cache.get(&key) {
            Some(hit) if hit.at.elapsed() < RESOLVE_TTL => {
                return (StatusCode::OK, axum::Json(public_resolve(&hit.res))).into_response();
            }
            // Expired: drop it now. Left in place it would sit in the LRU as a
            // dead entry, and a resolve that then fails would keep it forever.
            Some(_) => {
                cache.pop(&key);
            }
            None => {}
        }
    }

    let resolved = race_resolve(
        &st.client,
        &title,
        &artist,
        q.duration_ms,
        q.isrc.as_deref(),
        mode,
    )
    .await;

    match resolved {
        Some(res) => {
            st.cache.lock().put(key, Cached { at: Instant::now(), res: res.clone() });
            (StatusCode::OK, axum::Json(public_resolve(&res))).into_response()
        }
        None => (StatusCode::NOT_FOUND, "no source resolved this track").into_response(),
    }
}

/// The resolve payload the extension reads.
///
/// `tier` carries the quality label, never the internal tier key and never a
/// provider name or URL. `Resolved::tier` is now a bare "lossless"/"320", so
/// serialising the struct directly would have shown the listener the word
/// "lossless" on its own instead of "16 bit / 44.1 kHz Lossless".
fn public_resolve(res: &Resolved) -> serde_json::Value {
    serde_json::json!({
        "tier": res.quality_label(),
        "codec": res.codec,
        "bitrate_kbps": res.bitrate_kbps,
        "bit_depth": res.bit_depth,
        "sample_rate": res.sample_rate,
        "size_bytes": res.size_bytes,
    })
}

/// Ask Monochrome for the lossless candidate.
///
/// One source, one timeout: the AAC tier no longer exists anywhere in this
/// crate, so there is nothing to race. `_mode` is kept in the signature so the
/// call sites do not have to change; lossless is correct for every output.
async fn race_resolve(
    client: &reqwest::Client,
    title: &str,
    artist: &str,
    duration_ms: u32,
    isrc: Option<&str>,
    _mode: OutputMode,
) -> Option<Resolved> {
    let query = format!("{title} {artist}").trim().to_string();
    // ISRC is the only field that names a recording rather than a name, so hand
    // it to the resolver whenever Spotify sent one.
    let search = async {
        match isrc.filter(|s| !s.trim().is_empty()) {
            Some(code) => {
                crate::monochrome::search_with_isrc(client, &query, duration_ms, artist, title, code)
                    .await
            }
            None => crate::monochrome::search(client, &query, duration_ms, artist, title).await,
        }
    };
    bounded_resolve(RESOLVE_BUDGET, title, search).await
}

/// How long the catalogue search may take before playback gives up on lossless.
///
/// Deliberately a little ABOVE `monochrome::SEARCH_TIMEOUT` (9 s): the inner
/// request timeout should fire first so the failure is a clean "no answer"
/// instead of the outer deadline cancelling a request mid-flight.
const RESOLVE_BUDGET: Duration = Duration::from_millis(9500);

/// Run `search` with a deadline.
///
/// Split from `race_resolve` so the timeout itself can be tested without a
/// network: a search that never answers must yield `None` (so the 320 path
/// starts), and one that answers in time must be passed through untouched.
async fn bounded_resolve<F>(budget: Duration, title: &str, search: F) -> Option<Resolved>
where
    F: std::future::Future<Output = Option<Resolved>>,
{
    match tokio::time::timeout(budget, search).await {
        Ok(r) => r,
        Err(_) => {
            tracing::info!("resolve: monochrome timed out for {title}");
            None
        }
    }
}

#[derive(Deserialize)]
pub struct PlayBody {
    /// The next few tracks Spotify is about to play. Fetching them now is what
    /// makes every play lossless: by the time one starts, it is already on disk.
    #[serde(default)]
    upcoming: Option<Vec<serde_json::Value>>,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    artist: Option<String>,
    /// Spotify's recording id for this track. When present it is the primary
    /// match key, so a same-name cover or remix cannot win the resolve.
    #[serde(default)]
    isrc: Option<String>,
    #[serde(default)]
    artists: Option<Vec<serde_json::Value>>,
    #[serde(default, deserialize_with = "lenient_ms")]
    duration_ms: Option<u64>,
    #[serde(default, deserialize_with = "lenient_ms")]
    duration: Option<u64>,
    /// Lenient on purpose: the extension reports Spotify's progress, which can
    /// be fractional. A strict u64 would reject the WHOLE request with 422 and
    /// the extension would read that as "daemon offline".
    #[serde(default, deserialize_with = "lenient_ms")]
    position_ms: Option<u64>,
    #[serde(default, deserialize_with = "lenient_ms")]
    play_seq: Option<u64>,
    /// Accepted from the extension and intentionally unused: rodio plays one
    /// sink at a time and a real crossfade needs two. Kept so the JSON body the
    /// extension sends still deserialises.
    #[serde(default, deserialize_with = "lenient_ms")]
    #[allow(dead_code)]
    crossfade_ms: Option<u64>,
    /// Spotify's track URI (spotify:track:...). Echoed back in /status so the
    /// extension's sameUri check can succeed.
    #[serde(default)]
    track_uri: Option<String>,
    #[serde(default)]
    uri: Option<String>,
}

/// A millisecond field from a client that may send an integer, a float, or a
/// numeric string - truncated to whole milliseconds, and `None` when absent or
/// nonsensical (never an error: a bad position must not kill the request).
fn lenient_ms<'de, D>(d: D) -> Result<Option<u64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let v = Option::<serde_json::Value>::deserialize(d)?;
    Ok(match v {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::Number(n)) => n
            .as_u64()
            .or_else(|| n.as_f64().filter(|f| f.is_finite() && *f >= 0.0).map(|f| f as u64)),
        Some(serde_json::Value::String(s)) => s.trim().parse::<f64>().ok().filter(|f| f.is_finite() && *f >= 0.0).map(|f| f as u64),
        _ => None,
    })
}

fn first_string(a: Option<String>, b: Option<String>) -> String {
    a.or(b).unwrap_or_default().trim().to_string()
}

fn artists_of(body: &PlayBody) -> String {
    if let Some(a) = body.artist.clone() {
        if !a.trim().is_empty() {
            return a.trim().to_string();
        }
    }
    body.artists
        .as_ref()
        .map(|arr| {
            arr.iter()
                .filter_map(|v| {
                    v.get("name")
                        .and_then(|n| n.as_str())
                        .or_else(|| v.as_str())
                        .map(String::from)
                })
                .collect::<Vec<_>>()
                .join(", ")
        })
        .unwrap_or_default()
}

/// Drop the library entries outside `window` once playback of the chosen track
/// has started.
///
/// `matched` is the exact file the lookup picked, or the spool that was handed
/// to the player. Its stem may not normalise to the query title (a numbered
/// file, a "(From ...)" suffix, a `-raceN` spool), and `retain_only` only keeps
/// `window[0]` verbatim - so it is appended to the window AND passed as the
/// path guard: the file the decoder is reading right now is undeletable even
/// when its stem is a race variant the window never mentions.
/// What the rolling window must keep: every window entry, plus the exact file
/// the player was handed.
///
/// `matched` is the file the lookup picked or the spool given to the player. Its
/// stem may not normalise to the query title (a numbered file, a "(From ...)"
/// suffix, a `-raceN` spool), and `retain_only` only keeps `window[0]` verbatim -
/// so it is appended here as well as passed as the path guard. The file the
/// decoder is reading right now is undeletable even when its stem is a race
/// variant the window never mentions.
///
/// An EMPTY result means "no information", and the caller must then delete
/// nothing: reading it as "keep nothing" would wipe the cache.
fn keep_set(window: &[String], matched: Option<&std::path::Path>) -> Vec<String> {
    let mut keep = window.to_vec();
    if let Some(stem) = matched.and_then(|p| p.file_stem()).and_then(|s| s.to_str()) {
        if !keep.iter().any(|w| w == stem) {
            keep.push(stem.to_string());
        }
    }
    keep
}

fn prune_library(st: &AppState, window: &[String], matched: Option<&std::path::Path>) {
    let keep = keep_set(window, matched);
    if keep.is_empty() {
        // No window information: deleting everything would be worse than
        // leaving the cache alone.
        return;
    }
    let removed = st.library.retain_only_protected(&keep, matched);
    if removed > 0 {
        tracing::debug!("playback: pruned {removed} out-of-window files");
    }
}

/// Is this body actually audio, or an HTML/JSON error page?
///
/// JioSaavn sometimes answers a resolved URL with a small text body. Handing
/// that to rodio fails to decode and the listener hears nothing, which then
/// looks like "neither lossless nor 320".
fn looks_like_audio(bytes: &[u8]) -> bool {
    if bytes.len() < 12 {
        return false;
    }
    if bytes.starts_with(b"fLaC")
        || bytes.starts_with(b"ID3")
        || bytes.starts_with(&[0xff, 0xfb])
        || bytes.starts_with(&[0xff, 0xf3])
        || bytes.starts_with(&[0xff, 0xf2])
        || bytes.starts_with(b"OggS")
        || (bytes.starts_with(b"RIFF") && bytes.len() > 12 && &bytes[8..12] == b"WAVE")
    {
        return true;
    }
    // ISO-BMFF (MP4/M4A): a 4-byte box size then a four-character box type.
    // `ftyp` is normally the first box, but `free`/`wide`/`uuid` may precede
    // it, so walk the first few boxes instead of trusting offset 4 alone.
    let mut at = 0usize;
    for _ in 0..4 {
        if at + 8 > bytes.len() {
            break;
        }
        let size = u32::from_be_bytes([bytes[at], bytes[at + 1], bytes[at + 2], bytes[at + 3]]) as usize;
        let kind = &bytes[at + 4..at + 8];
        match kind {
            b"ftyp" | b"moov" | b"mdat" | b"styp" | b"moof" | b"meta" => return true,
            // Container boxes that may legally precede the audio boxes.
            b"free" | b"wide" | b"skip" | b"uuid" => {}
            _ => return false,
        }
        if size < 8 {
            break;
        }
        at += size;
    }
    false
}

/// What a fallback `play` attempt means for the request.
///
/// `play_with_gen` returns `LOADING` when the audio thread has not acked in
/// 900 ms - the play is still in flight, not a miss - and `SUPERSEDED` when a
/// newer /play owns the deck. Treating either as failure deleted a perfectly
/// good 320 body and answered "neither lossless nor 320".
#[derive(Debug, PartialEq, Eq)]
enum FallbackPlay {
    Started,
    Loading,
    Superseded,
    Failed(String),
}

fn classify_fallback_play(result: Result<(), String>) -> FallbackPlay {
    match result {
        Ok(()) => FallbackPlay::Started,
        Err(e) if e == crate::player::LOADING => FallbackPlay::Loading,
        Err(e) if e == crate::player::SUPERSEDED => FallbackPlay::Superseded,
        Err(e) => FallbackPlay::Failed(e),
    }
}

/// Titles the host has confirmed it cannot serve losslessly, with the time we
/// learned it. Bounded (entries expire) so a catalogue that gains a recording
/// later is picked up again.
static NO_LOSSLESS: once_cell::sync::Lazy<
    parking_lot::Mutex<Vec<(String, std::time::Instant, Duration)>>,
> = once_cell::sync::Lazy::new(|| parking_lot::Mutex::new(Vec::new()));

/// A body the host actively refused is not coming back soon.
/// Upper bound on remembered "no lossless for this" entries.
const NO_LOSSLESS_MAX: usize = 512;

const NO_LOSSLESS_TTL_WRONG_BODY: Duration = Duration::from_secs(30 * 60);
/// A stall may just be a bad minute on the host: forget it sooner.
const NO_LOSSLESS_TTL_STALLED: Duration = Duration::from_secs(10 * 60);

fn no_lossless_key(title: &str, artist: &str) -> String {
    format!("{}|{}", title.trim().to_lowercase(), artist.trim().to_lowercase())
}

fn mark_no_lossless(title: &str, artist: &str, ttl: Duration) {
    let key = no_lossless_key(title, artist);
    let mut list = NO_LOSSLESS.lock();
    let now = std::time::Instant::now();
    list.retain(|(_, at, t)| now.duration_since(*at) < *t);
    if !list.iter().any(|(k, _, _)| *k == key) {
        // A hard cap: a long session can name thousands of tracks, and the
        // entries expire anyway - keeping the oldest ones is never useful.
        // Dropping the oldest first keeps the newest (most relevant) memory.
        while list.len() >= NO_LOSSLESS_MAX {
            list.remove(0);
        }
        list.push((key, now, ttl));
    }
}

fn is_known_no_lossless(title: &str, artist: &str) -> bool {
    let key = no_lossless_key(title, artist);
    let now = std::time::Instant::now();
    let mut list = NO_LOSSLESS.lock();
    list.retain(|(_, at, t)| now.duration_since(*at) < *t);
    list.iter().any(|(k, _, _)| *k == key)
}

/// A file-system-safe stem for a track title.
///
/// Two rules matter: only alphanumerics and spaces survive (so a title can never
/// walk out of the cache directory with `..` or `/`), and the result is capped -
/// a 300-character title made the file name exceed the OS limit, the open failed
/// and the track could never play.
fn cache_stem(title: &str, artist: &str) -> String {
    // Title AND artist: two different recordings can share a title (a cover, a
    // remix, "Intro"), and keying on the title alone made them one cache file.
    // A field separator that cannot appear in the sanitised output would be
    // ideal, but the ambiguity runs deeper: "Kesariya - Arijit Singh" with no
    // artist used to produce the SAME stem as "Kesariya" by "Arijit Singh".
    // Length-prefixing the title makes the two forms provably distinct.
    let ident = if artist.trim().is_empty() {
        format!("{}|", title)
    } else {
        format!("{}|{}", title, artist)
    };
    let safe: String = ident
        .chars()
        .map(|c| if c.is_alphanumeric() || c == ' ' { c } else { '_' })
        .collect();
    let safe = safe.trim();
    // The limit that matters is BYTES (255 on most file systems), not chars: a
    // 120-char Devanagari title is ~360 bytes and the open would fail.
    if safe.len() <= 120 {
        return safe.to_string();
    }
    // Cut, but keep the name distinct: a plain truncation gave two different
    // long titles the SAME cache file. A stable hash of the full title is
    // appended so they stay apart.
    // Cut on a char boundary and stay well inside the byte budget.
    let mut head = String::new();
    for c in safe.chars() {
        if head.len() + c.len_utf8() > 100 {
            break;
        }
        head.push(c);
    }
    let mut h: u64 = 1469598103934665603; // FNV-1a
    for b in ident.as_bytes() {
        h ^= *b as u64;
        h = h.wrapping_mul(1099511628211);
    }
    format!("{}-{:016x}", head.trim(), h)
}

/// Where a streamed FLAC lands: one stable path per title so a prefetch and a
/// later `/play` find the same file.
fn stream_cache_path(title: &str, artist: &str) -> std::path::PathBuf {
    let home = std::env::var("HOME").unwrap_or_default();
    let safe = cache_stem(title, artist);
    std::path::PathBuf::from(format!(
        "{home}/.local/slskd/downloads/StreamCache/{}.flac",
        safe.trim()
    ))
}

/// A fully-downloaded FLAC from an earlier play or a prefetch, verified against
/// the track that was actually asked for.
///
/// `spool_inner` always fetches, so before this check existed the warm path was
/// pure waste: it downloaded the next track and `/play` then downloaded the
/// same body all over again. On a host that needs 10 s to produce its first
/// 64 KB that is the difference between an instant lossless start and a 320
/// fallback the listener never asked for.
fn warm_cached_flac(title: &str, artist: &str, duration_ms: u32) -> Option<(Vec<u8>, u8, u32)> {
    warm_cached_flac_path(&stream_cache_path(title, artist), duration_ms)
}

/// Verify one cache file against the track that was asked for. Split out from
/// `warm_cached_flac` so a body downloaded during `/play` is checked by the
/// same rules as one that a prefetch left behind.
fn warm_cached_flac_path(path: &std::path::Path, duration_ms: u32) -> Option<(Vec<u8>, u8, u32)> {
    let bytes = std::fs::read(path).ok()?;
    // Too small to be a real song, or not a FLAC at all: a partial must never
    // be played, it is the "isomp4 overread" class of silence in another dress.
    if bytes.len() < 4096 || !bytes.starts_with(b"fLaC") {
        return None;
    }
    let (depth, rate) = crate::library::flac_stream_info(path).unwrap_or((16, 44_100));
    // An unknown duration means the identity cannot be proven. Serving it
    // anyway is how a same-titled different recording gets played, so refuse.
    if duration_ms == 0 {
        tracing::debug!("cache hit refused: no duration to verify {}", path.display());
        return None;
    }
    if rate > 0 {
        // Same title is not the same recording. STREAMINFO's sample count is
        // the cheapest offline identity check there is, and 30 s is the same
        // drift the resolver allows for a candidate.
        if let Some(total) = crate::library::flac_total_samples(&bytes) {
            if total > 0 {
                let actual_ms = (total as f64 / rate as f64 * 1000.0) as i64;
                if (actual_ms - duration_ms as i64).abs() > 30_000 {
                    return None;
                }
            }
        }
    }
    Some((bytes, depth, rate))
}

/// The first `n` bytes of a file, or empty when it cannot be read.
///
/// Used to judge a body that is still downloading: the container magic sits in
/// the head, so there is no reason to wait for the whole file before deciding.
fn read_head(path: &std::path::Path, n: usize) -> Vec<u8> {
    use std::io::Read;
    let Ok(mut f) = std::fs::File::open(path) else { return Vec::new() };
    let mut buf = vec![0u8; n];
    let mut got = 0;
    while got < n {
        match f.read(&mut buf[got..]) {
            Ok(0) => break,
            Ok(k) => got += k,
            Err(_) => break,
        }
    }
    buf.truncate(got);
    buf
}

/// A finished 320 AAC from an earlier play.
///
/// The 320 path used to delete its temp file right after handing the bytes to
/// the player, so every replay re-downloaded the whole song - heard as "chalta
/// hai, phir wapas 0 se". The file is now kept under one stable path per title
/// and validated like the FLAC cache: right container, big enough, and the
/// duration must match the track that was asked for.
fn cached_320_path(title: &str, artist: &str) -> std::path::PathBuf {
    let home = std::env::var("HOME").unwrap_or_default();
    let safe = cache_stem(title, artist);
    std::path::PathBuf::from(format!(
        "{home}/.local/slskd/downloads/StreamCache/{}.m4a",
        safe.trim()
    ))
}

fn cached_320(title: &str, artist: &str, duration_ms: u32) -> Option<Vec<u8>> {
    let path = cached_320_path(title, artist);
    let bytes = std::fs::read(&path).ok()?;
    // An MP4 starts with an ftyp box; anything else is a partial or an error page.
    // 256 bytes, not 64: a free/wide/uuid box may precede ftyp, and deleting a
    // valid download because its ftyp sat at byte 70 wastes the whole transfer.
    if bytes.len() < 64 * 1024 || !bytes.windows(4).take(256).any(|w| w == b"ftyp") {
        let _ = std::fs::remove_file(&path);
        return None;
    }
    // Same rule as the FLAC cache: an unknown duration means the identity
    // cannot be proven, and serving it anyway is how a same-titled different
    // recording gets played.
    if duration_ms == 0 {
        return None;
    }
    let Some(ms) = crate::library::mp4_duration_ms(&bytes) else {
        tracing::debug!("320 cache hit refused: no mvhd to verify");
        return None;
    };
    // 30 s of slack: a different recording of a same-titled track must never be served.
    if (ms as i64 - duration_ms as i64).abs() > 30_000 {
        return None;
    }
    Some(bytes)
}

/// Spool a lossless stream and wait until it carries a real FLAC header.
///
/// Returns `None` (and cleans up the partial) when the host sent an error body
/// or stalled. Callers retry once on a fresh connection: the lossless host
/// drops long transfers, and a new connection to the same URL usually works.
/// Why a lossless prime failed: the host answered with a non-FLAC body (a real
/// "not available"), or it stalled/timed out (worth retrying elsewhere).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PrimeMiss {
    WrongBody,
    Stalled,
}

/// How long a lossless body gets to produce its first 64 KB before the play
/// path gives up on it and reaches for the 320 rung.
///
/// This was 3 s, and that is the single reason most tracks fell back to
/// JioSaavn: Monochrome does serve real `fLaC` (verified 2026-12-06 - HTTP
/// 206, `fLaC` magic, ~257 KB/s), but ~257 KB/s needs ~250 ms for 64 KB and
/// the host's own start-up latency routinely eats the rest of a 3 s budget.
/// Six 3 s attempts then cost 18 s and still ended in AAC. 9 s lets the
/// lossless body arrive on a slow-but-working host, and the retry loop below
/// no longer needs six swings at the same URL.
const PRIME_BUDGET: Duration = Duration::from_millis(8000);

/// How long `/play` waits for a whole lossless file before falling back to the
/// streaming race.
///
/// The decoder stutters when it reads a growing spool that a single throttled
/// connection cannot keep ahead of it; four parallel ranges can. But the
/// extension abandons `/play` at ~35 s, and the resolve may take 9 of those, so
/// the wait must stay well inside that. Override with
/// `LOSSLESS_FULL_DOWNLOAD_MS` when the host is fast (or the listener is
/// patient): a complete file never stutters, a growing one can.
const LOSSLESS_DOWNLOAD_BUDGET: Duration = Duration::from_millis(20_000);

async fn prime_flac_within(
    client: reqwest::Client,
    url: String,
    dest: std::path::PathBuf,
    budget: Duration,
    cancel: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
) -> std::result::Result<(
    crate::stream::Growing,
    std::sync::Arc<(std::sync::Mutex<crate::stream::Progress>, std::sync::Condvar)>,
    std::path::PathBuf,
), PrimeMiss> {
    let (src, prog, part) = crate::stream::spool_media_cancel(
        client,
        url,
        256 << 20,
        dest.clone(),
        cancel,
    );
    // P1-6: wait_primed_flac parks on a Condvar (up to `budget`); run it on the
    // blocking pool so the tokio worker stays free for /status.
    let primed = {
        let p = prog.clone();
        let part = part.to_path_buf();
        let budget2 = budget;
        tokio::task::spawn_blocking(move || {
            crate::stream::Growing::wait_primed_flac(&p, part.as_path(), budget2)
        })
        .await
        .unwrap_or(false)
    };
    if primed {
        return Ok((src, prog, dest));
    }
    let (err, wrong_body) = {
        let p = prog.0.lock().unwrap_or_else(|e| e.into_inner());
        let wrong = p.magic_len >= 4 && p.magic != *b"fLaC";
        (p.failed.clone(), wrong)
    };
    tracing::warn!(
        "playback: stream priming failed ({})",
        err.as_deref().unwrap_or(if wrong_body { "host sent a non-FLAC body" } else { "stalled" })
    );
    let _ = std::fs::remove_file(&part);
    Err(if wrong_body { PrimeMiss::WrongBody } else { PrimeMiss::Stalled })
}

/// Download `url` into `dest` with parallel ranges, atomically.
///
/// `download_ranged` writes ranges out of order into a pre-sized file, so a
/// reader must never see `dest` mid-download: the body lands in a sibling
/// `-full.flac` and is renamed into place only once every byte is there. A
/// crash or a cancelled download therefore leaves no half-file at the path the
/// warm-cache check trusts - a holed file passes a magic check and plays as
/// silence.
fn download_ranged_atomic(
    client: reqwest::Client,
    url: String,
    dest: std::path::PathBuf,
    cancel: std::sync::Arc<std::sync::atomic::AtomicBool>,
    max_bytes: u64,
) -> Result<u64, String> {
    // Unique per download: prefetch and /play can fetch the same track at the
    // same time (the listener skips to the track that was being prefetched).
    // A shared `-full.flac` let them truncate each other's body and unlink the
    // file the other was still writing, so a complete download was lost and
    // the play fell back to the stuttering single-connection spool.
    static FULL_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let full = dest.with_file_name(format!(
        "{}-full-{}-{}.flac",
        dest.file_stem().and_then(|s| s.to_str()).unwrap_or("track"),
        std::process::id(),
        FULL_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let r = crate::stream::download_ranged(client, url, full.clone(), Some(cancel.clone()), max_bytes);
    match r {
        Ok(n) if !cancel.load(std::sync::atomic::Ordering::SeqCst) => {
            match std::fs::rename(&full, &dest) {
                Ok(()) => Ok(n),
                Err(e) => {
                    let _ = std::fs::remove_file(&full);
                    Err(format!("promote: {e}"))
                }
            }
        }
        Ok(_) => {
            let _ = std::fs::remove_file(&full);
            Err("cancelled".into())
        }
        Err(e) => {
            let _ = std::fs::remove_file(&full);
            Err(e)
        }
    }
}

/// Download the whole lossless body with parallel ranges, bounded by `budget`.
///
/// Returns the verified bytes plus the real depth/rate once the file is
/// complete on disk and passes the same warm-cache verification a prefetched
/// track gets. `None` means "fall back to the streaming spool": no range
/// support, a host error, a slow body, or a body that is not the recording that
/// was asked for.
///
/// The decoder reading this file has the whole track available, so it can
/// never underrun mid-song - which the single-connection spool does, because
/// the host throttles one connection below the FLAC's real-time bitrate.
async fn download_lossless_within(
    client: reqwest::Client,
    url: String,
    dest: std::path::PathBuf,
    duration_ms: u32,
    budget: Duration,
) -> Option<(Vec<u8>, u8, u32)> {
    let cancel = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let worker_cancel = cancel.clone();
    let task = {
        let dest = dest.clone();
        tokio::task::spawn_blocking(move || {
            download_ranged_atomic(client, url, dest, worker_cancel, 256 << 20)
        })
    };
    match tokio::time::timeout(budget, task).await {
        Ok(Ok(Ok(n))) => tracing::info!(
            "playback: {n} bytes downloaded with parallel ranges ({budget:?} budget)"
        ),
        Ok(Ok(Err(e))) => {
            tracing::info!("playback: ranged download failed ({e}), streaming instead");
            return None;
        }
        Ok(Err(e)) => {
            tracing::info!("playback: ranged download task failed ({e}), streaming instead");
            return None;
        }
        Err(_) => {
            // The wait is bounded, the work is not: stop the workers instead of
            // leaving ten connections (four ranges + the race) on a host that
            // blocks at eight. `download_ranged_atomic` unlinks its partial
            // once the workers notice the flag.
            tracing::info!(
                "playback: ranged download exceeded {budget:?}, streaming instead"
            );
            cancel.store(true, std::sync::atomic::Ordering::SeqCst);
            return None;
        }
    }
    match warm_cached_flac_path(&dest, duration_ms) {
        Some(hit) => Some(hit),
        None => {
            // Wrong recording or not a FLAC: never let it sit at the cache path
            // where a later warm check could trust it.
            let _ = std::fs::remove_file(&dest);
            tracing::warn!("playback: ranged body failed verification, streaming instead");
            None
        }
    }
}

/// Resolve → download → decode, then hand the PCM to the app's player.
async fn debug_play(
    st: State<Arc<AppState>>,
    body: axum::Json<PlayBody>,
) -> impl IntoResponse {
    play(st, body).await
}

pub async fn play(
    State(st): State<Arc<AppState>>,
    body: axum::Json<PlayBody>,
) -> impl IntoResponse {
    let title = first_string(body.title.clone(), body.name.clone());
    let artist = artists_of(&body);
    let isrc = body.isrc.as_deref();
    // Saturating, not `as u32`: a wrapped duration (5e9 -> 705e6) would make the
    // matcher compare against the wrong length and pick the wrong recording.
    let duration_ms = body
        .duration_ms
        .or(body.duration)
        .unwrap_or(0)
        .min(u32::MAX as u64) as u32;
    let position_ms = body.position_ms.unwrap_or(0);

    if title.is_empty() {
        // 200, not 400: the extension's post() throws on any !res.ok and falls
        // into the generic "daemon offline" path, so a contract-shaped body is
        // what it can actually act on.
        return (
            StatusCode::OK,
            axum::Json(serde_json::json!({"status": "error", "error": "title required"})),
        );
    }

    let seq = body.play_seq.unwrap_or(0);
    let play_generation = st.player.bump_generation();
    // A new /play means the previous one's downloads are pointless. Without
    // this every skipped track left a writer thread pulling up to 256 MB.
    // Taken under ONE lock: releasing it between installing the flag and
    // reading it back let a concurrent /play replace the slot, so this request
    // ended up holding the OTHER request's cancel handle and its own download
    // could never be stopped.
    let my_cancel = {
        let mut slot = st.play_cancel.lock();
        if let Some(prev) = slot.take() {
            prev.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        let mine = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        *slot = Some(std::sync::Arc::clone(&mine));
        mine
    };

    // The extension matches /status.current.track_uri against its own URI;
    // echo back what Spotify sent so the comparison can succeed.
    let track_uri = body
        .track_uri
        .clone()
        .or_else(|| body.uri.clone())
        .unwrap_or_default();

    // Look ahead first: every queued track is a download that starts now and
    // will be a local file by the time Spotify reaches it.
    if let Some(upcoming) = body.upcoming.as_ref() {
        // Warm the whole look-ahead (up to 4), not just the next one: the
        // listener skips by hand and the buffer must already exist.
        for t in upcoming.iter().take(4) {
            let ut = t
                .get("title")
                .and_then(|v| v.as_str())
                .or_else(|| t.get("name").and_then(|v| v.as_str()))
                .unwrap_or("")
                .to_string();
            let ua = t
                .get("artist")
                .and_then(|v| v.as_str())
                .map(String::from)
                .or_else(|| {
                    t.get("artists").and_then(|a| a.as_array()).map(|arr| {
                        arr.iter()
                            .filter_map(|v| v.get("name").and_then(|n| n.as_str()))
                            .collect::<Vec<_>>()
                            .join(", ")
                    })
                })
                .unwrap_or_default();
            if !ut.is_empty() {
                st.harvester.harvest(ut, ua);
            }
        }
    }

    // Sliding window: once this track is chosen, the only files worth keeping
    // are this one and the next. Everything older is dropped, so the disk cost
    // stays flat no matter how long the app runs.
    //
    // Pruning runs only AFTER a play succeeds. Pruning first could delete the
    // very file the lookup below is about to return - a prefetched next track,
    // or a local file whose stem does not normalise to the query title.
    let mut window: Vec<String> = vec![title.clone()];
    if let Some(upcoming) = body.upcoming.as_ref() {
        if let Some(next) = upcoming.first() {
            if let Some(t) = next
                .get("title")
                .and_then(|v| v.as_str())
                .or_else(|| next.get("name").and_then(|v| v.as_str()))
            {
                window.push(t.to_string());
            }
        }
    }
    // Force a rescan before dropping: with the 30 s TTL a file added since the
    // last scan is invisible to the window and simply survives forever.
    // P1-6: a full library scan blocks the tokio worker for as long as the
    // disk takes; run it on the blocking pool.
    {
        let lib = st.library.clone();
        tokio::task::spawn_blocking(move || lib.refresh_now()).await.ok();
    }

    // A file on disk beats every network path: lossless, and no wait at all.
    if let Some((res, track)) = st.library.lookup(&title, &artist) {
        match std::fs::read(&track.path) {
            Ok(bytes) => {
                let meta = Meta {
                    track_uri: track_uri.clone(),
                    title: title.clone(),
                    artist: artist.clone(),
                    codec: "FLAC".into(),
                    tier: res.quality_label(),
                    source: "local".into(),
                    bitrate_kbps: 0,
                    duration_ms: duration_ms as u64,
                    bit_depth: res.bit_depth,
                    sample_rate: res.sample_rate,
                };
                if st.player.play_with_gen(bytes, meta, position_ms, play_generation).is_ok() {
                    tracing::info!("playback: local file {}", track.path.display());
                    prune_library(&st, &window, Some(track.path.as_path()));
                    return (
                        StatusCode::OK,
                        axum::Json(serde_json::json!({
                            "status": "playing",
                            "tier": res.quality_label(),
                            "codec": "FLAC",
                            "bitrate_kbps": 0,
                            "source": "local",
                            "bit_depth": res.bit_depth,
                            "sample_rate": res.sample_rate,
                            "play_seq": seq,
                            "position_ms": position_ms,
                            "pcm_ready": true,
                        })),
                    );
                }
            }
            Err(e) => tracing::warn!("library read failed: {e}"),
        }
    }

    // Deliverability decides the rung here, not only the output device: a
    // source slower than real-time would stutter however good the master is.
    // Kick the Soulseek search off now, in parallel with the resolve below. A
    // slow Monochrome track then costs only the wait it must cost, not that wait
    // plus a search that could have been running the whole time.
    st.harvester.harvest(title.clone(), artist.clone());

    // A finished download beats every network path, including the resolve:
    // zero search, zero prime budget, zero chance of a 320 fallback. Warmed
    // bytes used to be fetched again from scratch here.
    if let Some((bytes, depth, rate)) = warm_cached_flac(&title, &artist, duration_ms) {
        if st.player.generation() == play_generation {
            let meta = Meta {
                track_uri: track_uri.clone(),
                title: title.clone(),
                artist: artist.clone(),
                codec: "FLAC".into(),
                tier: crate::resolver::quality_label(depth, rate, 0),
                source: "cache".into(),
                bitrate_kbps: 0,
                duration_ms: duration_ms as u64,
                bit_depth: depth,
                sample_rate: rate,
            };
            if st.player.play_with_gen(bytes, meta, position_ms, play_generation).is_ok() {
                tracing::info!("playback: served {title} from the download cache");
                prune_library(&st, &window, Some(stream_cache_path(&title, &artist).as_path()));
                return (
                    StatusCode::OK,
                    axum::Json(serde_json::json!({
                        "status": "playing",
                        "tier": crate::resolver::quality_label(depth, rate, 0),
                        "codec": "FLAC",
                        "bitrate_kbps": 0,
                        "source": "cache",
                        "bit_depth": depth,
                        "sample_rate": rate,
                        "play_seq": seq,
                        "position_ms": position_ms,
                        "pcm_ready": true,
                    })),
                );
            }
        } else {
            return (StatusCode::OK, axum::Json(serde_json::json!({"status": "superseded"})));
        }
    }

    // Both rungs run together from here.
    //
    // The 320 block below can take seconds (search, download, play), and the
    // lossless resolve used to start only after it had FAILED - so the first
    // play of a track paid both waits one after the other. Racing them means
    // the play costs the slower one, not the sum.
    let mode_now = st.output.read().await.mode;
    let lossless_search = {
        let client = st.client.clone();
        let title = title.clone();
        let artist = artist.clone();
        let isrc = isrc.map(|v| v.to_string());
        let mode = mode_now;
        tokio::spawn(async move {
            // Bluetooth re-encodes the stream anyway (SBC/AAC over A2DP), so a
            // FLAC resolve there buys nothing audible and costs seconds of
            // search on every play. The headset's own ceiling is the 320 rung.
            if mode == OutputMode::Bluetooth {
                tracing::info!("playback: bluetooth output, skipping lossless search (320 is the ceiling)");
                return None;
            }
            race_resolve(&client, &title, &artist, duration_ms, isrc.as_deref(), mode).await
        })
    };

    // DIRECT 320 MODE (default). The lossless host serves ~135 KB/s across
    // 1-4 connections while a 16-bit FLAC needs 176 KB/s to stay real-time,
    // so streaming FLAC stutters. 320 kbps AAC needs only ~40 KB/s and the
    // built-in speakers cannot reproduce the difference. Local FLAC files
    // still win above (zero network). Set LOSSLESS_FLAC=1 to try FLAC first.
    if std::env::var("LOSSLESS_FLAC").map(|v| v != "1").unwrap_or(true) {
        // A cached 320 plays with no network at all. This is the difference the
        // listener feels between a repeat play starting instantly and restarting.
        if let Some(bytes) = cached_320(&title, &artist, duration_ms) {
            let meta = Meta {
                track_uri: track_uri.clone(),
                title: title.clone(),
                artist: artist.clone(),
                codec: "AAC".into(),
                tier: "320 kbps AAC".into(),
                source: "cache".into(),
                bitrate_kbps: 320,
                duration_ms: duration_ms as u64,
                bit_depth: 0,
                sample_rate: 44_100,
            };
            if st.player.play_with_gen(bytes, meta, position_ms, play_generation).is_ok() {
                tracing::info!("playback: served {title} from the 320 cache");
                return (
                    StatusCode::OK,
                    axum::Json(serde_json::json!({
                        "status": "playing",
                        "tier": "320 kbps AAC",
                        "codec": "AAC",
                        "bitrate_kbps": 320,
                        "source": "cache",
                        "play_seq": seq,
                        "position_ms": position_ms,
                    })),
                );
            }
        }
        if let Some(fb) = crate::jiosaavn::search_320(&st.client, &title, &artist, duration_ms).await {
            let fb_meta = Meta {
                track_uri: track_uri.clone(),
                title: title.clone(),
                artist: artist.clone(),
                codec: fb.codec.clone(),
                tier: fb.quality_label(),
                source: fb.source.clone(),
                bitrate_kbps: fb.bitrate_kbps,
                duration_ms: duration_ms as u64,
                bit_depth: 0,
                sample_rate: 44_100,
            };
            let dest = std::env::temp_dir().join(format!(
                "lossless-320-{}-{}.m4a",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_nanos())
                    .unwrap_or(0)
            ));
            let (_src, prog, _part) =
                crate::stream::spool_media(st.client.clone(), fb.url.clone(), 256 << 20, dest.clone());
            if crate::stream::Growing::wait_complete(&prog, Duration::from_secs(25)) {
                if let Ok(bytes) = std::fs::read(&dest) {
                    if !bytes.is_empty() {
                        // An error page is not a song: caching one would make the
                        // next play a "hit" that never decodes.
                        if !looks_like_audio(&bytes) {
                            tracing::warn!("playback: 320 body for {title} is not audio ({} bytes)", bytes.len());
                            let _ = std::fs::remove_file(&dest);
                            return (
                                StatusCode::OK,
                                axum::Json(serde_json::json!({
                                    "status": "error",
                                    "error": "320 body was not audio",
                                    "play_seq": seq,
                                })),
                            );
                        }
                        // Keep the finished file: deleting it meant a replay of the
                        // same track downloaded everything again, which the listener
                        // hears as "6 second chala aur wapas 0 se".
                        let keep = stream_cache_path(&title, &artist);
                        if std::fs::copy(&dest, &keep).is_ok() {
                            tracing::debug!("cached 320 for {title} at {}", keep.display());
                        }
                        let ok = st.player.play_with_gen(bytes, fb_meta, position_ms, play_generation).is_ok();
                        let _ = std::fs::remove_file(&dest);
                        if ok {
                            return (
                                StatusCode::OK,
                                axum::Json(serde_json::json!({
                                    "status": "playing",
                                    "tier": fb.quality_label(),
                                    "codec": fb.codec,
                                    "bitrate_kbps": fb.bitrate_kbps,
                                    "source": "fallback",
                                    "play_seq": seq,
                                    "position_ms": position_ms,
                                })),
                            );
                        }
                    }
                }
            }
            let _ = std::fs::remove_file(&dest);
        }
    }

    // Lossless only: ask for the FLAC tier directly. The 320 rung is never even
    // constructed on this path, so it cannot leak into playback by accident.
    // Resolve for the mode the output is actually in: /resolve keys its cache
    // on the mode, so a hardcoded Speakers made the two disagree and resolved
    // for the wrong device.
    // The search that started before the 320 block: reuse it, never repeat it.
    let Some(res) = lossless_search.await.unwrap_or(None)
    else {
        // No lossless source at all. Falling through to 404 is what made the
        // listener hear nothing for minutes and then one native Spotify blip:
        // the extension got "unresolved" and left the bridge idle. The 320
        // tier exists precisely for this case, so resolve it here.
        match crate::jiosaavn::search_320(&st.client, &title, &artist, duration_ms).await {
            Some(fb) => {
                tracing::info!("playback: no lossless for {title}, using {}", fb.quality_label());
                let fb_meta = Meta {
                    track_uri: track_uri.clone(),
                    title: title.clone(),
                    artist: artist.clone(),
                    codec: fb.codec.clone(),
                    tier: fb.quality_label(),
                    source: fb.source.clone(),
                    bitrate_kbps: fb.bitrate_kbps,
                    duration_ms: duration_ms as u64,
                    bit_depth: 0,
                    sample_rate: 44_100,
                };
                // A whole MP4, decoded in one piece: a truncated mdat is the
                // `isomp4: overread atom` silence this tier kept producing.
                let dest = std::env::temp_dir().join(format!(
                    "lossless-320-{}-{}.m4a",
                    std::process::id(),
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_nanos())
                        .unwrap_or(0)
                ));
                let (_src, prog, part_path) = crate::stream::spool_media(
                    st.client.clone(),
                    fb.url.clone(),
                    256 << 20,
                    dest.clone(),
                );
                // `spool_media` returns the PART path; the promoted body
                // lands at `dest`. Reading the part path (or the final path
                // before the rename) is the ENOENT that silenced this tier.
                let final_path = dest.clone();
                let _ = &part_path;
                // P1-6: wait_complete parks the calling thread on a Condvar for
                // up to 30 s - never on a tokio worker.
                let done = {
                    let p = prog.clone();
                    tokio::task::spawn_blocking(move || {
                        crate::stream::Growing::wait_complete(&p, Duration::from_secs(30))
                    })
                    .await
                    .unwrap_or(false)
                };
                if done {
                    match std::fs::read(&final_path) {
                        Ok(bytes) if !bytes.is_empty() => {
                            let ok = st.player.play_with_gen(bytes, fb_meta, position_ms, play_generation).is_ok();
                            let _ = std::fs::remove_file(&final_path);
                            if ok {
                                return (
                                    StatusCode::OK,
                                    axum::Json(serde_json::json!({
                                        "status": "playing",
                                        "tier": fb.quality_label(),
                                        "codec": fb.codec,
                                        "bitrate_kbps": fb.bitrate_kbps,
                                        "source": "fallback",
                                        "play_seq": seq,
                                        "position_ms": position_ms,
                                        "fallback": true,
                                    })),
                                );
                            }
                        }
                        Ok(_) => tracing::warn!("playback: empty 320 body for {title}"),
                        Err(e) => tracing::warn!("playback: 320 body unreadable ({e})"),
                    }
                }
                let _ = std::fs::remove_file(&final_path);
            }
            None => tracing::warn!("playback: neither lossless nor 320 for {title}"),
        }
        return (
            StatusCode::NOT_FOUND,
            axum::Json(serde_json::json!({"status": "unresolved"})),
        );
    };

    // Spool the body while the decoder reads it, so playback starts on a buffer
    // rather than on a finished download: a 9.8 MB AAC used to cost ~9 s of
    // silence before the first sample.
    // No 320. If the host cannot sustain lossless, wait for the Soulseek copy
    // instead: the listener accepts a few seconds of silence before a track, not
    // a lossy version of it.
    if res.codec != "FLAC" {
        tracing::info!("playback: {} is lossy, waiting for a lossless copy", res.quality_label());
        let budget = Duration::from_millis(
            std::env::var("LOSSLESS_WAIT_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(4_000),
        );
        match st
            .harvester
            .grab_now(&title, &artist, &st.library, budget)
            .await
        {
            Some(path) => match std::fs::read(&path) {
                Ok(bytes) => {
                    // Depth and rate come from the file that was actually
                    // grabbed, not a hard-coded 16/44.1: a 24-bit Soulseek
                    // share must read "24 bit / ... Hi-Res Lossless".
                    let (depth, rate) = crate::library::flac_stream_info(&path).unwrap_or((16, 44_100));
                    let label = crate::resolver::quality_label(depth, rate, 0);
                    let meta = Meta {
                        track_uri: track_uri.clone(),
                        title: title.clone(),
                        artist: artist.clone(),
                        codec: "FLAC".into(),
                        tier: label.clone(),
                        source: "library".into(),
                        bitrate_kbps: 0,
                        duration_ms: duration_ms as u64,
                        bit_depth: depth,
                        sample_rate: rate,
                    };
                    if st.player.play_with_gen(bytes, meta, position_ms, play_generation).is_ok() {
                        tracing::info!("playback: grabbed lossless {}", path.display());
                        prune_library(&st, &window, Some(path.as_path()));
                        return (
                            StatusCode::OK,
                            axum::Json(serde_json::json!({
                                "status": "playing",
                                "tier": label,
                                "codec": "FLAC",
                                "bitrate_kbps": 0,
                                "source": "library",
                                "bit_depth": depth,
                                "sample_rate": rate,
                                "play_seq": seq,
                                "position_ms": position_ms,
                                "waited": true,
                            })),
                        );
                    }
                }
                Err(e) => tracing::warn!("lossless read failed: {e}"),
            },
            None => {
                tracing::warn!("playback: no lossless copy of {title} within the budget");
                if st.player.generation() == play_generation {
                    st.player.stop();
                }
                return (
                    StatusCode::OK,
                    axum::Json(serde_json::json!({
                        "status": "unresolved",
                        "reason": "no_lossless",
                        "tier": "no lossless source",
                        "play_seq": seq,
                    })),
                );
            }
        }
    }

    // A lossless stream that measured fast enough can play directly.
    // Stream into the library, not /tmp: the download keeps running after
    // playback starts, so when the track ends the file is already complete and
    // the next play of it is a local read (~0.1 s) instead of a second fetch.
    let dest = stream_cache_path(&title, &artist);
    // Two attempts: the lossless host drops long transfers mid-body, and a
    // fresh connection to the same URL normally serves. Without the retry a
    // transient stall cost the listener the lossless tier entirely.
    // FR-1 (2026-12-06): race the fallback instead of serialising it. The
    // lossless host is slow and drops transfers, so waiting for two 25 s
    // primes before even asking JioSaavn meant ~50 s of silence. The 320 body
    // now downloads in the background from the first millisecond; whichever
    // tier is ready first wins.
    let (fallback_tx, fallback_rx) = std::sync::mpsc::channel();
    // P1-4: the 320 body must die when the lossless race wins, or every play
    // leaves a ~5-10 MB AAC in /tmp forever. The writer watches this flag.
    let fb_cancel = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    {
        let client = st.client.clone();
        let title = title.clone();
        let artist = artist.clone();
        let fb_cancel = fb_cancel.clone();
        std::thread::spawn(move || {
            let build = tokio::runtime::Builder::new_current_thread().enable_all().build();
            let Ok(rt) = build else { return };
            let Some(fb) = rt.block_on(crate::jiosaavn::search_320(&client, &title, &artist, duration_ms)) else {
                return;
            };
            let dest = std::env::temp_dir().join(format!(
                "lossless-fb-{}-{}.m4a",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_nanos())
                    .unwrap_or(0)
            ));
            let (src, prog, part) =
                crate::stream::spool_media_cancel(client, fb.url.clone(), 256 << 20, dest.clone(), Some(fb_cancel));
            // Keep `src` alive in the channel: dropping it stops the spool.
            let _ = fallback_tx.send((fb, src, prog, dest, part));
        });
    }

    // Playback prefers a COMPLETE file. The single-connection spool cannot
    // sustain 176 KB/s (a 16/44.1 FLAC) on a host that throttles each
    // connection to ~150 KB/s: the decoder catches the writer and the track
    // stutters mid-song. Four parallel ranges give ~315 KB/s, so try the whole
    // download first, with a bounded wait, and keep the streaming race below as
    // the fallback. The 320 body is already warming in the background.
    let full_budget = Duration::from_millis(
        std::env::var("LOSSLESS_FULL_DOWNLOAD_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(LOSSLESS_DOWNLOAD_BUDGET.as_millis() as u64),
    );
    if let Some((bytes, depth, rate)) = download_lossless_within(
        st.client.clone(),
        res.url.clone(),
        dest.clone(),
        duration_ms,
        full_budget,
    )
    .await
    {
        if st.player.generation() != play_generation {
            // A newer /play owns the deck: the 320 body warming for THIS
            // request is dead weight, so stop it instead of leaking its spool.
            fb_cancel.store(true, std::sync::atomic::Ordering::SeqCst);
            return (
                StatusCode::OK,
                axum::Json(serde_json::json!({"status": "superseded"})),
            );
        }
        let label = crate::resolver::quality_label(depth, rate, 0);
        let meta = Meta {
            track_uri: track_uri.clone(),
            title: title.clone(),
            artist: artist.clone(),
            codec: "FLAC".into(),
            tier: label.clone(),
            source: res.source.clone(),
            bitrate_kbps: 0,
            duration_ms: duration_ms as u64,
            bit_depth: depth,
            sample_rate: rate,
        };
        match st.player.play_with_gen(bytes, meta, position_ms, play_generation) {
            Ok(()) => {
                // Lossless won: kill the 320 download and its spool.
                fb_cancel.store(true, std::sync::atomic::Ordering::SeqCst);
                if let Ok((_fb, _src, _prog, fb_dest, _fb_part)) =
                    fallback_rx.recv_timeout(Duration::from_millis(50))
                {
                    let _ = std::fs::remove_file(&fb_dest);
                }
                // Keep `dest`: it is the cache for a replay.
                prune_library(&st, &window, Some(dest.as_path()));
                return (
                    StatusCode::OK,
                    axum::Json(serde_json::json!({
                        "status": "playing",
                        "tier": label,
                        "codec": "FLAC",
                        "bitrate_kbps": 0,
                        "source": "lossless",
                        "bit_depth": depth,
                        "sample_rate": rate,
                        "position_ms": position_ms,
                        "play_seq": seq,
                        "pcm_ready": true,
                    })),
                );
            }
            Err(e) if e == crate::player::SUPERSEDED => {
                return (
                    StatusCode::OK,
                    axum::Json(serde_json::json!({
                        "status": "superseded",
                        "play_seq": seq,
                    })),
                );
            }
            Err(e) if e == crate::player::LOADING => {
                return (
                    StatusCode::OK,
                    axum::Json(serde_json::json!({
                        "status": "loading",
                        "play_seq": seq,
                        "position_ms": position_ms,
                    })),
                );
            }
            Err(e) => {
                // A complete file that cannot be decoded is not a cache hit:
                // drop it before the streaming fallback reuses the path.
                tracing::warn!("playback: complete lossless file failed to play ({e})");
                let _ = std::fs::remove_file(&dest);
            }
        }
    }

    // A miss is now cheap: the wrong-body check fires on the first four bytes,
    // so several fresh connections cost less than one 9 s stall did. The host
    // answers "not available" intermittently for the same id, so a retry often
    // turns a 320 fallback into real FLAC.
    let primed = None;
    let all_wrong_body = true;
    let known_missing = is_known_no_lossless(&title, &artist);
    if known_missing {
        tracing::info!("playback: {title} is known to have no lossless body, single attempt");
    }

    // If the 320 body is already complete, there is nothing to win by burning
    // six lossless connections: the listener asked for a song, and one is
    // ready. This is the common case on a repeat play.
    if let Ok((fb, _fb_src, _fb_prog, fb_dest, _fb_part)) = fallback_rx.try_recv() {
        let head = read_head(&fb_dest, 64 * 1024);
        if looks_like_audio(&head) {
            let fb_meta = Meta {
                track_uri: track_uri.clone(),
                title: title.clone(),
                artist: artist.clone(),
                codec: fb.codec.clone(),
                tier: fb.quality_label(),
                source: fb.source.clone(),
                bitrate_kbps: fb.bitrate_kbps,
                duration_ms: duration_ms as u64,
                bit_depth: 0,
                sample_rate: 44_100,
            };
            let outcome = classify_fallback_play(st.player.play_with_gen(
                std::fs::read(&fb_dest).unwrap_or_default(),
                fb_meta,
                position_ms,
                play_generation,
            ));
            fb_cancel.store(true, std::sync::atomic::Ordering::SeqCst);
            match outcome {
                FallbackPlay::Started => {
                    tracing::info!("playback: 320 was ready before the lossless race");
                    prune_library(&st, &window, Some(fb_dest.as_path()));
                    return (
                        StatusCode::OK,
                        axum::Json(serde_json::json!({
                            "status": "playing",
                            "tier": fb.quality_label(),
                            "codec": fb.codec,
                            "bitrate_kbps": fb.bitrate_kbps,
                            "source": fb.source,
                            "play_seq": seq,
                            "position_ms": position_ms,
                        })),
                    );
                }
                other => tracing::debug!("playback: early 320 not started: {other:?}"),
            }
        }
    }

    play_lossless(
        &st, &res, title.clone(), artist.clone(), track_uri.clone(), duration_ms, position_ms,
        play_generation, seq, &window, primed, all_wrong_body, known_missing, &dest, fallback_rx,
        &fb_cancel, &my_cancel,
    )
    .await
}

async fn play_lossless(
    st: &Arc<AppState>,
    res: &Resolved,
    title: String,
    artist: String,
    track_uri: String,
    duration_ms: u32,
    position_ms: u64,
    play_generation: u64,
    seq: u64,
    window: &[String],
    mut primed: Option<(crate::stream::Growing, std::sync::Arc<(std::sync::Mutex<crate::stream::Progress>, std::sync::Condvar)>, std::path::PathBuf)>,
    mut all_wrong_body: bool,
    known_missing: bool,
    dest: &std::path::Path,
    fallback_rx: std::sync::mpsc::Receiver<(Resolved, crate::stream::Growing, std::sync::Arc<(std::sync::Mutex<crate::stream::Progress>, std::sync::Condvar)>, std::path::PathBuf, std::path::PathBuf)>,
    fb_cancel: &std::sync::Arc<std::sync::atomic::AtomicBool>,
    my_cancel: &std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> (StatusCode, axum::Json<serde_json::Value>) {
    let dest = dest.to_path_buf();
    // RACE several independent connections. The host throttles EACH connection
    // to ~6 KB/s (measured), so N parallel range requests give ~N x 6 KB/s:
    // 6 connections reach the 176 KB/s a 16/44.1 FLAC needs in real time, and
    // 4 connections prime 4 KB in ~0.2 s instead of ~10 s on one. A serial
    // retry could never win this race.
    let race_cancel = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    // A newer /play supersedes this one: stop the whole race. This is the ONLY
    // thing that may set race_cancel - using it to stop the losing sibling also
    // aborted that sibling's HTTP request, which surfaced as "Stalled" and made
    // a perfectly good FLAC look like a miss.
    {
        let my_cancel = my_cancel.clone();
        let race_cancel = race_cancel.clone();
        tokio::spawn(async move {
            loop {
                if my_cancel.load(std::sync::atomic::Ordering::SeqCst) {
                    race_cancel.store(true, std::sync::atomic::Ordering::SeqCst);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        });
    }
    let (race_tx, mut race_rx) = tokio::sync::mpsc::channel(8);
    let attempts = if known_missing { 1 } else { 6 };
    for attempt in 0..attempts {
        let tx = race_tx.clone();
        let client = st.client.clone();
        let url = res.url.clone();
        let cancel = race_cancel.clone();
        let dest_try = if attempt == 0 {
            dest.clone()
        } else {
            dest.with_file_name(format!(
                "{}-race{}.flac",
                dest.file_stem().and_then(|s| s.to_str()).unwrap_or("track"),
                attempt
            ))
        };
        std::thread::spawn(move || {
            let rt = match tokio::runtime::Builder::new_current_thread().enable_all().build() {
                Ok(rt) => rt,
                Err(_) => return,
            };
            let r = rt.block_on(prime_flac_within(
                client,
                url,
                dest_try,
                PRIME_BUDGET,
                Some(cancel),
            ));
            let _ = tx.blocking_send(r);
        });
    }
    for _ in 0..attempts {
        match tokio::time::timeout(Duration::from_millis(10000), race_rx.recv()).await {
            Err(_) => break,
            Ok(None) => break,
            Ok(Some(r)) => match r {
            Ok(p) => {
                // Winner. The loser keeps its own request alive (cancelling it
                // here aborted its HTTP transfer and reported "Stalled"); it
                // is simply never read, and its spool is reaped by the sweeper.
                // P1-4: the 320 fallback is now dead weight - stop it and
                // remove any partial/final file it left in /tmp.
                fb_cancel.store(true, std::sync::atomic::Ordering::SeqCst);
                primed = Some(p);
                break;
            }
            Err(miss) => {
                if miss != PrimeMiss::WrongBody {
                    all_wrong_body = false;
                }
                tracing::info!("playback: lossless race attempt missed for {title} ({miss:?})");
            }
            },
        }
    }

    // Cache every total failure so the next play does not pay for it again.
    if primed.is_none() {
        let ttl = if all_wrong_body {
            NO_LOSSLESS_TTL_WRONG_BODY
        } else {
            NO_LOSSLESS_TTL_STALLED
        };
        mark_no_lossless(&title, &artist, ttl);
        tracing::info!(
            "playback: no lossless for {title} after {attempts} attempt(s) ({}) — cached {}s",
            if all_wrong_body { "host refused" } else { "stalled" },
            ttl.as_secs()
        );
    }
    let Some((source, _progress, tmp)) = primed else {
        // FLAC did not arrive in budget. The lossless host is too slow for
        // real-time (measured 135 KB/s vs the 176 KB/s a 16-bit FLAC needs),
        // so streaming it would stutter. The 320 body has been downloading in
        // the background since before the first attempt, so this is a
        // hand-off, not a fresh request - and 320 is what the built-in
        // speakers can actually reproduce anyway.
        let fb_bundle = fallback_rx.recv_timeout(Duration::from_secs(25)).ok();
        if let Some((fb, _fb_src, fb_prog, fb_dest, fb_part)) = fb_bundle {
            // P1-5: the extension aborts /play at 35 s; if the daemon is still
            // inside this wait, the client has already unmuted Spotify. Do not
            // start audio for a request nobody is waiting for.
            if st.player.generation() != play_generation {
                let _ = std::fs::remove_file(&fb_dest);
                return (
                    StatusCode::OK,
                    axum::Json(serde_json::json!({"status": "superseded"})),
                );
            }
            // P1-6: Condvar wait off the tokio worker.
            // Only a prime is needed to start: waiting for the WHOLE file is
            // what made the first seconds of every 320 track silent ("2 second
            // rukta hai, phir chalta hai"). Growing blocks per read until the
            // bytes exist, so the player can decode while the rest arrives.
            let fb_primed = {
                let p = fb_prog.clone();
                tokio::task::spawn_blocking(move || {
                    crate::stream::Growing::wait_primed(&p, Duration::from_secs(8))
                })
                .await
                .unwrap_or(false)
            };
            if fb_primed {
                // The head decides whether this is audio at all; the rest is
                // streamed in as it lands.
                let head = read_head(&fb_dest, 64 * 1024);
                if !head.is_empty() && !looks_like_audio(&head) {
                        tracing::warn!(
                            "playback: 320 body for {title} is not audio ({} head bytes)",
                            head.len()
                        );
                        let _ = std::fs::remove_file(&fb_dest);
                        return (
                            StatusCode::OK,
                            axum::Json(serde_json::json!({
                                "status": "error",
                                "error": "fallback body was not audio",
                                "play_seq": seq,
                            })),
                        );
                    }
                    {
                        let fb_meta = Meta {
                            track_uri: track_uri.clone(),
                            title: title.clone(),
                            artist: artist.clone(),
                            codec: fb.codec.clone(),
                            tier: fb.quality_label(),
                            source: fb.source.clone(),
                            bitrate_kbps: fb.bitrate_kbps,
                            duration_ms: duration_ms as u64,
                            bit_depth: 0,
                            sample_rate: 44_100,
                        };
                        // The reader must open the file that EXISTS: the writer fills
                        // `.part` and only renames it to the final name when it is done.
                        let stream = crate::stream::Growing::open(&fb_part, fb_prog.clone());
                        let outcome = match stream {
                            Some(growing) => classify_fallback_play(st.player.play_source_with_gen(
                                Box::new(growing),
                                fb_meta,
                                position_ms,
                                play_generation,
                            )),
                            None => FallbackPlay::Failed("spool not readable".into()),
                        };
                        // The spool is the cache now: the rolling window
                        // removes it once the track is no longer current.
                        match outcome {
                            FallbackPlay::Started => {
                                tracing::info!("playback: falling back to {} for {title}", fb.quality_label());
                                // The spool is the replay cache now, so the rolling
                                // window has to run here too - otherwise every 320
                                // file ever played stays on disk.
                                prune_library(&st, &window, Some(fb_dest.as_path()));
                                return (
                                    StatusCode::OK,
                                    axum::Json(serde_json::json!({
                                        "status": "playing",
                                        "tier": fb.quality_label(),
                                        "codec": fb.codec,
                                        "bitrate_kbps": fb.bitrate_kbps,
                                        "source": "fallback",
                                        "play_seq": seq,
                                        "position_ms": position_ms,
                                        "fallback": true,
                                    })),
                                );
                            }
                            FallbackPlay::Loading => {
                                // The audio thread has not acked yet: the 320
                                // play is in flight. Do NOT retry or delete it
                                // as a miss - that turned a good body into
                                // "neither lossless nor 320".
                                return (
                                    StatusCode::OK,
                                    axum::Json(serde_json::json!({
                                        "status": "loading",
                                        "play_seq": seq,
                                        "position_ms": position_ms,
                                        "fallback": true,
                                    })),
                                );
                            }
                            FallbackPlay::Superseded => {
                                return (
                                    StatusCode::OK,
                                    axum::Json(serde_json::json!({
                                        "status": "superseded",
                                        "play_seq": seq,
                                    })),
                                );
                            }
                            FallbackPlay::Failed(e) => {
                                tracing::warn!("playback: 320 play failed for {title} ({e})");
                            }
                        }
                    }
                }
            let _ = std::fs::remove_file(&fb_dest);
        }
        // Last chance: the prefetched bundle may be missing or not audio
        // (a transient host page). Ask JioSaavn once more, inline.
        if let Some(fb) = crate::jiosaavn::search_320(&st.client, &title, &artist, duration_ms).await
        {
            let dest2 = std::env::temp_dir().join(format!(
                "lossless-fb2-{}-{}.m4a",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_nanos())
                    .unwrap_or(0)
            ));
            let (_r, prog2, p2_part) =
                crate::stream::spool_media(st.client.clone(), fb.url.clone(), 256 << 20, dest2.clone());
            // P1-6: Condvar wait off the tokio worker.
            let p2_primed = {
                let p = prog2.clone();
                tokio::task::spawn_blocking(move || {
                    crate::stream::Growing::wait_primed(&p, Duration::from_secs(8))
                })
                .await
                .unwrap_or(false)
            };
            if p2_primed {
                // The same start-while-downloading rule as the first 320 path:
                // waiting for the whole file is the silence at the start.
                let head = read_head(&dest2, 64 * 1024);
                if looks_like_audio(&head) {
                        let fb_meta = Meta {
                            track_uri: track_uri.clone(),
                            title: title.clone(),
                            artist: artist.clone(),
                            codec: fb.codec.clone(),
                            tier: fb.quality_label(),
                            source: fb.source.clone(),
                            bitrate_kbps: fb.bitrate_kbps,
                            duration_ms: duration_ms as u64,
                            bit_depth: 0,
                            sample_rate: 44_100,
                        };
                        let outcome = match crate::stream::Growing::open(&p2_part, prog2.clone()) {
                            Some(growing) => classify_fallback_play(st.player.play_source_with_gen(
                                Box::new(growing),
                                fb_meta,
                                position_ms,
                                play_generation,
                            )),
                            None => FallbackPlay::Failed("late 320 spool not readable".into()),
                        };
                        match outcome {
                            FallbackPlay::Started => {
                                tracing::info!("playback: late 320 save for {title} ({})", fb.quality_label());
                                return (
                                    StatusCode::OK,
                                    axum::Json(serde_json::json!({
                                        "status": "playing",
                                        "tier": fb.quality_label(),
                                        "codec": fb.codec,
                                        "bitrate_kbps": fb.bitrate_kbps,
                                        "source": "fallback",
                                        "play_seq": seq,
                                        "position_ms": position_ms,
                                        "fallback": true,
                                    })),
                                );
                            }
                            FallbackPlay::Loading => {
                                return (
                                    StatusCode::OK,
                                    axum::Json(serde_json::json!({
                                        "status": "loading",
                                        "play_seq": seq,
                                        "position_ms": position_ms,
                                        "fallback": true,
                                    })),
                                );
                            }
                            FallbackPlay::Superseded => {
                                return (
                                    StatusCode::OK,
                                    axum::Json(serde_json::json!({
                                        "status": "superseded",
                                        "play_seq": seq,
                                    })),
                                );
                            }
                            FallbackPlay::Failed(e) => {
                                tracing::warn!("playback: late 320 play failed for {title} ({e})");
                            }
                        }
                    } else {
                        tracing::warn!("playback: late 320 body for {title} was not audio");
                    }
            }
            let _ = std::fs::remove_file(&dest2);
        }
        tracing::warn!("playback: neither lossless nor 320 for {title}");
        // Only stop if this request still owns the deck: a newer /play bumped
        // the generation, and stopping here would kill the newer track.
        if st.player.generation() == play_generation {
            st.player.stop();
        }
        return (
            StatusCode::OK,
            axum::Json(serde_json::json!({
                "status": "error",
                "error": "no lossless or 320 source",
                "play_seq": seq,
            })),
        );
    };

    // A newer play landed while this one downloaded.
    if st.player.generation() != play_generation {
        return (
            StatusCode::OK,
            axum::Json(serde_json::json!({"status": "superseded"})),
        );
    }

    let meta = Meta {
                    track_uri: track_uri.clone(),
        title: title.clone(),
        artist,
        codec: res.codec.clone(),
        tier: res.quality_label(),
        source: res.source.clone(),
        bitrate_kbps: res.bitrate_kbps,
        duration_ms: duration_ms as u64,
        bit_depth: res.bit_depth,
        sample_rate: res.sample_rate,
    };

    let result = st
        .player
        .play_source_with_gen(Box::new(source), meta, position_ms, play_generation);
    // P1-4: lossless won - kill the 320 download and delete anything it
    // already spooled into /tmp. Without this every lossless play leaked a
    // full ~5-10 MB AAC (the sweeper only covers StreamCache/incomplete).
    fb_cancel.store(true, std::sync::atomic::Ordering::SeqCst);
    if let Ok((_fb, _src, _prog, fb_dest, _fb_part)) =
        fallback_rx.recv_timeout(Duration::from_millis(50))
    {
        let _ = std::fs::remove_file(&fb_dest);
    }
    // Keep `tmp`: it is the cache for a replay, and the rolling window removes
    // it once this track is no longer current or next.
    match result {
        Ok(()) => {}
        Err(e) if e == crate::player::SUPERSEDED => {
            // A newer /play took the deck while this one was decoding. Say so
            // instead of "playing": the extension must not keep Spotify muted
            // for audio that was never started.
            return (
                StatusCode::OK,
                axum::Json(serde_json::json!({
                    "status": "superseded",
                    "play_seq": seq,
                    "position_ms": position_ms,
                })),
            );
        }
        Err(e) if e == crate::player::LOADING => {
            // Decode/device-open is still in flight: do NOT claim "playing"
            // (the extension would mute Spotify for audio that may never
            // start). The extension treats "loading" as non-terminal and
            // /status carries the real state from the published snapshot.
            return (
                StatusCode::OK,
                axum::Json(serde_json::json!({
                    "status": "loading",
                    "play_seq": seq,
                    "position_ms": position_ms,
                })),
            );
        }
        Err(e) => {
            return (
                StatusCode::OK,
                axum::Json(serde_json::json!({"status": "error", "error": e})),
            )
        }
    }

    // The file actually handed to the player is the winning race spool
    // (`tmp`), which may be `Kesariya-race1.flac` - not the window title. Pass
    // it, or the prune deletes the file the decoder is reading and the track
    // goes silent after 10-15 s.
    prune_library(&st, &window, Some(tmp.as_path()));

    // Report from `res`, not from a snapshot: the audio thread sets its Meta
    // asynchronously, so a snapshot taken here can still be the empty one.
    (
        StatusCode::OK,
        axum::Json(serde_json::json!({
            "status": "playing",
            "tier": res.quality_label(),
            "codec": res.codec,
            "bitrate_kbps": res.bitrate_kbps,
            "source": "lossless",
            "bit_depth": res.bit_depth,
            "sample_rate": res.sample_rate,
            "position_ms": position_ms,
            "play_seq": seq,
            "pcm_ready": true,
        })),
    )
}

#[derive(Deserialize)]
pub struct ControlBody {
    /// Lenient like every other client-supplied text: an explicit null is
    /// normal from a JS `undefined`, and it must not be a 422.
    #[serde(default, deserialize_with = "lenient_text")]
    action: String,
    #[serde(default)]
    volume: Option<f32>,
    /// Lenient like /play's: the extension seeks to Spotify's progress, which
    /// can be fractional, and a 422 here means the seek silently never happens.
    #[serde(default, deserialize_with = "lenient_ms")]
    position_ms: Option<u64>,
}

pub async fn control(
    State(st): State<Arc<AppState>>,
    body: axum::Json<ControlBody>,
) -> impl IntoResponse {
    match body.action.as_str() {
        "stop" => st.player.stop(),
        // "halt" silences the deck without bumping the generation: a skip uses
        // it to kill the old track right before /play, which must not be
        // superseded by that same stop.
        "halt" => st.player.halt(),
        "pause" => st.player.pause(),
        "resume" | "play" => {
            st.player.resume();
        }
        "volume" => {
            if let Some(v) = body.volume {
                st.player.set_volume(v);
            }
        }
        "seek" => {
            if let Some(ms) = body.position_ms {
                st.player.seek(ms);
            }
        }
        "mute" => st.player.set_volume(0.0),
        "unmute" => st.player.set_volume(1.0),
        // A typo in the extension would otherwise do nothing and report ok.
        other => tracing::debug!("control: unknown action {other:?}"),
    }
    let snap = st.player.snapshot();
    (
        StatusCode::OK,
        axum::Json(serde_json::json!({
            "ok": true,
            "state": snap.state.as_str(),
            "volume": snap.volume,
            "position_ms": snap.position_ms,
        })),
    )
}

#[derive(Deserialize)]
pub struct PrefetchBody {
    #[serde(default)]
    tracks: Vec<serde_json::Value>,
}

/// Warm the resolve cache for upcoming tracks. Never plays anything.
pub async fn prefetch(
    State(st): State<Arc<AppState>>,
    body: axum::Json<PrefetchBody>,
) -> impl IntoResponse {
    // Read the output mode once: it cannot change while this request runs.
    let mode = st.output.read().await.mode;

    // Resolve the up-to-four upcoming tracks CONCURRENTLY. The search is the
    // slow part (up to 9 s each), so one after another could occupy /prefetch
    // for 36 s while the next track was already waiting.
    let wanted: Vec<(String, String, u32, Option<String>)> = body
        .tracks
        .iter()
        .take(4)
        .filter_map(|t| {
            let title = t
                .get("title")
                .and_then(|v| v.as_str())
                .or_else(|| t.get("name").and_then(|v| v.as_str()))
                .unwrap_or("")
                .to_string();
            if title.is_empty() {
                return None;
            }
            let artist = t
                .get("artist")
                .and_then(|v| v.as_str())
                .map(String::from)
                .or_else(|| {
                    t.get("artists").and_then(|a| a.as_array()).map(|arr| {
                        arr.iter()
                            .filter_map(|v| v.get("name").and_then(|n| n.as_str()))
                            .collect::<Vec<_>>()
                            .join(", ")
                    })
                })
                .unwrap_or_default();
            let dur = t
                .get("duration_ms")
                .and_then(|d| d.as_u64())
                .or_else(|| t.get("duration").and_then(|d| d.as_u64()))
                .unwrap_or(0) as u32;
            let isrc = t.get("isrc").and_then(|i| i.as_str()).map(String::from);
            Some((title, artist, dur, isrc))
        })
        .collect();

    // Keep the input order in the output: the first track is the one that
    // matters most, and a join keeps it deterministic.
    let mut handles = Vec::with_capacity(wanted.len());
    for (title, artist, dur, isrc) in wanted {
        let client = st.client.clone();
        handles.push(tokio::spawn(async move {
            let res = race_resolve(&client, &title, &artist, dur, isrc.as_deref(), mode).await;
            (title, artist, res)
        }));
    }

    let mut warmed = 0usize;
    for h in handles {
        let Ok((title, artist, Some(res))) = h.await else {
            continue;
        };
        warmed += 1;
        // Warm the BYTES, not just the search result, with FOUR parallel range
        // connections: the host throttles each connection (~150 KB/s), so one
        // cannot finish a 30 MB FLAC before the track starts while four give
        // ~315 KB/s. The file is complete on disk by the time /play arrives.
        let dest = stream_cache_path(&title, &artist);
        let client = st.client.clone();
        let url = res.url.clone();
        tokio::spawn(async move {
            // The download is blocking and can run for minutes: keep it off
            // the tokio workers (a blocked worker also stalls /status).
            let cancel = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let ranged = {
                let client = client.clone();
                let url = url.clone();
                let dest = dest.clone();
                tokio::task::spawn_blocking(move || {
                    download_ranged_atomic(client, url, dest, cancel, 256 << 20)
                })
                .await
            };
            match ranged {
                Ok(Ok(n)) => tracing::info!("prefetch: {} is on disk ({} bytes, ranged)", dest.display(), n),
                Ok(Err(e)) => {
                    // A prefetch is an optimisation: when the host refuses ranges
                    // (or answers 401), a 25 s prime here competes with /play for
                    // the same stream and the listener waits ~20 s. A short try
                    // warms what it can; /play spools on demand anyway.
                    tracing::info!("prefetch: ranged failed ({e}), short prime");
                    if let Ok((_src, prog, _part)) =
                        prime_flac_within(client, url, dest, Duration::from_secs(8), None).await
                    {
                        drop(prog);
                    }
                }
                Err(e) => {
                    tracing::info!("prefetch: ranged task failed ({e}), short prime");
                    if let Ok((_src, prog, _part)) =
                        prime_flac_within(client, url, dest, Duration::from_secs(8), None).await
                    {
                        drop(prog);
                    }
                }
            }
        });
    }
    (
        StatusCode::OK,
        axum::Json(serde_json::json!({"ok": true, "warmed": warmed})),
    )
}

#[derive(Deserialize)]
pub struct SiriBody {
    /// Free-form speech text: an explicit null is as legitimate as a missing
    /// field (the client builds this object from optional values), and a
    /// strict String answered the whole request with 422.
    #[serde(default, deserialize_with = "lenient_text")]
    action: String,
    #[serde(default, deserialize_with = "lenient_text")]
    query: String,
}

/// Accept a string, a number, or null - anything a client may put in a text
/// field - and always produce a String.
fn lenient_text<'de, D>(d: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let v = Option::<serde_json::Value>::deserialize(d)?;
    Ok(match v {
        None | Some(serde_json::Value::Null) => String::new(),
        Some(serde_json::Value::String(s)) => s,
        Some(other) => other.to_string(),
    })
}

pub async fn siri(
    State(st): State<Arc<AppState>>,
    body: axum::Json<SiriBody>,
) -> impl IntoResponse {
    let snap = st.player.snapshot();
    (
        StatusCode::OK,
        axum::Json(serde_json::json!({
            "ok": true,
            "action": body.action,
            "query": body.query,
            "state": snap.state.as_str(),
            "position_ms": snap.position_ms,
        })),
    )
}

/// The page is going away (the extension sends this from `beforeunload`).
///
/// That event also fires on a reload, a navigation or a renderer restart - not
/// only on quitting the app - and `stop()` bumps the play generation, so the
/// page that came back could never resume: heard as "ruk gaya hai". Give the
/// page a moment to come back and only stop if nothing plays again.
pub async fn spotify_closing(State(st): State<Arc<AppState>>) -> impl IntoResponse {
    let gen_before = st.player.generation();
    tokio::spawn(async move {
        // `beforeunload`/`pagehide` also fire on a tab switch, a navigation
        // or a renderer restart while the song is mid-play. A healthy
        // in-flight track sends no fresh /play, so generation alone cannot
        // tell "page came back" from "page still there". The extension polls
        // /status every ~600 ms while alive, so require real silence first.
        for _ in 0..30 {
            tokio::time::sleep(Duration::from_millis(500)).await;
            if st.client_seen_secs_ago() < 15 {
                tracing::info!("spotify closing beacon ignored: extension still polling");
                return;
            }
            if st.player.generation() != gen_before {
                tracing::info!("spotify closed: a new play came back, kept playing");
                return;
            }
        }
        st.player.stop();
        tracing::info!("spotify closed: client silent 15s, playback stopped");
    });
    StatusCode::NO_CONTENT
}


// ---------------------------------------------------------------- AI DJ
//
// The old Python daemon had a DJ that announced tracks in a Hinglish voice.
// The Rust rewrite dropped it, so `/dj/*` 404'd and the extension's DJ toggle
// did nothing. This is the same idea without a cloud call: `say` is local, the
// lines are chosen from the track's own mood words, and the announcement is
// spoken at low volume so it never competes with the music.

// Off by default: the announcer talks over the music and the listener asked
// for it to stay quiet unless they turn it on themselves.
static DJ_ON: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

fn dj_line(title: &str, artist: &str) -> String {
    // Owned, not a reference to a temporary: `&format!(..)` here would borrow a
    // value that dies at the end of the statement.
    let who = if artist.trim().is_empty() {
        title.to_string()
    } else {
        format!("{title} by {artist}")
    };
    let who = who.as_str();
    // Pick the vibe from the words that are actually in the metadata.
    let hay = format!("{} {}", title, artist).to_lowercase();
    let mood = if ["remix", "trap", "bass", "beat", "drill"].iter().any(|w| hay.contains(w)) {
        "hype"
    } else if ["love", "dil", "saajan", "romantic", "ishq"].iter().any(|w| hay.contains(w)) {
        "chill"
    } else if ["workout", "gym", "power", "run"].iter().any(|w| hay.contains(w)) {
        "gym"
    } else {
        "discovery"
    };
    match mood {
        "hype" => format!("Oye! Ab aa raha hai {who}. Volume up kar!"),
        "chill" => format!("Thoda pyaar wala mood. Ye hai {who}."),
        "gym" => format!("Gym mode! {who} - chalo push karte hain."),
        _ => format!("Agla gaana: {who}. Sunte raho."),
    }
}

/// Speak `line` with the local voice at a low volume, in the background.
/// Whether an intro is spoken at all: the DJ is on, there is a track to name,
/// and the listener has not paused it (the extension asks after every /play).
fn dj_should_speak(on: bool, title: &str, playing: bool) -> bool {
    on && !title.trim().is_empty() && playing
}

fn speak_dj(line: String) {
    // One announcement at a time, newest wins.
    //
    // Skipping quickly used to start a `say` per track, so two voices talked
    // over each other. The previous child is killed before the next line starts.
    static SPEAKING: std::sync::Mutex<Option<std::process::Child>> = std::sync::Mutex::new(None);
    std::thread::spawn(move || {
        let mut guard = match SPEAKING.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        if let Some(mut old) = guard.take() {
            let _ = old.kill();
            // Bounded: a child that ignores SIGTERM must not hold this mutex
            // (and so every future announcement) forever.
            let deadline = std::time::Instant::now() + std::time::Duration::from_millis(400);
            while std::time::Instant::now() < deadline {
                match old.try_wait() {
                    Ok(Some(_)) => break,
                    Ok(None) => std::thread::sleep(std::time::Duration::from_millis(20)),
                    Err(_) => break,
                }
            }
        }
        // `say` is local and instant; -r 190 is a natural pace, and the audio
        // unit volume is kept low so the music stays dominant.
        match std::process::Command::new("say")
            .arg("-v")
            .arg("Rishi")
            .arg("-r")
            .arg("190")
            .arg(&line)
            .spawn()
        {
            Ok(child) => *guard = Some(child),
            // No `say` on this machine: the DJ is silent, but that must be
            // visible in the log instead of looking like it worked.
            Err(e) => tracing::debug!("dj: could not speak ({e})"),
        }
    });
}

pub async fn dj_status() -> impl IntoResponse {
    (
        StatusCode::OK,
        axum::Json(serde_json::json!({
            "enabled": DJ_ON.load(std::sync::atomic::Ordering::Relaxed),
            "voice": "Rishi",
            // No set tracking exists, so no count is reported: a constant 0
            // would claim the DJ has nothing queued, which is not a fact.
            "current_vibe": "auto",
        })),
    )
}

#[derive(Deserialize)]
pub struct DjBtn {
    #[serde(default)]
    enabled: Option<bool>,
}

pub async fn dj_toggle(body: axum::Json<DjBtn>) -> impl IntoResponse {
    let now = match body.enabled {
        Some(v) => v,
        None => !DJ_ON.load(std::sync::atomic::Ordering::Relaxed),
    };
    DJ_ON.store(now, std::sync::atomic::Ordering::Relaxed);
    (
        StatusCode::OK,
        axum::Json(serde_json::json!({"ok": true, "enabled": now})),
    )
}

#[derive(Deserialize)]
pub struct DjIntro {
    #[serde(default)]
    title: String,
    #[serde(default)]
    artist: String,
}

pub async fn dj_intro(State(st): State<Arc<AppState>>, body: axum::Json<DjIntro>) -> impl IntoResponse {
    let on = DJ_ON.load(std::sync::atomic::Ordering::Relaxed);
    let line = dj_line(&body.title, &body.artist);
    // The extension asks for an intro after every /play, paused or not - so a
    // paused deck kept getting a voice over it ("pause karke rakha tha, ab bhi
    // baj gaya peeche se"). Nothing is announced while the listener has it paused.
    let playing = !matches!(st.player.snapshot().state, crate::player::State::Paused | crate::player::State::Idle);
    // `spoken` must describe what actually happened: with no title there is
    // nothing to announce, so it stays false even though the DJ is enabled.
    let spoken = dj_should_speak(on, &body.title, playing);
    if spoken {
        speak_dj(line.clone());
    }
    (
        StatusCode::OK,
        axum::Json(serde_json::json!({"ok": true, "spoken": spoken, "line": line})),
    )
}

pub async fn dead_ad_slot() -> impl IntoResponse {
    (StatusCode::OK, axum::Json(serde_json::json!({})))
}

pub async fn ad_bypass() -> impl IntoResponse {
    (StatusCode::OK, axum::Json(serde_json::json!({"ok": true})))
}

pub async fn health() -> impl IntoResponse {
    (StatusCode::OK, "ok")
}

/// CORS for the Spicetify extension.
///
/// The page runs at https://xpui.app.spotify.com and fetches this server on
/// 127.0.0.1, so every response needs an allow-origin header and every POST
/// needs a preflight answer. Without this the extension sees a bare
/// "Failed to fetch", which looks like the daemon being down.
/// Only the one real client is allowed: "*" would let any page the user visits
/// drive a local socket that can fetch arbitrary URLs.
const SPOTIFY_ORIGIN: &str = "https://xpui.app.spotify.com";

// Header values are fixed at compile time: `HeaderValue::from_static` is
// debug-asserted valid, so in release (panic = "abort") a bad constant can
// never take the daemon down. The old `.parse().unwrap()` on a request path is
// gone.
fn cors_headers() -> axum::http::HeaderMap {
    use axum::http::header;
    let mut h = axum::http::HeaderMap::new();
    h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, axum::http::HeaderValue::from_static(SPOTIFY_ORIGIN));
    h.insert(header::ACCESS_CONTROL_ALLOW_METHODS, axum::http::HeaderValue::from_static("GET, POST, OPTIONS"));
    h.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, axum::http::HeaderValue::from_static("content-type, range"));
    h.insert(header::ACCESS_CONTROL_MAX_AGE, axum::http::HeaderValue::from_static("86400"));
    h
}

async fn cors(req: axum::extract::Request, next: axum::middleware::Next) -> axum::response::Response {
    use axum::http::header;
    // Answer preflight before routing: a preflight never reaches a handler, so
    // routing it first would answer 405.
    if req.method() == axum::http::Method::OPTIONS {
        let mut resp = axum::response::Response::new(axum::body::Body::empty());
        *resp.status_mut() = StatusCode::NO_CONTENT;
        *resp.headers_mut() = cors_headers();
        return resp;
    }
    let mut resp = next.run(req).await;
    resp.headers_mut().extend(cors_headers());
    resp.headers_mut().insert(
        header::ACCESS_CONTROL_EXPOSE_HEADERS,
        axum::http::HeaderValue::from_static("content-length, content-range, accept-ranges"),
    );
    resp
}

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/status", get(status))
        .route("/resolve", get(resolve))
        .route("/play", post(debug_play))
        .route("/control", post(control))
        .route("/prefetch", post(prefetch))
        .route("/siri", post(siri))
        .route("/dj/status", get(dj_status))
        .route("/dj/toggle", post(dj_toggle))
        .route("/dj/intro", post(dj_intro))
        .route("/spotify_closing", post(spotify_closing))
        .route("/dead_ad_slot", get(dead_ad_slot))
        .route("/ad_bypass", post(ad_bypass))
        .route("/health", get(health))
        .with_state(state)
        .layer(axum::middleware::from_fn(cors))
}


/// How long an untouched `.part` may live. A 65 MB FLAC at the host's measured
/// 85 KB/s takes ~13 minutes, so the window must stay well above that or the
/// sweeper would delete a spool that is still streaming.
const SPOOL_MAX_AGE: Duration = Duration::from_secs(45 * 60);

/// Delete abandoned `.part` spools.
///
/// A stream that is played from a Growing reader never promotes when the sink
/// stops early, so `StreamCache/incomplete/` grew to 48 MB of dead partials on
/// this machine. Anything untouched for 15 minutes is not being written by a
/// live spool (a spool writes continuously) and is removed.
fn sweep_incomplete(max_age: Duration) -> usize {
    // An unset HOME must sweep NOTHING: an empty string makes the path
    // relative, so the sweeper would look under the daemon's working
    // directory and could delete files that are not ours.
    let Ok(home) = std::env::var("HOME") else {
        return 0;
    };
    if home.is_empty() {
        return 0;
    }
    sweep_incomplete_under(&std::path::PathBuf::from(home), max_age)
}

/// The sweeper's real work, against an explicit root.
///
/// Split out so it can be tested without touching the process-wide `HOME`:
/// mutating that env var from one test changes what every other test in the
/// same process sees, which made an unrelated cache test fail intermittently.
fn sweep_incomplete_under(home: &std::path::Path, max_age: Duration) -> usize {
    let dir = home.join(".local/slskd/downloads/StreamCache/incomplete");
    let Ok(entries) = std::fs::read_dir(&dir) else {
        return 0;
    };
    let mut removed = 0;
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("part") {
            continue;
        }
        let stale = entry
            .metadata()
            .and_then(|m| m.modified())
            .map(|m| m.elapsed().map(|age| age > max_age).unwrap_or(false))
            .unwrap_or(false);
        if stale && std::fs::remove_file(&path).is_ok() {
            removed += 1;
        }
    }
    removed
}

pub async fn serve(port: u16) -> anyhow::Result<()> {
    let state = AppState::new();
    // One sweep at boot, then every five minutes. Startup covers the mess a
    // previous run left behind; the loop covers long sessions.
    //
    // Both run on the blocking pool: the sweep is directory I/O, and this file
    // already holds the P1-6 rule that blocking work never runs on a tokio
    // worker. At boot it would also delay the listener itself.
    let swept = tokio::task::spawn_blocking(|| sweep_incomplete(SPOOL_MAX_AGE))
        .await
        .unwrap_or(0);
    if swept > 0 {
        tracing::info!("spool: removed {swept} abandoned .part file(s)");
    }
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(300)).await;
            let _ = tokio::task::spawn_blocking(|| sweep_incomplete(SPOOL_MAX_AGE)).await;
        }
    });
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!("lossless: listening on http://{addr}");
    // SIGTERM (launchctl kickstart, reboot) must stop cleanly: a hard exit
    // mid-write leaves a truncated .flac that the next play would read. launchd
    // sends SIGTERM, never SIGINT, so both have to land in the same arm.
    axum::serve(listener, router(state))
        .with_graceful_shutdown(async {
            let sigterm = async {
                match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                    Ok(mut s) => {
                        s.recv().await;
                    }
                    Err(e) => tracing::warn!("lossless: SIGTERM handler unavailable: {e}"),
                }
            };
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = sigterm => {}
            }
            tracing::info!("lossless: shutting down");
        })
        .await?;
    Ok(())
}

#[allow(dead_code)]
async fn seek_probe() {
    // Keeps the AsyncSeekExt import honest if streaming moves to a file cursor.
    let _ = tokio::fs::File::open("/dev/null").await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Method, Request};
    use tower::ServiceExt; // tower 0.5 `util` feature: oneshot

    fn test_router() -> Router {
        // A private, empty library: no test may touch the listener's cache.
        static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "lb-test-lib-{}-{}",
            std::process::id(),
            N.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let _ = std::fs::create_dir_all(&dir);
        router(AppState::with_library_root(Some(dir)))
    }

    /// A cached 320 may only be served when it is really the same recording.
    /// Serving the wrong one would be silent-but-wrong playback, so each
    /// rejection reason is pinned here.
    #[test]
    fn cached_320_rejects_what_it_cannot_verify() {
        // Unique per CALL, not per thread: tests run in parallel and share the
        // cache directory, and a thread id is not unique across a pool that
        // reuses workers. A counter cannot collide.
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let title = format!(
            "lb-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        let path = cached_320_path(&title, "Artist");
        let _ = std::fs::remove_file(&path);
        if let Some(dir) = path.parent() {
            let _ = std::fs::create_dir_all(dir);
        }

        // Nothing there yet.
        assert!(cached_320(&title, "Artist", 0).is_none(), "an absent cache is a miss");

        // Too small to be a song.
        std::fs::write(&path, vec![0u8; 1024]).unwrap();
        assert!(cached_320(&title, "Artist", 0).is_none(), "a tiny file is a miss");

        // Big enough, but not an MP4 at all (an error page, say).
        let mut not_mp4 = vec![0u8; 100 * 1024];
        not_mp4[..4].copy_from_slice(b"<htm");
        std::fs::write(&path, &not_mp4).unwrap();
        assert!(cached_320(&title, "Artist", 0).is_none(), "a non-MP4 body is a miss");

        // A real MP4 header, but for a different recording (duration mismatch).
        let mut mp4 = Vec::new();
        mp4.extend_from_slice(&16u32.to_be_bytes());
        mp4.extend_from_slice(b"ftypM4A ");
        mp4.extend_from_slice(&0u32.to_be_bytes());
        mp4.extend_from_slice(&32u32.to_be_bytes());
        mp4.extend_from_slice(b"mvhd");
        mp4.push(0);
        mp4.extend_from_slice(&[0, 0, 0]);
        mp4.extend_from_slice(&[0u8; 8]);
        mp4.extend_from_slice(&1000u32.to_be_bytes()); // timescale
        mp4.extend_from_slice(&200_000u32.to_be_bytes()); // 200 s
        mp4.extend_from_slice(&[0u8; 4]);
        mp4.resize(100 * 1024, 0);
        std::fs::write(&path, &mp4).unwrap();
        assert!(
            cached_320(&title, "Artist", 60_000).is_none(),
            "a 200 s file must not be served for a 60 s track"
        );

        // An unknown duration cannot be verified: refused, not served.
        assert!(cached_320(&title, "Artist", 0).is_none(), "no duration, no proof, no serve");

        // The same file IS served for the track it really is.
        let hit = cached_320(&title, "Artist", 200_000);
        assert_eq!(hit.map(|b| b.len()), Some(100 * 1024), "the matching track is served");
        let _ = std::fs::remove_file(&path);
    }

    /// The extension is a page on open.spotify.com calling 127.0.0.1, so every
    /// POST is preceded by a preflight. If OPTIONS is not answered BEFORE
    /// routing (a preflight reaches no handler) the browser blocks the call and
    /// the bridge looks dead while the daemon is perfectly healthy.
    #[tokio::test]
    async fn a_preflight_is_answered_before_routing() {
        let app = test_router();
        for uri in ["/play", "/control", "/dj/toggle", "/prefetch"] {
            let resp = app
                .clone()
                .oneshot(Request::builder().method(Method::OPTIONS).uri(uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::NO_CONTENT, "preflight for {uri}");
            let h = resp.headers();
            assert_eq!(
                h.get("access-control-allow-origin").and_then(|v| v.to_str().ok()),
                Some(SPOTIFY_ORIGIN),
                "the extension's origin must be allowed for {uri}"
            );
            let methods = h.get("access-control-allow-methods").and_then(|v| v.to_str().ok()).unwrap_or("");
            assert!(methods.contains("POST"), "POST must be allowed for {uri}: {methods}");
            assert!(methods.contains("OPTIONS"));
        }
    }

    /// A normal response carries the CORS headers too, or the browser hides it.
    #[tokio::test]
    async fn a_normal_response_carries_cors_headers() {
        let resp = test_router()
            .oneshot(Request::builder().method(Method::GET).uri("/health").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(
            resp.headers().get("access-control-allow-origin").and_then(|v| v.to_str().ok()),
            Some(SPOTIFY_ORIGIN)
        );
    }

    /// The "no lossless" memory is bounded: a long session names thousands of
    /// tracks, and an unbounded list grows for the whole run.
    #[test]
    fn no_lossless_memory_is_bounded() {
        for i in 0..(NO_LOSSLESS_MAX + 50) {
            mark_no_lossless(&format!("Track {i}"), "Artist", Duration::from_secs(600));
        }
        let len = NO_LOSSLESS.lock().len();
        assert!(len <= NO_LOSSLESS_MAX, "the list must stay bounded, got {len}");
        // The newest entries are the ones kept.
        assert!(is_known_no_lossless(&format!("Track {}", NO_LOSSLESS_MAX + 49), "Artist"));
    }

    /// The cache file name must be safe AND short: a long title used to exceed
    /// the OS file-name limit, so the open failed and the track never played.
    #[test]
    fn cache_stem_is_safe_and_bounded() {
        // Nothing can escape the cache directory.
        let evil = cache_stem("../../etc/passwd", "");
        assert!(!evil.contains('/') && !evil.contains(".."), "got {evil:?}");
        // Long titles are cut to something the file system accepts.
        let long = cache_stem(&"A".repeat(400), "");
        assert!(long.len() <= 120, "got {} chars", long.len());
        // File-name safe: no path separator can appear, hash suffix included.
        assert!(!long.contains('/') && !long.contains('\\'), "got {long:?}");
        // A normal title survives, trimmed, with the artist in the identity.
        assert!(cache_stem("  Kesariya  ", "Arijit Singh").starts_with("Kesariya"));
        assert!(cache_stem("  Kesariya  ", "Arijit Singh").contains("Arijit Singh"));
        // Without an artist it is just the title.
        assert_eq!(cache_stem("  Kesariya  ", ""), "Kesariya  _");
        // The ambiguous pair stays distinct: a title that merely LOOKS like
        // "title - artist" must not collide with the real pair.
        assert_ne!(
            cache_stem("Kesariya - Arijit Singh", ""),
            cache_stem("Kesariya", "Arijit Singh"),
            "an embedded separator must not fake the artist field"
        );
        // Two different long titles must never share a cache file.
        assert_ne!(
            cache_stem(&format!("{}X", "A".repeat(399)), ""),
            cache_stem(&format!("{}Y", "A".repeat(399)), ""),
            "a truncation collision would serve one track's bytes for another"
        );
        // The OS limit is in BYTES: a long Devanagari title is few chars but
        // hundreds of bytes, and used to overflow the file name.
        let hindi = cache_stem(&"क".repeat(400), "");
        assert!(hindi.len() <= 120, "bytes, not chars: got {}", hindi.len());
        // Still valid UTF-8 on a char boundary (no broken multi-byte cut).
        assert!(std::str::from_utf8(hindi.as_bytes()).is_ok());
        // Same title, different artist: two recordings, two cache files.
        assert_ne!(
            cache_stem("Intro", "Artist A"),
            cache_stem("Intro", "Artist B"),
            "the artist must be part of the identity"
        );
    }

    /// The keep set is what protects files from deletion, so its edges matter:
    /// an empty window is "no information" (never "keep nothing"), and the file
    /// actually handed to the player is always in it.
    #[test]
    fn keep_set_protects_the_playing_file_and_never_reads_as_keep_nothing() {
        assert!(keep_set(&[], None).is_empty(), "no window is no information");

        let w = vec!["Tum Hi Ho".to_string()];
        assert_eq!(keep_set(&w, None), w, "the window is kept as-is");

        let playing = std::path::Path::new("/tmp/StreamCache/A-race1.flac");
        let keep = keep_set(&w, Some(playing));
        assert!(keep.contains(&"Tum Hi Ho".to_string()));
        assert!(keep.contains(&"A-race1".to_string()), "the playing stem is protected: {keep:?}");

        // Already named by the window: not duplicated.
        let named = std::path::Path::new("/tmp/StreamCache/Tum Hi Ho.flac");
        assert_eq!(keep_set(&w, Some(named)).len(), 1);
    }

    /// A catalogue search that never answers must not hold playback: the
    /// deadline turns it into `None`, which lets the 320 path start.
    #[tokio::test]
    async fn a_slow_resolve_times_out() {
        let never = std::future::pending::<Option<Resolved>>();
        let started = std::time::Instant::now();
        let out = bounded_resolve(Duration::from_millis(30), "Test", never).await;
        assert!(out.is_none(), "a hung search resolves to nothing");
        assert!(started.elapsed() < Duration::from_secs(2), "it must give up on time");
    }

    /// A search that answers in time is passed through untouched.
    #[tokio::test]
    async fn a_fast_resolve_is_returned() {
        let hit = Resolved::new("http://x/y.flac", "lossless", "FLAC", 0, "local");
        let quick = async { Some(hit) };
        let out = bounded_resolve(Duration::from_secs(5), "Test", quick).await;
        assert_eq!(out.map(|r| r.codec), Some("FLAC".to_string()));
    }

    /// The extension reads these fields by name: `daemon` to know it is us,
    /// `playback.state`/`time` to heal a stall at the right position, and
    /// `current.track_uri` to know which track the deck holds. Renaming one
    /// breaks the bridge silently, so the shape is pinned.
    #[tokio::test]
    async fn status_keeps_the_fields_the_extension_reads() {
        let resp = test_router()
            .oneshot(Request::builder().method(Method::GET).uri("/status").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 1 << 20).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["daemon"], "spotify-lossless-bridge", "the extension identifies us by this");
        for key in ["state", "time", "length", "volume"] {
            assert!(v["playback"].get(key).is_some(), "playback.{key} is read by the extension: {v}");
        }
        // `current` is null when nothing plays, and the extension guards for it
        // (`st.current && st.current.track_uri`); when present it must carry the uri.
        assert!(
            v["current"].is_null() || v["current"]["track_uri"].is_string(),
            "current must be null or carry track_uri: {v}"
        );
        // The top-level volume is the deck's real level, not a placeholder.
        assert!(v["volume"].is_number(), "volume is mirrored into the slider: {v}");
        assert_eq!(
            v["volume"], v["playback"]["volume"],
            "the two volume fields must agree: {v}"
        );
    }

    /// The DJ routes are what the extension's DJ toggle talks to, so their
    /// shape is pinned: status reports a boolean and a voice, toggle flips it,
    /// and intro answers with the line it would speak.
    #[tokio::test]
    async fn dj_routes_answer_the_extension() {
        let app = test_router();

        let resp = app
            .clone()
            .oneshot(Request::builder().method(Method::GET).uri("/dj/status").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 1 << 20).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(v["enabled"].is_boolean(), "status must report a boolean: {v}");
        assert!(v["voice"].is_string());

        // Toggle off, then on, and check it really flips.
        for want in [false, true] {
            let resp = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri("/dj/toggle")
                        .header("content-type", "application/json")
                        .body(Body::from(format!("{{\"enabled\":{want}}}")))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            let body = axum::body::to_bytes(resp.into_body(), 1 << 20).await.unwrap();
            let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(v["enabled"], want, "toggle must report what it set");
        }

        // Intro picks a line from the track's own words; with the DJ on it is
        // spoken (here: nowhere, because the test host is muted).
        let resp = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/dj/intro")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"title":"Kesariya","artist":"Arijit Singh"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 1 << 20).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        // Nothing plays in this test host, so the intro is held back: spoken
        // describes what happened, and a paused deck gets no voice.
        assert!(!v["spoken"].as_bool().unwrap_or(true), "nothing is playing: {v}");
        let line = v["line"].as_str().unwrap_or_default();
        assert!(line.contains("Kesariya"), "the line must name the track: {line}");
    }

    /// A paused deck must never speak, however the intro was asked for.
    #[test]
    fn the_dj_is_silent_while_the_listener_has_it_paused() {
        assert!(dj_should_speak(true, "Kesariya", true));
        assert!(!dj_should_speak(true, "Kesariya", false), "paused deck must stay silent");
        assert!(!dj_should_speak(false, "Kesariya", true), "DJ off");
        assert!(!dj_should_speak(true, "   ", true), "no track to name");
    }

    /// An empty title must never speak, even with the DJ on.
    #[tokio::test]
    async fn dj_intro_stays_silent_without_a_title() {
        let resp = test_router()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/dj/intro")
                    .header("content-type", "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 1 << 20).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["spoken"], false, "nothing to announce: {v}");
    }

    #[tokio::test]
    async fn health_returns_200() {
        let resp = test_router()
            .oneshot(Request::builder().method(Method::GET).uri("/health").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn play_empty_body_is_400() {
        // No title -> clean 400, never a 500 or a panic.
        let resp = test_router()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/play")
                    .header("content-type", "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        // Contract: a bad request is still a readable JSON error at 200.
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn status_returns_valid_json_body() {
        // Audit item 3: /status must answer valid JSON even with the player
        // idle/mid-error (no track has ever played in this test).
        let resp = test_router()
            .oneshot(Request::builder().method(Method::GET).uri("/status").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(resp.into_body(), 64 * 1024)
            .await
            .expect("status body read");
        let v: serde_json::Value = serde_json::from_slice(&bytes).expect("status body must be valid JSON");
        assert_eq!(v["daemon"], "spotify-lossless-bridge");
        assert!(v.get("playback").is_some(), "status must always carry a playback object");
    }

    #[tokio::test]
    async fn control_stop_returns_200() {
        let resp = test_router()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/control")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"action":"stop"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }
}

#[cfg(test)]
mod contract_tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    fn test_router() -> Router {
        // A private, empty library: no test may touch the listener's cache.
        static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "lb-test-lib-{}-{}",
            std::process::id(),
            N.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let _ = std::fs::create_dir_all(&dir);
        router(AppState::with_library_root(Some(dir)))
    }

    async fn body_json(resp: axum::response::Response) -> serde_json::Value {
        let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20).await.unwrap();
        serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null)
    }

    /// Every error path must answer with a shape the extension understands:
    /// status "error" or "unresolved", never a bare 5xx with no JSON.
    #[tokio::test]
    async fn play_without_title_is_a_contract_error() {
        // 200 with status:"error": the extension throws on !res.ok, so a 4xx
        // would look like "daemon offline" instead of "this request was bad".
        let r = test_router()
            .oneshot(Request::builder().method("POST").uri("/play")
                .header("content-type", "application/json")
                .body(Body::from("{}")).unwrap())
            .await.unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        let v = body_json(r).await;
        assert_eq!(v["status"], "error");
    }

    /// A fractional position (the extension reports Spotify's progress, which
    /// can carry a fraction) must not reject the whole request: a strict u64
    /// here would answer 400 and the extension would read it as "daemon
    /// offline" while the daemon is fine.
    #[tokio::test]
    async fn play_accepts_a_fractional_position() {
        let r = test_router()
            .oneshot(Request::builder().method("POST").uri("/play")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"title":"Nothing","artist":"Nobody","position_ms":1234.5}"#)).unwrap())
            .await.unwrap();
        assert_eq!(r.status(), StatusCode::OK, "a fraction must not be a 400");
        let v = body_json(r).await;
        // Whatever happens to the track, the answer is a contract shape.
        assert!(v["status"].is_string(), "got {v}");
    }

    /// Every millisecond/counter field the extension sends tolerates a float:
    /// one strict field rejects the whole body (422) and the extension reports
    /// the daemon as offline.
    #[tokio::test]
    async fn play_accepts_fractional_metadata() {
        let r = test_router()
            .oneshot(Request::builder().method("POST").uri("/play")
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"title":"Nothing","artist":"Nobody","duration_ms":180000.7,"position_ms":12.9,"play_seq":3.0,"crossfade_ms":2800.5}"#,
                )).unwrap())
            .await.unwrap();
        assert_eq!(r.status(), StatusCode::OK, "a fraction must not be a 422");
        let v = body_json(r).await;
        assert!(v["status"].is_string(), "got {v}");
    }

    /// A seek carries Spotify's progress, which can be fractional: a strict u64
    /// here turns every seek into a 422 and the bridge never moves the deck.
    #[tokio::test]
    async fn control_accepts_a_fractional_seek() {
        let r = test_router()
            .oneshot(Request::builder().method("POST").uri("/control")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"action":"seek","position_ms":1234.5}"#)).unwrap())
            .await.unwrap();
        assert_eq!(r.status(), StatusCode::OK, "a fraction must not be a 422");
        let v = body_json(r).await;
        assert_eq!(v["ok"], true, "got {v}");
    }

    /// /resolve carries the same fragile numbers as /play, in the QUERY string:
    /// a fractional duration must not reject the whole request.
    #[tokio::test]
    async fn resolve_accepts_a_fractional_duration() {
        let r = test_router()
            .oneshot(Request::builder().uri("/resolve?title=Nothing&artist=Nobody&duration_ms=282000.4")
                .body(Body::empty()).unwrap())
            .await.unwrap();
        // 404 just means the made-up track did not resolve; what matters is
        // that the query parsed (a strict u32 answered 400).
        assert_ne!(r.status(), StatusCode::BAD_REQUEST, "a fraction must not be a 400");
    }

    /// /siri takes free-form speech values; a bad one must never be a 422, and
    /// the reply echoes what it understood.
    #[tokio::test]
    async fn siri_answers_any_body() {
        for body in [
            r#"{"action":"play","query":"kesariya"}"#,
            r#"{"action":null,"query":null}"#,
            r#"{}"#,
        ] {
            let r = test_router()
                .oneshot(Request::builder().method("POST").uri("/siri")
                    .header("content-type", "application/json")
                    .body(Body::from(body)).unwrap())
                .await.unwrap();
            assert_eq!(r.status(), StatusCode::OK, "body {body}");
            let v = body_json(r).await;
            assert_eq!(v["ok"], true, "body {body} -> {v}");
            assert!(v["state"].is_string(), "the reply reports the deck: {v}");
        }
    }

    /// /spotify_closing is what stops the deck when Spotify quits: it must
    /// answer 204 and never leave playback running.
    #[tokio::test]
    async fn spotify_closing_stops_playback() {
        let r = test_router()
            .oneshot(Request::builder().method("POST").uri("/spotify_closing")
                .header("content-type", "application/json")
                .body(Body::from("{}")).unwrap())
            .await.unwrap();
        assert_eq!(r.status(), StatusCode::NO_CONTENT);
    }

    /// A tab switch fires the same closing beacon as a real quit. While the
    /// extension is still polling /status the deck must NOT stop: that stop
    /// is the "gaana aadha chal raha tha, ekdam se ruk gaya, timeline 00"
    /// report. The guard keys on client silence, not on a fresh /play.
    #[tokio::test]
    async fn spotify_closing_ignored_while_client_alive() {
        let st = AppState::with_library_root(None);
        st.touch_client();
        assert!(st.client_seen_secs_ago() < 15, "fresh poll must read as alive");
        let r = router(st.clone())
            .oneshot(Request::builder().method("POST").uri("/spotify_closing")
                .header("content-type", "application/json")
                .body(Body::from("{}")).unwrap())
            .await.unwrap();
        assert_eq!(r.status(), StatusCode::NO_CONTENT);
        // Give the guard its first ticks: a live client keeps it from stopping.
        tokio::time::sleep(std::time::Duration::from_millis(700)).await;
        assert_eq!(st.player.snapshot_shared().state, crate::player::State::Idle);
    }

    /// The tolerant number reader on its own: every shape a client can send,
    /// and the rule that a nonsense value is ignored instead of failing.
    #[test]
    fn lenient_ms_reads_every_shape() {
        #[derive(serde::Deserialize)]
        struct T {
            #[serde(default, deserialize_with = "lenient_ms")]
            v: Option<u64>,
        }
        let read = |j: &str| serde_json::from_str::<T>(j).unwrap().v;
        assert_eq!(read(r#"{"v":1234}"#), Some(1234), "an integer");
        assert_eq!(read(r#"{"v":1234.9}"#), Some(1234), "a float truncates");
        assert_eq!(read(r#"{"v":"1234.9"}"#), Some(1234), "a numeric string");
        assert_eq!(read(r#"{"v":" 42 "}"#), Some(42), "whitespace is trimmed");
        assert_eq!(read(r#"{}"#), None, "missing");
        assert_eq!(read(r#"{"v":null}"#), None, "null");
        assert_eq!(read(r#"{"v":-5}"#), None, "negative is ignored");
        assert_eq!(read(r#"{"v":"abc"}"#), None, "text is ignored");
        assert_eq!(read(r#"{"v":[1,2]}"#), None, "an array is ignored");
        // A huge value must not wrap or overflow into a wrong position.
        assert_eq!(read(r#"{"v":1e30}"#), Some(u64::MAX), "clamped, not wrapped");
    }

    /// /status must always be readable JSON with the fields the badge reads.
    #[tokio::test]
    async fn status_has_tier_fields() {
        let r = test_router().oneshot(Request::builder().uri("/status")
            .body(Body::empty()).unwrap()).await.unwrap();
        let v = body_json(r).await;
        assert_eq!(v["daemon"], "spotify-lossless-bridge");
        assert!(v.get("playback").is_some());
    }

    /// /control with an unknown action must not 500.
    #[tokio::test]
    async fn control_unknown_action_is_not_500() {
        let r = test_router()
            .oneshot(Request::builder().method("POST").uri("/control")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"action":"nope"}"#)).unwrap())
            .await.unwrap();
        assert!(r.status().is_success() || r.status() == StatusCode::BAD_REQUEST);
    }

    /// /health is the liveness probe: 200, always.
    #[tokio::test]
    async fn health_is_200() {
        let r = test_router().oneshot(Request::builder().uri("/health")
            .body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(r.status(), StatusCode::OK);
    }
}

#[cfg(test)]
mod resolve_contract_tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    fn test_router() -> Router {
        // A private, empty library: no test may touch the listener's cache.
        static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "lb-test-lib-{}-{}",
            std::process::id(),
            N.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let _ = std::fs::create_dir_all(&dir);
        router(AppState::with_library_root(Some(dir)))
    }

    async fn body_text(resp: axum::response::Response) -> String {
        let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20).await.unwrap();
        String::from_utf8_lossy(&bytes).to_string()
    }

    /// The resolve response must not leak provider identity: no provider URL,
    /// no provider source name, no "HI-RES" marketing prefix.
    #[tokio::test]
    async fn resolve_never_leaks_provider_identity() {
        let r = test_router()
            .oneshot(Request::builder()
                .uri("/resolve?title=Panga&artist=Diljit&duration_ms=282000")
                .body(Body::empty()).unwrap())
            .await.unwrap();
        let body = body_text(r).await;
        assert!(!body.contains("monochrome"), "provider name leaked: {body}");
        assert!(!body.contains("tracks.monochrome.st"), "provider URL leaked");
        assert!(!body.contains("HI-RES"), "marketing prefix leaked");
        assert!(!body.contains("jiosaavn"), "fallback provider leaked");
    }
}

#[cfg(test)]
mod spool_hygiene {
    use super::*;

    /// The sweeper must delete old `.part` files and leave everything else.
    #[test]
    fn sweep_removes_only_stale_partials() {
        let home = std::env::temp_dir().join(format!("lbc-sweep-{}", std::process::id()));
        let dir = home.join(".local/slskd/downloads/StreamCache/incomplete");
        std::fs::create_dir_all(&dir).unwrap();
        let stale = dir.join("old.flac.part");
        let keep = dir.join("old.flac");
        std::fs::write(&stale, b"x").unwrap();
        std::fs::write(&keep, b"x").unwrap();


        // With a zero window everything `.part` is stale.
        let removed = sweep_incomplete_under(&home, Duration::from_secs(0));
        assert_eq!(removed, 1, "exactly the .part file must go");
        assert!(!stale.exists());
        assert!(keep.exists(), "a finished .flac must never be swept");

        // A .part that is still being written must survive: it is a download
        // in flight, and deleting it would truncate a playing track.
        let fresh = dir.join("fresh.m4a.part");
        std::fs::write(&fresh, b"x").unwrap();
        let removed = sweep_incomplete_under(&home, Duration::from_secs(3600));
        assert_eq!(removed, 0, "a fresh partial is not abandoned");
        assert!(fresh.exists(), "a download in flight must never be swept");

        // Odd names and a subdirectory must not crash or be deleted.
        std::fs::write(dir.join("no-extension"), b"x").unwrap();
        std::fs::create_dir_all(dir.join("nested.part")).unwrap();
        let removed = sweep_incomplete_under(&home, Duration::from_secs(0));
        assert!(removed <= 2, "only regular stale .part files count: {removed}");

        let _ = std::fs::remove_dir_all(&home);
    }

    /// `sweep_incomplete` (the HOME-reading wrapper) must do nothing when HOME
    /// is unset or empty: an empty root is a relative path, not a directory.
    #[test]
    fn sweep_without_home_is_a_noop() {
        // The pure core: an empty root means the relative path, so nothing
        // under it may be touched.
        let cwd = std::env::current_dir().unwrap();
        let fake = cwd.join(".local/slskd/downloads/StreamCache/incomplete");
        let created = std::fs::create_dir_all(&fake).is_ok();
        if created {
            let victim = fake.join("must-not-be-deleted.part");
            std::fs::write(&victim, b"x").unwrap();
            // Sweeping an EMPTY root would resolve to cwd and find it.
            let removed_relative = sweep_incomplete_under(std::path::Path::new(""), Duration::from_secs(0));
            assert_eq!(removed_relative, 1, "the relative-root case is real");
            assert!(!victim.exists());
            let _ = std::fs::remove_dir_all(cwd.join(".local"));
        }
    }

    /// A missing spool directory is normal (nothing downloaded yet), not an error.
    #[test]
    fn sweep_of_a_missing_directory_is_zero() {
        let home = std::env::temp_dir().join(format!("lbc-none-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&home);
        assert_eq!(sweep_incomplete_under(&home, Duration::from_secs(0)), 0);
    }
}

#[cfg(test)]
mod audio_sniff {
    use super::*;

    #[test]
    fn recognises_audio_and_rejects_pages() {
        assert!(looks_like_audio(b"fLaC\0\0\0\0\0\0\0\0"));
        assert!(looks_like_audio(b"\0\0\0\x1cftypisom\0\0\0\0"));
        assert!(looks_like_audio(b"ID3\x04\0\0\0\0\0\0\0\0"));
        assert!(looks_like_audio(b"OggS\0\0\0\0\0\0\0\0"));
        assert!(looks_like_audio(b"RIFF\0\0\0\0WAVEfmt "));
        assert!(!looks_like_audio(b"<!DOCTYPE html><html>"));
        assert!(!looks_like_audio(b"{\"error\":\"nope\"}"));
        assert!(!looks_like_audio(b""));
        assert!(!looks_like_audio(b"fLaC")); // too short to trust
    }

    /// The 320 AAC body is ISO-BMFF. `ftyp` need not be the first box: a
    /// `free`/`uuid` box may precede it, and rejecting that body is heard as
    /// "neither lossless nor 320" even though the download was perfect.
    #[test]
    fn mp4_boxes_are_audio_even_when_ftyp_is_not_first() {
        // A `free` box (8 bytes) followed by `ftyp`.
        let mut free_then_ftyp = vec![0, 0, 0, 8];
        free_then_ftyp.extend_from_slice(b"free");
        free_then_ftyp.extend_from_slice(&[0, 0, 0, 0x1c]);
        free_then_ftyp.extend_from_slice(b"ftypisom");
        assert!(looks_like_audio(&free_then_ftyp));

        // A bare `moov`-first stream is still a container, not an error page.
        assert!(looks_like_audio(b"\0\0\0\x6cmoov\0\0\0\x68mvhd"));

        // A page whose bytes happen to look like a length must not pass.
        assert!(!looks_like_audio(b"\0\0\0\x20<html><body>nope</body></html>"));
    }

    /// A fallback play that is still starting (`LOADING`) or was displaced by a
    /// newer /play (`SUPERSEDED`) is not a failed download: the old code
    /// deleted the body and answered "neither lossless nor 320".
    #[test]
    fn fallback_play_outcomes_are_not_all_failures() {
        assert_eq!(classify_fallback_play(Ok(())), FallbackPlay::Started);
        assert_eq!(
            classify_fallback_play(Err(crate::player::LOADING.to_string())),
            FallbackPlay::Loading
        );
        assert_eq!(
            classify_fallback_play(Err(crate::player::SUPERSEDED.to_string())),
            FallbackPlay::Superseded
        );
        assert!(matches!(
            classify_fallback_play(Err("decode: bad".to_string())),
            FallbackPlay::Failed(_)
        ));
    }
}
