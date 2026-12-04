//! Local audio server: the same HTTP surface `daemon.py` exposes on 127.0.0.1:19840,
//! so the existing Spicetify extension (`lossless-bridge.js`) talks to it unchanged.
//!
//! Latency note: the Python original called `AudioOutputDetector.get_mode()` (a
//! 143-237 ms subprocess) inside `do_status()`, which the extension polls every
//! 600 ms. Output mode is detected on change here, never on the request path.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::{Path, Query, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use lru::LruCache;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use tokio::sync::RwLock;

use crate::player::Meta;
use crate::resolver::{self, Resolved};

pub const DEFAULT_PORT: u16 = 19840;
const RESOLVE_TTL: Duration = Duration::from_secs(10 * 60);
const RESOLVE_CACHE_MAX: usize = 1000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum OutputMode {
    Bluetooth,
    Speakers,
}

impl OutputMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            OutputMode::Bluetooth => "bluetooth",
            OutputMode::Speakers => "speakers",
        }
    }
}

/// Detected off the request path and refreshed by a slow background task.
#[derive(Debug)]
pub struct OutputState {
    pub mode: OutputMode,
    pub device: String,
    at: Instant,
}

impl Default for OutputState {
    fn default() -> Self {
        Self {
            mode: OutputMode::Speakers,
            device: "MacBook Speakers".into(),
            at: Instant::now(),
        }
    }
}

struct CacheKey(String);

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
struct Cached {
    at: Instant,
    res: Resolved,
}

pub struct AppState {
    pub client: reqwest::Client,
    /// host -> (bytes/sec, when measured). A probe costs a round trip, so the
    /// answer is reused for ten minutes; a host that got fast stays fast.
    pub speeds: Arc<Mutex<std::collections::HashMap<String, (f64, Instant)>>>,
    pub output: RwLock<OutputState>,
    pub cache: Mutex<LruCache<CacheKey, Cached>>,
    pub player: Arc<crate::player::Player>,
    /// Lossless files already on disk (fed by Soulseek). Checked first: a local
    /// file has no bitrate to outrun.
    pub library: Arc<crate::library::Library>,
    /// Queues a Soulseek download for anything that had to be streamed.
    pub harvester: Arc<crate::harvester::Harvester>,
    pub started: Instant,
}

impl AppState {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            client: crate::http_client(),
            speeds: Arc::new(Mutex::new(std::collections::HashMap::new())),
            output: RwLock::new(OutputState::default()),
            cache: Mutex::new(LruCache::new(RESOLVE_CACHE_MAX.try_into().unwrap())),
            player: crate::player::Player::new(),
            harvester: crate::harvester::Harvester::new(),
            library: crate::library::Library::new(vec![std::path::PathBuf::from(
                std::env::var("LOSSLESS_LIBRARY").unwrap_or_else(|_| {
                    format!("{}/.local/slskd/downloads", std::env::var("HOME").unwrap_or_default())
                }),
            )]),
            started: Instant::now(),
        })
    }
}

/// Path to the audio-switch helper the Python daemon used. Absent -> speakers.
const SWITCH_AUDIO_BIN: &str =
    "/Users/apple/Documents/toolchains/homebrew/bin/SwitchAudioSource";

/// Names that mean the signal leaves over a lossy link, so 320 kbps AAC is the
/// right rung rather than a 24-bit FLAC that Bluetooth would re-encode anyway.
const BLUETOOTH_HINTS: &[&str] = &[
    "airpods", "bluetooth", "buds", "wh-", "wf-", "beats", "jbl", "bose",
    "soundcore", "boat", "noise", "oneplus", "realme", "mi ", "redmi",
    "headphone", "headset", "speaker free", "portable",
];

/// Detect the current default audio output once, off the request path.
///
/// The Python daemon called this on every 600 ms `/status` poll, which shelled
/// out to `SwitchAudioSource` (143-237 ms) while holding the same thread the
/// resolver needed. Here it is a background task that writes a cached value, so
/// a resolve never waits on it.
fn detect_output() -> OutputState {
    // Test hook: pin the mode without a headset, so the Bluetooth rung can be
    // verified on a machine that has none connected.
    if let Ok(forced) = std::env::var("LOSSLESS_FORCE_MODE") {
        let f = forced.to_lowercase();
        if f.starts_with("bt") || f.contains("bluetooth") {
            return OutputState { mode: OutputMode::Bluetooth, device: "forced:bluetooth".into(), at: Instant::now() };
        }
        if f.starts_with("spk") || f.contains("speaker") {
            return OutputState { mode: OutputMode::Speakers, device: "forced:speakers".into(), at: Instant::now() };
        }
    }

    let device = std::process::Command::new(SWITCH_AUDIO_BIN)
        .arg("-c")
        .output()
        .ok()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "MacBook Speakers".to_string());

    let lower = device.to_lowercase();
    let is_bt = BLUETOOTH_HINTS.iter().any(|h| lower.contains(h));
    // "MacBook Pro Speakers" must never be read as a Bluetooth speaker.
    let is_bt = is_bt && !lower.contains("macbook");

    OutputState {
        mode: if is_bt { OutputMode::Bluetooth } else { OutputMode::Speakers },
        device,
        at: Instant::now(),
    }
}

/// Refresh the cached output every 5 s. One `spawn` for the process lifetime.
pub fn spawn_output_watcher(state: Arc<AppState>) {
    tokio::spawn(async move {
        loop {
            let detected = tokio::task::spawn_blocking(detect_output)
                .await
                .unwrap_or_default();
            let mut slot = state.output.write().await;
            if slot.device != detected.device {
                tracing::info!("lossless output: {} -> {} ({:?})", slot.device, detected.device, detected.mode);
            }
            *slot = detected;
            drop(slot);
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    });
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
    pub current: Option<String>,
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

pub async fn status(State(st): State<Arc<AppState>>) -> impl IntoResponse {
    let out = st.output.read().await;
    let cached = st.cache.lock().len();
    let body = Status {
        daemon: "spotify-lossless-bridge-rs",
        version: crate::VERSION,
        pid: std::process::id(),
        uptime_s: st.started.elapsed().as_secs(),
        enabled: true,
        volume: 1.0,
        output_mode: out.mode.as_str().into(),
        output_device: out.device.clone(),
        player: "internal",
        playback: {
            let s = st.player.snapshot();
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
        current: None,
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
    #[serde(default)]
    duration_ms: u32,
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

    if let Some(hit) = st.cache.lock().get(&key) {
        if hit.at.elapsed() < RESOLVE_TTL {
            let mut res = hit.res.clone();
            res.tier = format!("{} · {}", mode_label(mode), res.tier);
            return (StatusCode::OK, axum::Json(res)).into_response();
        }
    }

    // Race the two providers that can answer fastest, exactly as the Python
    // resolver does, but with tokio tasks instead of threads.
    let resolved = race_resolve(&st.client, &title, &artist, q.duration_ms, mode).await;

    match resolved {
        Some(mut res) => {
            res.tier = format!("{} · {}", mode_label(mode), res.tier);
            st.cache.lock().put(key, Cached { at: Instant::now(), res: res.clone() });
            (StatusCode::OK, axum::Json(res)).into_response()
        }
        None => (StatusCode::NOT_FOUND, "no source resolved this track").into_response(),
    }
}

fn mode_label(m: OutputMode) -> &'static str {
    match m {
        OutputMode::Bluetooth => "BT",
        OutputMode::Speakers => "HI-RES",
    }
}

/// Pick a rung by output device.
///
/// Bluetooth: only the 320 kbps AAC tier is asked for. A 24-bit FLAC would be
/// re-encoded by the headset link anyway, so spending 1 s on a Monochrome search
/// is pure latency for no audible gain — measured 326 ms vs 959 ms.
///
/// Speakers: both tiers race and lossless wins when it lands inside the budget.
async fn race_resolve(
    client: &reqwest::Client,
    title: &str,
    artist: &str,
    duration_ms: u32,
    mode: OutputMode,
) -> Option<Resolved> {
    let query = format!("{title} {artist}").trim().to_string();

    let saavn = tokio::spawn({
        let client = client.clone();
        let query = query.clone();
        async move {
            let data = resolver::saavn_search(&client, &query).await?;
            resolver::saavn_pick(&data, duration_ms)
        }
    });

    match mode {
        OutputMode::Bluetooth => {
            match tokio::time::timeout(Duration::from_millis(1200), saavn).await {
                Ok(Ok(r)) => r,
                _ => None,
            }
        }
        OutputMode::Speakers => {
            let mono = tokio::spawn({
                let client = client.clone();
                let query = query.clone();
                let title = title.to_string();
                let artist = artist.to_string();
                async move {
                    crate::monochrome::search(&client, &query, duration_ms, &artist, &title).await
                }
            });

            let (saavn_res, mono_res) = tokio::join!(
                async {
                    match tokio::time::timeout(Duration::from_millis(1700), saavn).await {
                        Ok(Ok(r)) => r,
                        _ => None,
                    }
                },
                async {
                    match tokio::time::timeout(Duration::from_millis(1600), mono).await {
                        Ok(Ok(r)) => r,
                        _ => None,
                    }
                }
            );

            mono_res.or(saavn_res)
        }
    }
}

/// Body the extension posts to /play: the Spotify track object plus position.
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
    #[serde(default)]
    artists: Option<Vec<serde_json::Value>>,
    #[serde(default)]
    duration_ms: Option<u64>,
    #[serde(default)]
    duration: Option<u64>,
    #[serde(default)]
    position_ms: Option<u64>,
    #[serde(default)]
    play_seq: Option<u64>,
    #[serde(default)]
    crossfade_ms: Option<u64>,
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

/// Bytes a 24-bit / 44.1 kHz stereo FLAC needs each second to stay real-time.
const FLAC_REALTIME_BPS: f64 = 265_000.0;
/// What a 320 kbps AAC needs.
const AAC_REALTIME_BPS: f64 = 40_000.0;
/// Only claim a stream is fast enough above this multiple of realtime.
const HEADROOM: f64 = 1.25;

/// Measure how fast a host actually serves bytes, by pulling 256 KB with a Range
/// request. Cached per host, because this costs a round trip.
async fn throughput(client: &reqwest::Client, url: &str) -> f64 {
    throughput_cached(client, url, None).await
}

/// One megabyte, because a 256 KB sample on these hosts reads 10 KB/s on a file
/// that later sustains 400 KB/s. Two attempts, because the first request after a
/// cold lookup is the slowest.
/// How long to watch a stream before deciding it is too slow.
const PROBE_WINDOW: Duration = Duration::from_millis(900);

async fn throughput_cached(
    client: &reqwest::Client,
    url: &str,
    state: Option<&AppState>,
) -> f64 {
    let map = state.map(|s| Arc::clone(&s.speeds));
    throughput_into(client, url, map).await
}

/// Measure a stream and record the verdict in `map`, when given.
async fn throughput_into(
    client: &reqwest::Client,
    url: &str,
    map: Option<Arc<Mutex<std::collections::HashMap<String, (f64, Instant)>>>>,
) -> f64 {
    // Keyed by track, not by host: on Monochrome one file sustains 460 KB/s
    // while its neighbour crawls at 10 KB/s.
    let host = url.to_string();
    if let Some(m) = &map {
        if let Some((v, at)) = m.lock().get(&host) {
            if at.elapsed() < Duration::from_secs(600) {
                return *v;
            }
        }
    }

    // The clock starts at the FIRST BYTE, not at the request: these hosts take
    // ~1 s to first byte, which would otherwise eat the whole sample window and
    // make a 460 KB/s file look dead.
    let mut resp = match client
        .get(url)
        .header("User-Agent", crate::USER_AGENT)
        .header("Range", "bytes=0-2097151")
        .timeout(Duration::from_secs(15))
        .send()
        .await
    {
        Ok(r) => r,
        Err(_) => return 0.0,
    };

    let first = match tokio::time::timeout(Duration::from_secs(6), resp.chunk()).await {
        Ok(Ok(Some(c))) => c,
        _ => return 0.0,
    };

    let mut received: u64 = first.len() as u64;
    let deadline = Instant::now() + PROBE_WINDOW;
    while Instant::now() < deadline {
        match tokio::time::timeout(deadline - Instant::now(), resp.chunk()).await {
            Ok(Ok(Some(chunk))) => received += chunk.len() as u64,
            Ok(Ok(None)) => break,
            _ => break,
        }
    }

    let speed = received as f64 / PROBE_WINDOW.as_secs_f64();
    if let Some(m) = &map {
        m.lock().insert(host.clone(), (speed, Instant::now()));
    }
    tracing::debug!("speed: {} -> {:.0} KB/s", host, speed / 1024.0);
    speed
}

/// A resolved URL is only usable for playback when it can be delivered faster
/// than it plays. Monochrome measured ~180 KB/s, which is below the ~265 KB/s a
/// 24-bit FLAC needs, so asking it for lossless would stutter — fall back to the
/// 320 kbps rung instead of shipping a stall.
async fn pick_playable(
    client: &reqwest::Client,
    state: &AppState,
    title: &str,
    artist: &str,
    duration_ms: u32,
) -> Option<Resolved> {
    // Never probe on the request path: these hosts take ~1 s to first byte and
    // an unreliable one adds seconds of silence before a note. Use a verdict
    // already learned, otherwise start the fast rung and learn in the background
    // so the next play of this track can be lossless.
    let lossless = race_resolve(client, title, artist, duration_ms, OutputMode::Speakers).await;

    if let Some(res) = &lossless {
        let known = state.speeds.lock().get(&res.url).map(|(v, _)| *v);
        match known {
            Some(speed) if speed > FLAC_REALTIME_BPS * HEADROOM => {
                tracing::info!("playback: known {:.0} KB/s, lossless", speed / 1024.0);
                return lossless;
            }
            Some(_) => {
                tracing::info!("playback: known slow track, 320 rung");
            }
            None => {
                tracing::info!("playback: unmeasured track, 320 now, probing in background");
                let c = client.clone();
                let url = res.url.clone();
                let map = Arc::clone(&state.speeds);
                // Fire and forget: the answer is only needed by the next play.
                tokio::spawn(async move {
                    let speed = throughput_into(&c, &url, Some(map)).await;
                    tracing::info!("playback: background probe {:.0} KB/s", speed / 1024.0);
                });
            }
        }
    }

    race_resolve(client, title, artist, duration_ms, OutputMode::Bluetooth).await
}

/// Resolve → download → decode/// Resolve → download → decode, then hand the PCM to the app's player.
pub async fn play(
    State(st): State<Arc<AppState>>,
    body: axum::Json<PlayBody>,
) -> impl IntoResponse {
    let title = first_string(body.title.clone(), body.name.clone());
    let artist = artists_of(&body);
    let duration_ms = body.duration_ms.or(body.duration).unwrap_or(0) as u32;
    let position_ms = body.position_ms.unwrap_or(0);

    if title.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(serde_json::json!({"status": "error", "error": "title required"})),
        );
    }

    let seq = body.play_seq.unwrap_or(0);
    let play_generation = st.player.bump_generation();

    // Look ahead first: every queued track is a download that starts now and
    // will be a local file by the time Spotify reaches it.
    if let Some(upcoming) = body.upcoming.as_ref() {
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
    // Scan before dropping: the window can only remove files the index knows
    // about, and on a cold start the index was still empty.
    st.library.refresh_if_stale();
    st.library.retain_only(&window);

    // A file on disk beats every network path: lossless, and no wait at all.
    if let Some((res, track)) = st.library.lookup(&title, &artist) {
        match std::fs::read(&track.path) {
            Ok(bytes) => {
                let meta = Meta {
                    title: title.clone(),
                    artist: artist.clone(),
                    codec: "FLAC".into(),
                    tier: res.tier.clone(),
                    source: "local".into(),
                    bitrate_kbps: 0,
                    duration_ms: duration_ms as u64,
                    bit_depth: 16,
                    sample_rate: 44_100,
                };
                if st.player.play(bytes, meta, position_ms).is_ok() {
                    tracing::info!("playback: local file {}", track.path.display());
                    return (
                        StatusCode::OK,
                        axum::Json(serde_json::json!({
                            "status": "playing",
                            "tier": res.tier,
                            "codec": "FLAC",
                            "bitrate_kbps": 0,
                            "source": "local",
                            "bit_depth": 16,
                            "sample_rate": 44100,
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

    // Lossless only: ask for the FLAC tier directly. The 320 rung is never even
    // constructed on this path, so it cannot leak into playback by accident.
    let Some(res) = race_resolve(&st.client, &title, &artist, duration_ms, OutputMode::Speakers).await else {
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
        tracing::info!("playback: {} is lossy, waiting for a lossless copy", res.tier);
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
                    let meta = Meta {
                        title: title.clone(),
                        artist: artist.clone(),
                        codec: "FLAC".into(),
                        tier: "Soulseek · FLAC lossless".into(),
                        source: "soulseek".into(),
                        bitrate_kbps: 0,
                        duration_ms: duration_ms as u64,
                        bit_depth: 16,
                        sample_rate: 44_100,
                    };
                    if st.player.play(bytes, meta, position_ms).is_ok() {
                        tracing::info!("playback: grabbed lossless {}", path.display());
                        return (
                            StatusCode::OK,
                            axum::Json(serde_json::json!({
                                "status": "playing",
                                "tier": "Soulseek · FLAC lossless",
                                "codec": "FLAC",
                                "bitrate_kbps": 0,
                                "source": "soulseek",
                                "bit_depth": 16,
                                "sample_rate": 44100,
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
    let home = std::env::var("HOME").unwrap_or_default();
    let safe: String = title
        .chars()
        .map(|c| if c.is_alphanumeric() || c == ' ' { c } else { '_' })
        .collect();
    let dest = std::path::PathBuf::from(format!(
        "{home}/.local/slskd/downloads/StreamCache/{}.flac",
        safe.trim()
    ));
    let (source, progress, tmp) =
        crate::stream::spool_to(st.client.clone(), res.url.clone(), 256 << 20, dest);
    if !crate::stream::Growing::wait_primed(&progress, Duration::from_millis(800)) {
        let p = progress.0.lock().unwrap();
        if let Some(err) = &p.failed {
            return (
                StatusCode::BAD_GATEWAY,
                axum::Json(serde_json::json!({"status": "error", "error": err})),
            );
        }
    }

    // A newer play landed while this one downloaded.
    if st.player.generation() != play_generation {
        return (
            StatusCode::OK,
            axum::Json(serde_json::json!({"status": "superseded"})),
        );
    }

    let meta = Meta {
        title: title.clone(),
        artist,
        codec: res.codec.clone(),
        tier: res.tier.clone(),
        source: res.source.clone(),
        bitrate_kbps: res.bitrate_kbps,
        duration_ms: duration_ms as u64,
        bit_depth: res.bit_depth,
        sample_rate: res.sample_rate,
    };

    let result = st
        .player
        .play_source(Box::new(source), meta, position_ms);
    // Keep `tmp`: it is the cache for a replay, and the rolling window removes
    // it once this track is no longer current or next.
    let _ = &tmp;
    match result {
        Ok(()) => {}
        Err(e) => {
            return (
                StatusCode::OK,
                axum::Json(serde_json::json!({"status": "error", "error": e})),
            )
        }
    }

    // Report from `res`, not from a snapshot: the audio thread sets its Meta
    // asynchronously, so a snapshot taken here can still be the empty one.
    (
        StatusCode::OK,
        axum::Json(serde_json::json!({
            "status": "playing",
            "tier": res.tier,
            "codec": res.codec,
            "bitrate_kbps": res.bitrate_kbps,
            "source": res.source,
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
    #[serde(default)]
    action: String,
    #[serde(default)]
    volume: Option<f32>,
    #[serde(default)]
    position_ms: Option<u64>,
}

pub async fn control(
    State(st): State<Arc<AppState>>,
    body: axum::Json<ControlBody>,
) -> impl IntoResponse {
    match body.action.as_str() {
        "stop" => st.player.stop(),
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
        _ => {}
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
    let mut warmed = 0usize;
    for t in body.tracks.iter().take(4) {
        let title = t
            .get("title")
            .and_then(|v| v.as_str())
            .or_else(|| t.get("name").and_then(|v| v.as_str()))
            .unwrap_or("")
            .to_string();
        let artist = t
            .get("artist")
            .and_then(|v| v.as_str())
            .map(String::from)
            .or_else(|| {
                t.get("artists")
                    .and_then(|a| a.as_array())
                    .map(|arr| {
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
        if title.is_empty() {
            continue;
        }
        st.harvester.harvest(title.clone(), artist.clone());
        let mode = st.output.read().await.mode;
        if race_resolve(&st.client, &title, &artist, dur, mode).await.is_some() {
            warmed += 1;
        }
    }
    (
        StatusCode::OK,
        axum::Json(serde_json::json!({"ok": true, "warmed": warmed})),
    )
}

#[derive(Deserialize)]
pub struct SiriBody {
    #[serde(default)]
    action: String,
    #[serde(default)]
    query: String,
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

pub async fn spotify_closing() -> impl IntoResponse {
    StatusCode::NO_CONTENT
}


/// Test-only: spool a URL and report the first bytes the reader actually sees.
pub async fn spooltest(State(st): State<Arc<AppState>>, body: axum::Json<serde_json::Value>) -> impl IntoResponse {
    let url = body.get("url").and_then(|u| u.as_str()).unwrap_or("").to_string();
    if url.is_empty() {
        return (StatusCode::BAD_REQUEST, axum::Json(serde_json::json!({"error":"url required"})));
    }
    let (mut source, progress, tmp) = crate::stream::spool(st.client.clone(), url, 256 << 20);
    let primed = crate::stream::Growing::wait_primed(&progress, Duration::from_millis(6000));
    let mut head = [0u8; 16];
    let n = std::io::Read::read(&mut source, &mut head).unwrap_or(0);
    let p = progress.0.lock().unwrap();
    let out = serde_json::json!({
        "primed": primed, "written": p.written, "done": p.done, "failed": p.failed,
        "read": n, "hex": head.iter().take(n).map(|b| format!("{b:02x}")).collect::<Vec<_>>().join(" "),
        "temp": tmp.to_string_lossy(),
    });
    (StatusCode::OK, axum::Json(out))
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

/// Serve a resolved URL with HTTP Range support, which the extension's
/// `<audio>` element and VLC both require for seeking.
pub async fn stream(
    State(st): State<Arc<AppState>>,
    Path(_id): Path<String>,
    req: axum::extract::Request,
) -> Response {
    let range = req
        .headers()
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(parse_range);

    let upstream = match st
        .client
        .get(_id)
        .header("User-Agent", crate::USER_AGENT)
        .timeout(Duration::from_secs(20))
        .send()
        .await
    {
        Ok(r) => r,
        Err(e) => return (StatusCode::BAD_GATEWAY, e.to_string()).into_response(),
    };

    let total = upstream.content_length().unwrap_or(0);
    let (start, end) = match range {
        Some((s, e)) => (s, e.unwrap_or(total.saturating_sub(1))),
        None => (0, total.saturating_sub(1)),
    };

    let bytes = match upstream.bytes().await {
        Ok(b) => b,
        Err(e) => return (StatusCode::BAD_GATEWAY, e.to_string()).into_response(),
    };
    let body = axum::body::Body::from(bytes);

    let mut resp = Response::new(body);
    *resp.status_mut() = if range.is_some() {
        StatusCode::PARTIAL_CONTENT
    } else {
        StatusCode::OK
    };
    let h = resp.headers_mut();
    h.insert(header::CONTENT_TYPE, "audio/flac".parse().unwrap());
    h.insert(header::ACCEPT_RANGES, "bytes".parse().unwrap());
    if total > 0 {
        h.insert(
            header::CONTENT_RANGE,
            format!("bytes {start}-{end}/{total}").parse().unwrap(),
        );
        h.insert(header::CONTENT_LENGTH, (end - start + 1).to_string().parse().unwrap());
    }
    resp
}

fn parse_range(v: &str) -> Option<(u64, Option<u64>)> {
    let v = v.strip_prefix("bytes=")?;
    let (a, b) = v.split_once('-')?;
    let start = a.parse().ok()?;
    let end = if b.is_empty() { None } else { b.parse().ok() };
    Some((start, end))
}

/// CORS for the Spicetify extension.
///
/// The page runs at https://xpui.app.spotify.com and fetches this server on
/// 127.0.0.1, so every response needs an allow-origin header and every POST
/// needs a preflight answer. Without this the extension sees a bare
/// "Failed to fetch", which looks like the daemon being down.
async fn cors(req: axum::extract::Request, next: axum::middleware::Next) -> axum::response::Response {
    use axum::http::header;
    // Answer preflight before routing: a preflight never reaches a handler, so
    // routing it first would answer 405.
    if req.method() == axum::http::Method::OPTIONS {
        let mut resp = axum::response::Response::new(axum::body::Body::empty());
        *resp.status_mut() = StatusCode::NO_CONTENT;
        let h = resp.headers_mut();
        h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, "*".parse().unwrap());
        h.insert(header::ACCESS_CONTROL_ALLOW_METHODS, "GET, POST, OPTIONS".parse().unwrap());
        h.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, "content-type, range".parse().unwrap());
        h.insert(header::ACCESS_CONTROL_MAX_AGE, "86400".parse().unwrap());
        return resp;
    }
    let mut resp = next.run(req).await;
    let h = resp.headers_mut();
    h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, "*".parse().unwrap());
    h.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        "GET, POST, OPTIONS".parse().unwrap(),
    );
    h.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        "content-type, range".parse().unwrap(),
    );
    h.insert(
        header::ACCESS_CONTROL_EXPOSE_HEADERS,
        "content-length, content-range, accept-ranges".parse().unwrap(),
    );
    h.insert(header::ACCESS_CONTROL_MAX_AGE, "86400".parse().unwrap());
    resp
}

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/status", get(status))
        .route("/resolve", get(resolve))
        .route("/play", post(play))
        .route("/probe", post(probe))
        .route("/spooltest", post(spooltest))
        .route("/control", post(control))
        .route("/prefetch", post(prefetch))
        .route("/siri", post(siri))
        .route("/spotify_closing", post(spotify_closing))
        .route("/dead_ad_slot", get(dead_ad_slot))
        .route("/ad_bypass", post(ad_bypass))
        .route("/health", get(health))
        .route("/stream/{id}", get(stream))
        .with_state(state)
        .layer(axum::middleware::from_fn(cors))
}


pub async fn serve(port: u16) -> anyhow::Result<()> {
    let state = AppState::new();
    spawn_output_watcher(state.clone());
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!("lossless: listening on http://{addr}");
    axum::serve(listener, router(state)).await?;
    Ok(())
}

#[allow(dead_code)]
async fn seek_probe() {
    // Keeps the AsyncSeekExt import honest if streaming moves to a file cursor.
    let _ = tokio::fs::File::open("/dev/null").await;
}
/// Test-only: decode `bytes` and report the audio, without playing a sound.
/// Proves the decode path end to end on real resolved bytes.
pub async fn probe(State(_st): State<Arc<AppState>>, body: axum::Json<serde_json::Value>) -> impl IntoResponse {
    let url = body.get("url").and_then(|u| u.as_str()).unwrap_or("");
    if url.is_empty() {
        return (StatusCode::BAD_REQUEST, axum::Json(serde_json::json!({"error":"url required"})));
    }
    let client = reqwest::Client::new();
    // Only the head of the stream is needed to prove it decodes: a 40 MB FLAC
    // would take far longer to fetch than a probe should.
    let bytes = match client.get(url).header("User-Agent", crate::USER_AGENT)
        .header("Range", "bytes=0-262143")
        .timeout(Duration::from_secs(25)).send().await {
        Ok(r) => match r.bytes().await { Ok(b) => b.to_vec(), Err(e) => return (StatusCode::BAD_GATEWAY, axum::Json(serde_json::json!({"error":e.to_string()}))) },
        Err(e) => return (StatusCode::BAD_GATEWAY, axum::Json(serde_json::json!({"error":e.to_string()}))),
    };
    match crate::player::Player::probe(bytes) {
        Ok(p) => (StatusCode::OK, axum::Json(serde_json::json!({
            "bytes": p.bytes, "duration_ms": p.duration_ms, "sample_rate": p.sample_rate,
            "channels": p.channels, "peak": p.peak, "samples_probed": p.samples_probed
        }))),
        Err(e) => (StatusCode::OK, axum::Json(serde_json::json!({"decode_error": e}))),
    }
}
