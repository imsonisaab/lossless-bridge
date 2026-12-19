//! Playback for the lossless bridge.
//!
//! The Python daemon drove two headless VLC decks over HTTP ports 19841/19842 and
//! crossfaded between them. That was most of its memory and all of its extra
//! processes. Here one rodio sink plays the resolved stream in-process.
//!
//! Rodio's `OutputStream` and `Sink` are neither `Sync` nor safe to touch from an
//! axum worker, so playback lives on its own thread and this module is only the
//! handle to it: every call is a message. `probe` stays free of the thread and
//! free of the device, so decoding can be verified without making a sound.

use std::io::{BufReader, Cursor, Read, Seek};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::mpsc::{self, Sender};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use cpal::traits::HostTrait;
use rodio::{Decoder, OutputStream, OutputStreamBuilder, Sink, Source};

/// Ack value for a Play that a newer one displaced.
pub const SUPERSEDED: &str = "superseded";

/// Ack value for a Play whose decode/device-open has not finished yet.
///
/// The request is still in flight; `/status` reports the real terminal state
/// from the audio thread's published snapshot.
pub const LOADING: &str = "loading";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    Idle,
    Loading,
    Playing,
    Paused,
}

impl State {
    pub fn as_str(&self) -> &'static str {
        match self {
            State::Idle => "stopped",
            State::Loading => "loading",
            State::Playing => "playing",
            State::Paused => "paused",
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct Meta {
    pub track_uri: String,
    pub title: String,
    pub artist: String,
    pub codec: String,
    pub tier: String,
    pub source: String,
    pub bitrate_kbps: u32,
    pub duration_ms: u64,
    pub bit_depth: u8,
    pub sample_rate: u32,
}

/// Anything rodio can decode from: a finished buffer or a file still growing.
pub trait ReadSeek: Read + Seek + Send + Sync + 'static {}
impl<T: Read + Seek + Send + Sync + 'static> ReadSeek for T {}

/// Delegating wrapper so `Box<dyn ReadSeek>` satisfies rodio's `R: Read + Seek`
/// bound, which a boxed trait object does not implement on its own.
struct BoxReader(Box<dyn ReadSeek>);

impl Read for BoxReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.0.read(buf)
    }
}

impl Seek for BoxReader {
    fn seek(&mut self, from: std::io::SeekFrom) -> std::io::Result<u64> {
        self.0.seek(from)
    }
}

enum Cmd {
    Play { source: Box<dyn ReadSeek>, meta: Meta, position_ms: u64, generation: u64, ack: Sender<Result<(), String>> },
    Pause,
    Resume,
    Stop,
    Volume(f32),
    Scale(f32),
    Seek(u64),
    /// Drop the output stream so the next play opens the CURRENT default
    /// device. Without this the stream opened once (at startup, on the
    /// speakers) and every later play - including one after headphones were
    /// connected - went to that same stale device.
    Reopen,
    Snapshot(Sender<Snapshot>),
}

/// What a decode produced, measured without playing a sound.
#[derive(Debug, Clone)]
pub struct ProbeResult {
    pub bytes: usize,
    pub duration_ms: u64,
    pub sample_rate: u32,
    pub channels: u32,
    pub peak: f64,
    pub samples_probed: u64,
}

#[derive(Debug, Clone)]
pub struct Snapshot {
    pub state: State,
    pub position_ms: u64,
    pub volume: f32,
    pub meta: Meta,
}

/// Live counters written by the audio callback as samples are actually mixed.
///
/// `Sink::empty()` and `Sink::get_pos()` are only updated when the callback
/// pulls the source, and the shared `Snapshot` is only published when the
/// audio thread handles a command. Without these counters the daemon claimed
/// "playing" from the moment of `append()` and reported position 0 forever,
/// even when the decoder was never pulled (a dead or detached output stream).
#[derive(Debug, Default)]
struct LiveProgress {
    samples: AtomicU64,
    started: AtomicBool,
    ended: AtomicBool,
    rate: AtomicU32,
    channels: AtomicU32,
}

impl LiveProgress {
    fn begin(rate: u32, channels: u32) -> Arc<Self> {
        let p = Arc::new(Self::default());
        p.rate.store(rate, Ordering::Relaxed);
        p.channels.store(channels.max(1), Ordering::Relaxed);
        p
    }

    fn started(&self) -> bool {
        self.started.load(Ordering::Relaxed)
    }

    fn ended(&self) -> bool {
        self.ended.load(Ordering::Relaxed)
    }

    /// Interleaved samples pulled so far, converted to track time. `None`
    /// until a decoder has been handed to the mixer at a known rate.
    fn position_ms(&self) -> Option<u64> {
        let rate = self.rate.load(Ordering::Relaxed) as u64;
        let channels = self.channels.load(Ordering::Relaxed) as u64;
        if rate == 0 || channels == 0 {
            return None;
        }
        Some(self.samples.load(Ordering::Relaxed) * 1000 / (rate * channels))
    }
}

/// Counts what the mixer actually pulls out of a decoder.
struct ProgressSource<S> {
    inner: S,
    live: Arc<LiveProgress>,
}

impl<S> ProgressSource<S> {
    fn new(inner: S, live: Arc<LiveProgress>) -> Self {
        Self { inner, live }
    }
}

impl<S: Iterator> Iterator for ProgressSource<S> {
    type Item = S::Item;

    fn next(&mut self) -> Option<Self::Item> {
        let item = self.inner.next();
        if item.is_some() {
            self.live.started.store(true, Ordering::Relaxed);
            self.live.samples.fetch_add(1, Ordering::Relaxed);
        } else {
            self.live.ended.store(true, Ordering::Relaxed);
        }
        item
    }
}

impl<S: Source> Source for ProgressSource<S> {
    fn current_span_len(&self) -> Option<usize> {
        self.inner.current_span_len()
    }
    fn channels(&self) -> rodio::ChannelCount {
        self.inner.channels()
    }
    fn sample_rate(&self) -> rodio::SampleRate {
        self.inner.sample_rate()
    }
    fn total_duration(&self) -> Option<Duration> {
        self.inner.total_duration()
    }
    fn try_seek(&mut self, pos: Duration) -> Result<(), rodio::source::SeekError> {
        self.inner.try_seek(pos)
    }
}

/// The audio thread's last known state, published after every command.
///
/// `/status` reads this instead of round-tripping a `Cmd::Snapshot` with a
/// timeout: a timeout used to fabricate `Idle`, which the extension read as
/// "playback stopped" and restarted a healthy in-flight play.
#[derive(Debug, Clone)]
pub struct SharedSnapshot {
    inner: Arc<parking_lot::RwLock<Snapshot>>,
    /// Counters of the track the deck currently holds. Replaced on every
    /// play, so a stopped old source cannot mark the new one as ended.
    live: Arc<parking_lot::RwLock<Arc<LiveProgress>>>,
}

impl SharedSnapshot {
    fn new() -> Self {
        Self {
            inner: Arc::new(parking_lot::RwLock::new(Snapshot {
                state: State::Idle,
                position_ms: 0,
                volume: 1.0,
                meta: Meta::default(),
            })),
            live: Arc::new(parking_lot::RwLock::new(Arc::new(LiveProgress::default()))),
        }
    }

    /// Start counting a new track, replacing the previous counters.
    fn begin_live(&self, rate: u32, channels: u32) -> Arc<LiveProgress> {
        let live = LiveProgress::begin(rate, channels);
        *self.live.write() = live.clone();
        live
    }

    fn clear_live(&self) {
        *self.live.write() = Arc::new(LiveProgress::default());
    }

    fn publish(&self, s: Snapshot) {
        *self.inner.write() = s;
    }

    /// Never blocks on the audio thread: a stale value is reported as-is.
    ///
    /// The position and the playing/loading decision are overlaid from the
    /// callback counters, so `/status` is honest between commands: it moves
    /// while samples flow, says `loading` before the first one, and stops
    /// saying `playing` once the source has ended.
    pub fn read(&self) -> Snapshot {
        let mut s = self.inner.read().clone();
        if s.state == State::Idle {
            return s;
        }
        let live = self.live.read().clone();
        if let Some(ms) = live.position_ms() {
            s.position_ms = ms;
        }
        if live.ended() {
            if s.state == State::Playing {
                s.state = State::Idle;
            }
        } else if !live.started() && s.state == State::Playing {
            // Appended but not a single sample mixed yet: not "playing".
            s.state = State::Loading;
        }
        s
    }
}

pub struct Player {
    tx: Mutex<Sender<Cmd>>,
    generation: Arc<AtomicU64>,
    shared: SharedSnapshot,
}

impl Player {
    pub fn new() -> Arc<Self> {
        let (tx, rx) = mpsc::channel::<Cmd>();
        // One shared counter is the single source of truth for "is this play
        // stale": both the handle (stamps requests) and the audio thread (rejects
        // superseded ones) read the same atomic, so they cannot drift.
        let generation = Arc::new(AtomicU64::new(0));
        let thread_generation = Arc::clone(&generation);
        let shared = SharedSnapshot::new();
        let thread_shared = shared.clone();
        if let Err(e) = thread::Builder::new()
            .name("lossless-audio".into())
            .spawn(move || audio_thread(rx, thread_generation, thread_shared))
        {
            // Without a thread every send fails; say so loudly at startup
            // rather than letting each play time out into "success".
            tracing::error!("cannot spawn the audio thread: {e}");
        }

        Arc::new(Self {
            tx: Mutex::new(tx),
            generation,
            shared,
        })
    }

    pub fn bump_generation(&self) -> u64 {
        self.generation.fetch_add(1, Ordering::SeqCst) + 1
    }

    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::SeqCst)
    }

    /// Returns Err when the audio thread is gone, so a caller that needs an
    /// ack (Play) can fail honestly instead of waiting for a timeout.
    fn send(&self, cmd: Cmd) -> Result<(), String> {
        self.tx
            .lock()
            .send(cmd)
            .map_err(|e| format!("audio thread gone: {e}"))
    }

    /// Fire-and-forget: a dead thread is logged, not propagated.
    fn send_quiet(&self, cmd: Cmd) {
        if let Err(e) = self.send(cmd) {
            tracing::warn!("{e}");
        }
    }

    /// Decode `bytes` and report what came out. Never opens the device.
    pub fn probe(bytes: Vec<u8>) -> Result<ProbeResult, String> {
        let len = bytes.len();
        let decoder = Decoder::try_from(Cursor::new(bytes)).map_err(|e| format!("decode: {e}"))?;
        let sample_rate = decoder.sample_rate();
        let channels = decoder.channels() as u32;
        let duration_ms = decoder
            .total_duration()
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);

        let mut peak = 0f32;
        let mut samples: u64 = 0;
        let cap = sample_rate as u64 * 4;
        for s in decoder {
            let v = s as f32;
            if v.abs() > peak {
                peak = v.abs();
            }
            samples += 1;
            if samples >= cap {
                break;
            }
        }

        Ok(ProbeResult { bytes: len, duration_ms, sample_rate, channels, peak: peak as f64, samples_probed: samples })
    }

    pub fn play(&self, bytes: Vec<u8>, meta: Meta, position_ms: u64) -> Result<(), String> {
        let gen = self.generation();
        self.play_with_gen(bytes, meta, position_ms, gen)
    }

    pub fn play_with_gen(
        &self,
        bytes: Vec<u8>,
        meta: Meta,
        position_ms: u64,
        generation: u64,
    ) -> Result<(), String> {
        self.play_source_with_gen(Box::new(Cursor::new(bytes)), meta, position_ms, generation)
    }

    /// Play from any seekable reader, including one whose file is still being
    /// written, so time-to-first-sample is a buffer rather than a download.
    pub fn play_source(
        &self,
        source: Box<dyn ReadSeek>,
        meta: Meta,
        position_ms: u64,
    ) -> Result<(), String> {
        let gen = self.generation();
        self.play_source_with_gen(source, meta, position_ms, gen)
    }

    pub fn play_source_with_gen(
        &self,
        source: Box<dyn ReadSeek>,
        meta: Meta,
        position_ms: u64,
        generation: u64,
    ) -> Result<(), String> {
        let (ack_tx, ack_rx) = mpsc::channel();
        self.send(Cmd::Play { source, meta, position_ms, generation, ack: ack_tx })?;
        // A short wait reports a real failure (device missing, bad codec) without
        // stalling the request: an MP4 whose moov atom sits at the end only
        // finishes decoding once the spool has the whole track.
        match ack_rx.recv_timeout(Duration::from_millis(900)) {
            Ok(r) => r,
            // Disconnected means the audio thread is GONE: every later play
            // would "succeed" into permanent silence. Timeout is different:
            // the decode is simply slow (a growing MP4), so the play stands.
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                Err("audio thread is gone".to_string())
            }
            // Timeout is NOT success: the decode/device-open may still fail, and
            // the extension has already muted Spotify. Report a non-terminal
            // "loading" the extension understands; /status carries the real state.
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => Err(LOADING.to_string()),
        }
    }

    pub fn pause(&self) {
        self.send_quiet(Cmd::Pause);
    }
    pub fn resume(&self) {
        self.send_quiet(Cmd::Resume);
    }
    pub fn stop(&self) {
        self.send_quiet(Cmd::Stop);
        self.bump_generation();
    }

    /// Silence the deck WITHOUT bumping the generation.
    ///
    /// A skip must silence the old track instantly, but `stop()` also bumps the
    /// generation - and the `/play` for the new track is issued right after, so
    /// that bump would supersede the very play it is making room for.
    pub fn halt(&self) {
        self.send_quiet(Cmd::Stop);
    }

    /// Forget the open output stream so the next play binds to the CURRENT
    /// default device (headphones plugged in after the daemon started used to
    /// keep playing into the speakers' stale stream forever).
    ///
    /// No generation bump: this is housekeeping, not a user stop, and a `/play`
    /// already in flight must still pass the staleness fence.
    pub fn reopen_output(&self) {
        self.send_quiet(Cmd::Reopen);
    }
    pub fn set_volume(&self, v: f32) {
        self.send_quiet(Cmd::Volume(v));
    }
    pub fn set_scale(&self, v: f32) {
        self.send_quiet(Cmd::Scale(v));
    }
    pub fn seek(&self, ms: u64) {
        self.send_quiet(Cmd::Seek(ms));
    }

    pub fn snapshot(&self) -> Snapshot {
        let (tx, rx) = mpsc::channel();
        if let Err(e) = self.send(Cmd::Snapshot(tx.clone())) {
            // No snapshot: report a stopped player rather than hanging.
            let _ = tx.send(Snapshot {
                state: State::Idle,
                position_ms: 0,
                volume: 1.0,
                meta: Meta::default(),
            });
            tracing::warn!("{e}");
        }
        rx.recv_timeout(Duration::from_millis(600))
            .unwrap_or(Snapshot {
                state: State::Idle,
                position_ms: 0,
                volume: 1.0,
                meta: Meta::default(),
            })
    }

    /// The audio thread's last published state. Never blocks, never invents
    /// `Idle`: `/status` must not claim "stopped" while a decode is in flight.
    pub fn snapshot_shared(&self) -> Snapshot {
        self.shared.read()
    }
}

/// Does the cached stream still point at the default output?
///
/// rodio exposes the sink, not the device list. The old check here opened a
/// SECOND output stream just to see whether it could, and dropped it - a probe
/// that can disturb the device without proving the live stream is producing
/// anything. A stream is now judged by whether its callback actually pulls
/// samples (see `wait_for_samples`), so there is nothing to probe.
fn wait_for_samples(live: &LiveProgress, budget: Duration) -> bool {
    let deadline = Instant::now() + budget;
    while !live.started() {
        if Instant::now() >= deadline {
            return false;
        }
        thread::sleep(Duration::from_millis(5));
    }
    true
}

/// A sink with nothing left to play is not "playing", whatever flag got us
/// here: the extension uses this state to decide whether Spotify stays muted.
fn settle(state: State, sink_empty: bool) -> State {
    if sink_empty && state == State::Playing {
        State::Idle
    } else {
        state
    }
}

/// Open the default output. When the track's own rate is supported by the
/// device, the stream is opened AT that rate: rodio resamples anything that
/// does not match with simple linear interpolation, which rolls off the top
/// end - lossless then sounds dull next to the same song in another player.
/// Anything else (device busy, rate unsupported) falls back to the default
/// stream, so a rate the device cannot do never kills playback.
fn open_stream(preferred_rate: u32) -> Result<OutputStream, String> {
    if preferred_rate > 0 {
        if let Some(device) = cpal::default_host().default_output_device() {
            if let Ok(configs) = rodio::stream::supported_output_configs(&device) {
                for config in configs {
                    if config.sample_rate().0 != preferred_rate {
                        continue;
                    }
                    // Only the rate is ours: channels and format stay as the
                    // device reports them, so we never invent a layout.
                    if let Ok(s) = OutputStreamBuilder::default()
                        .with_device(device)
                        .with_supported_config(&config)
                        .open_stream()
                    {
                        tracing::info!("output stream opened at {preferred_rate} Hz (no resampling)");
                        return Ok(s);
                    }
                    break;
                }
            }
        }
        tracing::info!("device does not take {preferred_rate} Hz, using its default rate");
    }
    match OutputStreamBuilder::open_default_stream() {
        Ok(s) => Ok(s),
        Err(first) => {
            tracing::warn!("audio device open failed ({first}), retrying once");
            OutputStreamBuilder::open_default_stream()
                .map_err(|e| format!("audio device: {e} (first: {first})"))
        }
    }
}

/// The one place that owns the output device.
///
/// `generation` is the shared staleness counter. A `Play` stamped with a value
/// below the current generation has been superseded (a `stop` or newer request
/// bumped it) and must not reach the device.
fn audio_thread(rx: mpsc::Receiver<Cmd>, generation: Arc<AtomicU64>, shared: SharedSnapshot) {
    let mut stream: Option<OutputStream> = None;
    // Which device the open stream was created on; compared on every play.
    let mut opened_on = String::new();
    let mut sink: Option<Sink> = None;
    let mut state = State::Idle;
    let mut meta = Meta::default();
    let mut volume = 1.0f32;
    let mut scale = 1.0f32;

    // Publish helper: /status reads this without touching the audio thread.
    macro_rules! publish {
        () => {{
            // `Sink::empty()` is unreliable here: the queue keeps the sink
            // non-empty forever, so it said "playing" even after the source
            // ended. Our own counter knows when the decoder actually ended.
            let ended = sink
                .as_ref()
                .map(|_| shared.live.read().ended())
                .unwrap_or(false);
            let settled = settle(state, ended);
            shared.publish(Snapshot {
                state: settled,
                position_ms: sink
                    .as_ref()
                    .map(|s| s.get_pos().as_millis() as u64)
                    .unwrap_or(0),
                volume,
                meta: meta.clone(),
            });
        }};
    }

    // `while let Ok(..)` ends the loop the moment every sender is dropped, so a
    // dead handle shuts the thread down cleanly instead of spinning.
    // The audio thread used to block in `recv()` until the next command, so the
    // published snapshot never moved during playback: `/status` reported
    // `time: 0.0` for a track that was playing fine, and the extension's
    // progress logic saw a dead deck. A 500 ms tick republishes the live
    // sink position between commands.
    loop {
        let cmd = match rx.recv_timeout(Duration::from_millis(500)) {
            Ok(cmd) => cmd,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                publish!();
                continue;
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
        };
        match cmd {
            Cmd::Play { source, meta: m, position_ms, generation: gen, ack } => {
                // Superseded before we even looked at it: drop it, but still ack
                // so the caller is never left waiting on a silent receiver.
                if gen < generation.load(Ordering::SeqCst) {
                    // Report it as superseded, not success: the HTTP layer maps
                    // this to {"status":"superseded"} and the extension knows
                    // another play owns the deck.
                    let _ = ack.send(Err(SUPERSEDED.to_string()));
                    continue;
                }
                let result = (|| -> Result<(), String> {
                    let decoder = Decoder::try_from(BufReader::new(BoxReader(source)))
                        .map_err(|e| format!("decode: {e}"))?;
                    let live = shared.begin_live(decoder.sample_rate(), decoder.channels() as u32);
                    // Re-open when the default device changed since the stream
                    // was opened (headphones plugged in / unplugged). Keeping
                    // the old stream meant audio stayed on the speakers even
                    // though the system output was the headset.
                    let want = crate::output::default_output_name();
                    if stream.is_none() || (!want.is_empty() && want != opened_on) {
                        // Open at the track's own rate when the device can take
                        // it: the mixer's resampler is linear interpolation and
                        // dulls the top end.
                        stream = Some(open_stream(decoder.sample_rate())?);
                        opened_on = crate::output::default_output_name();
                    }
                    // `Decoder::try_from` can block for seconds on a growing
                    // source; a Stop or newer Play may have landed meanwhile.
                    if gen < generation.load(Ordering::SeqCst) {
                        return Err(SUPERSEDED.to_string());
                    }
                    // Clone the mixer so `stream` can be dropped below without a
                    // live borrow (a dead stream is reopened on the next play).
                    let mixer = stream
                        .as_ref()
                        .ok_or("no output stream")?
                        .mixer()
                        .clone();
                    // The old sink is stopped only after the new one really plays:
                    // stopping it first left a silent gap at every track change
                    // ("beech me pause ho jata hai").
                    let old_sink = sink.take();
                    let s = Sink::connect_new(&mixer);
                    s.set_volume(volume * scale);
                    // Append BEFORE seeking: calling try_seek on an empty sink
                    // is a silent no-op, so mid-song resumes always started at 0:00.
                    s.append(ProgressSource::new(decoder, live.clone()));
                    // An appended sink is not "playing": only the mixer callback
                    // can prove a sample came out. A dead output stream accepts
                    // the append and plays nothing, which is exactly the
                    // "playing but silent, position 0" bug.
                    // 300 ms was short for a cold decoder on a busy machine, and a
                    // timeout threw the whole output stream away. Give it real time.
                    if !wait_for_samples(&live, Duration::from_millis(1_500)) {
                        s.stop();
                        stream = None;
                        state = State::Idle;
                        meta = Meta::default();
                        return Err("output stream produced no samples".to_string());
                    }
                    // The new sink is playing: now the old one can go.
                    if let Some(old) = old_sink { old.stop(); }
                    if position_ms > 0 {
                        if let Err(e) = s.try_seek(Duration::from_millis(position_ms)) {
                            tracing::debug!("initial seek to {position_ms}ms unsupported: {e}");
                        }
                    }
                    sink = Some(s);
                    state = State::Playing;
                    meta = m;
                    publish!();
                    Ok(())
                })();
                if let Err(e) = &result {
                    tracing::warn!("playback failed: {e}");
                }
                publish!();
                let _ = ack.send(result);
            }
            Cmd::Pause => {
                if let Some(s) = sink.as_ref() {
                    s.pause();
                    state = State::Paused;
                }
                publish!();
            }
            Cmd::Resume => {
                if let Some(s) = sink.as_ref() {
                    s.play();
                    state = State::Playing;
                }
                publish!();
            }
            Cmd::Reopen => {
                // Stop first so the old device goes quiet, then drop the
                // stream: the next Play re-opens whatever is default by then.
                if let Some(s) = sink.take() {
                    s.stop();
                }
                stream = None;
                opened_on.clear();
                shared.clear_live();
                state = State::Idle;
                publish!();
            }
            Cmd::Stop => {
                if let Some(s) = sink.take() {
                    s.stop();
                }
                shared.clear_live();
                state = State::Idle;
                meta = Meta::default();
                publish!();
            }
            Cmd::Volume(v) => {
                // `clamp` does not sanitise NaN (every comparison with it is
                // false), and a NaN volume silences the sink for good. A bad
                // value from the client must never reach the audio thread.
                if !v.is_finite() {
                    tracing::warn!("ignoring non-finite volume {v}");
                    publish!();
                    continue;
                }
                volume = v.clamp(0.0, 1.0);
                if let Some(s) = sink.as_ref() {
                    s.set_volume(volume * scale);
                }
                publish!();
            }
            Cmd::Scale(v) => {
                if !v.is_finite() {
                    tracing::warn!("ignoring non-finite scale {v}");
                    publish!();
                    continue;
                }
                scale = v.clamp(0.0, 1.0);
                if let Some(s) = sink.as_ref() {
                    s.set_volume(volume * scale);
                }
                publish!();
            }
            Cmd::Seek(ms) => {
                if let Some(s) = sink.as_ref() {
                    // A refused seek is silent otherwise, and "seek did
                    // nothing" is impossible to debug from the outside.
                    if let Err(e) = s.try_seek(Duration::from_millis(ms)) {
                        tracing::debug!("seek to {ms}ms refused: {e:?}");
                    }
                }
                publish!();
            }
            Cmd::Snapshot(tx) => {
                // A sink that has played out its source keeps reporting
                // "playing" forever. The extension trusts that state to keep
                // Spotify muted, so a dead stream became minutes of silence.
                // Report what is actually audible instead.
                publish!();
                let _ = tx.send(shared.read());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A non-finite volume must be rejected, not clamped: `f32::clamp` leaves
    /// NaN alone (every comparison with it is false) and a NaN volume silences
    /// the sink for good. The check lives before the clamp, so it is pinned here.
    #[test]
    fn nan_volume_is_not_clamped_into_a_valid_value() {
        let nan = f32::NAN;
        assert!(nan.clamp(0.0, 1.0).is_nan(), "clamp does not sanitise NaN");
        assert!(!nan.is_finite(), "the guard's predicate must reject it");
        // Infinity IS clamped, which is why the guard is about finiteness.
        assert_eq!(f32::INFINITY.clamp(0.0, 1.0), 1.0);
        assert!((0.42f32).is_finite());
    }

    /// Pulling samples through the wrapper is what proves playback: the
    /// counters must move with the decoder, and end when it ends.
    #[test]
    fn progress_source_counts_samples_and_end() {
        let live = LiveProgress::begin(44_100, 2);
        let pcm = vec![0.1f32; 400];
        let mut src = ProgressSource::new(
            rodio::buffer::SamplesBuffer::new(2, 44_100, pcm),
            live.clone(),
        );
        assert_eq!(src.channels(), 2, "wrapper must delegate channels");
        assert_eq!(src.sample_rate(), 44_100, "wrapper must delegate rate");
        assert!(!live.started(), "nothing pulled yet");

        let _: Vec<f32> = src.by_ref().take(200).collect();
        assert!(live.started(), "samples pulled must mark it started");
        // 200 interleaved samples / 2 channels = 100 frames at 44.1 kHz.
        assert_eq!(live.position_ms(), Some(2));
        assert!(!live.ended());

        let rest: Vec<f32> = src.collect();
        assert_eq!(rest.len(), 200);
        assert!(live.ended(), "the decoder ending must mark it ended");
    }

    /// The bug: state was `Playing` from the moment of `append()`, so a sink
    /// that the mixer never pulled still looked healthy, with position 0.
    #[test]
    fn snapshot_is_loading_until_samples_flow_and_idle_once_ended() {
        let shared = SharedSnapshot::new();
        shared.publish(Snapshot {
            state: State::Playing,
            position_ms: 0,
            volume: 1.0,
            meta: Meta::default(),
        });
        let live = shared.begin_live(44_100, 2);

        assert_eq!(shared.read().state, State::Loading, "appended is not playing");
        assert_eq!(shared.read().position_ms, 0);

        // One second of stereo audio actually mixed.
        live.samples.fetch_add(44_100 * 2, Ordering::Relaxed);
        live.started.store(true, Ordering::Relaxed);
        let s = shared.read();
        assert_eq!(s.state, State::Playing, "samples flowing is playing");
        assert_eq!(s.position_ms, 1000, "position comes from the callback");

        live.ended.store(true, Ordering::Relaxed);
        assert_eq!(shared.read().state, State::Idle, "an ended source is not playing");

        // A stop clears the counters so the next track starts at zero.
        shared.clear_live();
        assert_eq!(shared.read().position_ms, 0);
    }

    #[test]
    fn probe_rejects_garbage_without_panicking() {
        assert!(Player::probe(b"not audio at all".to_vec()).is_err());
    }

    #[test]
    fn state_strings_match_the_extension_contract() {
        assert_eq!(State::Idle.as_str(), "stopped");
        assert_eq!(State::Playing.as_str(), "playing");
        assert_eq!(State::Paused.as_str(), "paused");
    }

    #[test]
    fn snapshot_on_a_fresh_player_is_idle() {
        // No device is opened just by asking for state.
        let p = Player::new();
        let s = p.snapshot();
        assert_eq!(s.state, State::Idle);
        assert_eq!(s.position_ms, 0);
    }

    #[test]
    fn an_empty_sink_is_not_playing() {
        // The muted-for-ten-minutes bug: a dead stream still reported "playing"
        // so the extension kept Spotify at volume 0.
        assert_eq!(settle(State::Playing, true), State::Idle);
        assert_eq!(settle(State::Playing, false), State::Playing);
        // Paused must never be rewritten: a pause keeps the sink non-empty,
        // but even a paused-and-drained sink is a pause, not a stop.
        assert_eq!(settle(State::Paused, true), State::Paused);
        assert_eq!(settle(State::Idle, true), State::Idle);
    }

    #[test]
    fn stop_twice_does_not_panic() {
        // Double-stop must be a harmless no-op, not a panic or a double-free.
        let p = Player::new();
        p.stop();
        p.stop();
        assert_eq!(p.snapshot().state, State::Idle);
    }

    #[test]
    fn halt_silences_without_bumping_the_generation() {
        // A skip sends /control halt microseconds before /play. If halt bumped
        // the generation, that /play would be rejected as superseded and the
        // listener got silence. stop() MUST bump (it ends the session);
        // halt() MUST NOT.
        let p = Player::new();
        let before = p.generation();
        p.halt();
        assert_eq!(p.generation(), before, "halt must not bump the generation");
        assert_eq!(p.snapshot().state, State::Idle, "halt must silence the deck");

        p.stop();
        assert!(p.generation() > before, "stop must bump the generation");
    }

    #[test]
    fn a_halted_deck_does_not_supersede_the_next_play() {
        // The exact skip sequence: halt, then a Play stamped with the same
        // generation the /play handler computed. It must not be treated as
        // stale.
        let p = Player::new();
        let gen = p.generation();
        p.halt();
        // The fence the audio thread applies before touching the device.
        assert!(
            gen >= p.generation(),
            "a play stamped {gen} was superseded by halt (now {})",
            p.generation()
        );
    }

    #[test]
    fn reopening_the_output_does_not_supersede_the_next_play() {
        // Same contract as halt: dropping the stale stream so the next play
        // binds the CURRENT default device (headphones just connected) is
        // housekeeping, not a user stop, so it must not bump the generation.
        let p = Player::new();
        let gen = p.generation();
        p.reopen_output();
        assert_eq!(p.generation(), gen, "reopen must not bump the generation");
        assert_eq!(p.snapshot().state, State::Idle, "reopen clears the deck");
    }
}
