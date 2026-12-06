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
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Sender};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use parking_lot::Mutex;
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

/// The audio thread's last known state, published after every command.
///
/// `/status` reads this instead of round-tripping a `Cmd::Snapshot` with a
/// timeout: a timeout used to fabricate `Idle`, which the extension read as
/// "playback stopped" and restarted a healthy in-flight play.
#[derive(Debug, Clone)]
pub struct SharedSnapshot {
    inner: Arc<parking_lot::RwLock<Snapshot>>,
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
        }
    }

    fn publish(&self, s: Snapshot) {
        *self.inner.write() = s;
    }

    /// Never blocks on the audio thread: a stale value is reported as-is.
    pub fn read(&self) -> Snapshot {
        self.inner.read().clone()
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
/// rodio exposes the sink, not the device list, so the cheapest honest probe is
/// "can we still open the default stream?". A queued play is exactly the moment
/// it is safe to find out: reopening is cheap and the old sink is about to be
/// replaced anyway. If the probe fails we keep the existing stream (a transient
/// failure must not kill a working one) and let the caller's own
/// `open_stream()` retry path handle a real loss.
fn device_still_default(current: &Option<OutputStream>) -> bool {
    if current.is_none() {
        return false;
    }
    match OutputStreamBuilder::open_default_stream() {
        Ok(probe) => {
            drop(probe);
            true
        }
        Err(_) => false,
    }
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

/// Open the default output, retrying once: a transient CoreAudio failure
/// (device change, sleep/wake) should not kill playback permanently.
fn open_stream() -> Result<OutputStream, String> {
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
    let mut sink: Option<Sink> = None;
    let mut state = State::Idle;
    let mut meta = Meta::default();
    let mut volume = 1.0f32;
    let mut scale = 1.0f32;

    // Publish helper: /status reads this without touching the audio thread.
    macro_rules! publish {
        () => {{
            let empty = sink.as_ref().is_some_and(|s| s.empty());
            let settled = settle(state, empty);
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
                    eprintln!(
                        "TRACE decoder: rate={} ch={} dur={:?}",
                        decoder.sample_rate(),
                        decoder.channels(),
                        decoder.total_duration()
                    );
                    // Re-open on a dead or missing device: unplugging
                    // headphones or a CoreAudio change used to leave audio
                    // dead until the daemon restarted.
                    if stream.is_none() {
                        stream = Some(open_stream()?);
                    }
                    // `Decoder::try_from` can block for seconds on a growing
                    // source; a Stop or newer Play may have landed meanwhile.
                    if gen < generation.load(Ordering::SeqCst) {
                        return Err(SUPERSEDED.to_string());
                    }
                    // Re-open the device when the old stream is dead or the
                    // default output changed (headphone unplug, CoreAudio
                    // switch). Caching the first OutputStream forever left the
                    // sink non-empty and the listener in silence until restart.
                    if stream.is_some() && !device_still_default(&stream) {
                        tracing::info!("audio device changed: reopening the output stream");
                        if let Some(old) = sink.take() {
                            old.stop();
                        }
                        stream = None;
                    }
                    if stream.is_none() {
                        stream = Some(open_stream()?);
                    }
                    let handle = stream.as_ref().ok_or("no output stream")?;
                    if let Some(old) = sink.take() {
                        old.stop();
                    }
                    let s = Sink::connect_new(handle.mixer());
                    s.set_volume(volume * scale);
                    // Append BEFORE seeking: calling try_seek on an empty sink
                    // is a silent no-op, so mid-song resumes always started at 0:00.
                    s.append(decoder);
                    eprintln!(
                        "TRACE after append: empty={} pos={:?} stream_cfg={:?}",
                        s.empty(),
                        s.get_pos(),
                        handle.config()
                    );
                    std::thread::sleep(Duration::from_millis(1000));
                    eprintln!("TRACE +1s: empty={} pos={:?}", s.empty(), s.get_pos());
                    std::thread::sleep(Duration::from_millis(1000));
                    eprintln!("TRACE +2s: empty={} pos={:?}", s.empty(), s.get_pos());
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
            Cmd::Stop => {
                if let Some(s) = sink.take() {
                    s.stop();
                }
                state = State::Idle;
                meta = Meta::default();
                publish!();
            }
            Cmd::Volume(v) => {
                volume = v.clamp(0.0, 1.0);
                if let Some(s) = sink.as_ref() {
                    s.set_volume(volume * scale);
                }
                publish!();
            }
            Cmd::Scale(v) => {
                scale = v.clamp(0.0, 1.0);
                if let Some(s) = sink.as_ref() {
                    s.set_volume(volume * scale);
                }
                publish!();
            }
            Cmd::Seek(ms) => {
                if let Some(s) = sink.as_ref() {
                    let _ = s.try_seek(Duration::from_millis(ms));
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
}
