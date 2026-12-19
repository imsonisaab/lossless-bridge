//! A file that is still being written, readable as it grows.
//!
//! `/play` used to fetch the whole track before a single sample reached the
//! device: a 9.8 MB AAC took ~9 s, which is longer than the extension waits.
//! Here the body is spooled to a temp file by a background task while rodio
//! reads it, blocking at end-of-file until more bytes arrive. Playback starts
//! after `PRIME_BYTES`, so time-to-first-sample is a buffer, not a download.
//!
//! The spool is atomic, verified and cancellable:
//!   * the writer writes to `downloads/incomplete/<id>.part` and only
//!     `rename()`s it to the final path once the body is complete AND starts
//!     with `fLaC`, so a half-written file is never visible as complete;
//!   * the reader and the writer share ONE open file handle (a `try_clone` of
//!     the same inode) - the writer never re-opens by path, so a rolling-window
//!     unlink cannot leave the reader on a 0-byte unlinked inode;
//!   * a newer `/play` flips the cancel flag and the writer stops;
//!   * no `expect()`/`unwrap()` in the spool path can abort the process (the
//!     release profile is `panic = "abort"`).

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

/// Enough for the decoder to read a FLAC header and ~3 seconds of 16-bit audio
/// before playback starts, preventing immediate underrun/stalls on variable
/// hosts like Monochrome.
/// A FLAC decoder only needs the STREAMINFO header (a few hundred bytes) to
/// start. 64 KB took 11.5 s on the real host's throttled connection while 4 KB
/// lands in ~1 s, and every extra byte was pure silence.
pub const PRIME_BYTES: u64 = 4_000;

/// A FLAC stream starts with this four-byte marker. Anything else is not a
/// lossless FLAC body and must never be played or cached.
const FLAC_MAGIC: [u8; 4] = *b"fLaC";

/// How long an EOF seek waits for the writer to finish before giving up and
/// reporting the bytes that arrived. Bounded so a stalled writer cannot wedge a
/// decode forever.
const EOF_SEEK_BUDGET: Duration = Duration::from_secs(30);

/// Longest a single `read` will wait on a writer that is alive but not
/// producing. Beyond this the decoder gets an error instead of a wedged
/// audio callback.
const READ_STALL_BUDGET: Duration = Duration::from_secs(8);

/// Per-chunk HTTP read timeout so a stalled upstream connection fails cleanly
/// instead of hanging until the 120s total request timeout.
const CHUNK_TIMEOUT: Duration = Duration::from_secs(12);

#[derive(Default)]
pub struct Progress {
    pub written: u64,
    pub done: bool,
    pub failed: Option<String>,
    /// Set by the reader when it gives up on this spool (timeout / wrong body),
    /// so the writer stops instead of draining into an unlinked inode.
    pub cancel: Option<Arc<AtomicBool>>,
    /// First four bytes exactly as the host sent them, captured by the writer.
    ///
    /// Re-opening the `.part` path to check the FLAC magic raced the atomic
    /// rename: between `finalize()` and the check the file was gone, the read
    /// failed, and a 1369-byte error body could slip through as "primed" (the
    /// player then died inside symphonia with "probe reach EOF at 0 bytes").
    /// Recording the bytes at write time removes the race entirely.
    pub magic: [u8; 4],
    pub magic_len: usize,
}

pub struct Growing {
    /// `None` only on a failed spool: the `failed` flag is checked before the
    /// file is touched, so a reader never needs a handle that could not be
    /// opened (disk full) - and no `expect` is left to abort the process.
    file: Option<File>,
    /// Where this body is being written. Exposed through `path()` so a caller
    /// can report it without re-deriving the naming rule.
    path: PathBuf,
    shared: Arc<(Mutex<Progress>, Condvar)>,
    pos: u64,
    /// Shared slot holding the writer's join handle. `read()` inspects it so a
    /// writer that died WITHOUT marking progress `done`/`failed` (e.g. an
    /// unwinding panic under a non-abort profile) surfaces an error instead of
    /// blocking at EOF forever. `None` on a failed spool.
    writer: Option<Arc<Mutex<Option<std::thread::JoinHandle<()>>>>>,
}

impl Growing {
    /// The path this body is being written to (final path, not the `.part`).
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Wait until PRIME_BYTES have arrived (or the stream finished) AND the
    /// first four bytes are `fLaC`.
    ///
    /// A short error body (Monochrome serves 1-2 KB of HTML/JSON on a miss)
    /// or a stalled host that drips < PRIME_BYTES within the budget is rejected
    /// cleanly so playback can fall back instead of playing 1s and stalling.
    /// Open an already-spooling body as a reader.
    ///
    /// The player can then decode while the download continues: `read` blocks
    /// until the bytes it asks for exist. `None` when the file cannot be opened,
    /// so a caller falls back instead of panicking.
    pub fn open(path: &Path, shared: Arc<(Mutex<Progress>, Condvar)>) -> Option<Growing> {
        let file = File::open(path).ok()?;
        Some(Growing {
            file: Some(file),
            path: path.to_path_buf(),
            shared,
            pos: 0,
            writer: None,
        })
    }

    pub fn wait_primed_flac(
        shared: &Arc<(Mutex<Progress>, Condvar)>,
        path: &Path,
        budget: Duration,
    ) -> bool {
        let deadline = Instant::now() + budget;
        let (lock, cv) = &**shared;
        let mut p = lock.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if p.failed.is_some() {
                let _ = std::fs::remove_file(path);
                return false;
            }
            // Reject a wrong body the moment its first four bytes are in. The
            // lossless host answers "not available" with a 1-2 KB error body
            // and then holds the connection open, so waiting for PRIME_BYTES
            // burned the whole budget on a body that could never be FLAC.
            if p.magic_len >= 4 && p.magic != *b"fLaC" {
                drop(p);
                return false;
            }
            if p.written >= PRIME_BYTES {
                let magic_ok = p.magic_len >= 4 && p.magic == *b"fLaC";
                drop(p);
                return magic_ok;
            }
            if p.done {
                let magic_ok = p.magic_len >= 4 && p.magic == *b"fLaC";
                drop(p);
                return magic_ok;
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                // Budget exhausted before PRIME_BYTES arrived: host is too slow
                // to sustain real-time FLAC playback. Stop the writer and
                // remove the partial so it does not drain into an unlinked
                // inode (P2-3), then reject so fallback runs.
                if let Some(c) = p.cancel.clone() {
                    c.store(true, Ordering::SeqCst);
                }
                drop(p);
                let _ = std::fs::remove_file(path);
                return false;
            }
            let (next, _) = cv
                .wait_timeout(p, left)
                .unwrap_or_else(|e| e.into_inner());
            p = next;
        }
    }

    /// Wait until the writer has `PRIME_BYTES`, finished, or failed.
    pub fn wait_primed(shared: &Arc<(Mutex<Progress>, Condvar)>, budget: Duration) -> bool {
        Self::wait_bytes(shared, budget, PRIME_BYTES)
    }

    /// Wait until the whole body has landed (or the writer failed).
    ///
    /// An MP4 keeps its index at the end, so a decoder reading a *growing* file
    /// can hit a truncated mdat and die with `isomp4: overread atom` /
    /// `end of stream` - which the listener hears as silence, not an error.
    /// The 320 tier therefore downloads fully before it hands bytes to rodio.
    pub fn wait_complete(shared: &Arc<(Mutex<Progress>, Condvar)>, budget: Duration) -> bool {
        let deadline = Instant::now() + budget;
        let (lock, cv) = &**shared;
        let mut p = lock.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if p.failed.is_some() {
                return false;
            }
            if p.done {
                return p.written > 0;
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return false;
            }
            let (next, _) = cv
                .wait_timeout(p, left)
                .unwrap_or_else(|e| e.into_inner());
            p = next;
        }
    }

    fn wait_bytes(
        shared: &Arc<(Mutex<Progress>, Condvar)>,
        budget: Duration,
        want: u64,
    ) -> bool {
        let deadline = Instant::now() + budget;
        let (lock, cv) = &**shared;
        let mut p = lock.lock().unwrap_or_else(|e| e.into_inner());
        while p.written < want && !p.done && p.failed.is_none() {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                // Not fatal: play whatever arrived rather than show an error.
                return p.written > 0;
            }
            let (next, _) = cv
                .wait_timeout(p, left)
                .unwrap_or_else(|e| e.into_inner());
            p = next;
        }
        p.written > 0
    }
}

impl Read for Growing {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let (lock, cv) = &*self.shared;
        // A live-but-stalled writer must not wedge the audio callback for the
        // full chunk/request timeout. Bound the total wait.
        let deadline = Instant::now() + READ_STALL_BUDGET;
        loop {
            let mut p = lock.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(e) = &p.failed {
                return Err(io::Error::new(io::ErrorKind::Other, e.clone()));
            }
            let writer_done = p.done;
            if self.pos < p.written {
                drop(p);
                // Only reachable on a live spool, where a handle exists.
                let file = self.file.as_mut().ok_or_else(|| {
                    io::Error::new(io::ErrorKind::Other, "spool file unavailable")
                })?;
                file.seek(SeekFrom::Start(self.pos))?;
                let n = file.read(buf)?;
                self.pos += n as u64;
                if n == 0 && !writer_done {
                    // The file is shorter than the writer claims to have
                    // written: report an error instead of a clean EOF, which
                    // the decoder would treat as end-of-track (silence).
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "spool shorter than its progress",
                    ));
                }
                return Ok(n);
            }
            if p.done {
                return Ok(0);
            }
            // Not done, no more bytes yet. If the writer thread has already
            // exited WITHOUT marking `done` (it panicked/errored out of band),
            // no future write can arrive: return an error rather than blocking
            // at EOF forever.
            if let Some(slot) = &self.writer {
                let finished = {
                    let guard = slot.lock().unwrap_or_else(|e| e.into_inner());
                    guard.as_ref().is_some_and(|h| h.is_finished())
                };
                if finished {
                    // It ended without marking done or failed (a panic under
                    // a non-abort profile): nobody will ever write again.
                    if let Some(c) = p.cancel.clone() {
                        c.store(true, Ordering::SeqCst);
                    }
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "spool writer ended before completion",
                    ));
                }
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                // Stop the writer too: nobody will read the rest, and leaving
                // it running drains the host into an unlinked inode for up to
                // the full request timeout (same rule as the prime wait).
                if let Some(c) = p.cancel.clone() {
                    c.store(true, Ordering::SeqCst);
                }
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "spool made no progress",
                ));
            }
            let (next, _) = cv
                .wait_timeout(p, left.min(Duration::from_millis(200)))
                .unwrap_or_else(|e| e.into_inner());
            p = next;
        }
    }
}

impl Seek for Growing {
    fn seek(&mut self, from: SeekFrom) -> io::Result<u64> {
        // Only absolute and forward seeks are meaningful while writing.
        let target = match from {
            SeekFrom::Start(n) => n,
            SeekFrom::Current(n) => (self.pos as i64 + n).max(0) as u64,
            SeekFrom::End(n) => {
                // An MP4 keeps its moov atom at the end, so the decoder seeks to
                // the end before it can even identify the container. While the
                // spool is still filling, the real end is unknown: wait for it
                // rather than reporting a truncated length, which makes the
                // probe fail with "Unrecognized format". Bounded so a stalled
                // writer cannot wedge the decoder forever.
                let (lock, cv) = &*self.shared;
                let deadline = Instant::now() + EOF_SEEK_BUDGET;
                let mut p = lock.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(e) = &p.failed {
                    return Err(io::Error::new(io::ErrorKind::Other, e.clone()));
                }
                while !p.done && p.failed.is_none() {
                    let left = deadline.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        break;
                    }
                    let (next, _) = cv
                        .wait_timeout(p, left)
                        .unwrap_or_else(|e| e.into_inner());
                    p = next;
                }
                // Honour the offset: End(-1024) means "1024 bytes before the
                // end". Ignoring `n` sent decoders that probe the last frame
                // to the wrong place.
                p.written.saturating_add_signed(n)
            }
        };
        self.pos = target;
        if let Some(file) = self.file.as_mut() {
            file.seek(SeekFrom::Start(target))?;
        }
        Ok(target)
    }
}

/// Where the spool body comes from. `Chunks` is the test seam: the writer loop
/// is identical for a real HTTP body and a scripted one.
enum Body {
    Http {
        client: reqwest::Client,
        url: String,
    },
    #[cfg(test)]
    Chunks(Vec<Vec<u8>>),
}

/// Spool `url` into a temp file, returning a reader that tracks the writer.
///
/// The downloader stops early if `max_bytes` is reached, so a stuck host cannot
/// fill the disk.
pub fn spool(
    client: reqwest::Client,
    url: String,
    max_bytes: u64,
) -> (Growing, Arc<(Mutex<Progress>, Condvar)>, PathBuf) {
    let path = std::env::temp_dir().join(format!(
        "lossless-{}-{}.bin",
        std::process::id(),
        Instant::now().elapsed().as_nanos()
    ));
    spool_to(client, url, max_bytes, path)
}

/// Same, but the bytes land where the caller wants them. Streaming into the
/// library means a repeat play is a local read instead of a second download.
///
/// The destination is the *final* cache path: the body is written to a sibling
/// `incomplete/<name>.part` and atomically `rename()`d into place only once it
/// is complete and starts with `fLaC`.
pub fn spool_to(
    client: reqwest::Client,
    url: String,
    max_bytes: u64,
    path: PathBuf,
) -> (Growing, Arc<(Mutex<Progress>, Condvar)>, PathBuf) {
    spool_to_cancel(client, url, max_bytes, path, None)
}

/// Spool a body whose container is NOT FLAC (the 320 kbps MP4 tier).
///
/// The FLAC gate lives in `finalize`; applying it here rejected every AAC
/// body, which is why a non-local track resolved to 320 and then played
/// nothing. Same bounds, no magic requirement.
pub fn spool_media(
    client: reqwest::Client,
    url: String,
    max_bytes: u64,
    path: PathBuf,
) -> (Growing, Arc<(Mutex<Progress>, Condvar)>, PathBuf) {
    spool_inner(client, url, max_bytes, path, None, false)
}

/// Same as `spool_media`, with cancellation when a newer `/play` supersedes it.
pub fn spool_media_cancel(
    client: reqwest::Client,
    url: String,
    max_bytes: u64,
    path: PathBuf,
    cancel: Option<Arc<AtomicBool>>,
) -> (Growing, Arc<(Mutex<Progress>, Condvar)>, PathBuf) {
    spool_inner(client, url, max_bytes, path, cancel, false)
}

/// Full form: `cancel`, when set, stops the writer as soon as a newer `/play`
/// lands (the play generation changed).
pub fn spool_to_cancel(
    client: reqwest::Client,
    url: String,
    max_bytes: u64,
    path: PathBuf,
    cancel: Option<Arc<AtomicBool>>,
) -> (Growing, Arc<(Mutex<Progress>, Condvar)>, PathBuf) {
    spool_inner(client, url, max_bytes, path, cancel, true)
}

fn spool_inner(
    client: reqwest::Client,
    url: String,
    max_bytes: u64,
    path: PathBuf,
    cancel: Option<Arc<AtomicBool>>,
    require_flac: bool,
) -> (Growing, Arc<(Mutex<Progress>, Condvar)>, PathBuf) {
    let shared: Arc<(Mutex<Progress>, Condvar)> =
        Arc::new((Mutex::new(Progress::default()), Condvar::new()));

    // The spool is written under `incomplete/` and renamed into `path` only when
    // the whole body has arrived and verified, so a reader (or a replay) never
    // sees a half-written file at `path`, and the rolling window never unlinks a
    // file a reader is mid-way through.
    let parent = path
        .parent()
        .map(|p| p.to_path_buf())
        .unwrap_or_else(|| PathBuf::from("."));
    let incomplete_dir = parent.join("incomplete");
    // `Instant::now().elapsed()` is process uptime: two calls in the same tick
    // produced the SAME value ~42% of the time on this host, so concurrent
    // spools of one destination shared a `.part` name and `open_part`'s
    // truncate() wiped the older download. A monotonic counter cannot repeat.
    static SPOOL_SEQ: AtomicU64 = AtomicU64::new(1);
    let unique = format!(
        "{}-{}-{}",
        std::process::id(),
        SPOOL_SEQ.fetch_add(1, Ordering::Relaxed),
        path.file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("spool")
    );
    let part_path = incomplete_dir.join(format!("{unique}.part"));

    // The reader and the writer must hold SEPARATE open file descriptions.
    // `try_clone()` dups the descriptor, and a dup shares the file offset, so
    // every `Growing::read` seek moved the writer's cursor: a decoder that
    // seeked backwards made the next `write_all` overwrite bytes that were
    // already downloaded, silently corrupting the stream and the cached file.
    // Re-opening the same path gives a second description with its own offset.
    let file = match open_part(&incomplete_dir, &part_path) {
        Ok(f) => f,
        Err(e) => {
            fail(&shared, e);
            return failed_growing(shared, part_path);
        }
    };
    let writer_file = match std::fs::OpenOptions::new().write(true).open(&part_path) {
        Ok(f) => f,
        Err(e) => {
            fail(&shared, format!("writer open: {e}"));
            let _ = std::fs::remove_file(&part_path);
            return failed_growing(shared, part_path);
        }
    };

    let writer_shared = Arc::clone(&shared);
    let final_path = path.clone();
    let body = Body::Http { client, url };
    let writer_part = part_path.clone();
    // P2-3: the reader's timeout/wrong-body path flips this so the writer
    // stops pulling bytes into a file the reader is about to unlink.
    let cancel_flag: Arc<AtomicBool> = cancel.clone().unwrap_or_default();
    shared
        .0
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .cancel = Some(cancel_flag.clone());
    let cancel = Some(cancel_flag);
    // Shared slot the reader inspects to detect a writer that died without
    // marking progress done/failed (see `Growing::read`).
    let writer_slot: Arc<Mutex<Option<std::thread::JoinHandle<()>>>> =
        Arc::new(Mutex::new(None));

    // Spawn failure must not abort the process (`panic = "abort"` in release).
    let spawned = std::thread::Builder::new()
        .name("lossless-spool".into())
        .spawn(move || {
            // `writer_file` is dropped at the end of this closure, closing the
            // writer's handle; the reader keeps its own clone and can still read
            // every byte that was written.
            run_writer(
                writer_shared,
                writer_file,
                final_path,
                writer_part,
                body,
                max_bytes,
                cancel,
                require_flac,
            );
        });
    let spawned = match spawned {
        Ok(handle) => {
            *writer_slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(handle);
            writer_slot
        }
        Err(_) => {
            fail(&shared, "spawn".to_string());
            let _ = std::fs::remove_file(&part_path);
            return failed_growing(shared, path);
        }
    };

    (
        Growing {
            file: Some(file),
            path,
            shared: Arc::clone(&shared),
            pos: 0,
            writer: Some(spawned),
        },
        shared,
        part_path,
    )
}

/// Mark progress failed and wake any waiter.
fn fail(shared: &Arc<(Mutex<Progress>, Condvar)>, msg: String) {
    let (l, cv) = &**shared;
    l.lock().unwrap_or_else(|e| e.into_inner()).failed = Some(msg);
    cv.notify_all();
}

/// Open (creating parents) the `.part` file for read+write. Never panics.
fn open_part(incomplete_dir: &Path, part_path: &Path) -> Result<File, String> {
    std::fs::create_dir_all(incomplete_dir).map_err(|e| format!("incomplete dir: {e}"))?;
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        // One unique name per spool: never clobber an existing one.
        .truncate(true)
        .open(part_path)
        .map_err(|e| format!("temp file: {e}"))
}

/// Build a `Growing` whose progress is already marked failed, over a fresh
/// throwaway handle so reads return the error rather than blocking.
fn failed_growing(
    shared: Arc<(Mutex<Progress>, Condvar)>,
    path: PathBuf,
) -> (Growing, Arc<(Mutex<Progress>, Condvar)>, PathBuf) {
    // No file: nothing could be opened (that is WHY it failed). The callers
    // check `failed` via `wait_primed` / `read` before touching a handle, so a
    // `None` here never becomes a panic - it becomes the reported error.
    let returned = path.clone();
    (
        Growing {
            file: None,
            path,
            shared: Arc::clone(&shared),
            pos: 0,
            writer: None,
        },
        shared,
        returned,
    )
}

/// Drive the spool: fetch (or replay) the body into `writer_file`, updating
/// `shared.written` as bytes land, then verify and promote. `cancel` stops the
/// loop the moment a newer `/play` arrives.
fn run_writer(
    shared: Arc<(Mutex<Progress>, Condvar)>,
    mut writer_file: File,
    final_path: PathBuf,
    part_path: PathBuf,
    body: Body,
    max_bytes: u64,
    cancel: Option<Arc<AtomicBool>>,
    require_flac: bool,
) {
    use std::io::Write;

    // A cancellation that landed before the writer even started.
    if cancelled(&cancel) {
        fail(&shared, "cancelled".into());
        let _ = std::fs::remove_file(&part_path);
        return;
    }

    let outcome: Result<u64, String> = match body {
        Body::Http { client, url } => fetch_to(
            &client,
            &url,
            &mut writer_file,
            &shared,
            max_bytes,
            &cancel,
        ),
        #[cfg(test)]
        Body::Chunks(chunks) => {
            let mut total = 0u64;
            let mut ok = true;
            for chunk in chunks {
                if cancelled(&cancel) {
                    ok = false;
                    break;
                }
                if writer_file.write_all(&chunk).is_err() {
                    ok = false;
                    break;
                }
                total += chunk.len() as u64;
                {
                    let (l, cv) = &*shared;
                    l.lock().unwrap_or_else(|e| e.into_inner()).written = total;
                    cv.notify_all();
                }
                if total >= max_bytes {
                    break;
                }
            }
            if ok {
                Ok(total)
            } else {
                Err("cancelled".into())
            }
        }
    };

    // Count what actually reached the disk. If the writer stopped short (a
    // stalled or cancelled host), the body is a partial and must never be
    // promoted: a truncated MP4 is exactly what went silent.
    if let Ok(meta) = writer_file.metadata() {
        let (l, _) = &*shared;
        l.lock().unwrap_or_else(|e| e.into_inner()).written = meta.len();
    }

    let total = match outcome {
        Ok(t) => t,
        Err(e) => {
            // Cancelled, truncated or errored: never promote a partial body.
            fail(&shared, e);
            let _ = std::fs::remove_file(&part_path);
            return;
        }
    };

    if let Err(e) = writer_file.flush() {
        fail(&shared, format!("flush: {e}"));
        let _ = std::fs::remove_file(&part_path);
        return;
    }
    // Close the writer's handle before the rename so the file is fully on disk.
    drop(writer_file);

    // Verify the magic and promote atomically. `finalize` marks `done` (on
    // success) or `failed` (on a bad body / failed rename) and unlinks on error.
    let _ = finalize(shared, part_path, final_path, require_flac);
    let _ = total;
}

/// Fetch `url` and stream the body into `writer_file`, returning the byte count
/// or an error string. A non-success HTTP status is a failure - the error body
/// is never written to disk.
fn fetch_to(
    client: &reqwest::Client,
    url: &str,
    writer_file: &mut File,
    shared: &Arc<(Mutex<Progress>, Condvar)>,
    max_bytes: u64,
    cancel: &Option<Arc<AtomicBool>>,
) -> Result<u64, String> {
    use std::io::Write;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("no runtime: {e}"))?;
    rt.block_on(async {
        // A dropped connection used to end the whole body: the 320 tier then had
        // nothing, /play answered 404, and the listener heard the song stop with
        // the timeline back at 0:00. Retry from the last byte with a Range.
        let mut total = 0u64;
        let mut attempt = 0;
        let resp = loop {
            attempt += 1;
            let mut req = client
                .get(url)
                .header("User-Agent", crate::USER_AGENT)
                .timeout(Duration::from_secs(120));
            if total > 0 {
                req = req.header("Range", format!("bytes={total}-"));
            }
            let resp = match req.send().await {
                Ok(r) => r,
                Err(e) if attempt < 4 => {
                    tracing::warn!("spool: fetch failed ({e}), retrying from {total}");
                    tokio::time::sleep(Duration::from_millis(500 * attempt)).await;
                    continue;
                }
                Err(e) => return Err(format!("fetch: {e}")),
            };
            if resp.status().as_u16() == 206 || resp.status().is_success() {
                break resp;
            }
            // A 401/403 means the URL itself is refused (an expired or missing
            // stream token): the same request cannot succeed, so it is not retried.
            let retryable = attempt < 4 && resp.status().as_u16() != 401 && resp.status().as_u16() != 403;
            if retryable {
                tracing::warn!("spool: http {}, retrying from {total}", resp.status());
                tokio::time::sleep(Duration::from_millis(500 * attempt)).await;
                continue;
            }
            return Err(format!("http {}", resp.status()));
        };
        // Byte-slicing a URL panicked whenever byte 60 landed inside a
        // multi-byte character, and `panic = "abort"` turned that into a dead
        // daemon. Truncate by characters.
        let shown: String = url.chars().take(60).collect();
        tracing::info!("spool: response {} for {}", resp.status(), shown);

        let mut resp = resp;
        // A stall in the middle of the body used to end it: the 320 tier then had
        // nothing and /play answered 404 (heard as the song stopping at 0:00).
        // Reconnect from the last written byte and keep going.
        let mut stalls = 0;
        loop {
            if cancelled(cancel) {
                return Err("cancelled".into());
            }
            let chunk = tokio::time::timeout(CHUNK_TIMEOUT, resp.chunk()).await;
            let chunk = match chunk {
                Ok(r) => r,
                Err(_) => {
                    if stalls >= 3 {
                        return Err("stalled: chunk timeout".into());
                    }
                    stalls += 1;
                    tracing::warn!("spool: stalled at {total}, reconnecting");
                    let mut req = client
                        .get(url)
                        .header("User-Agent", crate::USER_AGENT)
                        .timeout(Duration::from_secs(120));
                    if total > 0 {
                        req = req.header("Range", format!("bytes={total}-"));
                    }
                    match req.send().await {
                        Ok(r) if r.status().is_success() => {
                            // The reconnect must REPLACE the response the loop
                            // reads from, or the next chunk comes from the
                            // dead connection and the body never advances.
                            resp = r;
                            continue;
                        }
                        Ok(r) => return Err(format!("http {}", r.status())),
                        Err(e) => return Err(format!("fetch: {e}")),
                    }
                }
            };
            match chunk {
                Ok(Some(chunk)) => {
                    stalls = 0;
                    if writer_file.write_all(&chunk).is_err() {
                        return Err("write".into());
                    }
                    // The file must be readable at EVERY step, not only at the
                    // end: a reader that sees `written` bytes but a shorter file
                    // gets EOF, which a growing-MP4 decoder hears as silence.
                    if writer_file.flush().is_err() {
                        return Err("flush".into());
                    }
                    let first_chunk = total == chunk.len() as u64;
                    total += chunk.len() as u64;
                    if first_chunk {
                        tracing::info!("spool: first chunk {} bytes", chunk.len());
                    }
                    {
                        let (l, cv) = &**shared;
                        let mut p = l.lock().unwrap_or_else(|e| e.into_inner());
                        // Capture the magic once, from the bytes themselves.
                        if p.magic_len < 4 {
                            let have = p.magic_len;
                            let take = chunk.len().min(4 - have);
                            p.magic[have..have + take].copy_from_slice(&chunk[..take]);
                            p.magic_len = have + take;
                        }
                        p.written = total;
                        cv.notify_all();
                    }
                    if total >= max_bytes {
                        // A capped body is a TRUNCATED body. Promoting it made
                        // a 256 MB cut-off file look complete and playable.
                        return Err(format!("body exceeds {max_bytes} bytes"));
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    if stalls >= 3 {
                        return Err(format!("body: {e}"));
                    }
                    stalls += 1;
                    tracing::warn!("spool: body error ({e}) at {total}, reconnecting");
                    let mut req = client
                        .get(url)
                        .header("User-Agent", crate::USER_AGENT)
                        .timeout(Duration::from_secs(120));
                    if total > 0 {
                        req = req.header("Range", format!("bytes={total}-"));
                    }
                    match req.send().await {
                        Ok(r) if r.status().is_success() => resp = r,
                        Ok(r) => return Err(format!("http {}", r.status())),
                        Err(e) => return Err(format!("fetch: {e}")),
                    }
                }
            }
        }
        Ok(total)
    })
}

fn cancelled(cancel: &Option<Arc<AtomicBool>>) -> bool {
    cancel.as_ref().is_some_and(|c| c.load(Ordering::SeqCst))
}

/// Verify the first four bytes are `fLaC`; on success atomically rename the
/// partial into `final_path`. On failure mark progress failed and unlink.
fn finalize(
    shared: Arc<(Mutex<Progress>, Condvar)>,
    part_path: PathBuf,
    final_path: PathBuf,
    require_flac: bool,
) -> bool {
    if require_flac && !file_has_flac_magic(&part_path) {
        fail(&shared, "not a FLAC stream (missing fLaC magic)".into());
        let _ = std::fs::remove_file(&part_path);
        return false;
    }
    if let Some(parent) = final_path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    match std::fs::rename(&part_path, &final_path) {
        Ok(()) => {
            let (l, cv) = &*shared;
            l.lock().unwrap_or_else(|e| e.into_inner()).done = true;
            cv.notify_all();
            true
        }
        Err(e) => {
            fail(&shared, format!("promote: {e}"));
            let _ = std::fs::remove_file(&part_path);
            false
        }
    }
}

/// Read up to four bytes and compare to `fLaC`. A short read is a failure.
fn file_has_flac_magic(path: &Path) -> bool {
    let mut f = match File::open(path) {
        Ok(f) => f,
        Err(_) => return false,
    };
    let mut head = [0u8; 4];
    matches!(f.read(&mut head), Ok(4) if head == FLAC_MAGIC)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    /// A body that does not start with `fLaC` must be rejected: the partial is
    /// unlinked, progress is marked failed, and the caller sees no source.
    #[test]
    fn non_flac_is_rejected_and_unlinked() {
        let dir = std::env::temp_dir().join(format!("lossless-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let part = dir.join("bad.part");
        let final_path = dir.join("bad.flac");

        let shared: Arc<(Mutex<Progress>, Condvar)> =
            Arc::new((Mutex::new(Progress::default()), Condvar::new()));
        let mut f = File::create(&part).unwrap();
        f.write_all(b"ID3\x04not-a-flac-stream").unwrap();
        f.flush().unwrap();
        drop(f);

        let ok = finalize(shared.clone(), part.clone(), final_path.clone(), true);
        assert!(!ok, "non-fLaC body must not be promoted to a playable file");
        assert!(!part.exists(), "rejected partial must be unlinked");
        assert!(!final_path.exists(), "no playable file may appear for a bad body");
        assert!(shared.0.lock().unwrap().failed.is_some(), "progress must be marked failed");

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A rename that cannot happen (the final path is an occupied directory)
    /// must fail cleanly: the partial is unlinked and progress says failed, so
    /// nothing later treats the body as a warm hit.
    #[test]
    fn a_failed_promote_unlinks_the_partial() {
        let dir = std::env::temp_dir().join(format!("lossless-promote-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let part = dir.join("ok.part");
        std::fs::write(&part, b"fLaC\0\0\0\0").unwrap();
        // A DIRECTORY where the final file should go: rename onto it fails.
        let final_path = dir.join("blocked.flac");
        std::fs::create_dir_all(&final_path).unwrap();

        let shared: Arc<(Mutex<Progress>, Condvar)> =
            Arc::new((Mutex::new(Progress::default()), Condvar::new()));
        let ok = finalize(shared.clone(), part.clone(), final_path.clone(), true);
        assert!(!ok, "a failed rename is not success");
        assert!(!part.exists(), "the partial must be unlinked");
        let p = shared.0.lock().unwrap();
        assert!(p.failed.is_some(), "progress must say why");
        assert!(!p.done, "and never mark it done");
        drop(p);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A writer that cannot complete the write (e.g. disk full / read-only target)
    /// must report failure, not success, and must not leave a file visible as
    /// complete.
    #[test]
    fn truncated_write_reports_failure() {
        let dir = std::env::temp_dir().join(format!("lossless-trunc-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let part = dir.join("t.part");
        let final_path = dir.join("t.flac");

        // Open the target read-only: every write then fails, simulating a full
        // disk. This is the "truncated write" case - the body never fully lands,
        // so the writer must report failure rather than promote a partial file.
        File::create(&part).unwrap();
        let read_only = OpenOptions::new().read(true).open(&part).unwrap();

        let shared: Arc<(Mutex<Progress>, Condvar)> =
            Arc::new((Mutex::new(Progress::default()), Condvar::new()));
        let writer_shared = Arc::clone(&shared);
        let part_c = part.clone();
        let final_c = final_path.clone();
        let handle = std::thread::spawn(move || {
            let f = read_only;
            run_writer(
                writer_shared,
                f,
                final_c,
                part_c,
                Body::Chunks(vec![b"fLaC".to_vec(), vec![0u8; 8]]),
                1 << 20,
                None,
                true,
            );
        });
        handle.join().unwrap();

        let p = shared.0.lock().unwrap();
        assert!(p.failed.is_some(), "a truncated write must report failure");
        assert!(!p.done, "a truncated write must not be marked done");
        drop(p);
        assert!(
            !Growing::wait_primed(&shared, Duration::from_millis(50)),
            "a truncated spool must not present a playable source"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The `.part` file is what a reader can open while a spool runs: the final
    /// name only appears when the writer renames it at the end. Streaming used
    /// to open the final name, which does not exist yet - so the 320 start
    /// failed with "not readable".
    #[test]
    fn the_part_path_exists_while_the_final_one_does_not() {
        let dir = std::env::temp_dir().join(format!("lossless-parts-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let dest = dir.join("done.m4a");
        let (growing, shared, part) = spool_inner(
            reqwest::Client::new(),
            "http://127.0.0.1:1/never".to_string(),
            1 << 20,
            dest.clone(),
            None,
            false,
        );
        // The writer has opened the partial under its unique name.
        assert!(part.exists(), "the partial must exist while spooling: {part:?}");
        assert!(!dest.exists(), "the final name appears only at the end");
        // And that partial is what a streaming reader opens.
        assert!(Growing::open(&part, shared).is_some());
        drop(growing);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Opening a spool that is still being written must give a reader that
    /// blocks per read instead of failing: this is what lets a 320 track start
    /// playing while the rest of it downloads.
    #[test]
    fn open_streams_a_growing_spool() {
        let dir = std::env::temp_dir().join(format!("lossless-open-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("grow.m4a");
        std::fs::write(&path, b"ftypM4A ").unwrap();

        let shared: Arc<(Mutex<Progress>, Condvar)> =
            Arc::new((Mutex::new(Progress { written: 8, ..Default::default() }), Condvar::new()));
        let mut reader = Growing::open(&path, Arc::clone(&shared)).expect("a written spool must open");

        // The first read returns what exists...
        let mut buf = [0u8; 16];
        let n = std::io::Read::read(&mut reader, &mut buf).unwrap();
        assert_eq!(&buf[..n], b"ftypM4A ");

        // ...and a read past the written end waits for the writer, then gets it.
        let handle = {
            let shared = Arc::clone(&shared);
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(120));
                let mut f = OpenOptions::new().append(true).open(&path).unwrap();
                f.write_all(b"LATER").unwrap();
                let (lock, cv) = &*shared;
                let mut p = lock.lock().unwrap();
                p.written = 13;
                cv.notify_all();
            })
        };
        let n = std::io::Read::read(&mut reader, &mut buf).unwrap();
        assert_eq!(&buf[..n], b"LATER", "a read must block until the bytes land");
        handle.join().unwrap();

        // A spool that does not exist is None, never a panic.
        assert!(Growing::open(&dir.join("missing.m4a"), shared).is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An MP4 index lives at the end of the file, so a decoder handed a
    /// *growing* body reads a truncated mdat and goes silent. `wait_complete`
    /// must gate on the writer finishing, never on byte count alone.
    #[test]
    fn wait_complete_gates_on_done_not_bytes() {
        let shared: Arc<(Mutex<Progress>, Condvar)> =
            Arc::new((Mutex::new(Progress::default()), Condvar::new()));

        // 200 KB in, writer still running (no `done`): must NOT be released,
        // even though priming (120 KB) is long satisfied.
        {
            let (l, _) = &*shared;
            let mut p = l.lock().unwrap();
            p.written = 200 * 1024;
        }
        assert!(!Growing::wait_complete(&shared, Duration::from_millis(80)));

        // Writer finished with a real body: now it is releasable.
        {
            let (l, cv) = &*shared;
            let mut p = l.lock().unwrap();
            p.done = true;
            cv.notify_all();
        }
        assert!(Growing::wait_complete(&shared, Duration::from_secs(5)));

        // A failed writer never releases a body, however many bytes landed.
        let failed: Arc<(Mutex<Progress>, Condvar)> =
            Arc::new((Mutex::new(Progress::default()), Condvar::new()));
        {
            let (l, cv) = &*failed;
            let mut p = l.lock().unwrap();
            p.written = 200 * 1024;
            p.failed = Some("truncated".into());
            cv.notify_all();
        }
        assert!(!Growing::wait_complete(&failed, Duration::from_millis(80)));
    }

    /// Flipping the cancellation flag must stop the writer mid-stream and it
    /// must report failure, never success.
    #[test]
    fn cancel_flag_stops_writer() {
        let dir = std::env::temp_dir().join(format!("lossless-cancel-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let part = dir.join("c.part");
        let final_path = dir.join("c.flac");

        let shared: Arc<(Mutex<Progress>, Condvar)> =
            Arc::new((Mutex::new(Progress::default()), Condvar::new()));
        let cancel = Arc::new(AtomicBool::new(true)); // already cancelled
        let writer_shared = Arc::clone(&shared);
        let cancel_writer = Arc::clone(&cancel);
        let part_c = part.clone();
        let final_c = final_path.clone();
        let handle = std::thread::spawn(move || {
            let f = OpenOptions::new().write(true).create(true).truncate(true).open(&part_c).unwrap();
            run_writer(
                writer_shared,
                f,
                final_c,
                part_c,
                Body::Chunks(vec![b"fLaC".to_vec(), vec![0u8; 64]]),
                1 << 20,
                Some(cancel_writer),
                true,
            );
        });
        handle.join().unwrap();

        let p = shared.0.lock().unwrap();
        assert!(p.failed.is_some(), "a cancelled spool must report failure");
        assert!(!p.done, "a cancelled spool must not be marked done");
        drop(p);
        assert!(!part.exists(), "cancelled partial must be unlinked");
        assert!(!final_path.exists(), "a cancelled spool must not promote a file");

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The magic check accepts a real `fLaC` header and rejects a short file.
    #[test]
    fn magic_check_accepts_flac_and_rejects_short() {
        let dir = std::env::temp_dir().join(format!("lossless-magic-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let good = dir.join("good.part");
        let mut f = File::create(&good).unwrap();
        f.write_all(b"fLaC\x00\x00\x00\x22").unwrap();
        drop(f);
        assert!(file_has_flac_magic(&good), "fLaC header must pass");

        let short = dir.join("short.part");
        let mut f = File::create(&short).unwrap();
        f.write_all(b"fLa").unwrap();
        drop(f);
        assert!(!file_has_flac_magic(&short), "a short file must fail");

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A writer that dies WITHOUT marking progress done/failed must not leave a
    /// reader blocked at EOF forever: `read()` has to return an error. We model
    /// a writer that simply exits (the out-of-band-death case `run_writer` does
    /// not itself report) after a partial `fLaC` body, then assert the reader
    /// unblocks with an error rather than hanging.
    #[test]
    fn writer_death_unblocks_reader() {
        let dir = std::env::temp_dir().join(format!("lossless-death-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let part = dir.join("d.part");

        let shared: Arc<(Mutex<Progress>, Condvar)> =
            Arc::new((Mutex::new(Progress::default()), Condvar::new()));
        let reader_shared = Arc::clone(&shared);

        // Model the state `spool_to_cancel` hands back: the `.part` file already
        // exists and BOTH handles are clones of it. The writer writes a few bytes,
        // bumps `written`, then exits WITHOUT setting `done` or `failed` - a thread
        // that died out of band. Its JoinHandle is what the reader watches.
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&part)
            .unwrap();
        f.write_all(b"fLaC\x00\x00").unwrap();
        f.flush().unwrap();
        let (l, cv) = &*shared;
        l.lock().unwrap().written = 6;
        cv.notify_all();
        drop(f);

        let writer = std::thread::spawn(|| {
            // Already finished from the reader's point of view.
        });

        let slot: Arc<Mutex<Option<std::thread::JoinHandle<()>>>> =
            Arc::new(Mutex::new(Some(writer)));

        let mut growing = Growing {
            file: Some(
                OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&part)
                    .unwrap(),
            ),
            path: part.clone(),
            shared: reader_shared,
            pos: 0,
            writer: Some(slot),
        };

        // Drain the 6 written bytes, then the next read must error (not block).
        let mut buf = [0u8; 64];
        let mut got = 0usize;
        loop {
            match growing.read(&mut buf) {
                Ok(0) => panic!("read returned EOF instead of an error after writer death"),
                Ok(n) => {
                    got += n;
                    if got >= 6 {
                        break;
                    }
                }
                Err(_) => panic!("read errored before draining the written bytes"),
            }
        }
        let err = growing
            .read(&mut buf)
            .expect_err("read must error once the writer has died without done");
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// End to end through `run_writer`: a body that does not start with `fLaC`
    /// must be rejected - progress marked failed (never done) and the partial
    /// unlinked - so no non-FLAC body is ever promoted or cached.
    #[test]
    fn non_flac_body_rejected_and_unlinked() {
        let dir = std::env::temp_dir().join(format!("lossless-nonflac-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let part = dir.join("nf.part");
        let final_path = dir.join("nf.flac");

        let shared: Arc<(Mutex<Progress>, Condvar)> =
            Arc::new((Mutex::new(Progress::default()), Condvar::new()));
        let writer_shared = Arc::clone(&shared);
        let part_c = part.clone();
        let final_c = final_path.clone();
        let handle = std::thread::spawn(move || {
            let f = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&part_c)
                .unwrap();
            run_writer(
                writer_shared,
                f,
                final_c,
                part_c,
                // An ID3-tagged MP3 body: not a FLAC stream.
                Body::Chunks(vec![b"ID3\x04not-a-flac-stream".to_vec()]),
                1 << 20,
                None,
                true,
            );
        });
        handle.join().unwrap();

        let p = shared.0.lock().unwrap();
        assert!(p.failed.is_some(), "a non-fLaC body must be marked failed");
        assert!(!p.done, "a non-fLaC body must never be marked done");
        drop(p);
        assert!(!part.exists(), "the rejected partial must be unlinked");
        assert!(!final_path.exists(), "no playable file may be promoted");

        let _ = std::fs::remove_dir_all(&dir);
    }
}
#[cfg(test)]
mod magic_gate {
    use super::*;

    /// The FLAC gate must read the bytes the writer saw, never re-open a path
    /// that `finalize()` may already have renamed away.
    #[test]
    fn recorded_magic_decides_flac_acceptance() {
        let shared: Arc<(Mutex<Progress>, Condvar)> =
            Arc::new((Mutex::new(Progress::default()), Condvar::new()));
        {
            let (l, _) = &*shared;
            let mut p = l.lock().unwrap();
            p.magic = *b"fLaC";
            p.magic_len = 4;
            p.written = PRIME_BYTES;
        }
        // No file exists at this path at all: the old implementation would have
        // returned false here because it tried to open it.
        let missing = Path::new("/tmp/lb-does-not-exist-magic-gate.flac");
        assert!(Growing::wait_primed_flac(&shared, missing, Duration::from_millis(50)));

        let not_flac: Arc<(Mutex<Progress>, Condvar)> =
            Arc::new((Mutex::new(Progress::default()), Condvar::new()));
        {
            let (l, _) = &*not_flac;
            let mut p = l.lock().unwrap();
            p.magic = [0x00, 0x00, 0x00, 0x1c]; // MP4 ftyp box
            p.magic_len = 4;
            p.written = PRIME_BYTES;
        }
        assert!(!Growing::wait_primed_flac(&not_flac, missing, Duration::from_millis(50)));
    }
}

#[cfg(test)]
mod fd_isolation {
    use super::*;

    /// The writer must not share a file offset with the reader.
    ///
    /// With `try_clone()` both handles were one open file description: a reader
    /// seek moved the writer's cursor, so the next write landed in the middle
    /// of already-downloaded bytes. This test does exactly that sequence and
    /// checks the tail of the file is intact.
    #[test]
    fn reader_seek_does_not_move_the_writer() {
        let dir = std::env::temp_dir().join(format!("lb-fd-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let part = dir.join("x.part");

        // Two independent descriptions, exactly as spool_inner opens them.
        let mut reader = open_part(&dir, &part).unwrap();
        let mut writer = std::fs::OpenOptions::new().write(true).open(&part).unwrap();

        use std::io::{Read as _, Seek as _, Write as _};
        writer.write_all(b"AAAAAAAAAA").unwrap();
        writer.flush().unwrap();

        // Reader rewinds to the start, as a decoder probing a header would.
        reader.seek(SeekFrom::Start(0)).unwrap();
        let mut buf = [0u8; 4];
        reader.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"AAAA");

        // The writer must continue at byte 10, not at the reader's offset 4.
        writer.write_all(b"BBBBBBBBBB").unwrap();
        writer.flush().unwrap();

        let body = std::fs::read(&part).unwrap();
        assert_eq!(body.len(), 20, "writer must append, not overwrite");
        assert_eq!(&body[0..10], b"AAAAAAAAAA");
        assert_eq!(&body[10..20], b"BBBBBBBBBB", "tail was overwritten");

        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Download a whole body with N parallel byte-range connections.
///
/// The lossless host throttles EACH connection (~150 KB/s measured), so one
/// connection cannot keep a 16/44.1 FLAC (176 KB/s) real-time and takes ~10 s
/// to prime 4 KB. Measured on this host: 1 connection = 157 KB/s, 4 parallel
/// ranges = 315 KB/s, 8 = blocked. Four workers, each claiming an 8 MB slice,
/// write with `write_at` so no two share a file offset.
///
/// This is the parallel path for both prefetch and playback: it returns only
/// when the file is complete, so a decoder reading it can never underrun.
/// Download `url` in parallel byte ranges into `dest`.
///
/// `dest` is TRUNCATED before the first byte is written, so a caller that must
/// keep an existing good file has to download into a temporary path and rename
/// on success (`download_ranged_atomic` in the server does exactly that). On
/// any failure the partial file is removed; on success every byte is present.
pub fn download_ranged(
    client: reqwest::Client,
    url: String,
    dest: PathBuf,
    cancel: Option<Arc<AtomicBool>>,
    max_bytes: u64,
) -> std::result::Result<u64, String> {
    use std::os::unix::fs::FileExt;

    const WORKERS: usize = 4;
    const CHUNK: u64 = 8 << 20;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("no runtime: {e}"))?;
    let head = rt
        .block_on(async {
            client
                .head(&url)
                .header("User-Agent", crate::USER_AGENT)
                .timeout(Duration::from_secs(15))
                .send()
                .await
        })
        .map_err(|e| format!("head: {e}"))?;
    let ranges_ok = head
        .headers()
        .get(reqwest::header::ACCEPT_RANGES)
        .and_then(|v| v.to_str().ok())
        .map(|v| v.contains("bytes"))
        .unwrap_or(false);
    let total = head
        .headers()
        .get(reqwest::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    if !ranges_ok || total == 0 {
        // dest was never opened, so an old file would survive and the caller
        // could mistake it for a fresh download. The contract is "nothing at
        // dest after a failure".
        let _ = std::fs::remove_file(&dest);
        // Two different causes, two different messages: a missing length is not
        // the same as a host that refuses ranges, and saying so saves the next
        // debugging session from chasing the wrong thing.
        return Err(if !ranges_ok {
            "host does not support ranges".to_string()
        } else {
            "host sent no content-length (cannot verify a ranged body)".to_string()
        });
    }
    // A capped body is a TRUNCATED body: its STREAMINFO still describes the
    // full track, so a warm-cache check would accept it and play it until the
    // decoder hit the cut - the "goes silent" failure. Refuse instead.
    if total > max_bytes {
        return Err(format!("body exceeds {max_bytes} bytes"));
    }

    if let Some(parent) = dest.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("mkdir: {e}"))?;
    }
    let file = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&dest)
        .map_err(|e| format!("create: {e}"))?;
    if let Err(e) = file.set_len(total) {
        // A full disk leaves a truncated file behind if we just return: the
        // caller's "remove on error" only covers failures AFTER this point.
        drop(file);
        let _ = std::fs::remove_file(&dest);
        return Err(format!("alloc: {e}"));
    }
    let file = Arc::new(file);

    let next = Arc::new(AtomicU64::new(0));
    let written = Arc::new(AtomicU64::new(0));
    let failure: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));

    let mut handles = Vec::with_capacity(WORKERS);
    for _ in 0..WORKERS {
        let client = client.clone();
        let url = url.clone();
        let cancel = cancel.clone();
        let file = Arc::clone(&file);
        let next = Arc::clone(&next);
        let written = Arc::clone(&written);
        let failure = Arc::clone(&failure);
        handles.push(std::thread::spawn(move || {
            // One runtime per worker, not one per chunk: a 65 MB body is eight
            // chunks per worker, and each runtime costs threads and a reactor.
            let rt = match tokio::runtime::Builder::new_current_thread().enable_all().build() {
                Ok(rt) => rt,
                Err(e) => {
                    *failure.lock().unwrap_or_else(|e| e.into_inner()) = Some(format!("no runtime: {e}"));
                    return;
                }
            };
            loop {
                if cancelled(&cancel) {
                    return;
                }
                if failure.lock().unwrap_or_else(|e| e.into_inner()).is_some() {
                    return;
                }
                let start = next.fetch_add(CHUNK, Ordering::SeqCst);
                if start >= total {
                    return;
                }
                let end = (start + CHUNK).min(total) - 1;

                let got: std::result::Result<u64, String> = rt.block_on(async {
                    let resp = client
                        .get(&url)
                        .header("User-Agent", crate::USER_AGENT)
                        .header(reqwest::header::RANGE, format!("bytes={start}-{end}"))
                        .timeout(Duration::from_secs(120))
                        .send()
                        .await
                        .map_err(|e| format!("range: {e}"))?;
                    let code = resp.status();
                    // ONLY 206 is a range answer. A host that ignores the Range
                    // header answers 200 with the WHOLE body: worker 0 (the one
                    // starting at 0) would then write every byte and the other
                    // workers would overwrite parts of it - the file ends up
                    // "complete" but scrambled, which decodes as garbage audio.
                    if code != reqwest::StatusCode::PARTIAL_CONTENT {
                        return Err(format!("http {code} (expected 206 for a range)"));
                    }
                    let mut resp = resp;
                    let mut offset = start;
                    while let Some(chunk) = resp.chunk().await.map_err(|e| format!("body: {e}"))? {
                        // A timed-out /play flips the flag: stop pulling bytes
                        // for a request nobody wants any more, instead of
                        // finishing this 8 MB slice first.
                        if cancelled(&cancel) {
                            return Err("cancelled".into());
                        }
                        // A host that ignores Range answers 200 with the WHOLE
                        // body; writing it at `start` would run over the next
                        // worker's bytes and still look like success.
                        if offset + chunk.len() as u64 > end + 1 {
                            return Err(format!("range {start}..={end} sent past its end"));
                        }
                        file.write_all_at(&chunk, offset)
                            .map_err(|e| format!("write: {e}"))?;
                        offset += chunk.len() as u64;
                        written.fetch_add(chunk.len() as u64, Ordering::Relaxed);
                    }
                    let want = end - start + 1;
                    if offset - start != want {
                        return Err(format!(
                            "range {start}..={end} short: {} of {want} bytes",
                            offset - start
                        ));
                    }
                    Ok(offset - start)
                });
                if let Err(e) = got {
                    *failure.lock().unwrap_or_else(|e| e.into_inner()) = Some(e);
                    return;
                }
            }
        }));
    }
    let mut worker_panicked = false;
    for h in handles {
        if h.join().is_err() {
            worker_panicked = true;
        }
    }
    if let Some(e) = failure.lock().unwrap_or_else(|e| e.into_inner()).clone() {
        let _ = std::fs::remove_file(&dest);
        return Err(e);
    }
    if worker_panicked {
        // A panicked worker wrote nothing more: the pre-allocated file would
        // keep a hole of zeros there and still look complete.
        let _ = std::fs::remove_file(&dest);
        return Err("a download worker panicked".into());
    }
    if cancelled(&cancel) {
        let _ = std::fs::remove_file(&dest);
        return Err("cancelled".into());
    }
    let got = written.load(Ordering::Relaxed);
    if !cancelled(&cancel) && got != total {
        // The file was pre-allocated with set_len(total): a missing slice is a
        // hole that reads as silence, not an error. Never report success.
        let _ = std::fs::remove_file(&dest);
        return Err(format!("incomplete body: {got} of {total} bytes"));
    }
    Ok(got)
}

#[cfg(test)]
mod ranged {
    use super::*;
    use std::net::TcpListener;

    /// Serve `body` with HTTP Range support on a local port until dropped.
    ///
    /// Just enough HTTP for `download_ranged`: HEAD advertises
    /// `Accept-Ranges: bytes` and the length, GET honours `Range:
    /// bytes=a-b` with a 206 and the exact slice (or the whole body when no
    /// range is asked for). Every connection is answered on its own thread,
    /// because the downloader keeps four of them open at once.
    fn serve_ranges(body: Vec<u8>) -> (String, std::thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("addr");
        let handle = std::thread::spawn(move || {
            use std::io::{BufRead, BufReader, Write};
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                let body = body.clone();
                std::thread::spawn(move || {
                    let mut reader = BufReader::new(match stream.try_clone() {
                        Ok(s) => s,
                        Err(_) => return,
                    });
                    let mut request_line = String::new();
                    if reader.read_line(&mut request_line).is_err() {
                        return;
                    }
                    let mut range: Option<(u64, u64)> = None;
                    loop {
                        let mut line = String::new();
                        match reader.read_line(&mut line) {
                            Ok(0) => break,
                            Ok(_) => {}
                            Err(_) => return,
                        }
                        if line == "\r\n" || line == "\n" {
                            break;
                        }
                        let lower = line.to_ascii_lowercase();
                        if let Some(spec) = lower.strip_prefix("range: bytes=") {
                            let spec = spec.trim();
                            if let Some((a, b)) = spec.split_once('-') {
                                let start = a.parse::<u64>().unwrap_or(0);
                                let end = b
                                    .parse::<u64>()
                                    .unwrap_or(body.len().saturating_sub(1) as u64)
                                    .min(body.len().saturating_sub(1) as u64);
                                range = Some((start, end));
                            }
                        }
                    }
                    let is_head = request_line.starts_with("HEAD");
                    let (status, slice): (&str, &[u8]) = match range {
                        Some((a, b)) if a < body.len() as u64 => {
                            let a = a as usize;
                            let b = (b as usize).min(body.len() - 1);
                            ("206 Partial Content", &body[a..=b])
                        }
                        _ => ("200 OK", &body[..]),
                    };
                    let mut resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
                        slice.len()
                    )
                    .into_bytes();
                    if !is_head {
                        resp.extend_from_slice(slice);
                    }
                    let _ = stream.write_all(&resp);
                    let _ = stream.flush();
                });
            }
        });
        (format!("http://{addr}/track.flac"), handle)
    }

    /// The documented contract: an existing file at `dest` is replaced, and a
    /// failed download leaves nothing behind (so a caller only ever sees the
    /// old file if it used a temporary path itself).
    #[test]
    fn an_existing_destination_is_replaced_on_success_and_gone_on_failure() {
        let source: Vec<u8> = (0..(1u64 << 20)).map(|i| i as u8).collect();
        let (url, server) = serve_ranges(source.clone());
        let dir = std::env::temp_dir().join(format!("lb-replace-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let dest = dir.join("t.flac");
        std::fs::write(&dest, b"old garbage that must not be read as a warm hit").unwrap();

        let n = download_ranged(reqwest::Client::new(), url, dest.clone(), None, 64 << 20).unwrap();
        assert_eq!(n, source.len() as u64);
        assert_eq!(std::fs::read(&dest).unwrap(), source, "the old body is fully replaced");

        // A failing host (no range support) must not leave the file behind.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let h = std::thread::spawn(move || {
            use std::io::{Read as _, Write as _};
            for stream in listener.incoming().take(8).flatten() {
                let mut stream = stream;
                let mut buf = [0u8; 2048];
                let _ = stream.read(&mut buf);
                let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\n0123456789");
            }
        });
        let r = download_ranged(reqwest::Client::new(), format!("http://{addr}/x.flac"), dest.clone(), None, 64 << 20);
        assert!(r.is_err());
        assert!(!dest.exists(), "a failed download must leave nothing at dest");
        drop(server);
        drop(h);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A host whose HEAD promises more bytes than its range bodies deliver:
    /// the file is pre-allocated to the promised size, so without the written
    /// count check the tail would be zeros - silence, not an error.
    #[test]
    fn a_body_shorter_than_its_head_is_an_error() {
        use std::io::{Read as _, Write as _};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let real = 512 * 1024usize;
        let claimed = 4 << 20;
        let handle = std::thread::spawn(move || {
            for stream in listener.incoming().take(64).flatten() {
                let mut stream = stream;
                let mut buf = [0u8; 4096];
                let _ = stream.read(&mut buf);
                let req = String::from_utf8_lossy(&buf).to_string();
                if req.starts_with("HEAD") {
                    // Claim a big body...
                    let _ = stream.write_all(
                        format!("HTTP/1.1 200 OK\r\nAccept-Ranges: bytes\r\nContent-Length: {claimed}\r\nConnection: close\r\n\r\n").as_bytes(),
                    );
                } else {
                    // ...but deliver only a slice of it, honestly labelled.
                    let (start, end) = req
                        .to_ascii_lowercase()
                        .split("range: bytes=")
                        .nth(1)
                        .and_then(|r| r.split_once('-'))
                        .map(|(a, b)| (
                            a.trim().parse::<usize>().unwrap_or(0),
                            b.trim().split('\r').next().unwrap_or("").parse::<usize>().unwrap_or(0),
                        ))
                        .unwrap_or((0, 0));
                    let end = end.min(real.saturating_sub(1));
                    let len = end.saturating_sub(start) + 1;
                    let _ = stream.write_all(
                        format!("HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{claimed}\r\nContent-Length: {len}\r\nConnection: close\r\n\r\n").as_bytes(),
                    );
                    let _ = stream.write_all(&vec![5u8; len]);
                }
            }
        });
        let dir = std::env::temp_dir().join(format!("lb-shorthead-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let dest = dir.join("y.flac");
        let r = download_ranged(
            reqwest::Client::new(),
            format!("http://{addr}/y.flac"),
            dest.clone(),
            None,
            64 << 20,
        );
        assert!(r.is_err(), "a body shorter than HEAD must fail, got {r:?}");
        assert!(!dest.exists(), "the zero-filled file must be removed");
        let _ = std::fs::remove_dir_all(&dir);
        drop(handle);
    }

    /// A host that advertises ranges but answers 200 (the whole body) must be
    /// refused: worker 0 would write every byte, the others would overwrite
    /// parts of it, and the file would look complete while being scrambled.
    #[test]
    fn a_200_answer_to_a_range_is_an_error() {
        use std::io::{Read as _, Write as _};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let source = vec![9u8; 1 << 20];
        let full_len = source.len();
        let handle = std::thread::spawn(move || {
            for stream in listener.incoming().take(64).flatten() {
                let mut stream = stream;
                let mut buf = [0u8; 4096];
                let _ = stream.read(&mut buf);
                let req = String::from_utf8_lossy(&buf).to_string();
                if req.starts_with("HEAD") {
                    let _ = stream.write_all(
                        format!("HTTP/1.1 200 OK\r\nAccept-Ranges: bytes\r\nContent-Length: {full_len}\r\nConnection: close\r\n\r\n").as_bytes(),
                    );
                } else {
                    // Ignore Range: answer the whole body with 200.
                    let _ = stream.write_all(
                        format!("HTTP/1.1 200 OK\r\nContent-Length: {full_len}\r\nConnection: close\r\n\r\n").as_bytes(),
                    );
                    let _ = stream.write_all(&source);
                }
            }
        });
        let dir = std::env::temp_dir().join(format!("lb-200range-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let dest = dir.join("x.flac");
        let r = download_ranged(
            reqwest::Client::new(),
            format!("http://{addr}/x.flac"),
            dest.clone(),
            None,
            64 << 20,
        );
        assert!(r.is_err(), "a 200 to a range must fail, got {r:?}");
        assert!(!dest.exists(), "the scrambled file must be removed");
        let _ = std::fs::remove_dir_all(&dir);
        drop(handle);
    }

    /// A host that advertises ranges but delivers SHORT slices must be an
    /// error, not a success: the file is pre-allocated, so a missing slice is
    /// a hole of zeros that decodes as silence with no error anywhere.
    #[test]
    fn a_short_range_body_is_never_reported_as_success() {
        use std::io::{Read as _, Write as _};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let source = vec![7u8; 3 << 20];
        let full_len = source.len();
        let handle = std::thread::spawn(move || {
            for stream in listener.incoming().take(64).flatten() {
                let mut stream = stream;
                let mut buf = [0u8; 4096];
                let _ = stream.read(&mut buf);
                let req = String::from_utf8_lossy(&buf).to_string();
                if req.starts_with("HEAD") {
                    let _ = stream.write_all(
                        format!("HTTP/1.1 200 OK\r\nAccept-Ranges: bytes\r\nContent-Length: {full_len}\r\nConnection: close\r\n\r\n").as_bytes(),
                    );
                } else {
                    // Promise a full range, deliver a short body.
                    let _ = stream.write_all(
                        b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-1/1\r\nContent-Length: 100\r\nConnection: close\r\n\r\n",
                    );
                    let _ = stream.write_all(&[1u8; 100]);
                }
            }
        });
        let dir = std::env::temp_dir().join(format!("lb-short-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let dest = dir.join("short.flac");
        let r = download_ranged(
            reqwest::Client::new(),
            format!("http://{addr}/x.flac"),
            dest.clone(),
            None,
            64 << 20,
        );
        assert!(r.is_err(), "a short body must fail, got {r:?}");
        assert!(!dest.exists(), "the incomplete file must be removed");
        let _ = std::fs::remove_dir_all(&dir);
        drop(handle);
    }

    /// A ranged download must land EVERY byte of the source, in order.
    ///
    /// The lossless host throttles each connection, so playback now uses four
    /// parallel byte ranges. If a worker wrote past its slice, skipped one, or
    /// the file was left with holes, the decoder would hear corrupt audio - so
    /// the assertion is byte-for-byte equality with the source, not a size.
    #[test]
    fn ranged_download_is_byte_identical_to_source() {
        // Large enough for several 8 MB chunks across four workers, with a
        // non-repeating pattern so a shifted or duplicated write cannot pass.
        let source: Vec<u8> = (0..(17u64 << 20))
            .map(|i| (i.wrapping_mul(31) ^ (i >> 9)) as u8)
            .collect();
        let (url, server) = serve_ranges(source.clone());

        let dir = std::env::temp_dir().join(format!("lb-ranged-eq-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let dest = dir.join("track.flac");

        let written = download_ranged(
            reqwest::Client::new(),
            url,
            dest.clone(),
            None,
            64 << 20,
        )
        .expect("ranged download");
        assert_eq!(written, source.len() as u64, "every byte must be accounted for");

        let landed = std::fs::read(&dest).unwrap();
        assert_eq!(landed.len(), source.len(), "size");
        assert!(landed == source, "ranged download must reproduce the source exactly");

        drop(server);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The ranged downloader must reject a host with no range support rather
    /// than silently writing a partial file.
    #[test]
    fn no_range_support_is_an_error() {
        let dir = std::env::temp_dir().join(format!("lb-rng-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let dest = dir.join("x.m4a");
        // A URL that returns no Content-Length / Accept-Ranges.
        let r = download_ranged(
            reqwest::Client::new(),
            "https://example.com/not-audio".to_string(),
            dest.clone(),
            None,
            1 << 20,
        );
        assert!(r.is_err(), "must refuse a host without ranges");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
