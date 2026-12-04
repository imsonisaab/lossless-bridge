//! A file that is still being written, readable as it grows.
//!
//! `/play` used to fetch the whole track before a single sample reached the
//! device: a 9.8 MB AAC took ~9 s, which is longer than the extension waits.
//! Here the body is spooled to a temp file by a background task while rodio
//! reads it, blocking at end-of-file until more bytes arrive. Playback starts
//! after `PRIME_BYTES`, so time-to-first-sample is a buffer, not a download.

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom};
use std::path::PathBuf;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

/// Enough for the decoder to read a FLAC header and the first frames.
/// A larger buffer buys nothing: rodio pulls samples as it needs them, and the
/// file keeps filling behind it.
pub const PRIME_BYTES: u64 = 120_000;

#[derive(Default)]
pub struct Progress {
    pub written: u64,
    pub done: bool,
    pub failed: Option<String>,
}

pub struct Growing {
    file: File,
    path: PathBuf,
    shared: Arc<(Mutex<Progress>, Condvar)>,
    pos: u64,
}

impl Growing {
    /// Wait until the writer has `PRIME_BYTES`, finished, or failed.
    pub fn wait_primed(shared: &Arc<(Mutex<Progress>, Condvar)>, budget: Duration) -> bool {
        let deadline = Instant::now() + budget;
        let (lock, cv) = &**shared;
        let mut p = lock.lock().unwrap();
        while p.written < PRIME_BYTES && !p.done && p.failed.is_none() {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                // Not fatal: play whatever arrived rather than show an error.
                return p.written > 0;
            }
            let (next, _) = cv.wait_timeout(p, left).unwrap();
            p = next;
        }
        p.written > 0
    }
}

impl Read for Growing {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let (lock, cv) = &*self.shared;
        loop {
            let p = lock.lock().unwrap();
            if let Some(e) = &p.failed {
                return Err(io::Error::new(io::ErrorKind::Other, e.clone()));
            }
            if self.pos < p.written {
                drop(p);
                self.file.seek(SeekFrom::Start(self.pos))?;
                let n = self.file.read(buf)?;
                self.pos += n as u64;
                return Ok(n);
            }
            if p.done {
                return Ok(0);
            }
            let _ = cv.wait_timeout(p, Duration::from_millis(200)).unwrap();
        }
    }
}

impl Seek for Growing {
    fn seek(&mut self, from: SeekFrom) -> io::Result<u64> {
        // Only absolute and forward seeks are meaningful while writing.
        let target = match from {
            SeekFrom::Start(n) => n,
            SeekFrom::Current(n) => (self.pos as i64 + n).max(0) as u64,
            SeekFrom::End(_) => {
                // An MP4 keeps its moov atom at the end, so the decoder seeks to
                // the end before it can even identify the container. While the
                // spool is still filling, the real end is unknown: wait for it
                // rather than reporting a truncated length, which makes the
                // probe fail with "Unrecognized format".
                let (lock, cv) = &*self.shared;
                let deadline = Instant::now() + Duration::from_secs(30);
                let mut p = lock.lock().unwrap();
                while !p.done && p.failed.is_none() {
                    let left = deadline.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        break;
                    }
                    let (next, _) = cv.wait_timeout(p, left).unwrap();
                    p = next;
                }
                p.written
            }
        };
        self.pos = target;
        self.file.seek(SeekFrom::Start(target))?;
        Ok(target)
    }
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
pub fn spool_to(
    client: reqwest::Client,
    url: String,
    max_bytes: u64,
    path: PathBuf,
) -> (Growing, Arc<(Mutex<Progress>, Condvar)>, PathBuf) {
    // The reader must be able to READ: `File::create` alone is write-only, and a
    // read on that fd fails with EBADF, which looks like an empty spool.
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(&path)
        .expect("temp file");
    let reader_file = file.try_clone().expect("clone temp file");

    let shared: Arc<(Mutex<Progress>, Condvar)> =
        Arc::new((Mutex::new(Progress::default()), Condvar::new()));
    let writer_shared = Arc::clone(&shared);
    let writer_path = path.clone();

    std::thread::Builder::new()
        .name("lossless-spool".into())
        .spawn(move || {
            use std::io::Write;
            let mut f = match OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&writer_path)
            {
                Ok(f) => f,
                Err(e) => {
                    let (l, cv) = &*writer_shared;
                    l.lock().unwrap().failed = Some(format!("temp file: {e}"));
                    cv.notify_all();
                    return;
                }
            };
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build();
            let Ok(rt) = rt else {
                let (l, cv) = &*writer_shared;
                l.lock().unwrap().failed = Some("no runtime".into());
                cv.notify_all();
                return;
            };
            rt.block_on(async move {
                let resp = client
                    .get(&url)
                    .header("User-Agent", crate::USER_AGENT)
                    .timeout(Duration::from_secs(120))
                    .send()
                    .await;
                let mut resp = match resp {
                    Ok(r) => r,
                    Err(e) => {
                        let (l, cv) = &*writer_shared;
                        l.lock().unwrap().failed = Some(format!("fetch: {e}"));
                        cv.notify_all();
                        return;
                    }
                };
                tracing::info!("spool: response {} for {}", resp.status(), &url[..url.len().min(60)]);
                let mut total = 0u64;
                loop {
                    match resp.chunk().await {
                        Ok(Some(chunk)) => {
                            if f.write_all(&chunk).is_err() {
                                break;
                            }
                            total += chunk.len() as u64;
                            if total == chunk.len() as u64 {
                                tracing::info!("spool: first chunk {} bytes", chunk.len());
                            }
                            {
                                let (l, cv) = &*writer_shared;
                                l.lock().unwrap().written = total;
                                cv.notify_all();
                            }
                            if total >= max_bytes {
                                break;
                            }
                        }
                        Ok(None) => break,
                        Err(e) => {
                            let (l, cv) = &*writer_shared;
                            l.lock().unwrap().failed = Some(format!("body: {e}"));
                            cv.notify_all();
                            return;
                        }
                    }
                }
                let _ = f.flush();
                tracing::info!("spool: finished at {} bytes", total);
                let (l, cv) = &*writer_shared;
                l.lock().unwrap().done = true;
                cv.notify_all();
            });
        })
        .expect("spawn spool thread");

    (
        Growing {
            file: reader_file,
            path: path.clone(),
            shared: Arc::clone(&shared),
            pos: 0,
        },
        shared,
        path,
    )
}
