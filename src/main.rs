//! `lossless-core` binary: serves the bridge HTTP surface on 127.0.0.1:19840.

use std::time::Duration;

use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .init();

    // One daemon per machine: two instances would run two rolling-window
    // reapers over the same downloads folder and delete each other's tracks.
    let lock_path = std::env::temp_dir().join("lossless-core.lock");
    let lock_file = match std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .open(&lock_path)
    {
        Ok(f) => f,
        Err(e) => {
            tracing::warn!("cannot open lock file: {e}");
            std::process::exit(1);
        }
    };
    if lock_file.try_lock().is_err() {
        tracing::error!("another lossless-core is already running ({})", lock_path.display());
        std::process::exit(1);
    }
    // Hold `lock_file` until the process exits: the advisory lock is released
    // only when this handle is dropped, so it must outlive `serve`.

    let port: u16 = std::env::var("LOSSLESS_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(lossless_core::server::DEFAULT_PORT);

    let sources_path = std::env::var("LOSSLESS_SOURCES_CACHE")
        .unwrap_or_else(|_| "sources.cache.json".to_string());
    let bases = lossless_core::refresh_sources(&sources_path);
    tracing::info!("sources: {} mirror(s)", bases.len());

    // Keep the mirror list warm without ever touching the request path.
    //
    // `refresh_sources` rewrites the cache file that `SOURCES` reads, so the
    // refreshed list is already live for the next resolve; this task only has
    // to trigger it on a timer.
    {
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(3600)).await;
                let fresh = lossless_core::refresh_sources(&sources_path);
                if !fresh.is_empty() {
                    tracing::info!("sources: refreshed ({} mirror(s))", fresh.len());
                }
            }
        });
    }

    lossless_core::server::serve(port).await
}

#[cfg(test)]
mod tests {
    /// A `Resolved` must be constructible with sane defaults and a working
    /// `with_depth` builder - the core value type the whole resolver returns.
    #[test]
    fn resolved_can_be_constructed() {
        let r = lossless_core::resolver::Resolved::new(
            "https://tracks.monochrome.st/x.flac",
            "monochrome",
            "FLAC",
            1000,
            "monochrome",
        );
        assert_eq!(r.url, "https://tracks.monochrome.st/x.flac");
        assert_eq!(r.codec, "FLAC");
        assert_eq!(r.bit_depth, 0);
        assert_eq!(r.sample_rate, 0);

        let with_depth = r.with_depth(24, 96_000);
        assert_eq!(with_depth.bit_depth, 24);
        assert_eq!(with_depth.sample_rate, 96_000);
    }
}
