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
    if let Err(e) = lock_file.try_lock() {
        tracing::error!("another lossless-core is already running ({})", lock_path.display());
        std::process::exit(1);
    }

    let port: u16 = std::env::var("LOSSLESS_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(lossless_core::server::DEFAULT_PORT);

    let sources_path = std::env::var("LOSSLESS_SOURCES_CACHE")
        .unwrap_or_else(|_| "sources.cache.json".to_string());
    let bases = lossless_core::refresh_sources(&sources_path);
    tracing::info!("sources: {} mirror(s)", bases.len());

    // Keep the mirror list warm without ever touching the request path.
    {
        let bases = bases.clone();
        tokio::spawn(async move {
            let mut bases = bases;
            loop {
                tokio::time::sleep(Duration::from_secs(3600)).await;
                let fresh = lossless_core::refresh_sources(&sources_path);
                if !fresh.is_empty() {
                    bases = fresh;
                    tracing::info!("sources: refreshed");
                }
            }
        });
    }

    lossless_core::server::serve(port).await
}