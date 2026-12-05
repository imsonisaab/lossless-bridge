//! Silent decode gate for a real 320 kbps AAC body.
//!
//! The bridge used to hand rodio a still-growing MP4, which decoded as
//! `isomp4: overread atom` / `end of stream` and reached the listener as
//! silence. This test decodes the very file the resolver returns, without
//! opening the audio device, so a regression shows up here instead of in
//! someone's ears.
//!
//! Run it against a freshly downloaded body:
//!   LOSSLESS_SMOKE_FILE=/tmp/saavn_test.m4a cargo test --release --test decode_320 -- --nocapture

use std::time::Instant;

#[test]
fn a_whole_320_body_decodes_to_audible_pcm() {
    let Ok(path) = std::env::var("LOSSLESS_SMOKE_FILE") else {
        eprintln!("LOSSLESS_SMOKE_FILE not set: skipping the real-body decode gate");
        return;
    };
    let bytes = std::fs::read(&path).expect("smoke file must be readable");
    assert!(bytes.len() > 500_000, "a real 320 body is megabytes, got {}", bytes.len());

    let t0 = Instant::now();
    let probe = lossless_core::player::Player::probe(bytes).expect("320 body must decode");
    eprintln!(
        "decoded {} bytes in {:?}: {} Hz, {} ch, {} ms, peak {:.3}, samples {}",
        probe.bytes,
        t0.elapsed(),
        probe.sample_rate,
        probe.channels,
        probe.duration_ms,
        probe.peak,
        probe.samples_probed
    );

    assert_eq!(probe.sample_rate, 44_100, "JioSaavn 320 is 44.1 kHz");
    assert_eq!(probe.channels, 2, "stereo");
    assert!(probe.duration_ms > 30_000, "a song, not a jingle");
    assert!(probe.peak > 0.01, "decoded PCM must carry signal, not silence");
    assert!(probe.samples_probed > 10_000, "the decoder must yield samples");
}
