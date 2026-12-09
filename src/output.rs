//! What the audio output actually is.
//!
//! The daemon used to report a hardcoded "MacBook Speakers" for ever, even when
//! headphones were the default device - the status lied, and a listener had no
//! way to tell why the sound was not where they expected it. This reads the
//! real default output device from the audio backend (the same one rodio plays
//! through) and classifies it.

use crate::server::OutputMode;

/// The default output device's name, or an empty string when none is open.
///
/// `cpal` is the audio backend rodio already uses, so this is the device that
/// actually plays - not a guess from the system settings.
pub fn default_output_name() -> String {
    use cpal::traits::{DeviceTrait, HostTrait};
    cpal::default_host()
        .default_output_device()
        .map(|d| d.name().unwrap_or_default())
        .unwrap_or_default()
}

/// Which mode a device name means.
///
/// Bluetooth, USB and wired headsets all end up as the "bluetooth" mode: what
/// matters to the listener is "private, in my ears" versus "out loud". The list
/// is name-based because that is all the audio backend exposes, so unknown
/// names fall back to speakers - the safe, non-surprising default.
pub fn mode_for_name(name: &str) -> OutputMode {
    let n = name.to_lowercase();
    const PRIVATE: [&str; 9] = [
        "airpods", "headphone", "headset", "earbud", "beats", "noise", "bluetooth", "buds", "wh-",
    ];
    if PRIVATE.iter().any(|k| n.contains(k)) {
        OutputMode::Bluetooth
    } else {
        OutputMode::Speakers
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn headphones_are_private_and_speakers_are_not() {
        assert_eq!(mode_for_name("Noise Airwave Max 5"), OutputMode::Bluetooth);
        assert_eq!(mode_for_name("AirPods Pro"), OutputMode::Bluetooth);
        assert_eq!(mode_for_name("WH-1000XM4"), OutputMode::Bluetooth);
        assert_eq!(mode_for_name("MacBook Pro Speakers"), OutputMode::Speakers);
        assert_eq!(mode_for_name("External Headphones"), OutputMode::Bluetooth);
        // Unknown names are not promoted to "private" by accident.
        assert_eq!(mode_for_name("Some USB DAC"), OutputMode::Speakers);
        assert_eq!(mode_for_name(""), OutputMode::Speakers);
    }
}
