//! Thin wrappers over the PulseAudio "simple" API.
//!
//! Both machines run PipeWire with pipewire-pulse, which serves this API
//! natively. The simple API is synchronous and blocking — exactly what this
//! design wants, because blocking reads/writes pace the capture and playback
//! loops at the hardware rate with no timers and no busy waiting.

use libpulse_binding::def::BufferAttr;
use libpulse_binding::sample::{Format, Spec};
use libpulse_binding::stream::Direction;
use libpulse_simple_binding::Simple;

use crate::proto::{CHUNK_BYTES, SAMPLE_RATE};

pub fn sample_spec() -> Spec {
    Spec {
        format: Format::S16le,
        channels: 2,
        rate: SAMPLE_RATE,
    }
}

fn bytes_per_ms() -> u32 {
    SAMPLE_RATE * 2 * 2 / 1000 // stereo s16le
}

/// Open a record stream on the given source (e.g. "<sink>.monitor").
pub fn open_capture(device: &str) -> Result<Simple, String> {
    let attr = BufferAttr {
        maxlength: u32::MAX,
        tlength: u32::MAX,
        prebuf: u32::MAX,
        minreq: u32::MAX,
        // Wake up in small fragments so capture latency stays at one chunk.
        fragsize: CHUNK_BYTES as u32,
    };
    Simple::new(
        None, // default server
        "lanaudio",
        Direction::Record,
        Some(device),
        "lanaudio-capture",
        &sample_spec(),
        None, // default channel map
        Some(&attr),
    )
    .map_err(|e| format!("failed to open capture on '{device}': {e:?}"))
}

/// Open a playback stream, with a small server-side buffer of `buffer_ms`
/// milliseconds. The blocking write is what paces playback consumption at
/// the true device rate. `device` None means the current default sink.
pub fn open_playback(device: Option<&str>, buffer_ms: u32) -> Result<Simple, String> {
    let buf_bytes = bytes_per_ms() * buffer_ms;
    let attr = BufferAttr {
        maxlength: buf_bytes * 2,
        tlength: buf_bytes,
        // Start playback as soon as one chunk is available; our own jitter
        // buffer does the real prebuffering.
        prebuf: CHUNK_BYTES as u32,
        minreq: CHUNK_BYTES as u32,
        fragsize: u32::MAX,
    };
    Simple::new(
        None,
        "lanaudio",
        Direction::Playback,
        device,
        "lanaudio-playback",
        &sample_spec(),
        None,
        Some(&attr),
    )
    .map_err(|e| format!("failed to open playback: {e:?}"))
}

/// Resolve the monitor source of the current default sink, e.g.
/// "alsa_output....sink" -> "alsa_output....sink.monitor".
///
/// Done by asking pactl rather than relying on the pipewire-pulse
/// "@DEFAULT_MONITOR@" extension, because resolution against the real
/// default sink name works on both PipeWire and classic PulseAudio.
///
/// Note: the name is resolved once at startup. If the user changes the
/// default output device later, the service should be restarted
/// (`systemctl --user restart lanaudio-send`).
pub fn resolve_default_monitor() -> Result<String, String> {
    let out = std::process::Command::new("pactl")
        .arg("get-default-sink")
        .output()
        .map_err(|e| format!("failed to run pactl: {e}"))?;
    if !out.status.success() {
        return Err("pactl get-default-sink failed".to_string());
    }
    let sink = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if sink.is_empty() {
        return Err("pactl returned empty default sink".to_string());
    }
    Ok(format!("{sink}.monitor"))
}
