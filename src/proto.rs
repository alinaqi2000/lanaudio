//! Wire protocol shared between sender and receiver.
//!
//! Discovery / control (UDP, control port 17777, broadcast + unicast):
//!   - announce:  sender -> broadcast every 3 s, "I am <name>", sent from the
//!     sender's control socket so receivers can reply to the source
//!   - subscribe: receiver -> sender unicast every 2.5 s, "send me audio on
//!     port X" (lowlat mode only)
//!
//! Audio framing is identical on both transports: raw PCM s16le stereo at
//! 48 kHz in 5 ms chunks. No compression: on a LAN the ~1.5 Mbit/s is
//! irrelevant, and skipping the codec saves CPU and latency on both ends.
//!
//!   - lowlat:  UDP datagrams to the receiver's audio port (default 17778)
//!   - quality: TCP stream — the receiver connects to the sender's control
//!     port and the same frames are written into the stream

pub const DEFAULT_CONTROL_PORT: u16 = 17777;
pub const DEFAULT_AUDIO_PORT: u16 = 17778;

pub const MAGIC_CONTROL: u32 = 0x4C41_4E31; // "LAN1"
pub const MAGIC_AUDIO: u32 = 0x4C41_4E41; // "LANA"
pub const PROTO_VERSION: u8 = 2;
pub const FORMAT_PCM_S16LE_48K_STEREO: u8 = 0;

pub const CTRL_TYPE_ANNOUNCE: u8 = 1;
pub const CTRL_TYPE_SUBSCRIBE: u8 = 2;

pub const SAMPLE_RATE: u32 = 48000;
pub const CHANNELS: u16 = 2;

/// Capture/playback quantum. 5 ms keeps packets well under the MTU while
/// adding little latency. 240 frames * 2 ch * 2 bytes = 960 bytes.
pub const CHUNK_MS: u32 = 5;
pub const FRAMES_PER_CHUNK: usize = (SAMPLE_RATE as usize * CHUNK_MS as usize) / 1000;
pub const BYTES_PER_FRAME: usize = CHANNELS as usize * 2;
pub const CHUNK_BYTES: usize = FRAMES_PER_CHUNK * BYTES_PER_FRAME; // 960

// ---------------------------------------------------------------------------
// Control packets
//
// layout (all little-endian):
//   magic   u32   MAGIC_CONTROL
//   version u8
//   type    u8    CTRL_TYPE_*
//   payload ...   type-specific

pub const CTRL_HEADER: usize = 6;
pub const MAX_NAME_LEN: usize = 64;

#[derive(Debug)]
pub enum ControlPacket<'a> {
    Announce { name: &'a str },
    Subscribe { audio_port: u16 },
}

pub fn encode_control(pkt: &ControlPacket, out: &mut [u8]) -> usize {
    out[0..4].copy_from_slice(&MAGIC_CONTROL.to_le_bytes());
    out[4] = PROTO_VERSION;
    match pkt {
        ControlPacket::Announce { name } => {
            out[5] = CTRL_TYPE_ANNOUNCE;
            let bytes = name.as_bytes();
            let len = bytes.len().min(MAX_NAME_LEN);
            out[CTRL_HEADER] = len as u8;
            out[CTRL_HEADER + 1..CTRL_HEADER + 1 + len].copy_from_slice(&bytes[..len]);
            CTRL_HEADER + 1 + len
        }
        ControlPacket::Subscribe { audio_port } => {
            out[5] = CTRL_TYPE_SUBSCRIBE;
            out[CTRL_HEADER..CTRL_HEADER + 2].copy_from_slice(&audio_port.to_le_bytes());
            CTRL_HEADER + 2
        }
    }
}

pub fn decode_control(buf: &[u8]) -> Option<ControlPacket<'_>> {
    if buf.len() < CTRL_HEADER {
        return None;
    }
    if u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) != MAGIC_CONTROL {
        return None;
    }
    match buf[5] {
        CTRL_TYPE_ANNOUNCE => {
            if buf.len() < CTRL_HEADER + 1 {
                return None;
            }
            let len = buf[CTRL_HEADER] as usize;
            if buf.len() < CTRL_HEADER + 1 + len {
                return None;
            }
            let name = std::str::from_utf8(&buf[CTRL_HEADER + 1..CTRL_HEADER + 1 + len]).ok()?;
            Some(ControlPacket::Announce { name })
        }
        CTRL_TYPE_SUBSCRIBE => {
            if buf.len() < CTRL_HEADER + 2 {
                return None;
            }
            let audio_port = u16::from_le_bytes([buf[CTRL_HEADER], buf[CTRL_HEADER + 1]]);
            Some(ControlPacket::Subscribe { audio_port })
        }
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Audio packets
//
// layout (all little-endian):
//   magic       u32   MAGIC_AUDIO
//   session     u32   random per sender run; receiver resyncs when it changes
//   seq         u32   monotonic within a session, wraps
//   format      u8
//   payload_len u16
//   timestamp   u64   microseconds since sender stream start (informational)

pub const HEADER_BYTES: usize = 4 + 4 + 4 + 1 + 2 + 8;
pub const PACKET_BYTES: usize = HEADER_BYTES + CHUNK_BYTES;

pub struct AudioHeader {
    pub session: u32,
    pub seq: u32,
    pub format: u8,
    pub payload_len: u16,
    pub timestamp_us: u64,
}

pub fn encode_audio_packet(h: &AudioHeader, payload: &[u8], out: &mut [u8; PACKET_BYTES]) {
    out[0..4].copy_from_slice(&MAGIC_AUDIO.to_le_bytes());
    out[4..8].copy_from_slice(&h.session.to_le_bytes());
    out[8..12].copy_from_slice(&h.seq.to_le_bytes());
    out[12] = h.format;
    out[13..15].copy_from_slice(&h.payload_len.to_le_bytes());
    out[15..23].copy_from_slice(&h.timestamp_us.to_le_bytes());
    out[HEADER_BYTES..HEADER_BYTES + payload.len()].copy_from_slice(payload);
}

/// Returns None if the buffer is not a well-formed audio packet.
pub fn decode_audio_header(buf: &[u8]) -> Option<AudioHeader> {
    if buf.len() < HEADER_BYTES {
        return None;
    }
    if u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) != MAGIC_AUDIO {
        return None;
    }
    Some(AudioHeader {
        session: u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]),
        seq: u32::from_le_bytes([buf[8], buf[9], buf[10], buf[11]]),
        format: buf[12],
        payload_len: u16::from_le_bytes([buf[13], buf[14]]),
        timestamp_us: u64::from_le_bytes([
            buf[15], buf[16], buf[17], buf[18], buf[19], buf[20], buf[21], buf[22],
        ]),
    })
}

/// Signed difference a - b in wrapping sequence-number space.
/// Positive means `a` is newer than `b`.
pub fn seq_diff(a: u32, b: u32) -> i32 {
    a.wrapping_sub(b) as i32
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn control_announce_roundtrip() {
        let mut buf = [0u8; 128];
        let n = encode_control(&ControlPacket::Announce { name: "gaming-pc" }, &mut buf);
        match decode_control(&buf[..n]) {
            Some(ControlPacket::Announce { name }) => assert_eq!(name, "gaming-pc"),
            other => panic!("bad decode: {other:?}"),
        }
    }

    #[test]
    fn control_subscribe_roundtrip() {
        let mut buf = [0u8; 128];
        let n = encode_control(&ControlPacket::Subscribe { audio_port: 17778 }, &mut buf);
        match decode_control(&buf[..n]) {
            Some(ControlPacket::Subscribe { audio_port }) => assert_eq!(audio_port, 17778),
            other => panic!("bad decode: {other:?}"),
        }
    }

    #[test]
    fn control_rejects_garbage() {
        assert!(decode_control(&[]).is_none());
        assert!(decode_control(&[0u8; 32]).is_none());
        let mut buf = [0u8; 128];
        let pkt = encode_control(&ControlPacket::Announce { name: "x" }, &mut buf);
        // truncated packets must never decode
        for cut in 0..pkt {
            assert!(decode_control(&buf[..cut]).is_none());
        }
        buf[0] ^= 0xff; // wrong magic
        assert!(decode_control(&buf[..pkt]).is_none());
    }

    #[test]
    fn audio_packet_roundtrip() {
        let h = AudioHeader {
            session: 0xdeadbeef,
            seq: 42,
            format: FORMAT_PCM_S16LE_48K_STEREO,
            payload_len: CHUNK_BYTES as u16,
            timestamp_us: 123456789,
        };
        let payload = [0xabu8; CHUNK_BYTES];
        let mut pkt = [0u8; PACKET_BYTES];
        encode_audio_packet(&h, &payload, &mut pkt);

        let d = decode_audio_header(&pkt).expect("should decode");
        assert_eq!(d.session, 0xdeadbeef);
        assert_eq!(d.seq, 42);
        assert_eq!(d.payload_len as usize, CHUNK_BYTES);
        assert_eq!(d.timestamp_us, 123456789);
        assert_eq!(&pkt[HEADER_BYTES..], &payload[..]);
    }

    #[test]
    fn audio_header_rejects_bad_magic_and_short_bufs() {
        assert!(decode_audio_header(&[0u8; 10]).is_none());
        let mut pkt = [0u8; PACKET_BYTES];
        assert!(decode_audio_header(&pkt).is_none());
        pkt[0..4].copy_from_slice(&MAGIC_AUDIO.to_le_bytes());
        assert!(decode_audio_header(&pkt).is_some());
    }

    #[test]
    fn seq_diff_handles_wraparound() {
        assert_eq!(seq_diff(5, 3), 2);
        assert_eq!(seq_diff(3, 5), -2);
        assert_eq!(seq_diff(1, u32::MAX), 2); // 1 is two newer than u32::MAX
        assert_eq!(seq_diff(0, 0), 0);
    }

    #[test]
    fn chunk_geometry_is_consistent() {
        assert_eq!(CHUNK_BYTES, 960);
        assert_eq!(FRAMES_PER_CHUNK, 240);
        assert_eq!(HEADER_BYTES, 23);
        assert_eq!(PACKET_BYTES, 983);
    }
}
