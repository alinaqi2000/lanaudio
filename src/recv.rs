//! Receiver: discover senders on the LAN, subscribe to one of them, collect
//! audio into a jitter buffer, and play it on the default output.
//!
//! Two transport modes: `lowlat` uses UDP datagrams — minimal latency but a
//! lost packet is a lost chunk of sound. `quality` uses a TCP connection —
//! lossless and ordered, at the cost of deeper buffering.
//!
//! Playback is paced by the blocking write to the sound server, so consumption
//! follows the device clock. The jitter buffer absorbs network timing
//! variance; clock drift between the machines is corrected by occasionally
//! skipping single chunks (sender faster) or pausing on in-flight chunks
//! (sender slower) — both inaudible in practice.

use std::collections::HashMap;
use std::io::Read;
use std::net::{SocketAddr, TcpStream, UdpSocket};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use crate::audio;
use crate::proto::{
    self, seq_diff, ControlPacket, CHUNK_BYTES, CHUNK_MS, HEADER_BYTES, PACKET_BYTES,
};
use crate::util;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Lowlat,
    Quality,
}

/// Slots in the jitter buffer; power of two. 256 chunks = 1.28 s of audio,
/// so even deep quality-mode buffering never overwrites unconsumed data.
const SLOTS: usize = 256;

/// Rebuffer after this many consecutive missing chunks (100 ms of silence).
const RESYNC_AFTER_MISSES: u32 = 20;

/// Excess buffer depth (in chunks) tolerated before shedding one chunk per
/// playback tick. Small frequent time-jumps beat rare large skips when the
/// two machines' clocks drift apart.
const DRIFT_MARGIN: i32 = 4;

/// Announcements repeat every 3 s; a sender quieter than this is gone.
const SENDER_TTL: Duration = Duration::from_secs(10);

/// How often the UDP subscription is renewed at the selected sender.
const SUBSCRIBE_INTERVAL: Duration = Duration::from_millis(2500);

struct Slot {
    valid: bool,
    seq: u32,
    data: [u8; CHUNK_BYTES],
}

struct JitterBuffer {
    slots: Vec<Slot>,
}

impl JitterBuffer {
    fn new() -> Self {
        Self {
            slots: (0..SLOTS)
                .map(|_| Slot {
                    valid: false,
                    seq: 0,
                    data: [0u8; CHUNK_BYTES],
                })
                .collect(),
        }
    }

    fn insert(&mut self, seq: u32, data: &[u8]) {
        let idx = (seq as usize) & (SLOTS - 1);
        let slot = &mut self.slots[idx];
        if slot.valid && slot.seq == seq {
            return;
        }
        let n = data.len().min(CHUNK_BYTES);
        slot.data[..n].copy_from_slice(&data[..n]);
        slot.valid = true;
        slot.seq = seq;
    }

    fn consume(&mut self, seq: u32) -> Option<[u8; CHUNK_BYTES]> {
        let idx = (seq as usize) & (SLOTS - 1);
        let slot = &mut self.slots[idx];
        if slot.valid && slot.seq == seq {
            slot.valid = false;
            Some(slot.data)
        } else {
            None
        }
    }

    fn clear(&mut self) {
        for s in &mut self.slots {
            s.valid = false;
        }
    }
}

struct SenderInfo {
    name: String,
    last_seen: Instant,
}

struct Shared {
    buf: Mutex<JitterBuffer>,
    session: AtomicU32,
    has_packets: AtomicBool,
    high_seq: AtomicU32,
    /// IPv4 of the selected sender as u32; 0 = no selection, in which case
    /// UDP audio from any source is accepted (fixed-target setups).
    selected_ip: AtomicU32,
    /// Full control address of the selected sender, for the TCP client.
    selected_addr: Mutex<Option<SocketAddr>>,
    /// Bumped whenever the selection changes; the TCP client watches this.
    selection_epoch: AtomicU64,
    received: AtomicU64,
    ignored: AtomicU64,
    played: AtomicU64,
    missed: AtomicU64,
    resyncs: AtomicU64,
    skip_forwards: AtomicU64,
    /// Playback ticks spent waiting for a chunk still in flight.
    starved: AtomicU64,
}

impl Shared {
    /// Feed one audio chunk into the jitter buffer, tracking sender sessions.
    fn ingest(&self, last_session: &mut Option<u32>, session: u32, seq: u32, payload: &[u8]) {
        if *last_session != Some(session) {
            *last_session = Some(session);
            self.session.store(session, Ordering::Relaxed);
            self.buf.lock().unwrap().clear();
            self.high_seq.store(seq, Ordering::Relaxed);
            self.has_packets.store(true, Ordering::Relaxed);
            println!("[recv] new audio session {session:#010x}");
        } else {
            let high = self.high_seq.load(Ordering::Relaxed);
            if seq_diff(seq, high) > 0 {
                self.high_seq.store(seq, Ordering::Relaxed);
            }
        }
        self.buf.lock().unwrap().insert(seq, payload);
        self.received.fetch_add(1, Ordering::Relaxed);
    }
}

fn ip_to_u32(ip: std::net::IpAddr) -> u32 {
    match ip {
        std::net::IpAddr::V4(v4) => u32::from_ne_bytes(v4.octets()),
        std::net::IpAddr::V6(_) => 0,
    }
}

pub struct RecvConfig {
    pub control_port: u16,
    pub audio_port: u16,
    pub mode: Mode,
    pub sender_filter: Option<String>,
    pub latency_ms: Option<u32>,
    pub buffer_ms: u32,
    pub stats_interval: u64,
    pub sink: Option<String>,
}

pub fn run(cfg: RecvConfig) -> ! {
    let RecvConfig {
        control_port,
        audio_port,
        mode,
        sender_filter,
        latency_ms,
        buffer_ms,
        stats_interval,
        sink,
    } = cfg;
    util::ensure_single_instance("recv", &format!("{control_port}-{audio_port}"));

    let control = util::bind_control_socket(control_port)
        .unwrap_or_else(|e| panic!("failed to set up control socket: {e}"));
    control
        .set_read_timeout(Some(Duration::from_millis(500)))
        .ok();

    let shared = Arc::new(Shared {
        buf: Mutex::new(JitterBuffer::new()),
        session: AtomicU32::new(0),
        has_packets: AtomicBool::new(false),
        high_seq: AtomicU32::new(0),
        selected_ip: AtomicU32::new(0),
        selected_addr: Mutex::new(None),
        selection_epoch: AtomicU64::new(0),
        received: AtomicU64::new(0),
        ignored: AtomicU64::new(0),
        played: AtomicU64::new(0),
        missed: AtomicU64::new(0),
        resyncs: AtomicU64::new(0),
        skip_forwards: AtomicU64::new(0),
        starved: AtomicU64::new(0),
    });

    // Control thread: discovery, selection, UDP subscription renewal.
    {
        let shared = Arc::clone(&shared);
        let sender_filter = sender_filter.clone();
        thread::spawn(move || {
            let mut senders: HashMap<SocketAddr, SenderInfo> = HashMap::new();
            let mut current: Option<SocketAddr> = None;
            let mut last_subscribe = Instant::now() - SUBSCRIBE_INTERVAL;
            let mut buf = [0u8; 256];

            loop {
                match control.recv_from(&mut buf) {
                    Ok((n, from)) => {
                        if let Some(ControlPacket::Announce { name }) =
                            proto::decode_control(&buf[..n])
                        {
                            let is_new = !senders.contains_key(&from);
                            senders.insert(
                                from,
                                SenderInfo {
                                    name: name.to_string(),
                                    last_seen: Instant::now(),
                                },
                            );
                            if is_new {
                                println!("[recv] discovered sender '{name}' at {from}");
                            }
                        }
                    }
                    Err(e)
                        if e.kind() == std::io::ErrorKind::WouldBlock
                            || e.kind() == std::io::ErrorKind::TimedOut => {}
                    Err(e) => {
                        eprintln!("[recv] control recv error: {e}");
                        thread::sleep(Duration::from_millis(200));
                    }
                }

                let now = Instant::now();
                let fresh = |addr: &SocketAddr, senders: &HashMap<SocketAddr, SenderInfo>| {
                    senders
                        .get(addr)
                        .is_some_and(|s| now.duration_since(s.last_seen) < SENDER_TTL)
                };
                let chosen = match &sender_filter {
                    Some(f) => {
                        let f = f.to_lowercase();
                        senders
                            .iter()
                            .find(|(addr, s)| {
                                now.duration_since(s.last_seen) < SENDER_TTL
                                    && (s.name.to_lowercase() == f || addr.ip().to_string() == f)
                            })
                            .map(|(addr, _)| *addr)
                    }
                    None => {
                        if current.is_some_and(|a| fresh(&a, &senders)) {
                            current
                        } else {
                            senders
                                .iter()
                                .find(|(_, s)| now.duration_since(s.last_seen) < SENDER_TTL)
                                .map(|(addr, _)| *addr)
                        }
                    }
                };

                if chosen != current {
                    if let Some(addr) = chosen {
                        println!("[recv] selected sender '{}' at {addr}", senders[&addr].name);
                        last_subscribe = Instant::now() - SUBSCRIBE_INTERVAL;
                    } else {
                        println!("[recv] no sender selected (none discovered)");
                    }
                    current = chosen;
                    *shared.selected_addr.lock().unwrap() = chosen;
                    shared.selection_epoch.fetch_add(1, Ordering::Relaxed);
                }

                shared.selected_ip.store(
                    chosen.map(|a| ip_to_u32(a.ip())).unwrap_or(0),
                    Ordering::Relaxed,
                );

                // UDP subscriptions only — a TCP connection subscribes itself.
                if mode == Mode::Lowlat {
                    if let Some(addr) = current {
                        if last_subscribe.elapsed() >= SUBSCRIBE_INTERVAL {
                            last_subscribe = Instant::now();
                            let mut pkt = [0u8; 16];
                            let n = proto::encode_control(
                                &ControlPacket::Subscribe { audio_port },
                                &mut pkt,
                            );
                            if let Err(e) = control.send_to(&pkt[..n], addr) {
                                eprintln!("[recv] subscribe to {addr} failed: {e}");
                            }
                        }
                    }
                }
            }
        });
    }

    match mode {
        Mode::Lowlat => spawn_udp_audio_thread(&shared, audio_port),
        Mode::Quality => spawn_tcp_audio_thread(&shared),
    }

    let latency_ms = latency_ms.unwrap_or(match mode {
        Mode::Lowlat => 20,
        Mode::Quality => 100,
    });
    let target_depth = (latency_ms / CHUNK_MS).max(1) as i32;
    let high_watermark = match mode {
        Mode::Lowlat => target_depth + 10,
        Mode::Quality => target_depth * 2,
    };
    println!(
        "[recv] mode {}, jitter target {} ms, device buffer {} ms",
        if mode == Mode::Quality {
            "quality"
        } else {
            "lowlat"
        },
        latency_ms,
        buffer_ms,
    );
    if let Some(f) = &sender_filter {
        println!("[recv] sender pinned to '{f}'");
    }

    let silence = [0u8; CHUNK_BYTES];

    enum State {
        Buffering { anchor: Option<u32> },
        Playing { next_seq: u32 },
    }

    loop {
        let stream = loop {
            match audio::open_playback(sink.as_deref(), buffer_ms) {
                Ok(s) => {
                    println!("[recv] playback stream open");
                    break s;
                }
                Err(e) => {
                    eprintln!("[recv] {e}; retrying in 1s");
                    thread::sleep(Duration::from_secs(1));
                }
            }
        };

        let mut state = State::Buffering { anchor: None };
        let mut local_session = shared.session.load(Ordering::Relaxed);
        let mut consecutive_misses: u32 = 0;
        let mut last_stats = Instant::now();

        loop {
            let cur_session = shared.session.load(Ordering::Relaxed);
            if cur_session != local_session {
                local_session = cur_session;
                consecutive_misses = 0;
                state = State::Buffering { anchor: None };
            }

            let high = shared.high_seq.load(Ordering::Relaxed);
            let has_packets = shared.has_packets.load(Ordering::Relaxed);

            let mut transition: Option<State> = None;
            let out: [u8; CHUNK_BYTES] = match &mut state {
                State::Buffering { anchor } => {
                    if has_packets {
                        let a = anchor.get_or_insert(high);
                        if seq_diff(high, *a) >= target_depth {
                            transition = Some(State::Playing { next_seq: *a });
                        }
                    }
                    silence
                }
                State::Playing { next_seq } => {
                    let fill = seq_diff(high, *next_seq);
                    if fill > high_watermark {
                        // Hard cap after big stalls: jump back to target.
                        *next_seq = high.wrapping_sub(target_depth as u32);
                        shared.skip_forwards.fetch_add(1, Ordering::Relaxed);
                    } else if fill > target_depth + DRIFT_MARGIN {
                        // Mild excess (clock drift): skip ONE chunk — a 5 ms
                        // program jump, inaudible — instead of one big skip
                        // every time the watermark is crossed.
                        *next_seq = next_seq.wrapping_add(1);
                        shared.skip_forwards.fetch_add(1, Ordering::Relaxed);
                    }
                    let chunk = shared.buf.lock().unwrap().consume(*next_seq);
                    match chunk {
                        Some(data) => {
                            *next_seq = next_seq.wrapping_add(1);
                            consecutive_misses = 0;
                            shared.played.fetch_add(1, Ordering::Relaxed);
                            data
                        }
                        None => {
                            if seq_diff(high, *next_seq) < 0 {
                                // Ahead of every arrival — the chunk is
                                // still in flight. Pause WITHOUT consuming:
                                // output silence and wait, so a slightly
                                // fast receiver inserts silence instead of
                                // permanently skipping the audio.
                                consecutive_misses = 0;
                                shared.starved.fetch_add(1, Ordering::Relaxed);
                            } else {
                                // Sent but missing (loss or gap): skip it.
                                *next_seq = next_seq.wrapping_add(1);
                                consecutive_misses += 1;
                                shared.missed.fetch_add(1, Ordering::Relaxed);
                                if consecutive_misses >= RESYNC_AFTER_MISSES {
                                    shared.resyncs.fetch_add(1, Ordering::Relaxed);
                                    consecutive_misses = 0;
                                    transition = Some(State::Buffering { anchor: None });
                                }
                            }
                            silence
                        }
                    }
                }
            };
            if let Some(next) = transition {
                if matches!(next, State::Playing { .. }) {
                    println!("[recv] buffered, starting playback");
                }
                state = next;
            }

            if let Err(e) = stream.write(&out) {
                eprintln!("[recv] playback write error: {e:?}; reopening stream");
                thread::sleep(Duration::from_millis(300));
                break;
            }

            if stats_interval > 0 && last_stats.elapsed() > Duration::from_secs(stats_interval) {
                last_stats = Instant::now();
                let fill = match &state {
                    State::Playing { next_seq } => seq_diff(high, *next_seq) * CHUNK_MS as i32,
                    State::Buffering { .. } => 0,
                };
                println!(
                    "[recv] rx={} played={} concealed={} skipped={} resyncs={} starved={} ignored={} buffered~{}ms",
                    shared.received.load(Ordering::Relaxed),
                    shared.played.load(Ordering::Relaxed),
                    shared.missed.load(Ordering::Relaxed),
                    shared.skip_forwards.load(Ordering::Relaxed),
                    shared.resyncs.load(Ordering::Relaxed),
                    shared.starved.load(Ordering::Relaxed),
                    shared.ignored.load(Ordering::Relaxed),
                    fill,
                );
            }
        }
    }
}

/// UDP audio path: datagrams filtered by selected sender.
fn spawn_udp_audio_thread(shared: &Arc<Shared>, audio_port: u16) {
    let sock = UdpSocket::bind(("0.0.0.0", audio_port))
        .unwrap_or_else(|e| panic!("failed to bind UDP audio port {audio_port}: {e}"));
    let shared = Arc::clone(shared);
    thread::spawn(move || {
        let mut last_session: Option<u32> = None;
        let mut buf = [0u8; 2048];
        loop {
            let (n, from) = match sock.recv_from(&mut buf) {
                Ok(x) => x,
                Err(e) => {
                    eprintln!("[recv] audio socket error: {e}");
                    thread::sleep(Duration::from_millis(100));
                    continue;
                }
            };
            let selected = shared.selected_ip.load(Ordering::Relaxed);
            if selected != 0 && ip_to_u32(from.ip()) != selected {
                shared.ignored.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            let pkt = &buf[..n];
            let Some(h) = proto::decode_audio_header(pkt) else {
                continue;
            };
            if h.payload_len as usize != CHUNK_BYTES || n < HEADER_BYTES + h.payload_len as usize {
                continue;
            }
            shared.ingest(
                &mut last_session,
                h.session,
                h.seq,
                &pkt[HEADER_BYTES..HEADER_BYTES + h.payload_len as usize],
            );
        }
    });
}

/// TCP audio path: lossless stream from the selected sender, reconnecting
/// on failure or when the selection changes. TCP carries no message
/// boundaries, so bytes are accumulated and parsed into frames.
fn spawn_tcp_audio_thread(shared: &Arc<Shared>) {
    let shared = Arc::clone(shared);
    thread::spawn(move || {
        let mut last_session: Option<u32> = None;
        loop {
            // Wait for a sender to be selected.
            let (target, epoch) = loop {
                let addr = *shared.selected_addr.lock().unwrap();
                if let Some(a) = addr {
                    break (a, shared.selection_epoch.load(Ordering::Relaxed));
                }
                thread::sleep(Duration::from_millis(200));
            };

            let mut stream = match TcpStream::connect_timeout(&target, Duration::from_secs(3)) {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("[recv] tcp connect to {target} failed: {e}; retrying");
                    thread::sleep(Duration::from_secs(1));
                    continue;
                }
            };
            println!("[recv] tcp connected to {target}");
            stream.set_nodelay(true).ok();
            // A deep receive buffer keeps the sender's window open through
            // WiFi stalls instead of forcing it to stall on a full queue.
            socket2::SockRef::from(&stream)
                .set_recv_buffer_size(1 << 20)
                .ok();
            stream
                .set_read_timeout(Some(Duration::from_millis(300)))
                .ok();

            let mut accum = [0u8; 8192];
            let mut filled = 0usize;
            let mut scratch = [0u8; 2048];

            'conn: loop {
                // Reconnect when the selection changes to another sender.
                if shared.selection_epoch.load(Ordering::Relaxed) != epoch {
                    println!("[recv] sender selection changed, reconnecting");
                    break 'conn;
                }

                match stream.read(&mut scratch) {
                    Ok(0) => {
                        println!("[recv] tcp connection closed by sender");
                        break 'conn;
                    }
                    Ok(n) => {
                        if filled + n > accum.len() {
                            // Should never happen at these rates; drop the
                            // connection rather than corrupt framing.
                            eprintln!("[recv] tcp framing overflow, reconnecting");
                            break 'conn;
                        }
                        accum[filled..filled + n].copy_from_slice(&scratch[..n]);
                        filled += n;

                        // Consume as many whole frames as are available.
                        loop {
                            if filled < HEADER_BYTES {
                                break;
                            }
                            let Some(h) = proto::decode_audio_header(&accum[..filled]) else {
                                eprintln!("[recv] tcp bad magic, reconnecting");
                                break 'conn;
                            };
                            let plen = h.payload_len as usize;
                            let frame = HEADER_BYTES + plen;
                            if plen != CHUNK_BYTES || frame > PACKET_BYTES {
                                eprintln!("[recv] tcp bad frame, reconnecting");
                                break 'conn;
                            }
                            if filled < frame {
                                break;
                            }
                            let mut payload = [0u8; CHUNK_BYTES];
                            payload.copy_from_slice(&accum[HEADER_BYTES..frame]);
                            accum.copy_within(frame..filled, 0);
                            filled -= frame;
                            shared.ingest(&mut last_session, h.session, h.seq, &payload);
                        }
                    }
                    Err(e)
                        if e.kind() == std::io::ErrorKind::WouldBlock
                            || e.kind() == std::io::ErrorKind::TimedOut => {}
                    Err(e) => {
                        eprintln!("[recv] tcp read error: {e}");
                        break 'conn;
                    }
                }
            }

            thread::sleep(Duration::from_millis(500));
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jitter_insert_and_consume_in_order() {
        let mut jb = JitterBuffer::new();
        jb.insert(10, &[1u8; CHUNK_BYTES]);
        jb.insert(11, &[2u8; CHUNK_BYTES]);
        assert_eq!(jb.consume(10).unwrap()[0], 1);
        assert_eq!(jb.consume(11).unwrap()[0], 2);
    }

    #[test]
    fn jitter_consume_missing_returns_none() {
        let mut jb = JitterBuffer::new();
        jb.insert(10, &[1u8; CHUNK_BYTES]);
        assert!(jb.consume(12).is_none());
    }

    #[test]
    fn jitter_consume_is_destructive() {
        let mut jb = JitterBuffer::new();
        jb.insert(10, &[1u8; CHUNK_BYTES]);
        assert!(jb.consume(10).is_some());
        assert!(jb.consume(10).is_none());
    }

    #[test]
    fn jitter_duplicate_insert_is_idempotent() {
        let mut jb = JitterBuffer::new();
        jb.insert(10, &[1u8; CHUNK_BYTES]);
        jb.insert(10, &[9u8; CHUNK_BYTES]); // same seq twice: keep first
        assert_eq!(jb.consume(10).unwrap()[0], 1);
    }

    #[test]
    fn jitter_eviction_after_full_turn() {
        let mut jb = JitterBuffer::new();
        // A chunk 64+ sequences old lands in the same slot as the new one
        // and is overwritten — bounded memory by construction.
        jb.insert(5, &[1u8; CHUNK_BYTES]);
        jb.insert(5 + SLOTS as u32, &[2u8; CHUNK_BYTES]);
        assert!(jb.consume(5).is_none());
        assert_eq!(jb.consume(5 + SLOTS as u32).unwrap()[0], 2);
    }

    #[test]
    fn jitter_clear_invalidates_everything() {
        let mut jb = JitterBuffer::new();
        for seq in 0..8u32 {
            jb.insert(seq, &[1u8; CHUNK_BYTES]);
        }
        jb.clear();
        for seq in 0..8u32 {
            assert!(jb.consume(seq).is_none());
        }
    }

    #[test]
    fn jitter_wraps_around_u32() {
        let mut jb = JitterBuffer::new();
        jb.insert(u32::MAX, &[3u8; CHUNK_BYTES]);
        jb.insert(0, &[4u8; CHUNK_BYTES]);
        assert_eq!(jb.consume(u32::MAX).unwrap()[0], 3);
        assert_eq!(jb.consume(0).unwrap()[0], 4);
    }
}
