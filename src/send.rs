//! Sender: capture the monitor of the default output and stream it to every
//! subscribed receiver.
//!
//! Receivers can subscribe over UDP (low latency, lossy) or TCP (lossless,
//! deeper buffering). Both transports are served at the same time; the sender
//! neither knows nor cares which a receiver picked. Presence is announced by
//! broadcast so receivers can discover this machine with zero configuration.

use std::collections::{HashMap, VecDeque};
use std::io::{ErrorKind, Write};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, TcpListener, TcpStream, UdpSocket};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use crate::audio;
use crate::proto::{
    self, AudioHeader, ControlPacket, CHUNK_BYTES, FORMAT_PCM_S16LE_48K_STEREO, PACKET_BYTES,
};
use crate::util;

/// UDP subscribes repeat every few seconds; drop silent ones after this.
const SUBSCRIBER_TTL: Duration = Duration::from_secs(10);
const ANNOUNCE_INTERVAL: Duration = Duration::from_secs(3);

/// Per-connection backlog: 600 chunks = 3 s of audio. A receiver that falls
/// behind loses its OLDEST queued audio — the receiver skip-forwards over
/// the gap — which is far less disruptive than dropping the connection and
/// making it resync from scratch.
const TCP_QUEUE_DEPTH: usize = 600;

/// Packets drained per write() call. Batching turns ~200 tiny writes/s into
/// a few large ones — fewer, fuller TCP segments on the wire.
const TCP_BATCH_PACKETS: usize = 128;

struct Shared {
    udp_subs: Mutex<HashMap<SocketAddr, Instant>>,
    tcp_subs: Mutex<HashMap<u64, Arc<TcpQueue>>>,
    next_tcp_id: AtomicU64,
    packets_sent: AtomicU64,
    bytes_sent: AtomicU64,
}

impl Shared {
    fn add_tcp(&self, queue: Arc<TcpQueue>) -> u64 {
        let id = self.next_tcp_id.fetch_add(1, Ordering::Relaxed);
        self.tcp_subs.lock().unwrap().insert(id, queue);
        id
    }

    fn remove_tcp(&self, id: u64) {
        self.tcp_subs.lock().unwrap().remove(&id);
    }
}

pub fn run(
    control_port: u16,
    announce_addr: Ipv4Addr,
    announce_port: Option<u16>,
    target: Option<SocketAddr>,
    name: Option<String>,
    source: Option<String>,
    stats_interval: u64,
) -> ! {
    util::ensure_single_instance("send", &control_port.to_string());

    let shared = Arc::new(Shared {
        udp_subs: Mutex::new(HashMap::new()),
        tcp_subs: Mutex::new(HashMap::new()),
        next_tcp_id: AtomicU64::new(0),
        packets_sent: AtomicU64::new(0),
        bytes_sent: AtomicU64::new(0),
    });

    // Control socket: receives UDP subscribe requests, and is also the socket
    // announcements are sent from — receivers reply to the announcement's
    // source address, so the two must be the same port.
    let control = util::bind_control_socket(control_port)
        .unwrap_or_else(|e| panic!("failed to set up control socket: {e}"));

    // Presence announcements, so receivers can discover us with zero config.
    {
        let sock = control.try_clone().expect("failed to clone socket");
        let dest = SocketAddr::V4(SocketAddrV4::new(
            announce_addr,
            announce_port.unwrap_or(control_port),
        ));
        let name = name.unwrap_or_else(util::hostname);
        println!("[send] announcing as '{name}' to {dest} every 3s");
        thread::spawn(move || {
            let mut buf = [0u8; 128];
            let n = proto::encode_control(&ControlPacket::Announce { name: &name }, &mut buf);
            let pkt = buf[..n].to_vec();
            loop {
                if let Err(e) = sock.send_to(&pkt, dest) {
                    eprintln!("[send] announce failed: {e}");
                }
                thread::sleep(ANNOUNCE_INTERVAL);
            }
        });
    }

    // UDP subscribe listener.
    if target.is_none() {
        let listener = control.try_clone().expect("failed to clone socket");
        let shared = Arc::clone(&shared);
        thread::spawn(move || {
            let mut buf = [0u8; 256];
            loop {
                match listener.recv_from(&mut buf) {
                    Ok((n, from)) => {
                        if let Some(ControlPacket::Subscribe { audio_port }) =
                            proto::decode_control(&buf[..n])
                        {
                            let dest = SocketAddr::new(from.ip(), audio_port);
                            let mut subs = shared.udp_subs.lock().unwrap();
                            let is_new = !subs.contains_key(&dest);
                            subs.insert(dest, Instant::now());
                            if is_new {
                                println!("[send] udp receiver subscribed: {dest}");
                            }
                        }
                    }
                    Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                    Err(e) => {
                        eprintln!("[send] control recv error: {e}");
                        thread::sleep(Duration::from_millis(200));
                    }
                }
            }
        });
    }

    // TCP acceptor: every connection is a lossless-quality subscription.
    // Each connection gets a writer thread fed by a bounded channel, so a
    // stalled receiver can never block the capture loop or other receivers.
    {
        let listener = TcpListener::bind(("0.0.0.0", control_port))
            .unwrap_or_else(|e| panic!("failed to bind TCP port {control_port}: {e}"));
        let shared = Arc::clone(&shared);
        thread::spawn(move || {
            for conn in listener.incoming() {
                match conn {
                    Ok(stream) => {
                        let peer = stream
                            .peer_addr()
                            .map(|a| a.to_string())
                            .unwrap_or_else(|_| "?".into());
                        println!("[send] tcp receiver connected: {peer}");
                        spawn_tcp_writer(stream, Arc::clone(&shared));
                    }
                    Err(e) => {
                        eprintln!("[send] tcp accept error: {e}");
                        thread::sleep(Duration::from_millis(100));
                    }
                }
            }
        });
    }

    if let Some(t) = target {
        println!("[send] fixed target mode: {t}");
    }

    // Separate socket for the UDP audio stream itself (any ephemeral port).
    let audio_sock = UdpSocket::bind(("0.0.0.0", 0)).expect("failed to bind audio socket");

    let device = match source {
        Some(s) => s,
        None => audio::resolve_default_monitor().unwrap_or_else(|e| {
            eprintln!("[send] could not resolve default monitor ({e}), using @DEFAULT_MONITOR@");
            "@DEFAULT_MONITOR@".to_string()
        }),
    };
    println!("[send] capturing from: {device}");

    let session = make_session_id();
    println!("[send] session id: {session:#010x}");

    // Capture loop. Reopens the stream on failure so the daemon survives
    // audio server restarts, session changes, and device replug events.
    let mut seq: u32 = 0;
    loop {
        let stream = loop {
            match audio::open_capture(&device) {
                Ok(s) => {
                    println!("[send] capture stream open");
                    break s;
                }
                Err(e) => {
                    eprintln!("[send] {e}; retrying in 1s");
                    thread::sleep(Duration::from_secs(1));
                }
            }
        };

        let stream_start = Instant::now();
        let mut last_stats = Instant::now();
        let mut chunk = [0u8; CHUNK_BYTES];
        let mut packet = [0u8; PACKET_BYTES];
        let mut dests: Vec<SocketAddr> = Vec::with_capacity(4);

        loop {
            // Blocks until the chunk is full — this is the pacing. While the
            // PC is silent the sink suspends and we simply sleep here at 0% CPU.
            if let Err(e) = stream.read(&mut chunk) {
                eprintln!("[send] capture read error: {e:?}; reopening stream");
                thread::sleep(Duration::from_millis(300));
                break;
            }

            let ts = stream_start.elapsed().as_micros() as u64;
            let header = AudioHeader {
                session,
                seq,
                format: FORMAT_PCM_S16LE_48K_STEREO,
                payload_len: CHUNK_BYTES as u16,
                timestamp_us: ts,
            };
            proto::encode_audio_packet(&header, &chunk, &mut packet);
            seq = seq.wrapping_add(1);

            let mut sent = false;

            if let Some(t) = target {
                dests.clear();
                dests.push(t);
            } else {
                let mut subs = shared.udp_subs.lock().unwrap();
                let now = Instant::now();
                subs.retain(|_, last| now.duration_since(*last) < SUBSCRIBER_TTL);
                dests.clear();
                dests.extend(subs.keys().copied());
            }
            for dest in &dests {
                if let Err(e) = audio_sock.send_to(&packet, dest) {
                    eprintln!("[send] send_to {dest} failed: {e}");
                } else {
                    sent = true;
                }
            }

            // Offer the packet to every TCP receiver. A receiver that falls
            // behind loses its oldest queued audio; it skip-forwards over the
            // gap instead of suffering a reconnect and rebuffer.
            {
                let tcps = shared.tcp_subs.lock().unwrap();
                for q in tcps.values() {
                    q.push(packet);
                }
                sent |= !tcps.is_empty();
            }

            if sent {
                shared.packets_sent.fetch_add(1, Ordering::Relaxed);
                shared
                    .bytes_sent
                    .fetch_add(PACKET_BYTES as u64, Ordering::Relaxed);
            }

            if stats_interval > 0 && last_stats.elapsed() > Duration::from_secs(stats_interval) {
                last_stats = Instant::now();
                let udp = shared.udp_subs.lock().unwrap().len();
                let tcp = shared.tcp_subs.lock().unwrap().len();
                let pkts = shared.packets_sent.load(Ordering::Relaxed);
                let kbit = shared.bytes_sent.swap(0, Ordering::Relaxed) as f64 * 8.0
                    / 1000.0
                    / stats_interval as f64;
                println!(
                    "[send] seq={seq} receivers udp={udp} tcp={tcp} packets={pkts} rate={kbit:.0} kbit/s"
                );
            }
        }
    }
}

/// Per-receiver backlog with drop-oldest overflow. The capture loop appends
/// every chunk; the writer thread drains it in batches. A condvar keeps an
/// idle connection at zero wakeups.
struct TcpQueue {
    inner: Mutex<VecDeque<[u8; PACKET_BYTES]>>,
    not_empty: Condvar,
    closed: AtomicBool,
}

impl TcpQueue {
    fn new() -> Self {
        Self {
            inner: Mutex::new(VecDeque::with_capacity(TCP_QUEUE_DEPTH)),
            not_empty: Condvar::new(),
            closed: AtomicBool::new(false),
        }
    }

    fn push(&self, pkt: [u8; PACKET_BYTES]) {
        let mut q = self.inner.lock().unwrap();
        if q.len() >= TCP_QUEUE_DEPTH {
            q.pop_front();
        }
        let was_empty = q.is_empty();
        q.push_back(pkt);
        if was_empty {
            self.not_empty.notify_one();
        }
    }

    /// Block until at least one packet is queued, then drain up to `max`
    /// packets into `out` (the caller clears it after each write).
    /// Returns false once closed and fully drained.
    fn read_batch(&self, out: &mut Vec<u8>, max: usize) -> bool {
        let mut q = self.inner.lock().unwrap();
        loop {
            if !q.is_empty() {
                for _ in 0..q.len().min(max) {
                    out.extend_from_slice(&q.pop_front().unwrap());
                }
                return true;
            }
            if self.closed.load(Ordering::Acquire) {
                return false;
            }
            q = self.not_empty.wait(q).unwrap();
        }
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.not_empty.notify_all();
    }
}

fn spawn_tcp_writer(mut stream: TcpStream, shared: Arc<Shared>) {
    stream.set_nodelay(true).ok();
    // Deep buffers ride out WiFi stalls; the backlog above absorbs them.
    socket2::SockRef::from(&stream)
        .set_send_buffer_size(1 << 20)
        .ok();
    let queue = Arc::new(TcpQueue::new());
    let id = shared.add_tcp(Arc::clone(&queue));
    thread::spawn(move || {
        let mut batch = Vec::with_capacity(TCP_BATCH_PACKETS * PACKET_BYTES);
        while queue.read_batch(&mut batch, TCP_BATCH_PACKETS) {
            if stream.write_all(&batch).is_err() {
                break;
            }
            batch.clear();
        }
        queue.close();
        shared.remove_tcp(id);
    });
}

fn make_session_id() -> u32 {
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.subsec_nanos() ^ (d.as_secs() as u32))
        .unwrap_or(0x5eed);
    nanos ^ std::process::id()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pkt(tag: u32) -> [u8; PACKET_BYTES] {
        let mut p = [0u8; PACKET_BYTES];
        p[..4].copy_from_slice(&tag.to_le_bytes());
        p
    }

    fn tags(batch: &[u8]) -> Vec<u32> {
        batch
            .chunks(PACKET_BYTES)
            .map(|c| u32::from_le_bytes([c[0], c[1], c[2], c[3]]))
            .collect()
    }

    #[test]
    fn tcp_queue_drains_in_fifo_order() {
        let q = TcpQueue::new();
        for i in 0..4u32 {
            q.push(pkt(i));
        }
        let mut out = Vec::new();
        assert!(q.read_batch(&mut out, 8));
        assert_eq!(tags(&out), vec![0, 1, 2, 3]);
    }

    #[test]
    fn tcp_queue_drops_oldest_when_full() {
        let q = TcpQueue::new();
        for i in 0..(TCP_QUEUE_DEPTH as u32 + 10) {
            q.push(pkt(i));
        }
        let mut out = Vec::new();
        q.read_batch(&mut out, TCP_QUEUE_DEPTH * 2);
        let t = tags(&out);
        assert_eq!(t.len(), TCP_QUEUE_DEPTH);
        assert_eq!(t[0], 10);
        assert_eq!(t[TCP_QUEUE_DEPTH - 1], TCP_QUEUE_DEPTH as u32 + 9);
    }

    #[test]
    fn tcp_queue_close_drains_then_reports_closed() {
        let q = TcpQueue::new();
        q.push(pkt(1));
        q.close();
        let mut out = Vec::new();
        assert!(q.read_batch(&mut out, 8));
        assert_eq!(tags(&out), vec![1]);
        assert!(!q.read_batch(&mut out, 8));
    }
}
