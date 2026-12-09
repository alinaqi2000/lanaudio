//! lanaudio — stream one machine's output audio to another machine on the LAN.
//!
//! Run `lanaudio send` on the machine producing sound, and `lanaudio recv` on
//! the machine with the earphones. The receiver discovers senders announcing
//! themselves on the LAN and subscribes to one — no addresses to configure.
//! Designed to run as systemd user services on both machines.

mod audio;
mod list;
mod proto;
mod recv;
mod send;
mod util;

use std::net::{Ipv4Addr, SocketAddr};

use clap::{Parser, Subcommand, ValueEnum};

use proto::{DEFAULT_AUDIO_PORT, DEFAULT_CONTROL_PORT};

#[derive(Clone, Copy, ValueEnum)]
enum CliMode {
    /// UDP datagrams: lowest latency, but a lost packet is a lost chunk.
    /// Best for gaming and real-time use.
    Lowlat,
    /// TCP stream: lossless, ordered audio — every chunk arrives.
    /// Deeper buffering, best for music and video.
    Quality,
}

impl From<CliMode> for recv::Mode {
    fn from(m: CliMode) -> recv::Mode {
        match m {
            CliMode::Lowlat => recv::Mode::Lowlat,
            CliMode::Quality => recv::Mode::Quality,
        }
    }
}

#[derive(Parser)]
#[command(
    name = "lanaudio",
    version,
    about = "Low-latency LAN audio streaming over UDP"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run on the audio-producing machine: capture everything played on the
    /// default output and stream it to subscribed receivers.
    Send {
        /// UDP port for control traffic (subscribe requests)
        #[arg(long, default_value_t = DEFAULT_CONTROL_PORT)]
        control_port: u16,

        /// Address announcements are sent to
        #[arg(long, default_value = "255.255.255.255")]
        announce_addr: Ipv4Addr,

        /// Port announcements are sent to (default: same as --control-port)
        #[arg(long)]
        announce_port: Option<u16>,

        /// Stream to a fixed receiver address instead of discovery,
        /// e.g. --to 192.168.1.28:17778. Announcements still go out.
        #[arg(long)]
        to: Option<SocketAddr>,

        /// Name announced on the LAN (default: hostname)
        #[arg(long)]
        name: Option<String>,

        /// Capture source override (default: monitor of the current default
        /// sink). List candidates with: pactl list short sources
        #[arg(long)]
        source: Option<String>,

        /// Seconds between stats log lines (0 disables)
        #[arg(long, default_value_t = 30)]
        stats_interval: u64,

        /// Detach into the background (logs go to ~/.local/state/lanaudio/)
        #[arg(short, long)]
        daemon: bool,
    },

    /// Run on the listening machine: discover a sender, subscribe to it,
    /// and play its audio on the default output.
    Recv {
        /// UDP port for control traffic (announcements, subscriptions)
        #[arg(long, default_value_t = DEFAULT_CONTROL_PORT)]
        control_port: u16,

        /// UDP port the audio stream is received on (lowlat mode only)
        #[arg(long, default_value_t = DEFAULT_AUDIO_PORT)]
        audio_port: u16,

        /// Transport mode: lowlat (UDP, default) or quality (TCP, lossless)
        #[arg(long, value_enum, default_value = "lowlat")]
        mode: CliMode,

        /// Pin the sender by announced name or IP (default: first discovered,
        /// with failover if it disappears)
        #[arg(long)]
        sender: Option<String>,

        /// Jitter buffer target in milliseconds (default: 20 in lowlat,
        /// 100 in quality mode)
        #[arg(long)]
        latency_ms: Option<u32>,

        /// Sound server playback buffer in milliseconds
        #[arg(long, default_value_t = 25)]
        buffer_ms: u32,

        /// Playback sink override (default: the current default sink).
        /// List candidates with: pactl list short sinks
        #[arg(long)]
        sink: Option<String>,

        /// Seconds between stats log lines (0 disables)
        #[arg(long, default_value_t = 30)]
        stats_interval: u64,

        /// Detach into the background (logs go to ~/.local/state/lanaudio/)
        #[arg(short, long)]
        daemon: bool,
    },

    /// Scan the LAN for machines running `lanaudio send` and print them.
    List {
        /// UDP control port to scan on
        #[arg(long, default_value_t = DEFAULT_CONTROL_PORT)]
        control_port: u16,

        /// Seconds to scan for announcements
        #[arg(long, default_value_t = 4)]
        timeout: u64,
    },
}

/// Detach into the background: fork, new session, stdio redirected to a log
/// file under the XDG state dir. The systemd services are the primary way to
/// run in the background; this is for quick manual use.
fn detach(role: &str) {
    let base = std::env::var_os("XDG_STATE_HOME")
        .map(std::path::PathBuf::from)
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| {
            std::path::PathBuf::from(std::env::var_os("HOME").expect("HOME not set"))
                .join(".local/state")
        });
    let dir = base.join("lanaudio");
    std::fs::create_dir_all(&dir).expect("failed to create state dir");
    let log_path = dir.join(format!("{role}.log"));
    let pid_path = dir.join(format!("{role}.pid"));

    let open = || {
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)
            .expect("failed to open log file")
    };

    println!("detaching; logs in {}, stop with: kill $(cat {})", log_path.display(), pid_path.display());
    daemonize::Daemonize::new()
        .pid_file(&pid_path)
        .stdout(open())
        .stderr(open())
        .start()
        .unwrap_or_else(|e| {
            eprintln!("failed to detach: {e}");
            std::process::exit(1);
        });
}

fn main() {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Send {
            control_port,
            announce_addr,
            announce_port,
            to,
            name,
            source,
            stats_interval,
            daemon,
        } => {
            if daemon {
                detach("send");
            }
            send::run(
            control_port,
            announce_addr,
            announce_port,
            to,
                name,
                source,
                stats_interval,
            )
        }
        Cmd::Recv {
            control_port,
            audio_port,
            mode,
            sender,
            latency_ms,
            buffer_ms,
            sink,
            stats_interval,
            daemon,
        } => {
            if daemon {
                detach("recv");
            }
            recv::run(recv::RecvConfig {
            control_port,
            audio_port,
            mode: mode.into(),
            sender_filter: sender,
            latency_ms,
            buffer_ms,
                stats_interval,
                sink,
            })
        }
        Cmd::List {
            control_port,
            timeout,
        } => list::run(control_port, timeout),
    }
}
