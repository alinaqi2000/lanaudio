//! Small shared helpers.

use std::net::UdpSocket;

/// Bind a UDP socket for the control port. SO_REUSEADDR/SO_REUSEPORT allow
/// several lanaudio processes on one machine to share the port — e.g. the
/// receiver service and a one-off `lanaudio list` scan. Broadcast packets
/// are delivered to every socket in the reuse group, so all of them hear
/// sender announcements.
pub fn bind_control_socket(port: u16) -> Result<UdpSocket, String> {
    let sock = socket2::Socket::new(
        socket2::Domain::IPV4,
        socket2::Type::DGRAM,
        Some(socket2::Protocol::UDP),
    )
    .map_err(|e| format!("socket: {e}"))?;
    sock.set_reuse_address(true)
        .map_err(|e| format!("set_reuse_address: {e}"))?;
    sock.set_reuse_port(true)
        .map_err(|e| format!("set_reuse_port: {e}"))?;
    sock.set_broadcast(true)
        .map_err(|e| format!("set_broadcast: {e}"))?;
    sock.bind(&socket2::SockAddr::from(std::net::SocketAddr::from((
        [0, 0, 0, 0],
        port,
    ))))
    .map_err(|e| format!("bind UDP port {port}: {e}"))?;
    Ok(sock.into())
}

/// Machine name used in announcements. read /etc/hostname directly to
/// avoid a dependency for one syscall.
pub fn hostname() -> String {
    let name = std::fs::read_to_string("/etc/hostname")
        .map(|s| s.trim().to_string())
        .ok()
        .filter(|s| !s.is_empty());
    name.unwrap_or_else(|| "unknown".to_string())
}

/// Per-user state directory for pid files and daemon logs:
/// $XDG_STATE_HOME/lanaudio, defaulting to ~/.local/state/lanaudio.
pub fn state_dir() -> std::path::PathBuf {
    let base = std::env::var_os("XDG_STATE_HOME")
        .map(std::path::PathBuf::from)
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| {
            std::path::PathBuf::from(std::env::var_os("HOME").expect("HOME not set"))
                .join(".local/state")
        });
    base.join("lanaudio")
}

/// Pids of all running processes whose executable is named lanaudio.
pub fn lanaudio_processes() -> Vec<u32> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return out;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(s) = name.to_str() else { continue };
        let Ok(pid) = s.parse::<u32>() else { continue };
        let alive = std::fs::read_to_string(entry.path().join("comm"))
            .map(|c| c.trim() == "lanaudio")
            .unwrap_or(false);
        if alive {
            out.push(pid);
        }
    }
    out
}

/// Guard against duplicate instances, keyed by role and ports so identical
/// invocations conflict but deliberately distinct ones (custom ports) can
/// coexist. Two receivers playing the same stream at different latencies
/// is an echo machine, so a duplicate exits with an explanation instead of
/// starting. Writes our pid file afterwards; staleness is fine because the
/// check verifies the pid is a live lanaudio process before trusting it.
pub fn ensure_single_instance(role: &str, tag: &str) {
    let dir = state_dir();
    let _ = std::fs::create_dir_all(&dir);
    let pid_path = dir.join(format!("{role}-{tag}.pid"));
    if let Ok(contents) = std::fs::read_to_string(&pid_path) {
        if let Ok(pid) = contents.trim().parse::<u32>() {
            if pid != std::process::id() && lanaudio_processes().contains(&pid) {
                eprintln!("lanaudio {role} is already running (pid {pid}) - refusing to start a duplicate");
                eprintln!("stop it first with: lanaudio stop");
                std::process::exit(1);
            }
        }
    }
    let _ = std::fs::write(&pid_path, format!("{}\n", std::process::id()));
}
