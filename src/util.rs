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
