//! `lanaudio list` — scan the LAN for senders announcing themselves.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use crate::proto::{self, ControlPacket};
use crate::util;

pub fn run(control_port: u16, timeout_secs: u64) {
    let sock = util::bind_control_socket(control_port)
        .unwrap_or_else(|e| panic!("failed to set up control socket: {e}"));
    sock.set_read_timeout(Some(Duration::from_millis(300))).ok();

    println!("scanning for lanaudio senders for {timeout_secs}s... (senders announce every 3s)");

    let deadline = Instant::now() + Duration::from_secs(timeout_secs);
    let mut found: HashMap<SocketAddr, (String, Instant)> = HashMap::new();
    let mut buf = [0u8; 256];

    while Instant::now() < deadline {
        if let Ok((n, from)) = sock.recv_from(&mut buf) {
            if let Some(ControlPacket::Announce { name }) = proto::decode_control(&buf[..n]) {
                found.insert(from, (name.to_string(), Instant::now()));
            }
        }
    }

    if found.is_empty() {
        println!("\nno senders found.");
        println!("  is `lanaudio send` running on the other machine?");
        println!(
            "  note: discovery uses UDP broadcast on port {control_port} — some networks block it."
        );
        return;
    }

    println!("\n{:<24} {:<18} CONTROL-ADDR", "NAME", "IP");
    for (addr, (name, _)) in &found {
        println!("{:<24} {:<18} {}", name, addr.ip(), addr);
    }
    println!("\nuse with: lanaudio recv --sender <NAME-or-IP>");
}
