//! `lanaudio stop` — stop everything: the systemd services, daemonized
//! instances, and any stray manual runs.
//!
//! Services must be stopped through systemctl rather than by killing their
//! processes — the units use Restart=on-failure, so a killed service process
//! would be restarted immediately.

use std::process::Command;

use crate::util;

pub fn run() {
    let mut stopped = false;

    for role in ["send", "recv"] {
        let svc = format!("lanaudio-{role}.service");
        let active = Command::new("systemctl")
            .args(["--user", "is-active", "--quiet", &svc])
            .status()
            .map(|s| s.success())
            .unwrap_or(false);
        if active {
            if Command::new("systemctl")
                .args(["--user", "stop", &svc])
                .status()
                .map(|s| s.success())
                .unwrap_or(false)
            {
                println!("stopped service {svc}");
                stopped = true;
            } else {
                eprintln!("failed to stop {svc}");
            }
        }
    }

    // Any remaining process whose executable is named lanaudio — daemonized
    // or manual runs — except this stop command itself.
    let own = std::process::id();
    for pid in util::lanaudio_processes() {
        if pid == own {
            continue;
        }
        if unsafe { libc::kill(pid as i32, libc::SIGTERM) } == 0 {
            println!("stopped process {pid}");
            stopped = true;
        }
    }

    if !stopped {
        println!("nothing running");
    } else {
        println!("note: enabled services start again at boot — remove them with ./uninstall.sh");
    }
}
