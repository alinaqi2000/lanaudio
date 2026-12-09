#!/usr/bin/env bash
# lanaudio installer — run on BOTH machines.
#
#   ./install.sh send     -> on the PC (audio source)
#   ./install.sh recv     -> on the laptop (earphones)
#
# Builds the binary, installs it to ~/.local/bin, installs the systemd
# user service and enables + starts it. No root required.

set -euo pipefail

ROLE="${1:-}"
if [[ "$ROLE" != "send" && "$ROLE" != "recv" ]]; then
    echo "usage: $0 send|recv"
    echo
    echo "  send  - run on the machine whose audio you want to hear elsewhere"
    echo "  recv  - run on the machine with your earphones"
    exit 1
fi

cd "$(dirname "$0")"

echo "==> building release binary"
cargo build --release

echo "==> installing to ~/.local/bin"
mkdir -p ~/.local/bin
# Write beside the target and rename over it: overwriting a binary that is
# being executed fails with ETXTBSY ("text file busy"), while rename() swaps
# the directory entry atomically and the running process keeps the old inode.
tmp=~/.local/bin/.lanaudio.new
trap 'rm -f "$tmp"' EXIT
install -m 755 target/release/lanaudio "$tmp"
mv -f "$tmp" ~/.local/bin/lanaudio
trap - EXIT

echo "==> installing systemd user service lanaudio-$ROLE"
mkdir -p ~/.config/systemd/user
cp "systemd/lanaudio-$ROLE.service" ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable "lanaudio-$ROLE.service" 2>/dev/null
if systemctl --user is-active --quiet "lanaudio-$ROLE.service"; then
    echo "==> restarting service to pick up the new binary"
    systemctl --user restart "lanaudio-$ROLE.service"
else
    systemctl --user start "lanaudio-$ROLE.service"
fi

# user services normally run only while logged in; linger keeps them alive
# across logins so audio works before/without a desktop session.
if [[ "$(loginctl show-user "$USER" -p Linger 2>/dev/null)" != "Linger=yes" ]]; then
    echo "==> enabling lingering so the service survives logout"
    loginctl enable-linger "$USER" || echo "   (could not enable linger - service will run only while logged in)"
fi

echo
echo "done. status:"
systemctl --user --no-pager --full status "lanaudio-$ROLE.service" | head -8 || true
echo
echo "logs:    journalctl --user -u lanaudio-$ROLE -f"
if [[ "$ROLE" == "send" ]]; then
    echo "test:    play some audio, then run 'lanaudio list' on the other machine"
else
    echo "test:    play audio on the other machine - you should hear it here"
fi
