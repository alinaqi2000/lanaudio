#!/usr/bin/env bash
# lanaudio uninstaller — removes the services and the installed binary.
# Idempotent: safe to run even if parts are already gone. The project
# directory itself is left untouched.

set -uo pipefail

found=0
for role in send recv; do
    svc="lanaudio-$role.service"
    if systemctl --user disable --now "$svc" >/dev/null 2>&1; then
        echo "stopped and disabled $svc"
        found=1
    fi
    if [[ -f ~/.config/systemd/user/$svc ]]; then
        rm -f ~/.config/systemd/user/"$svc"
        echo "removed ~/.config/systemd/user/$svc"
        found=1
    fi
done
systemctl --user daemon-reload 2>/dev/null

if [[ -e ~/.local/bin/lanaudio ]]; then
    rm -f ~/.local/bin/lanaudio
    echo "removed ~/.local/bin/lanaudio"
    found=1
fi

if [[ "$found" == 0 ]]; then
    echo "nothing to remove - lanaudio is not installed"
else
    echo "done. lingering (login-less sessions) is a per-user setting and was"
    echo "left as-is; disable it with 'loginctl disable-linger $USER' if unwanted."
fi
