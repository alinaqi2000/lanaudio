# lanaudio

Stream one machine's audio output to another machine on the LAN — hear your
PC through the earphones plugged into your laptop.

One small Rust binary, no codecs, no config, no root. Raw PCM over the
network (~1.5 Mbit/s — free on a LAN) means zero codec CPU and minimal
latency. Both ends idle at 0% CPU when nothing is playing.

## Install

On each machine, as a systemd **user** service:

```bash
./install.sh send   # on the PC — the machine whose sound you want
./install.sh recv   # on the laptop — the machine with your earphones
```

Extra arguments are baked into the service — e.g. lossless mode:

```bash
./install.sh recv --mode quality
```

Needs `rust` (build only), `libpulse`, `pipewire-pulse` — the last two are
already installed on any PipeWire/PulseAudio desktop.

```bash
journalctl --user -u lanaudio-recv -f   # watch logs
systemctl --user restart lanaudio-send  # restart after changing output device
```

Re-run `./install.sh` any time to upgrade — it replaces the binary
atomically (safe while running) and restarts the service. To remove
everything: `./uninstall.sh`.

The systemd services are how it is meant to run — they start at boot and
survive logout. For a quick manual run without a service, detach with `-d`:

```bash
lanaudio recv -d     # returns immediately, keeps running in background
                     # logs in ~/.local/state/lanaudio/
```

Stop everything — services, daemons, manual runs — with one command:

```bash
lanaudio stop
```

## Two modes

| | `--mode lowlat` (default) | `--mode quality` |
|---|---|---|
| transport | UDP | TCP |
| packet loss | lost chunk → brief silence | impossible — every bit arrives |
| latency | ~30–55 ms | ~130–180 ms |
| best for | gaming, live monitoring | music, movies, anything you listen to |

Lowlat trades a rare dropout for speed; quality trades latency for a perfect,
lossless stream. Pick per receiver — one sender serves both kinds at once:

```bash
lanaudio recv --mode quality
```

To switch the service to quality mode, reinstall with
`./install.sh recv --mode quality`.

## Discovery

Zero configuration: senders broadcast their hostname every 3 seconds,
receivers pick the first one they hear and subscribe. Several receivers can
share one sender.

```bash
lanaudio list                    # show all senders on the LAN
lanaudio recv --sender gaming-pc # pin to one sender (name or IP)
```

If the sender disappears the receiver fails over to another; if the network
blocks UDP broadcast entirely ("client isolation"), use fixed-target mode:
`lanaudio send --to <receiver-ip>:17778`.

## Tuning

- `--latency-ms` — jitter buffer target (default 20 lowlat / 100 quality).
  Raise it on a lossy network, lower it for tighter sync. On a bad WiFi
  link quality mode needs depth to stay lossless: 300–400 ms absorbs even
  severe congestion spikes — latency is fixed and irrelevant for music.
  Diagnose your link with `ping -c 30 <pc-ip>`: anything above a percent or
  two of loss is a network problem no software can fix at the source.
- Watch the receiver's stats line: `concealed=` should climb slowly or not at
  all. In quality mode it stays at 0.

## Troubleshooting

- **Nothing found by `lanaudio list`** — is `lanaudio send` running? Then
  suspect broadcast filtering on the WiFi AP; use `--to` fixed-target mode.
- **Firewall** — UDP 17777+17778 and TCP 17777 must be open (no firewall on
  stock Arch).
- **Silence** — verify the monitor itself while audio plays:
  `parec -d "$(pactl get-default-sink).monitor" | wc -c` — if that's zero the
  problem is the sound server, not lanaudio.

## Notes

No authentication or encryption — fine on a trusted home network, don't run
it anywhere else. Audio format is fixed PCM s16le/48kHz/stereo in 5 ms
chunks; clock drift between machines is corrected by rarely skipping or
inserting a single chunk, inaudible in practice.

## License

MIT
