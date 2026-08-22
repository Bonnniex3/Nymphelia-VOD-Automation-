# Linux port (VPS)

Runs the **sync** channels (no live recording) on a small Linux box, so VODs are
mirrored to archive.org without the Windows PC being on. Live recording stays on
Windows — see the main [README](../README.md).

Deployed on the Azure VM `Isabelle` (Ubuntu 24.04, 1 vCPU, 893 MiB RAM, ~23 GB
free) alongside an unrelated Discord bot.

## What's different from the Windows pipeline

The three Windows watchers (recorder / intake / upload) collapse into **one
serial script**. Each VOD is taken start-to-finish before the next begins:

```
twitch VOD list -> what's missing -> streamlink | ffmpeg -> ia upload
      -> archive.org confirms -> delete local -> vercel deploy hook
```

Three changes the small box needs:

- **Piped download.** `streamlink --stdout | ffmpeg` writes only the finished
  `.mp4`. Windows stores the `.ts` *and* the `.mp4`, roughly doubling peak disk.
- **Disk floor.** Each VOD's size is estimated from its Twitch duration; a pass
  stops early rather than eating into `reserveGB` (default 4 GB).
- **Hard timeout.** `TimeoutStartSec=6h` means a hung run is killed and retried
  on the next timer tick. A hung streamlink on Windows silently recorded nothing
  for hours, which is what motivated the port.

Resource limits in `vodsync.service` (`MemoryMax`, `Nice`, `CPUWeight`,
`IOSchedulingClass=idle`) keep it out of the way of anything else on the box.

## Layout on the VM

| Path | What |
| ---- | ---- |
| `/opt/vodsync/vodsync.py` | the pipeline |
| `/opt/vodsync/config.json` | channels + deploy hooks (**secret**, `chmod 600`) |
| `/opt/vodsync/synced-vods.json` | twitch id -> `archived` / `gaveup` / attempt count |
| `/opt/vodsync/work/<channel>/` | scratch space, empty between VODs |
| `/opt/vodsync/venv/` | streamlink + `ia` (isolated from system python) |
| `~/.config/internetarchive/ia.ini` | archive.org S3 credentials |

## Operating it

```bash
sudo journalctl -u vodsync -f          # watch a run live
systemctl list-timers vodsync.timer    # when does it next fire
sudo systemctl start vodsync.service   # force a pass now
sudo systemctl stop vodsync.service    # abort the running pass
sudo systemctl disable --now vodsync.timer   # pause the whole thing
```

Dry run — prints what it *would* fetch, changes nothing:

```bash
cd /opt/vodsync && ./venv/bin/python vodsync.py --once --dry-run
```

## Install

```bash
sudo apt-get install -y ffmpeg python3-venv
sudo mkdir -p /opt/vodsync && sudo chown "$USER" /opt/vodsync
python3 -m venv /opt/vodsync/venv
/opt/vodsync/venv/bin/pip install -U streamlink internetarchive
cp vodsync.py /opt/vodsync/
cp config.example.json /opt/vodsync/config.json   # then edit + chmod 600
sudo cp vodsync.service vodsync.timer /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now vodsync.timer
```

Copy `~/.config/internetarchive/ia.ini` from a machine where `ia configure` has
already run (avoids typing the archive.org password again).

With under ~1 GB of RAM, add swap first — there is often none by default:

```bash
sudo fallocate -l 2G /swapfile && sudo chmod 600 /swapfile
sudo mkswap /swapfile && sudo swapon /swapfile
echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab
```

## When an archive.org item fills up

Items cap at 1 TiB. Make the next one (`...-2`, `-3`), then add it to
`collections` **and** point `defaultItemId` at it — keeping the old ids listed so
the dedupe still scans them — and add it to the site repo's `ITEM_IDS`.
