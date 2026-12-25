# Linux port (VPS)

Runs the whole pipeline on Linux, so nothing depends on a Windows PC being on.
Two independent services:

| Service | Channels | What |
| ------- | -------- | ---- |
| `vodsync` | `syncFromTwitch` | timer, 4×/day: mirror saved Twitch VODs to archive.org |
| `vodrec` | `liveRecord` | resident: capture the live stream as it happens |

**Why both.** Twitch mutes VOD audio for DMCA. For most channels that's
tolerable and the VOD is the cheaper source. For `nyaphelia` it isn't — the
muted segments are the point — so she is recorded live and her VOD is never
touched. `vodrec` refuses to start if a channel sets both flags.

Deployed on the OVHcloud VPS (Ubuntu 22.04, 4 vCPU, 7.6 GB RAM, user `ubuntu`,
work directory under `/srv/vodwork`) alongside the Twitch queue bots.

## What's different from the Windows pipeline

The three Windows watchers (recorder / intake / upload) collapse into **one
serial script**. Each VOD is taken start-to-finish before the next begins:

```
twitch VOD list -> what's missing -> streamlink | ffmpeg -> curl IAS3 upload
      -> archive.org confirms -> delete local -> vercel deploy hook
```

Key design choices for the VPS:

- **Piped download.** `streamlink --stdout | ffmpeg` writes only the finished
  `.mp4`. Windows stores the `.ts` *and* the `.mp4`, roughly doubling peak disk.
  Parallel HLS fetching (`streamSegmentThreads`) and `ringbufferSize` keep
  downloads steady without inflating memory.
- **Fast `curl` IAS3 upload.** By default (`uploadEngine: "curl"`), files stream
  straight to archive.org's S3 endpoint (`s3.us.archive.org`) via `curl` for
  higher throughput and lower memory use than the Python `ia` CLI (still
  selectable via `uploadEngine: "ia"`). Supports `noDerive` and archive.org
  listing verification (`confirmTimeoutMin`).
- **Category routing.** Channels can optionally configure a `routing` block
  (`asmrCollection`, `varietyCollection`, `asmrCategories`, `asmrTitleKeywords`)
  to route uploads into the right archive.org item based on Twitch category and
  stream title, falling back to `defaultItemId`.
- **Disk floor.** Each VOD's size is estimated from its Twitch duration; a pass
  stops early rather than eating into `reserveGB` and waits until free space
  recovers above `diskResumeGB`.
- **Hard timeout.** `TimeoutStartSec=24h` in `vodsync.service` is sized for a
  full channel backfill (a normal pass is minutes) while still guaranteeing a
  hung pass is killed and retried on the next timer tick. A hung streamlink on
  Windows silently recorded nothing for hours, which is what motivated the port.

Resource limits in `vodsync.service` (`MemoryMax=600M`, `Nice=10`,
`CPUWeight=20`, `IOSchedulingClass=best-effort`, `IOSchedulingPriority=7`) keep
sync passes out of the way of the Twitch bots and `vodrec` without the disk
starvation caused by `IOSchedulingClass=idle`.

## Layout on the VPS

| Path | What |
| ---- | ---- |
| `/opt/vodsync/vodsync.py` | the sync pipeline |
| `/opt/vodsync/vodrec.py` | the live recorder (imports `vodsync` for the shared bits) |
| `/opt/vodsync/config.json` | channels + deploy hooks (**secret**, `chmod 600`) |
| `/opt/vodsync/.streamlink-auth` | optional Twitch auth header for `needsAuth` channels (**secret**, `chmod 600`) |
| `/opt/vodsync/synced-vods.json` | twitch id -> `archived` / `gaveup` / attempt count |
| `/opt/vodsync/state/vodsync.json` | live/last-pass status snapshot written by `vodsync` |
| `/opt/vodsync/state/vodrec-<channel>.json` | per-channel live recorder status snapshot written by `vodrec` |
| `/opt/vodsync/state/discovery-ledger.jsonl` | append-only durable ledger of archived/discovered VODs |
| `/opt/vodsync/.recording.lock` | held by `vodrec`; `vodsync` defers while it is |
| `/srv/vodwork/<channel>/` | scratch space, empty between VODs |
| `/opt/vodsync/venv/` | streamlink + `ia` (isolated from system python) |
| `~/.config/internetarchive/ia.ini` | archive.org S3 credentials |

**Status files & durable discovery ledger.** Both services write JSON status
snapshots into `stateDir` (`/opt/vodsync/state`): `vodsync.json` for sync pass
progress/results and `vodrec-<channel>.json` for each live recorder's current
state and upload queue. Archived VOD metadata is also appended to
`discovery-ledger.jsonl` so downstream tooling (such as chat-replay sidecars)
has a durable record that does not depend solely on `journald` retention.

## Live recording (`vodrec`)

Polls Twitch every `pollSeconds` (default 30 s); when the channel goes live it
pipes `streamlink | ffmpeg` straight to a **fragmented** MP4 and uploads when
the stream ends. Three things are deliberate:

- **Fragmented MP4** (`+frag_keyframe+empty_moov+default_base_moof`), not
  `+faststart`. A plain MP4 has no `moov` atom until ffmpeg exits cleanly, so a
  crash loses the whole file. Measured against the same stream: the plain
  capture (493 MB) died with `moov atom not found`; the fragmented one decoded
  cleanly end to end. It also avoids the full-file rewrite `+faststart` does at
  the end — 20+ minutes of I/O on a 20 GB capture — and keeps ffmpeg's RAM usage
  flat (`MemoryHigh=380M`, `MemoryMax=450M`).
- **Stall watchdog.** No growth in the output file for `stallMinutes` means a
  hung streamlink — kill, and start the next part. This is the exact failure
  that silently recorded nothing for 3 hours on Windows.
- **Disk lock.** `vodrec` holds `lockFile` while recording *or* uploading;
  `vodsync` tests it and defers a whole pass. A live stream can't be re-fetched,
  a VOD download can — so the recorder always wins. Only `vodrec` ever takes
  the lock, so it never waits on the sync.

Uploads run on a background thread: a 20 GB upload takes ~30 min, and doing it
inline would leave the daemon blind to Twitch for exactly the window in which
she reconnects and part `(2)` should start.

**Timezone matters.** The VPS runs UTC, but the `[MM-DD-YY]` stamp uses the
`timezone` config key. Evening streams start after 18:00 local, which is
already the next day in UTC — stamping in UTC would put every one of them a day
ahead of files named in local time, and scramble the site's date sort.

## Network tuning (TCP BBR)

Enabling TCP BBR congestion control on the VPS improves sustained upload speed
to archive.org (`curl` IAS3 uploads) over long-haul links:

```bash
cat <<'EOF' | sudo tee /etc/sysctl.d/99-bbr.conf
net.core.default_qdisc = fq
net.ipv4.tcp_congestion_control = bbr
EOF
sudo sysctl --system
sysctl net.ipv4.tcp_congestion_control   # expect: bbr
```

## Operating it

```bash
sudo journalctl -u vodsync -f          # watch a sync run live
sudo journalctl -u vodrec -f           # watch the recorder (idle heartbeat every 30m)
systemctl list-timers vodsync.timer    # when does the sync next fire
sudo systemctl start vodsync.service   # force a pass now
sudo systemctl stop vodsync.service    # abort the running pass
sudo systemctl disable --now vodsync.timer   # pause the sync
sudo systemctl stop vodrec.service     # stop recording - finishes the current
                                       # capture cleanly, then uploads it
cat /opt/vodsync/state/vodsync.json            # latest sync status
cat /opt/vodsync/state/vodrec-nyaphelia.json   # live recorder status
```

`vodrec` handles SIGTERM by closing the capture properly rather than dropping
it, so `systemctl stop` mid-stream keeps what was recorded. `TimeoutStopSec` is
180 s to allow for that.

Dry run — prints what it *would* fetch, changes nothing:

```bash
cd /opt/vodsync && ./venv/bin/python vodsync.py --once --dry-run
```

## Install

```bash
sudo apt-get install -y ffmpeg python3-venv curl
sudo mkdir -p /opt/vodsync/state /srv/vodwork
sudo chown -R "$USER":"$USER" /opt/vodsync /srv/vodwork
python3 -m venv /opt/vodsync/venv
/opt/vodsync/venv/bin/pip install -U streamlink internetarchive
cp vodsync.py vodrec.py /opt/vodsync/
cp config.example.json /opt/vodsync/config.json   # then edit + chmod 600
sudo cp vodsync.service vodsync.timer vodrec.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now vodsync.timer     # the sync
sudo systemctl enable --now vodrec.service    # the live recorder
```

`vodrec.service` hardcodes `--channel nyaphelia`; for another live channel copy
the unit under a new name and change that flag.

Dry run the recorder (resolves the title and filename, records nothing):

```bash
cd /opt/vodsync && ./venv/bin/python vodrec.py --channel nyaphelia --dry-run
```

Copy `~/.config/internetarchive/ia.ini` from a machine where `ia configure` has
already run (avoids typing the archive.org password again).

## When an archive.org item fills up

Items cap at 1 TiB. Make the next one (`...-2`, `-3`), then add it to
`collections` **and** point `defaultItemId` (and any matching `routing`
collection target) at it — keeping the old ids listed so the dedupe still scans
them — and add it to the site repo's `ITEM_IDS`.
