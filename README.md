# NympheliaVOD Automation

> [!NOTE]
> **Legacy Windows scripts:** The Windows PowerShell pipeline in this root
> directory is retired. The active production VOD syncer (`vodsync.py`) and live
> recorder (`vodrec.py`) run on Linux from [`linux/`](linux/README.md) (deployed
> to `/opt/vodsync`).

Local pipeline that records Twitch streams, uploads them to the Internet
Archive (optionally behind a manual approval gate), and triggers a Vercel
rebuild of the companion VOD site.

Built for the [NympheliaVOD](https://vods.nymphelia.co) archive, but the scripts
are generic and **multi-channel** — each channel in `config.json` gets its own
Twitch handle, folders, IA collection(s), and Vercel hook, and can either wait
for manual review or **auto-approve** (upload with no review step).

Runs entirely on a Windows PC as background Scheduled Tasks (three per channel).
No cloud, no extra services, no port forwarding.

## Pipeline

```
Twitch live ─► streamlink ─► incoming\<name>.ts
                                  │
                                  │ intake-watcher waits ~30s for file stability,
                                  │ then remuxes .ts -> .mp4 (faststart) via ffmpeg
                                  ▼
                            pending\<name>.mp4          (manual-review channels)
                                  │                     ─┐
                                  │ you / a mod approve   │ autoApprove channels
                                  │ via .bat or drag-drop │ skip this step: intake
                                  ▼                       │ drops the .mp4 straight
                  approved\<collection>\<name>.mp4  ◄─────┘ into approved\
                                  │
                                  │ upload-watcher: ia upload -> Vercel deploy hook
                                  │ -> queues a +1h redeploy to catch the IA thumbnail
                                  ▼
                            archived\<name>.mp4
```

Each channel runs this pipeline independently in its own folder tree, so two
channels never collide.

A channel's **source** stage varies: most channels are **live-recorded** by
`recorder.ps1`, but a channel marked `syncFromTwitch` is instead fed by
`vod-sync-watcher.ps1`, which periodically downloads the streamer's already-saved
Twitch VODs that aren't on the site yet (see [Sync channels](#sync-channels-syncfromtwitch)).
Either way the file lands in `incoming\` and the rest of the pipeline is identical.

## Requirements

- Windows 10/11
- [Streamlink](https://streamlink.github.io/install.html) (`winget install streamlink`)
- [ffmpeg](https://www.gyan.dev/ffmpeg/builds/) on PATH (or pointed to via `config.json`)
- [Internet Archive CLI](https://archive.org/developers/internetarchive/installation.html):
  `pip install internetarchive` and then `ia configure` once
- A Vercel project with a [Deploy Hook](https://vercel.com/docs/deployments/deploy-hooks) URL

## Install

```powershell
cd path\to\vod-automation
copy config.example.json config.json
notepad config.json                     # fill in your channels, IA collections, Vercel hooks
powershell -ExecutionPolicy Bypass -File .\install.ps1
```

`install.ps1`, for **each** channel in `config.json`:
- creates its `{incoming,pending,approved,archived,rejected,redeploy-queue}`
  folders (wherever that channel's `paths` say)
- creates per-collection subfolders under its `approved\` (e.g. `approved\asmr\`)
- registers three "At log on" scheduled tasks
  (`VOD-<channel>-{Recorder,IntakeWatcher,UploadWatcher}`) and starts them
- removes any stale tasks from the old single-channel naming scheme

## Daily use

When a streamer is live: nothing.

**Auto-approve channels** (`autoApprove: true`): nothing to do — the finished
recording (live or synced) goes straight to `approved\` and uploads automatically.
This is how the channels ship today.

**Manual-review channels** (`autoApprove: false`): when the stream ends, the
intake watcher remuxes to MP4 and an Explorer window opens to that channel's
`pending\`. Approve by dragging the file from `pending\` into
`approved\<collection>\` (the collection subfolder picks the IA item); reject by
dragging it to `rejected\`. (The old one-click `approve*.bat` / `reject.bat`
helpers were removed once every channel became auto-approve — re-add a small
drag-free helper if you switch a channel back to manual review.)

The upload-watcher takes it from there: uploads to IA, fires that channel's
Vercel deploy hook, queues a +1h redeploy so IA's auto-generated thumbnail makes
it into the site build, and moves the file to `archived\`.

## Bulk-download past VODs

If you need to backfill old Twitch VODs (or grab one the recorder missed):

```powershell
# Interactive (asks for URLs one at a time)
powershell -ExecutionPolicy Bypass -File .\batch-download.ps1

# Or from a list file:
powershell -ExecutionPolicy Bypass -File .\batch-download.ps1 -InputFile my-list.txt
```

Downloads go to `C:\Users\<you>\Videos\archive\` as proper MP4s. Format matches
the live recorder's, so you can drop them straight into `C:\vods\pending\` to
flow through the normal approval pipeline.

## Files

| File                       | What it does                                                              |
| -------------------------- | ------------------------------------------------------------------------- |
| `recorder.ps1`             | Streamlink loop. Always running. Writes `.ts` to `incoming\` while live.  |
| `vod-sync-watcher.ps1`     | For `syncFromTwitch` channels: pulls saved Twitch VODs the site is missing. |
| `intake-watcher.ps1`       | Detects finished `.ts`, remuxes to `.mp4`, moves to `pending\`.           |
| `upload-watcher.ps1`       | Detects approved files, `ia upload`, Vercel hook, queues +1h redeploy.    |
| `pause.bat` / `resume.bat` | Hard-stop or restore all channels' watchers.                              |
| `status.bat`               | Quick health check + pending queue (all channels).                        |
| `install.ps1`              | Register the per-channel scheduled tasks at logon.                        |
| `uninstall.ps1`            | Remove all channels' scheduled tasks. Leaves recordings and config alone. |
| `run-hidden.vbs`           | Hidden launcher so watchers run with no console window (used by tasks).    |
| `batch-download.ps1`       | Bulk-download past VODs by URL/ID.                                        |
| `download-twitch-vod.ps1`  | Download a single past VOD interactively.                                 |
| `chat-link-watcher.ps1`    | For `externalUpload` channels: link chat for VODs uploaded elsewhere.     |
| `sync-vods.bat`            | Force a VOD sync now (one-shot; add `dry` for a dry run).                 |
| `sync-chat.bat`            | Force a chat-link sync now (one-shot) instead of waiting for the watcher. |
| `lib\common.ps1`           | Shared helpers (config, logging, remux, collection routing).              |
| `lib\ingest-chat.js`       | Downloads a VOD's Twitch chat into Supabase and links it (chat replay).   |

Watchers run **fully hidden** — the tasks launch each script through
`run-hidden.vbs` (via `wscript.exe`), so there's no console window or flash on
start or at logon. Re-running `install.ps1` first stops any previous watcher
processes, so it never leaves duplicates behind.

## Config

Edit `config.json` (copied from `config.example.json`). Settings are split into
**shared** (top level) and **per-channel** (under `channels`).

Shared / top level:

- `defaultChannel` — which channel key the scripts and approval `.bat`s use when
  no `-Channel` is given.
- `streamlink.exe` — path to streamlink.exe (or `"streamlink"` if it's on PATH)
- `streamlink.quality` / `streamlink.extraArgs` — shared streamlink options
- `ffmpegExe` — path to ffmpeg.exe (or `"ffmpeg"` if on PATH)
- `fileStableSeconds`, `iaPoll*`, `waitForThumbnail`, `delayedRedeployMinutes` —
  timing knobs applied to every channel.

Per channel (each entry under `channels`):

- `channel` — Twitch handle (no `twitch.tv/` prefix)
- `autoApprove` — `true` skips the review step: intake drops the finished
  `.mp4` straight into `approved\` and it uploads to `defaultItemId`. `false`
  routes it to `pending\` for manual approval.
- `syncFromTwitch` — `true` makes this a **sync** channel (no live recorder):
  `vod-sync-watcher.ps1` pulls saved Twitch VODs the site is missing. Tune with
  `syncIntervalMinutes` (default 360) and `syncMaxPerPass` (default 5). See
  [Sync channels](#sync-channels-syncfromtwitch).
- `deleteAfterUpload` — `true` deletes each recording after upload instead of
  keeping it in `archived\`. Only deletes once archive.org **confirms** the file
  is visible; unconfirmed uploads still land in `archived\` for safety.
- `outputTemplate` — recording filename pattern. Default produces filenames that
  the site's `fetch-vods.js` parser understands.
- `paths.*` — this channel's working folders. **Give each channel its own tree**
  (e.g. `C:\vods\<channel>\...`) so recordings never mix.
- `collections` — friendly name → IA item ID. Each becomes a subfolder under
  `approved\`. Drag a file into `approved\<name>\` and it ships to that
  collection.
- `itemRouting` / `defaultItemId` — fallback keyword routing for files dropped
  directly into `approved\` (without a subfolder). autoApprove channels always
  land on `defaultItemId`.
- `vercelDeployHook` — this channel's Vercel deploy-hook URL. **Secret.**
- `notifyOnPending` / `playSound` — open Explorer + chime when a file needs
  review (ignored for autoApprove channels).

### Add another channel

1. Add a new entry under `channels` in `config.json` (copy an existing one).
   Give it its own `paths` tree, `collections`, `vercelDeployHook`, and set
   `autoApprove` as desired.
2. Re-run `install.ps1`. It registers `VOD-<channel>-{Recorder,IntakeWatcher,
   UploadWatcher}` tasks for every channel and cleans up stale ones.

### Sync channels (`syncFromTwitch`)

Set `"syncFromTwitch": true` on a channel you **don't** live-record but whose
Twitch VODs you still want on the site (e.g. a channel that reliably saves its
own VODs, so recording live is unnecessary). `install.ps1` then registers a
`VOD-<channel>-VodSync` task **instead of** the recorder (Intake + Upload still
run), pointing at `vod-sync-watcher.ps1`.

Every `syncIntervalMinutes` (default 360) it:

1. Lists the channel's saved Twitch VODs (public GQL — no API key).
2. Compares them to what's already on the channel's IA item(s) and in the local
   pipeline folders, matching by Twitch VOD id (tracked in `synced-vods.json`) and,
   for anything archived before this feature, by filename date + title + duration.
3. Downloads up to `syncMaxPerPass` (default 5) missing VODs, oldest first, into
   `incoming\` — where intake + upload carry them to `defaultItemId` as usual.

It skips the in-progress broadcast when the channel is live, skips VODs younger
than ~30 min, and gives up on a VOD after a few failed downloads (sub-only /
deleted). Pair it with `autoApprove: true` so synced VODs upload with no review.

Force a pass now instead of waiting for the watcher:

```powershell
.\sync-vods.bat                  # sync the default sync channel now
.\sync-vods.bat nymphelia dry    # DRY RUN: list what it would download, fetch nothing
```

### Channels someone else records + uploads (`externalUpload`)

Set `"externalUpload": true` on a channel when another person handles its
recording and uploading (to Internet Archive) and this PC should only keep
**chat replay** working. With the flag set, `install.ps1` skips that channel's
`Recorder`/`IntakeWatcher`/`UploadWatcher` and instead registers a single
`VOD-<channel>-ChatLinkWatcher` task.

That watcher scans the channel's IA item(s) (its `collections` values +
`defaultItemId`) every `chatSyncIntervalMinutes` (default 30). For each VOD not
already linked in Supabase (`vod_links`), it runs `lib/ingest-chat.js` to
download that VOD's Twitch chat and create the archive → twitch link, then fires
the channel's `vercelDeployHook` so the site rebuilds and shows the chat. It's
idempotent (already-linked VODs are read from Supabase and skipped) and it gives
up on a VOD after a few tries if its Twitch source has expired, recording that in
`chat-linked.json`.

Requires the channel's chat-replay config (`chatReplay: true`, `supabase`,
`twitchLogin`) — same block the live pipeline used. To reinstall just this one
channel without disturbing others (e.g. a live recorder on another channel):

```powershell
powershell -ExecutionPolicy Bypass -File .\install.ps1 -Channel <channel>
```

Force a link pass immediately instead of waiting for the watcher:

```powershell
.\sync-chat.bat <channel>        # or just: .\sync-chat.bat  (defaults to minorikyun)
```

If the other person ever moves the VODs to a new IA item, update that channel's
`collections` / `defaultItemId` in `config.json` to the new identifier.

## Status & troubleshooting

```powershell
# All tasks (every channel) should say "Running"
Get-ScheduledTask -TaskName 'VOD-*' | Select TaskName,State

# Live-tail today's log
Get-Content "logs\$(Get-Date -Format yyyy-MM-dd).log" -Wait -Tail 20

# Restart everything (e.g. after a config or script edit)
Get-ScheduledTask -TaskName 'VOD-*' | ForEach-Object {
    Stop-ScheduledTask  $_.TaskName
    Start-ScheduledTask $_.TaskName
}
```

Logs land in `logs\YYYY-MM-DD.log`, one file per day. All channels share the
file; each line carries the channel name (`[nymphelia]`, `[minorikyun]`) after
the stage tag (`[recorder]`, `[intake]`, `[upload]`, `[remux]`, etc).

## Uninstall

```powershell
powershell -ExecutionPolicy Bypass -File .\uninstall.ps1
```

Removes the scheduled tasks. Leaves recordings, config, and folders alone.

## License

MIT — see [LICENSE](LICENSE).
